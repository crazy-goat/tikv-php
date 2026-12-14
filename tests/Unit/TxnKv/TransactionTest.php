<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\TxnKv;

use CrazyGoat\Proto\Errorpb\EpochNotMatch;
use CrazyGoat\Proto\Kvrpcpb\Action;
use CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse;
use CrazyGoat\Proto\Kvrpcpb\CommandPri;
use CrazyGoat\Proto\Kvrpcpb\CommitRequest;
use CrazyGoat\Proto\Kvrpcpb\CommitResponse;
use CrazyGoat\Proto\Kvrpcpb\Context;
use CrazyGoat\Proto\Kvrpcpb\Deadlock;
use CrazyGoat\Proto\Kvrpcpb\GetRequest;
use CrazyGoat\Proto\Kvrpcpb\GetResponse;
use CrazyGoat\Proto\Kvrpcpb\KeyError;
use CrazyGoat\Proto\Kvrpcpb\KvPair;
use CrazyGoat\Proto\Kvrpcpb\LockInfo;
use CrazyGoat\Proto\Kvrpcpb\Op;
use CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest;
use CrazyGoat\Proto\Kvrpcpb\PessimisticLockResponse;
use CrazyGoat\Proto\Kvrpcpb\PrewriteRequest;
use CrazyGoat\Proto\Kvrpcpb\PrewriteResponse;
use CrazyGoat\Proto\Kvrpcpb\PrimaryMismatch;
use CrazyGoat\Proto\Kvrpcpb\ResolveLockRequest;
use CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse;
use CrazyGoat\Proto\Kvrpcpb\ScanRequest;
use CrazyGoat\Proto\Kvrpcpb\ScanResponse;
use CrazyGoat\Proto\Kvrpcpb\TxnLockNotFound;
use CrazyGoat\Proto\Kvrpcpb\TxnNotFound;
use CrazyGoat\Proto\Kvrpcpb\WriteConflict;
use CrazyGoat\Proto\Metapb\Peer;
use CrazyGoat\Proto\Metapb\Region;
use CrazyGoat\Proto\Metapb\RegionEpoch;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\InvalidStateException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\Retry\BackoffType;
use CrazyGoat\TiKV\Client\Retry\ErrorKind;
use CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException;
use CrazyGoat\TiKV\Client\Retry\RetryVerdict;
use CrazyGoat\TiKV\Client\TxnKv\Exception\DeadlockException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\LockWaitTimeoutException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\TransactionConflictException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\TxnRetryableException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\UndeterminedCommitException;
use CrazyGoat\TiKV\Client\TxnKv\LockResolver;
use CrazyGoat\TiKV\Client\TxnKv\Transaction;
use CrazyGoat\TiKV\Client\TxnKv\TransactionState;
use CrazyGoat\TiKV\Client\TxnKv\TransactionStatus;
use CrazyGoat\TiKV\Client\TxnKv\TwoPhaseCommitter;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\ShutdownState;
use CrazyGoat\TiKV\Tests\Unit\Support\ContextRecordingLogger;
use CrazyGoat\TiKV\Tests\Unit\Support\RecordingLogger;
use CrazyGoat\TiKV\Tests\Unit\Support\RegionFixtures;
use CrazyGoat\TiKV\Tests\Unit\Support\StubRegionCache;
use CrazyGoat\TiKV\Tests\Unit\Support\ThrowingLogger;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;

class TransactionTest extends TestCase
{
    use MockGrpcCallAsyncShim;

    private PdClientInterface&MockObject $pdClient;
    private GrpcClientInterface&MockObject $grpc;
    private RegionCacheInterface&MockObject $regionCache;
    private RegionResolver $regionResolver;
    private LockResolver $lockResolver;
    private RegionInfo $testRegion;

    protected function setUp(): void
    {
        $this->testRegion = RegionFixtures::region();

        $this->pdClient = $this->createMock(PdClientInterface::class);
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->shimCallAsync($this->grpc);
        $this->regionCache = $this->createMock(RegionCacheInterface::class);

        $this->regionResolver = new RegionResolver($this->pdClient, $this->regionCache);

        $this->lockResolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            1000, // matches createTransaction default startTs
        );
    }

    protected function tearDown(): void
    {
        ShutdownState::resetForTests();
    }

    /**
     * @param array{
     *     txnId?: string,
     *     startTs?: int,
     *     pessimistic?: bool,
     *     priority?: int,
     *     maxBackoffMs?: int,
     *     eagerPessimisticLocks?: bool,
     *     trackReadSet?: bool,
     *     resourceControl?: ResourceControl,
     *     logger?: LoggerInterface,
     *     maxTxnBatchSize?: int,
     *     maxTxnBatchCount?: int,
     * } $options
     */
    private function createTransaction(array $options = []): Transaction
    {
        return new Transaction(
            txnId: $options['txnId'] ?? 'test-txn-1',
            startTs: $options['startTs'] ?? 1000,
            pessimistic: $options['pessimistic'] ?? true,
            priority: $options['priority'] ?? 0,
            pdClient: $this->pdClient,
            grpc: $this->grpc,
            regionCache: $this->regionCache,
            lockResolver: $this->lockResolver,
            regionResolver: $this->regionResolver,
            maxBackoffMs: $options['maxBackoffMs'] ?? 20000,
            logger: $options['logger'] ?? new \Psr\Log\NullLogger(),
            // Existing tests cover the legacy commit-time pass; eager-lock
            // regressions opt in explicitly below.
            eagerPessimisticLocks: $options['eagerPessimisticLocks'] ?? false,
            maxTxnBatchSize: $options['maxTxnBatchSize'] ?? TwoPhaseCommitter::DEFAULT_TXN_BATCH_SIZE,
            maxTxnBatchCount: $options['maxTxnBatchCount'] ?? TwoPhaseCommitter::DEFAULT_TXN_BATCH_COUNT,
            trackReadSet: $options['trackReadSet'] ?? false,
            resourceControl: $options['resourceControl'] ?? new ResourceControl(),
        );
    }

    public function testConstruction(): void
    {
        $txn = $this->createTransaction();

        $this->assertSame('test-txn-1', $txn->getTxnId());
        $this->assertSame(1000, $txn->getStartTs());
        $this->assertTrue($txn->isPessimistic());
        $this->assertSame(0, $txn->getPriority());
        $this->assertSame(TransactionStatus::Active, $txn->getStatus());
        $this->assertNull($txn->getCommitTs());
    }

    public function testSetAddsToWriteSet(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        $this->assertSame([], $txn->getWriteSet());

        $txn->set('key1', 'value1');
        $txn->set('key2', 'value2');

        $this->assertSame([
            'key1' => 'value1',
            'key2' => 'value2',
        ], $txn->getWriteSet());
    }

    private function getTransactionState(Transaction $transaction): TransactionState
    {
        $stateProperty = new \ReflectionProperty(Transaction::class, 'state');
        /** @var TransactionState $state */
        $state = $stateProperty->getValue($transaction);

        return $state;
    }

    public function testPessimisticSetCapturesForUpdateTimestampWhenWriteIsBuffered(): void
    {
        $this->pdClient->expects($this->exactly(4))
            ->method('getTimestamp')
            ->willReturnOnConsecutiveCalls(1200, 1250, 1275, 1300);

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('key1', 'value1');
        $txn->set('key1', 'updated');
        $txn->delete('key1');
        $txn->delete('key2');

        $txnState = $this->getTransactionState($txn);

        $this->assertSame(1300, $txnState->getMaxForUpdateTs());
        $this->assertSame(['key1', 'key2'], $txnState->getPendingLockKeys());
    }

    public function testDeferredLockFailureCannotBeCommittedWithoutRetry(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(1200);

        $keyError = new KeyError();
        $keyError->setConflict(new \CrazyGoat\Proto\Kvrpcpb\WriteConflict());
        $lockResponse = new PessimisticLockResponse();
        $lockResponse->setErrors([$keyError]);
        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'KvPessimisticLock' => $lockResponse,
                'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => false,
        ]);
        $txn->set('key', 'value');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException) {
            $this->assertSame(TransactionStatus::Active, $txn->getStatus());
        }

        try {
            $txn->commit();
            $this->fail('A failed deferred lock pass must not be committed again');
        } catch (InvalidStateException $e) {
            $this->assertStringContainsString('rollback', $e->getMessage());
        }

        $txn->rollback();
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
    }

    public function testFailedCommitFreezesWritesUntilRollback(): void
    {
        $this->setUpRollbackRegionMocking();

        $prewriteError = new KeyError();
        $prewriteError->setRetryable('simulated prewrite failure');
        $prewriteResponse = new PrewriteResponse();
        $prewriteResponse->setErrors([$prewriteError]);
        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'KvPrewrite' => $prewriteResponse,
                'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key', 'value');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException) {
            $this->assertSame(TransactionStatus::Active, $txn->getStatus());
        }

        try {
            $txn->set('other', 'value');
            $this->fail('Writes must be frozen after commit starts');
        } catch (InvalidStateException $e) {
            $this->assertStringContainsString('commit', $e->getMessage());
        }

        $txn->rollback();
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
    }

    public function testPessimisticSetAcquiresLockBeforeReturning(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturnOnConsecutiveCalls(1200, 1300);

        $methods = [];
        $lockRequests = [];
        $prewriteRequests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $addr,
                string $service,
                string $method,
                mixed $request,
            ) use (
                &$methods,
                &$lockRequests,
                &$prewriteRequests,
            ): object {
                $methods[] = $method;
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                    return new PessimisticLockResponse();
                }
                if ($method === 'KvPrewrite') {
                    $prewriteRequests[] = $request;
                    return new PrewriteResponse();
                }

                return match ($method) {
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
        ]);
        $txn->set('key', 'value');

        $this->assertSame(['KvPessimisticLock'], $methods);
        $this->assertSame(['key' => 'value'], $txn->getWriteSet());
        $this->assertCount(1, $lockRequests);
        $this->assertInstanceOf(PessimisticLockRequest::class, $lockRequests[0]);
        $this->assertTrue($lockRequests[0]->getIsFirstLock());

        $txn->commit();

        $this->assertSame(
            ['KvPessimisticLock', 'KvPrewrite', 'KvCommit'],
            $methods,
            'commit must not issue a second pessimistic-lock pass',
        );
        $this->assertCount(1, $lockRequests);
        $this->assertCount(1, $prewriteRequests);
        $this->assertInstanceOf(PrewriteRequest::class, $prewriteRequests[0]);
        $this->assertSame(
            [\CrazyGoat\Proto\Kvrpcpb\PrewriteRequest\PessimisticAction::DO_CONSTRAINT_CHECK],
            iterator_to_array($prewriteRequests[0]->getPessimisticActions()),
        );
    }

    public function testEagerPessimisticLocksSharePrimaryAndPerPassTimestamp(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturnOnConsecutiveCalls(1200, 1250, 1300);

        $lockRequests = [];
        $prewriteRequests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $addr,
                string $service,
                string $method,
                mixed $request,
            ) use (
                &$lockRequests,
                &$prewriteRequests,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                    return new PessimisticLockResponse();
                }
                if ($method === 'KvPrewrite') {
                    $prewriteRequests[] = $request;
                    return new PrewriteResponse();
                }

                return match ($method) {
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
        ]);
        $txn->set('a', 'one');
        $txn->set('b', 'two');

        $this->assertCount(2, $lockRequests);
        $this->assertInstanceOf(PessimisticLockRequest::class, $lockRequests[0]);
        $this->assertInstanceOf(PessimisticLockRequest::class, $lockRequests[1]);
        $this->assertSame('a', $lockRequests[0]->getPrimaryLock());
        $this->assertSame('a', $lockRequests[1]->getPrimaryLock());
        $this->assertTrue($lockRequests[0]->getIsFirstLock());
        $this->assertFalse($lockRequests[1]->getIsFirstLock());
        $this->assertSame(1200, $lockRequests[0]->getForUpdateTs());
        $this->assertSame(1250, $lockRequests[1]->getForUpdateTs());

        $txn->commit();

        $this->assertCount(1, $prewriteRequests);
        $this->assertInstanceOf(PrewriteRequest::class, $prewriteRequests[0]);
        $this->assertSame(1250, $prewriteRequests[0]->getForUpdateTs());
    }

    /**
     * A pessimistic read must stamp the key with the TSO it was read at, and
     * the eager write must lock with exactly that stamp as `for_update_ts` —
     * the #209 safety net, exercised through the eager (#437) path.
     *
     * If the write instead mints a fresh TSO, TiKV's `for_update_ts` check can
     * no longer see the intervening commit and the read-modify-write silently
     * loses the update — defect (3) of issue #182. Nothing else in the suite
     * covered the read side: dropping the `readTsByKey` assignment in
     * `Transaction::get()`/`batchGet()` left all 1664 tests green, because
     * `testCommitPessimisticLockTwoRegionsSharesForUpdateTsPerPass` drives the
     * deferred path, where the timestamp comes from staging rather than a read.
     *
     * @param callable(Transaction): ?string $read performs the preceding read
     */
    #[DataProvider('eagerPessimisticReadThenWriteProvider')]
    public function testEagerPessimisticWriteReusesThePrecedingReadsTimestamp(
        callable $read,
    ): void {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        // Count-driven rather than willReturnOnConsecutiveCalls(): a counter
        // makes the assertion order-independent, so a read that stops minting
        // a TSO cannot pass by shifting which value the lock receives.
        $tsoCalls = 0;
        $this->pdClient->method('getTimestamp')->willReturnCallback(
            static function () use (&$tsoCalls): int {
                $tsoCalls++;

                return 1000 + (100 * $tsoCalls);
            },
        );

        $getResponse = new GetResponse();
        $getResponse->setValue('read-value');

        $getPair = new KvPair();
        $getPair->setKey('key');
        $getPair->setValue('read-value');
        $batchGetResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $batchGetResponse->setPairs([$getPair]);

        $lockRequests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $addr,
                string $service,
                string $method,
                mixed $request,
            ) use (
                &$lockRequests,
                $getResponse,
                $batchGetResponse,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                }

                return match ($method) {
                    'KvGet' => $getResponse,
                    'KvBatchGet' => $batchGetResponse,
                    'KvPessimisticLock' => new PessimisticLockResponse(),
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
        ]);

        $this->assertSame('read-value', $read($txn));
        $this->assertSame(1, $tsoCalls, 'the read is the only TSO fetch before the write');

        $txn->set('key', 'written-value');

        $this->assertCount(1, $lockRequests);
        $this->assertInstanceOf(PessimisticLockRequest::class, $lockRequests[0]);
        $this->assertSame(
            1100,
            $lockRequests[0]->getForUpdateTs(),
            'the lock must carry the read timestamp, not a fresh one',
        );
        $this->assertSame(1, $tsoCalls, 'the write must reuse the read timestamp');
        $this->assertSame(['key' => 'written-value'], $txn->getWriteSet());

        $txn->rollback();
    }

    /**
     * @return array<string, array{0: callable(Transaction): ?string}>
     */
    public static function eagerPessimisticReadThenWriteProvider(): array
    {
        return [
            'get()' => [
                static fn(Transaction $txn): ?string => $txn->get('key'),
            ],
            'batchGet()' => [
                static function (Transaction $txn): ?string {
                    $values = $txn->batchGet(['key']);

                    return $values['key'] ?? null;
                },
            ],
        ];
    }

    /**
     * A scan reads every row at the transaction's snapshot, so one TSO covers
     * the whole scan and every returned key is a read of that snapshot: a
     * later `set()` of a scanned key must lock at the scan's timestamp instead
     * of minting a fresh one, or TiKV cannot see a commit that happened
     * between the scan and the write (issue #724, the scan-side counterpart
     * of the #209 protection for `get()`/`batchGet()`).
     *
     * Dropping the per-row `readTsByKey` assignment in `Transaction::scan()`
     * makes this test fail: each write then fetches its own TSO (1200, 1300)
     * and the locks carry those instead of the scan's 1100.
     */
    public function testEagerPessimisticWriteAfterScanReusesTheScansTimestamp(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $tsoCalls = 0;
        $this->pdClient->method('getTimestamp')->willReturnCallback(
            static function () use (&$tsoCalls): int {
                $tsoCalls++;

                return 1000 + (100 * $tsoCalls);
            },
        );

        $scanResponse = $this->makeScanResponse(['k1' => 'v1', 'k2' => 'v2']);
        $lockRequests = [];
        $forUpdateTsList = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $addr,
                string $service,
                string $method,
                mixed $request,
            ) use (
                &$lockRequests,
                &$forUpdateTsList,
                $scanResponse,
            ): object {
                if ($method === 'KvPessimisticLock' && $request instanceof PessimisticLockRequest) {
                    $lockRequests[] = $request;
                    $forUpdateTsList[] = $request->getForUpdateTs();
                }

                return match ($method) {
                    'KvScan' => $scanResponse,
                    'KvPessimisticLock' => new PessimisticLockResponse(),
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
        ]);

        $rows = $txn->scan('', '');
        $this->assertSame([
            ['key' => 'k1', 'value' => 'v1'],
            ['key' => 'k2', 'value' => 'v2'],
        ], $rows);
        $this->assertSame(1, $tsoCalls, 'the scan is the only TSO fetch before the writes');

        $txn->set('k1', 'v1-new');
        $txn->set('k2', 'v2-new');

        $this->assertCount(2, $lockRequests);
        $this->assertSame(
            [1100, 1100],
            $forUpdateTsList,
            'every scanned key must lock at the timestamp the scan read it',
        );
        $this->assertSame(1, $tsoCalls, 'the writes must reuse the scan timestamp');

        $txn->rollback();
    }

    /**
     * A scan is a read, so with `trackReadSet` its rows join the tracked read
     * set like a `get()` call. A key the transaction hid with its own
     * buffered write is not a snapshot read and stays out (issue #724).
     */
    public function testScanRecordsTheScannedKeysInTheTrackedReadSet(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $scanResponse = $this->makeScanResponse(['k1' => 'v1', 'k2' => 'v2', 'k3' => 'stale']);
        $this->grpc->method('call')->willReturnCallback(
            static fn(string $addr, string $service, string $method): object => match ($method) {
                'KvScan' => $scanResponse,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false, 'trackReadSet' => true]);
        $txn->set('k3', 'buffered');

        $rows = $txn->scan('', '');

        $this->assertSame([
            ['key' => 'k1', 'value' => 'v1'],
            ['key' => 'k2', 'value' => 'v2'],
            ['key' => 'k3', 'value' => 'buffered'],
        ], $rows);
        $this->assertSame(['k1' => 'v1', 'k2' => 'v2'], $txn->getReadSet());
        $this->assertSame(2, $txn->getReadSetCount());
        $this->assertSame(8, $txn->getReadSetSize()); // "k1"+"v1"+"k2"+"v2"
    }

    public function testPessimisticDeleteAcquiresLockBeforeReturning(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(1200);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method) use (&$methods): object {
                $methods[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => new PessimisticLockResponse(),
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
        ]);
        $txn->delete('key');

        $this->assertSame(['KvPessimisticLock'], $methods);
        $this->assertSame(['key' => null], $txn->getWriteSet());
        $txn->rollback();
    }

    public function testPessimisticLockConflictSurfacesFromSetAndRollbackReleasesAttempt(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(1200);

        $conflict = new \CrazyGoat\Proto\Kvrpcpb\WriteConflict();
        $keyError = new KeyError();
        $keyError->setConflict($conflict);
        $lockResponse = new PessimisticLockResponse();
        $lockResponse->setErrors([$keyError]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method) use (&$methods, $lockResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
        ]);

        try {
            $txn->set('key', 'value');
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('Write conflict during pessimistic lock', $e->getMessage());
        }

        $this->assertSame(['KvPessimisticLock', 'KVPessimisticRollback'], $methods);
        $this->assertSame([], $txn->getWriteSet());
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertNotContains('KvPrewrite', $methods);
        $this->assertNotContains('KvCommit', $methods);
    }

    public function testFailedEagerLockCleanupLeavesTransactionTerminal(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(1200);

        $keyError = new KeyError();
        $keyError->setConflict(new \CrazyGoat\Proto\Kvrpcpb\WriteConflict());
        $lockResponse = new PessimisticLockResponse();
        $lockResponse->setErrors([$keyError]);
        $rollbackCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $addr,
                string $service,
                string $method,
            ) use (
                &$rollbackCalls,
                $lockResponse,
            ): object {
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KVPessimisticRollback' => $rollbackCalls++ === 0
                        ? throw new TiKvException('cleanup unavailable')
                        : new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
        ]);

        try {
            $txn->set('key', 'value');
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException) {
            // The cleanup rollback failed, but it still made the transaction
            // terminal (issue #231): the remaining lock expires with its TTL.
            $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        }

        try {
            $txn->set('other', 'value');
            $this->fail('A failed eager statement must not be continuable');
        } catch (InvalidStateException $e) {
            $this->assertSame('Transaction is not active', $e->getMessage());
        }

        try {
            $txn->rollback();
            $this->fail('A failed cleanup must not be retried');
        } catch (InvalidStateException $e) {
            $this->assertSame('Transaction is not active', $e->getMessage());
        }
        $this->assertSame(1, $rollbackCalls);
    }

    public function testPessimisticLockWaitTimeoutSurfacesFromSet(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $lockInfo = new LockInfo();
        $lockInfo->setKey('key');
        $lockInfo->setPrimaryLock('key');
        $lockInfo->setLockVersion(2000);
        $keyError = new KeyError();
        $keyError->setLocked($lockInfo);
        $lockResponse = new PessimisticLockResponse();
        $lockResponse->setErrors([$keyError]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method) use (&$methods, $lockResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KvCheckTxnStatus' => new CheckTxnStatusResponse(),
                    'KvResolveLock' => new ResolveLockResponse(),
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'eagerPessimisticLocks' => true,
            'maxBackoffMs' => 100,
        ]);

        try {
            $txn->set('key', 'value');
            $this->fail('Expected LockWaitTimeoutException was not thrown');
        } catch (LockWaitTimeoutException $e) {
            $this->assertSame('key', $e->getKey());
            $this->assertSame(100, $e->getTimeoutMs());
        }

        $this->assertNotContains('KvPrewrite', $methods);
        $this->assertNotContains('KvCommit', $methods);
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
    }

    public function testDeleteAddsNullToWriteSet(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        $txn->set('key1', 'value1');
        $txn->delete('key2');

        $this->assertSame([
            'key1' => 'value1',
            'key2' => null,
        ], $txn->getWriteSet());
    }

    public function testCommitOfDeleteSendsDeleteMutation(): void
    {
        // Issue #328: a delete in the write set must map to Op::Del with an
        // empty value in the actual PrewriteRequest — not an Op::Put with an
        // empty value, which would write '' instead of a tombstone.
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequest,
            ): object {
                if ($method === 'KvPrewrite') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('keep', 'v');
        $txn->delete('gone');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertInstanceOf(PrewriteRequest::class, $capturedRequest);
        $byKey = [];
        foreach ($capturedRequest->getMutations() as $m) {
            $byKey[(string) $m->getKey()] = $m;
        }

        $this->assertSame(Op::Put, $byKey['keep']->getOp());
        $this->assertSame('v', $byKey['keep']->getValue());
        $this->assertSame(Op::Del, $byKey['gone']->getOp());
        $this->assertSame('', $byKey['gone']->getValue());
    }

    public function testCommitOfDeleteOnlyTransactionSendsOnlyDeleteMutations(): void
    {
        // Issue #328: a transaction containing only deletes must send only
        // Op::Del mutations on prewrite.
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequest,
            ): object {
                if ($method === 'KvPrewrite') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->delete('gone1');
        $txn->delete('gone2');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertInstanceOf(PrewriteRequest::class, $capturedRequest);
        $mutations = $capturedRequest->getMutations();
        $this->assertCount(2, $mutations);
        foreach ($mutations as $m) {
            $this->assertSame(Op::Del, $m->getOp());
            $this->assertSame('', $m->getValue());
        }
        $this->assertSame(['gone1', 'gone2'], array_map(
            static fn(\CrazyGoat\Proto\Kvrpcpb\Mutation $m): string => (string) $m->getKey(),
            iterator_to_array($mutations),
        ));
    }

    public function testRollbackOnEmptyWriteSet(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
    }

    public function testSetThrowsAfterRollback(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->rollback();

        $this->expectException(InvalidStateException::class);
        $txn->set('key1', 'value1');
    }

    public function testGetReadsFromWriteSet(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        $txn->set('key1', 'value1');

        $result = $txn->get('key1');
        $this->assertSame('value1', $result);
    }

    public function testGetReturnsNullForDeletedKey(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        $txn->delete('key1');

        $result = $txn->get('key1');
        $this->assertNull($result);
    }

    public function testOptimisticMode(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $this->assertFalse($txn->isPessimistic());
    }

    public function testPessimisticMode(): void
    {
        $txn = $this->createTransaction(['pessimistic' => true]);
        $this->assertTrue($txn->isPessimistic());
    }

    public function testRollbackWithKeysCallsBatchRollback(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        // Without this the batch grouper previously dropped every key
        // silently and rollback "succeeded" without any RPC (issue #244).
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $rollbackResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $rollbackResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvBatchRollback' => $rollbackResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');
        $txn->set('key2', 'value2');

        $txn->rollback();

        $this->assertSame(['KvBatchRollback'], $methods);
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame([], $txn->getWriteSet());
    }

    public function testCommitEmptyWriteSet(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
    }

    public function testHeartbeatReturnsLockTtl(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $heartbeatResponse = new \CrazyGoat\Proto\Kvrpcpb\TxnHeartBeatResponse();
        $heartbeatResponse->setLockTtl(15000);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $heartbeatResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvTxnHeartBeat' => $heartbeatResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        $lockTtl = $txn->heartbeat(10000);
        $this->assertSame(['KvTxnHeartBeat'], $methods);
        $this->assertSame(15000, $lockTtl);
    }

    public function testHeartbeatThrowsOnEmptyWriteSet(): void
    {
        $txn = $this->createTransaction(['pessimistic' => true]);

        $this->expectException(InvalidStateException::class);
        $txn->heartbeat();
    }

    public function testHeartbeatThrowsOnCommittedTransaction(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->commit();

        $this->expectException(InvalidStateException::class);
        $this->expectExceptionMessage('Transaction is not active');
        $txn->heartbeat();
    }

    // ========================================================================
    // Lifecycle — a terminal transaction cannot be used again
    // ========================================================================

    /**
     * Every public operation of a terminal transaction, as a closure so the
     * same provider drives the post-commit and post-rollback cases.
     *
     * @return iterable<string, array{\Closure(Transaction): void}>
     */
    public static function postTerminalOperationProvider(): iterable
    {
        yield 'commit' => [static function (Transaction $txn): void {
            $txn->commit();
        }];
        yield 'rollback' => [static function (Transaction $txn): void {
            $txn->rollback();
        }];
        yield 'set' => [static function (Transaction $txn): void {
            $txn->set('k', 'v');
        }];
        yield 'delete' => [static function (Transaction $txn): void {
            $txn->delete('k');
        }];
        yield 'get' => [static function (Transaction $txn): void {
            $txn->get('k');
        }];
        yield 'batchGet' => [static function (Transaction $txn): void {
            $txn->batchGet(['k']);
        }];
        yield 'scan' => [static function (Transaction $txn): void {
            $txn->scan('a', 'z');
        }];
        yield 'heartbeat' => [static function (Transaction $txn): void {
            $txn->heartbeat();
        }];
    }

    /**
     * @param \Closure(Transaction): void $operation
     */
    #[DataProvider('postTerminalOperationProvider')]
    public function testOperationsAfterCommitThrowInvalidState(\Closure $operation): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());

        $this->expectException(InvalidStateException::class);
        $this->expectExceptionMessage('Transaction is not active');
        $operation($txn);
    }

    /**
     * @param \Closure(Transaction): void $operation
     */
    #[DataProvider('postTerminalOperationProvider')]
    public function testOperationsAfterRollbackThrowInvalidState(\Closure $operation): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());

        $this->expectException(InvalidStateException::class);
        $this->expectExceptionMessage('Transaction is not active');
        $operation($txn);
    }

    public function testDoubleCommitThrowsAndIssuesNoSecondCommitRpc(): void
    {
        $methods = [];
        $this->stubCommitRpcResponses($methods);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $commitTs = $txn->getCommitTs();
        $this->assertNotNull($commitTs);
        $this->assertSame(['KvPrewrite', 'KvCommit'], $methods);

        try {
            $txn->commit();
            $this->fail('A second commit() must throw InvalidStateException');
        } catch (InvalidStateException $e) {
            $this->assertSame('Transaction is not active', $e->getMessage());
        }

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame($commitTs, $txn->getCommitTs());
        $this->assertSame(1, count(array_keys($methods, 'KvCommit', true)));
    }

    public function testRollbackAfterCommitThrowsAndIssuesNoRollbackRpc(): void
    {
        $methods = [];
        $this->stubCommitRpcResponses($methods);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->commit();

        try {
            $txn->rollback();
            $this->fail('rollback() after a successful commit() must throw');
        } catch (InvalidStateException $e) {
            $this->assertSame('Transaction is not active', $e->getMessage());
        }

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(['KvPrewrite', 'KvCommit'], $methods);
    }

    public function testDoubleRollbackThrowsAndIssuesNoSecondRollbackRpc(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods): object {
                $methods[] = $method;

                return match ($method) {
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->rollback();

        $this->assertSame(['KvBatchRollback'], $methods);

        try {
            $txn->rollback();
            $this->fail('A second rollback() must throw InvalidStateException');
        } catch (InvalidStateException $e) {
            $this->assertSame('Transaction is not active', $e->getMessage());
        }

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame(['KvBatchRollback'], $methods);
    }

    public function testInspectionGettersRemainUsableAfterCommit(): void
    {
        $methods = [];
        $this->stubCommitRpcResponses($methods);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->commit();

        // Read-only inspection is the one thing a terminal transaction still
        // supports: callers read the final status before dropping it.
        $this->assertSame('test-txn-1', $txn->getTxnId());
        $this->assertSame(1000, $txn->getStartTs());
        $this->assertNotNull($txn->getCommitTs());
        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertFalse($txn->isPessimistic());
        $this->assertSame(['k1' => 'v1'], $txn->getWriteSet());
        $this->assertSame(1, $txn->getWriteSetCount());
        $this->assertSame(4, $txn->getWriteSetSize());
    }

    public function testInspectionGettersRemainUsableAfterRollback(): void
    {
        $this->setUpRollbackRegionMocking();
        $this->grpc->method('call')->willReturnCallback(
            static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->rollback();

        $this->assertSame('test-txn-1', $txn->getTxnId());
        $this->assertSame(1000, $txn->getStartTs());
        $this->assertNull($txn->getCommitTs());
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertFalse($txn->isPessimistic());
        $this->assertSame([], $txn->getWriteSet());
        $this->assertSame(0, $txn->getWriteSetCount());
        $this->assertSame(0, $txn->getWriteSetSize());
    }

    /**
     * Stub the two RPCs of a one-region optimistic commit and record the
     * RPC methods that reached the transport in $methods.
     *
     * @param list<string> $methods
     */
    private function stubCommitRpcResponses(array &$methods): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods): object {
                $methods[] = $method;

                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );
    }

    // ========================================================================
    // scan() — limit=0 handling
    // ========================================================================

    private function makeStore(): Store
    {
        return RegionFixtures::store();
    }

    private function makeRegion(
        int $id,
        string $startKey,
        string $endKey,
    ): RegionInfo {
        return new RegionInfo(
            regionId: $id,
            leaderPeerId: $id,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: $startKey,
            endKey: $endKey,
        );
    }

    /**
     * A pre-split region covering every key plus the two regions after a split
     * at "k4": region 1 ["", "k4"), region 2 ["k4", "").
     *
     * @return array{0: RegionInfo, 1: RegionInfo, 2: RegionInfo}
     */
    private function splitAtK4Regions(): array
    {
        return [
            new RegionInfo(
                regionId: 1,
                leaderPeerId: 1,
                leaderStoreId: 1,
                epochConfVer: 1,
                epochVersion: 1,
                startKey: '',
                endKey: '',
                peers: [],
            ),
            new RegionInfo(
                regionId: 1,
                leaderPeerId: 1,
                leaderStoreId: 1,
                epochConfVer: 1,
                epochVersion: 5,
                startKey: '',
                endKey: 'k4',
                peers: [],
            ),
            new RegionInfo(
                regionId: 2,
                leaderPeerId: 2,
                leaderStoreId: 2,
                epochConfVer: 1,
                epochVersion: 5,
                startKey: 'k4',
                endKey: '',
                peers: [],
            ),
        ];
    }

    /**
     * Simulate the region cache being populated with the given regions
     * (TxnReader::scan() caches the scanRegions() result), so the retried
     * scan closure resolves regions through the cache like in production.
     *
     * @param RegionInfo[] $regions regions sorted by startKey
     */
    private function stubScanRegionLookup(array $regions): void
    {
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): ?RegionInfo => self::findRegionForKey($regions, $key),
        );
    }

    /**
     * Back the mocked cache with a stateful in-memory one, so a test states
     * *which region is cached* instead of *which lookup number answers what*.
     *
     * `getByKey()` and `put()` are wired unconditionally; a test that needs to
     * assert on the client's own cache calls wires `invalidate()` /
     * `switchLeader()` against the returned double (e.g.
     * `->expects($this->never())->method('invalidate')` for the
     * must-not-drop case, `->willReturnCallback($cache->switchLeader(...))` for
     * the leader-hint case). Both work at once — the expectation counts the
     * calls, the callback lets the state move.
     *
     * A `willReturnOnConsecutiveCalls()` sequence is *not* an equivalent
     * substitute: issue #288 made `batchResolveRegions()` read the cache for
     * every key, so the number of lookups per operation changed and the
     * sequence started describing a cache state the client never had.
     *
     * @param RegionInfo[] $regions the regions the cache starts out holding
     */
    private function stubStatefulRegionCache(array $regions = []): StubRegionCache
    {
        $cache = new StubRegionCache($regions);
        $this->regionCache->method('getByKey')->willReturnCallback($cache->getByKey(...));
        $this->regionCache->method('getById')->willReturnCallback($cache->getById(...));
        $this->regionCache->method('put')->willReturnCallback($cache->put(...));

        return $cache;
    }

    /**
     * @param RegionInfo[] $regions
     */
    private static function findRegionForKey(array $regions, string $key): ?RegionInfo
    {
        foreach ($regions as $region) {
            if (KeyOrder::inRange($key, $region->startKey, $region->endKey)) {
                return $region;
            }
        }

        return null;
    }

    /**
     * @param array<string|int, string> $keys
     */
    private function makeScanResponse(array $keys): ScanResponse
    {
        $response = new ScanResponse();
        $pairs = [];
        foreach ($keys as $k => $v) {
            $pair = new KvPair();
            $pair->setKey((string) $k);
            $pair->setValue($v);
            $pairs[] = $pair;
        }
        $response->setPairs($pairs);
        return $response;
    }

    public function testScanLockedPairResolvesLockRetriesAndReturnsNoMalformedRow(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $locked = new LockInfo();
        $locked->setKey('k2');
        $locked->setPrimaryLock('k2');
        $locked->setLockVersion(2000);
        $keyError = new KeyError();
        $keyError->setLocked($locked);
        $errorPair = new KvPair();
        $errorPair->setError($keyError);
        $errorResponse = new ScanResponse();
        $errorResponse->setPairs([
            $this->makeScanResponse(['k1' => 'v1'])->getPairs()[0],
            $errorPair,
        ]);

        $successResponse = $this->makeScanResponse(['k1' => 'v1', 'k2' => 'v2']);
        $statusResponse = new CheckTxnStatusResponse();
        $statusResponse->setCommitVersion(3000);

        $scanCalls = 0;
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
        ) use (
            &$scanCalls,
            &$methods,
            $errorResponse,
            $successResponse,
            $statusResponse,
        ): object {
            $methods[] = $method;
            return match ($method) {
                'KvScan' => ++$scanCalls === 1 ? $errorResponse : $successResponse,
                'KvCheckTxnStatus' => $statusResponse,
                'KvResolveLock' => new ResolveLockResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            };
        });

        $result = $this->createTransaction(['pessimistic' => false])->scan('', 'z');

        $this->assertSame([
            ['key' => 'k1', 'value' => 'v1'],
            ['key' => 'k2', 'value' => 'v2'],
        ], $result);
        $this->assertSame(2, $scanCalls);
        $this->assertSame(['KvScan', 'KvCheckTxnStatus', 'KvResolveLock', 'KvScan'], $methods);
        $this->assertNotSame('', $result[0]['key']);
    }

    /**
     * A lock can also arrive as the response-level KeyError instead of a
     * per-pair one; the scan must resolve it, ask the retry executor to
     * reissue the same KvScan, and return the complete result set.
     */
    public function testScanEncounteringLockResolvesItAndRescans(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $lock = new LockInfo();
        $lock->setKey('k2');
        $lock->setPrimaryLock('primary');
        $lock->setLockVersion(900);

        $keyError = new KeyError();
        $keyError->setLocked($lock);
        $scanFail = new ScanResponse();
        $scanFail->setError($keyError);

        $scanOk = $this->makeScanResponse(['k1' => 'v1', 'k2' => 'v2']);
        $statusResponse = new CheckTxnStatusResponse();
        $statusResponse->setCommitVersion(3000);

        $methods = [];
        $scanCalls = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
        ) use (
            &$methods,
            &$scanCalls,
            $scanFail,
            $scanOk,
            $statusResponse,
        ): object {
            $methods[] = $method;
            return match ($method) {
                'KvScan' => ++$scanCalls === 1 ? $scanFail : $scanOk,
                'KvCheckTxnStatus' => $statusResponse,
                'KvResolveLock' => new ResolveLockResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            };
        });

        $result = $this->createTransaction(['pessimistic' => false])->scan('', '', 0);

        $this->assertSame([
            ['key' => 'k1', 'value' => 'v1'],
            ['key' => 'k2', 'value' => 'v2'],
        ], $result);
        $this->assertContains('KvResolveLock', $methods);
        $this->assertSame(2, $scanCalls, 'the scan must be reissued after the lock is resolved');
        $this->assertSame(['KvScan', 'KvCheckTxnStatus', 'KvResolveLock', 'KvScan'], $methods);
    }

    /**
     * A failing lock-resolution RPC is fatal: the original exception must
     * surface instead of the scan being reissued against the same lock.
     */
    public function testScanLockResolutionFailurePropagates(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $lock = new LockInfo();
        $lock->setKey('k2');
        $lock->setPrimaryLock('primary');
        $lock->setLockVersion(900);

        $keyError = new KeyError();
        $keyError->setLocked($lock);
        $scanFail = new ScanResponse();
        $scanFail->setError($keyError);

        $methods = [];
        $scanCalls = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
        ) use (
            &$methods,
            &$scanCalls,
            $scanFail,
        ): object {
            $methods[] = $method;
            return match ($method) {
                'KvScan' => ++$scanCalls === 1
                    ? $scanFail
                    : throw new \RuntimeException('the scan must not be reissued'),
                'KvCheckTxnStatus' => throw new TiKvException('status check failed'),
                default => throw new \RuntimeException("Unexpected method: $method"),
            };
        });

        try {
            $this->createTransaction(['pessimistic' => false])->scan('', '', 0);
            self::fail('Expected the lock-resolution failure to surface');
        } catch (TiKvException $e) {
            $this->assertSame('status check failed', $e->getMessage());
        }

        $this->assertSame(1, $scanCalls);
        $this->assertSame(['KvScan', 'KvCheckTxnStatus'], $methods);
    }

    /**
     * Issue #850: a reversed transactional scan range is rejected before
     * any PD or store RPC, like the RawKV scanners.
     */
    public function testScanRejectsReversedRangeWithoutAnyRpc(): void
    {
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');

        $txn = $this->createTransaction(['pessimistic' => false]);

        try {
            $txn->scan('z', 'a');
            $this->fail('Expected InvalidArgumentException for a reversed scan range');
        } catch (\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException $e) {
            $this->assertStringContainsString('start key must not sort after end key', $e->getMessage());
        }
    }
    /**
     * Issue #850 (review): the order guard runs before the pessimistic
     * timestamp RPC too, not only before the scan RPCs.
     */
    public function testPessimisticScanRejectsReversedRangeBeforeTimestampRpc(): void
    {
        $this->pdClient->expects($this->never())->method('getTimestamp');
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->grpc->expects($this->never())->method('call');

        $txn = $this->createTransaction(['pessimistic' => true]);

        try {
            $txn->scan('z', 'a');
            $this->fail('Expected InvalidArgumentException for a reversed scan range');
        } catch (\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException $e) {
            $this->assertStringContainsString('start key must not sort after end key', $e->getMessage());
        }
    }

    public function testScanWithLimitZeroUsesMaxScanLimit(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response = $this->makeScanResponse(['k1' => 'v1', 'k2' => 'v2']);
        $this->grpc->expects($this->once())->method('call')->with(
            $this->anything(),
            $this->anything(),
            $this->anything(),
            // Limit=0 is normalized to MAX_SCAN_LIMIT (10240)
            $this->callback(fn(ScanRequest $request): bool => $request->getLimit() === 10240),
            $this->anything(),
        )->willReturnCallback(
            static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvScan' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('', '');

        $this->assertCount(2, $result);
    }

    public function testScanWithPositiveLimitPassesLimitThrough(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response = $this->makeScanResponse(['k1' => 'v1']);
        $this->grpc->expects($this->once())->method('call')->with(
            $this->anything(),
            $this->anything(),
            $this->anything(),
            $this->callback(fn(ScanRequest $request): bool => $request->getLimit() === 5),
            $this->anything(),
        )->willReturnCallback(
            static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvScan' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('', '', 5);

        $this->assertCount(1, $result);
    }

    public function testScanWithLimitZeroScansAllRegions(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->stubScanRegionLookup([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response1 = $this->makeScanResponse(['k1' => 'v1', 'k2' => 'v2']);
        $response2 = $this->makeScanResponse(['k3' => 'v3', 'k4' => 'v4']);

        $scanCalls = 0;
        $this->grpc->expects($this->exactly(2))->method('call')->willReturnCallback(
            static function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$scanCalls,
                $response1,
                $response2,
            ): object {
                return match ($method) {
                    'KvScan' => ++$scanCalls === 1 ? $response1 : $response2,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('', '');

        $this->assertCount(4, $result);
    }

    public function testScanWithPositiveLimitStopsAfterLimit(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->stubScanRegionLookup([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response1 = $this->makeScanResponse(['k1' => 'v1', 'k2' => 'v2']);

        $this->grpc->expects($this->once())->method('call')->willReturnCallback(
            static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvScan' => $response1,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('', '', 2);

        $this->assertCount(2, $result);
    }

    public function testScanWithPositiveLimitAcrossMultipleRegions(): void
    {
        $region1 = $this->makeRegion(1, '', 'k2');
        $region2 = $this->makeRegion(2, 'k2', 'k4');
        $region3 = $this->makeRegion(3, 'k4', '');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2, $region3]);
        $this->stubScanRegionLookup([$region1, $region2, $region3]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response1 = $this->makeScanResponse(['k1' => 'v1']);
        $response2 = $this->makeScanResponse(['k2' => 'v2', 'k3' => 'v3']);

        $scanCalls = 0;
        $this->grpc->expects($this->exactly(2))->method('call')->willReturnCallback(
            static function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$scanCalls,
                $response1,
                $response2,
            ): object {
                return match ($method) {
                    'KvScan' => ++$scanCalls === 1 ? $response1 : $response2,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('', '', 3);

        $this->assertCount(3, $result);
    }

    public function testScanMergesWriteSetIntoResults(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);

        $scanResponse = $this->makeScanResponse([
            'k1' => 'scanned-v1',
            'k2' => 'scanned-v2',
        ]);

        $rollbackResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();

        $this->grpc->method('call')
            ->willReturnCallback(
                fn(string $addr, string $svc, string $method): object => match ($method) {
                    'KvScan' => $scanResponse,
                    'KvBatchRollback' => $rollbackResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                }
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'local-v1');
        $result = $txn->scan('', '');

        $this->assertCount(2, $result);
        $this->assertSame('local-v1', $result[0]['value']);
        $this->assertSame('scanned-v2', $result[1]['value']);
    }

    public function testScanMergesWriteSetInByteOrderNotNumericOrder(): void
    {
        // TiKV returns pairs in byte order: '10' < '9' < 'b' (bytewise).
        // The write set adds '9'. PHP's default sort() compares numeric
        // strings numerically ('9' < '10'), which would return '9' before
        // '10' and break pagination on the last returned key (issue #331).
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $scanResponse = $this->makeScanResponse([
            '10' => 'a',
            'b' => 'c',
        ]);
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $scanResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $scanResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('9', 'z');
        $result = $txn->scan('', '', 0);

        $this->assertSame(['KvScan'], $methods);
        $this->assertSame(
            ['10', '9', 'b'],
            array_column($result, 'key'),
            'merged results must be in byte order, matching what TiKV returns',
        );
        // assertSame() against string literals also proves the keys are
        // string-typed: an int key (PHP numeric-key coercion) would fail
        // the identical comparison.
    }

    public function testScanRangeFilterUsesByteOrderForWriteSetKeys(): void
    {
        // Write set has '9'; scan range is ['10', 'b'). Bytewise '9' >= '10'
        // and '9' < 'b', so '9' is INSIDE the range and must appear after
        // '10' (byte order). PHP's loose comparison treats '9' < '10'
        // numerically and would drop it (issue #331).
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $scanResponse = $this->makeScanResponse(['10' => 'a']);
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $scanResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $scanResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('9', 'z');
        $result = $txn->scan('10', 'b', 0);

        $this->assertSame(['KvScan'], $methods);
        $this->assertSame(['10', '9'], array_column($result, 'key'));
    }

    public function testScanRangeFilterExcludesNumericKeyOutOfRangeBytewise(): void
    {
        // Write set has '19'; scan range is ['2', '3'). Numerically '19' is
        // inside [2, 3), but bytewise '19' < '2', so it is OUT of range and
        // must not appear (issue #331).
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $scanResponse = $this->makeScanResponse(['2' => 'a']);
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $scanResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $scanResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('19', 'z');
        $result = $txn->scan('2', '3', 0);

        $this->assertSame(['KvScan'], $methods);
        $this->assertSame(['2'], array_column($result, 'key'));
    }

    public function testScanMergeWithBinaryKeys(): void
    {
        // Write-set keys "\x00a" (byte 0x00) and "\xffz" (byte 0xFF) sort
        // before and after the scanned 'b' bytewise; the range filter
        // ['\x00a', 'b') must exclude "\xffz" (issue #331).
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $scanResponse = $this->makeScanResponse(['b' => 'c']);
        $emptyResponse = $this->makeScanResponse([]);
        // The mock has no range filter; the second scan (endKey "\x00b")
        // gets an empty TiKV batch so only the in-range write-set key shows.
        $respond = static fn(ScanRequest $request): object => $request->getEndKey() === "\x00b"
            ? $emptyResponse
            : $scanResponse;
        $this->grpc->method('call')->willReturnCallback(
            static fn(string $addr, string $svc, string $method, ScanRequest $request): object => match ($method) {
                'KvScan' => $respond($request),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set("\x00a", 'low');
        $txn->set("\xffz", 'high');
        $result = $txn->scan('', '', 0);

        $this->assertSame(["\x00a", 'b', "\xffz"], array_column($result, 'key'));
        $this->assertSame(['low', 'c', 'high'], array_column($result, 'value'));

        $limited = $txn->scan('', "\x00b", 0);
        $this->assertSame(
            ["\x00a"],
            array_column($limited, 'key'),
            '"\xffz" is outside the range in byte order and must be filtered',
        );
    }

    public function testScanNormalizesNumericStringKeysFromTiKv(): void
    {
        // TiKV returns keys as strings, but PHP stores "12345"/"0" as int
        // array keys internally; the scan result must normalize them back to
        // strings before hasWriteSetKey() lookups and output records
        // (issue #322).
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        // TiKV returns keys as strings; build the pairs from a list so the
        // response carries the string keys "12345" and "0" (a literal array
        // key would be coerced to int and fail KvPair::setKey(string)).
        $pairs = [];
        foreach (['0', '12345'] as $key) {
            $pair = new KvPair();
            $pair->setKey($key);
            $pair->setValue('v-' . $key);
            $pairs[] = $pair;
        }
        $response = new ScanResponse();
        $response->setPairs($pairs);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        // '0' is also in the write set: the normalized string key must find it.
        $txn->set('0', 'local-v0');
        $result = $txn->scan('', '');

        $this->assertSame(['KvScan'], $methods);
        $this->assertCount(2, $result);
        $this->assertSame('0', $result[0]['key']);
        $this->assertSame('local-v0', $result[0]['value']);
        $this->assertSame('12345', $result[1]['key']);
        $this->assertSame('v-12345', $result[1]['value']);
    }

    public function testScanWithLimitZeroAndNoResultsReturnsEmpty(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        // The empty answer is re-asked once before it is accepted (issue #512).
        $response = $this->makeScanResponse([]);
        $this->grpc->expects($this->exactly(2))->method('call')->willReturnCallback(
            static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvScan' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('', '');

        $this->assertSame([], $result);
    }

    public function testScanLimitExceedingMaxThrowsInvalidArgument(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit (99999) exceeds maximum allowed scan limit of 10240');

        $txn->scan('', '', 99999);
    }

    public function testScanNegativeLimitThrowsInvalidArgument(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        // A rejected limit must never reach the scan RPC (issue #310).
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->pdClient->expects($this->never())->method('getStore');
        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit must be 0 or greater');

        $txn->scan('a', 'z', -1);
    }

    /**
     * A pessimistic transaction refreshes its read timestamp (a PD TSO RPC)
     * before the reader validates the limit, so "rejected before the scan
     * RPC" — not "before any RPC" — is the contract. Pin the real ordering:
     * exactly one getTimestamp, then no scan RPC (issue #310).
     */
    public function testPessimisticScanNegativeLimitSendsNoScanRpc(): void
    {
        $txn = $this->createTransaction(['pessimistic' => true]);

        $this->pdClient->expects($this->once())->method('getTimestamp')->willReturn(2000);
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->pdClient->expects($this->never())->method('getStore');
        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit must be 0 or greater');

        $txn->scan('a', 'z', -1);
    }

    public function testScanLimitAppliedAfterWriteSetMerge(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        // TiKV returns 5 keys, but limit is 3
        $response = $this->makeScanResponse([
            'k1' => 'v1',
            'k2' => 'v2',
            'k3' => 'v3',
            'k4' => 'v4',
            'k5' => 'v5',
        ]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('', '', 3);

        $this->assertSame(['KvScan'], $methods);
        $this->assertCount(3, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertSame('k2', $result[1]['key']);
        $this->assertSame('k3', $result[2]['key']);
    }

    public function testScanIncludesInRangeWriteSetKeysNotReturnedByTiKv(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        // TiKV returns k1, k3. Write set has k2 (in range) which should appear.
        $response = $this->makeScanResponse([
            'k1' => 'scanned-v1',
            'k3' => 'scanned-v3',
        ]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'local-v1');
        $txn->set('k2', 'local-v2');
        $result = $txn->scan('', '', 10);

        $this->assertSame(['KvScan'], $methods);
        $this->assertCount(3, $result);
        $this->assertSame('local-v1', $result[0]['value']);
        $this->assertSame('local-v2', $result[1]['value']);
        $this->assertSame('scanned-v3', $result[2]['value']);
    }

    public function testScanExcludesWriteSetKeysOutsideRange(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response = $this->makeScanResponse(['k1' => 'v1']);
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('z-outside', 'should-not-appear');
        $result = $txn->scan('a', 'z');

        $this->assertSame(['KvScan'], $methods);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
    }

    public function testScanWithDeleteReducesCountBelowLimit(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        // TiKV returns 3 keys, but one is deleted in write set
        $response = $this->makeScanResponse([
            'k1' => 'v1',
            'k2' => 'v2',
            'k3' => 'v3',
        ]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->delete('k2');
        $result = $txn->scan('', '', 3);

        $this->assertSame(['KvScan'], $methods);
        $this->assertCount(2, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertSame('k3', $result[1]['key']);
    }

    public function testScanMergePlacesWriteSetKeysAroundScannedRows(): void
    {
        // The merge places every in-range write-set key relative to the
        // already-sorted scanned rows (issue #302): before the first row,
        // between two rows, exactly on a row (override or tombstone) and after
        // the last row. The write set is deliberately not in key order — only
        // the write keys are sorted, never the scanned rows.
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response = $this->makeScanResponse([
            'k2' => 'scanned-v2',
            'k4' => 'scanned-v4',
        ]);
        $this->grpc->method('call')->willReturnCallback(
            static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvScan' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k4', 'local-v4');
        $txn->set('k1', 'local-v1');
        $txn->delete('k2');
        $txn->set('k5', 'local-v5');
        $txn->set('k3', 'local-v3');

        $result = $txn->scan('', '', 0);

        $this->assertSame(['k1', 'k3', 'k4', 'k5'], array_column($result, 'key'));
        $this->assertSame(
            ['local-v1', 'local-v3', 'local-v4', 'local-v5'],
            array_column($result, 'value'),
        );

        // The limit truncates the merged sequence after tombstones are
        // dropped, so the deleted 'k2' does not consume one of the two rows.
        $limited = $txn->scan('', '', 2);

        $this->assertSame(['k1', 'k3'], array_column($limited, 'key'));
    }

    // ========================================================================
    // Retry / error classification
    // ========================================================================

    public function testGetWithKeyExistsIsFatal(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                static fn(string $addr, string $svc, string $method): object => match ($method) {
                    'KvGet' => throw new TiKvException('KeyExists'),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('KeyExists');

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->get('key');
    }

    public function testGetWithWriteConflictIsFatal(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                static fn(string $addr, string $svc, string $method): object => match ($method) {
                    'KvGet' => throw new TiKvException('WriteConflict'),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('WriteConflict');

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->get('key');
    }

    public function testGetWithLockRetriesWithTxnLock(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('recovered');

        $getCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                static function (string $addr, string $svc, string $method) use (&$getCalls, $response): object {
                    return match ($method) {
                        'KvGet' => ++$getCalls === 1
                            ? throw new TxnRetryableException('Lock encountered', BackoffType::TxnLock)
                            : $response,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('recovered', $result);
    }

    public function testGetWithStaleCommandRetriesWithStaleCmd(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('recovered');

        $getCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                static function (string $addr, string $svc, string $method) use (&$getCalls, $response): object {
                    return match ($method) {
                        'KvGet' => ++$getCalls === 1
                            ? throw new TiKvException('StaleCommand')
                            : $response,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('recovered', $result);
    }

    /**
     * The retry budget must reset per execute() (issue #243): Transaction
     * memoizes ONE RetryExecutor for its whole lifetime, so with a shared
     * accumulator the first operation that exhausts maxBackoffMs would leave
     * every later operation (including commit) unable to retry at all.
     * maxBackoffMs=4 with StaleCmd backoff 2,4 → 2+4=6 > 4 exhausts a budget
     * after exactly 2 attempts. Each get() must therefore be able to make its
     * own 2 attempts: 4 gRPC calls in total, and both gets recover.
     */
    public function testRetryBudgetResetsBetweenOperationsOnSameTransaction(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('recovered');

        $calls = 0;
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$calls, $response): object {
                // 1st and 2nd call of each get() fail; the 3rd succeeds.
                return match ($method) {
                    'KvGet' => ++$calls % 3 !== 0
                        ? throw new TiKvException('StaleCommand')
                        : $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false, 'maxBackoffMs' => 6]);

        $this->assertSame('recovered', $txn->get('key1'));
        $this->assertSame(3, $calls);

        // Second operation on the SAME transaction: must get its own fresh
        // budget (2 StaleCommand retries), not the exhausted one from get() #1.
        $this->assertSame('recovered', $txn->get('key2'));
        $this->assertSame(6, $calls);
    }

    public function testGetWithDiskFullRetriesWithDiskFull(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('recovered');

        $getCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                static function (string $addr, string $svc, string $method) use (&$getCalls, $response): object {
                    return match ($method) {
                        'KvGet' => ++$getCalls === 1
                            ? throw new TiKvException('DiskFull')
                            : $response,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('recovered', $result);
    }

    public function testGetWithEpochNotMatchRetriesImmediately(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('recovered');

        $getCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                static function (string $addr, string $svc, string $method) use (&$getCalls, $response): object {
                    return match ($method) {
                        'KvGet' => ++$getCalls === 1
                            ? throw new TiKvException('EpochNotMatch')
                            : $response,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('recovered', $result);
    }

    public function testGetWithGrpcExceptionRetries(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('recovered');

        $getCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                static function (string $addr, string $svc, string $method) use (&$getCalls, $response): object {
                    return match ($method) {
                        'KvGet' => ++$getCalls === 1
                            ? throw new GrpcException('connection reset', 14)
                            : $response,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('recovered', $result);
    }

    public function testGetWithRegionExceptionRetriesAsRegionMiss(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('recovered');

        $getCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                static function (string $addr, string $svc, string $method) use (&$getCalls, $response): object {
                    return match ($method) {
                        'KvGet' => ++$getCalls === 1
                            ? throw new RegionException(
                                'test',
                                'RegionNotFound',
                                errorKind: ErrorKind::RegionNotFound,
                            )
                            : $response,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('recovered', $result);
    }

    /**
     * Verify Transaction delegates unknown TiKvException to ErrorClassifier.
     * Previously Transaction didn't handle StaleCommand, meaning it would
     * throw immediately. Now ErrorClassifier returns StaleCmd for it.
     */
    public function testTransactionNowHandlesPreviouslyMissingErrors(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('ok');

        $getCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                static function (string $addr, string $svc, string $method) use (&$getCalls, $response): object {
                    return match ($method) {
                        'KvGet' => ++$getCalls === 1
                            ? throw new TiKvException('ReadIndexNotReady')
                            : $response,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('ok', $result);
    }

    public function testCommitPessimisticLockThrowsDeadlockException(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $deadlock = new Deadlock();
        $deadlock->setDeadlockKeyHash(12345);
        $deadlock->setDeadlockKey('blocking-key');
        $deadlock->setLockTs(999);

        $keyError = new KeyError();
        $keyError->setDeadlock($deadlock);

        $response = new PessimisticLockResponse();
        $response->setErrors([$keyError]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('key', 'value');

        try {
            $txn->commit();
            $this->fail('Expected DeadlockException was not thrown');
        } catch (DeadlockException $e) {
            $this->assertSame('Deadlock detected during pessimistic lock', $e->getMessage());
        }

        $this->assertSame(['KvPessimisticLock'], $methods);
    }

    public function testCommitPessimisticLockConflictStillThrowsTransactionConflict(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $keyError = new KeyError();
        $keyError->setConflict(new \CrazyGoat\Proto\Kvrpcpb\WriteConflict());

        $response = new PessimisticLockResponse();
        $response->setErrors([$keyError]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('key', 'value');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException) {
            // expected
        }

        $this->assertSame(['KvPessimisticLock'], $methods);
    }

    /**
     * Issue #454 (TXN-25): a KvPessimisticLock response carrying a KeyError
     * variant that is neither deadlock, locked nor conflict (here
     * `commit_ts_expired`) used to fall through the error loop with no
     * exception, so the batch was treated as fully locked and the
     * transaction proceeded to prewrite keys it did not hold a lock on.
     * It must fail closed with a typed exception and never issue a
     * KvPrewrite or KvCommit.
     */
    public function testCommitPessimisticLockUnrecognisedVariantThrowsAndSkipsPrewrite(): void
    {
        $keyError = new KeyError();
        $keyError->setCommitTsExpired(new \CrazyGoat\Proto\Kvrpcpb\CommitTsExpired());

        $methodSequence = [];
        $this->stubPessimisticLockError($methodSequence, $keyError);

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame('Pessimistic lock failed: CommitTsExpired', $e->getMessage());
        }

        $this->assertSame(['KvPessimisticLock'], $methodSequence);
    }

    /**
     * Issue #454 (TXN-25): `retryable` is a named variant that previously
     * fell through the pessimistic-lock error loop as success. It must map to
     * a typed TransactionConflictException and abort before prewrite, matching
     * `handlePrewriteErrors()` (a `retryable` there is also a conflict, not a
     * retry).
     */
    public function testCommitPessimisticLockRetryableThrowsAndSkipsPrewrite(): void
    {
        $keyError = new KeyError();
        $keyError->setRetryable('optimistic lock not found');

        $methodSequence = [];
        $this->stubPessimisticLockError($methodSequence, $keyError);

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('Pessimistic lock failed: retryable: optimistic lock not found', $e->getMessage());
        }

        $this->assertSame(['KvPessimisticLock'], $methodSequence);
    }

    /**
     * Issue #454 (TXN-25): `abort` is the other named string variant a
     * KvPessimisticLock KeyError can carry. It previously fell through as
     * success and must now abort with a typed exception before prewrite.
     */
    public function testCommitPessimisticLockAbortThrowsAndSkipsPrewrite(): void
    {
        $keyError = new KeyError();
        $keyError->setAbort('transaction aborted');

        $methodSequence = [];
        $this->stubPessimisticLockError($methodSequence, $keyError);

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('Pessimistic lock failed: abort: transaction aborted', $e->getMessage());
        }

        $this->assertSame(['KvPessimisticLock'], $methodSequence);
    }

    /**
     * Issue #454 (TXN-25): when a KvPessimisticLock response carries several
     * KeyErrors the first recognised variant wins — the loop throws and never
     * inspects the rest, so the transaction cannot proceed to prewrite.
     */
    public function testCommitPessimisticLockMultipleErrorsThrowsFirstVariant(): void
    {
        $first = new KeyError();
        $first->setAbort('first variant must win');
        $second = new KeyError();
        $second->setCommitTsExpired(new \CrazyGoat\Proto\Kvrpcpb\CommitTsExpired());

        $methodSequence = [];
        $this->stubPessimisticLockError($methodSequence, $first, $second);

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('Pessimistic lock failed: abort: first variant must win', $e->getMessage());
        }

        $this->assertSame(['KvPessimisticLock'], $methodSequence);
    }

    public function testCommitPessimisticLockDeadlockExceptionCarriesKeyAndHash(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $deadlock = new Deadlock();
        $deadlock->setDeadlockKeyHash(42);
        $deadlock->setDeadlockKey('my-key');
        $deadlock->setLockTs(777);

        $keyError = new KeyError();
        $keyError->setDeadlock($deadlock);

        $response = new PessimisticLockResponse();
        $response->setErrors([$keyError]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('key', 'value');

        try {
            $txn->commit();
            $this->fail('Expected DeadlockException was not thrown');
        } catch (DeadlockException $e) {
            $this->assertSame('my-key', $e->getDeadlockKey());
            $this->assertSame(42, $e->getDeadlockKeyHash());
            $this->assertSame(777, $e->getLockTs());
        }

        $this->assertSame(['KvPessimisticLock'], $methods);
    }

    /**
     * Issue #420 (GAP-06): pessimisticLockBatch() must acquire exactly ONE
     * for_update_ts per locking pass, not one per region. Lock two keys
     * living in two different regions and assert both PessimisticLock RPCs
     * carry the same for_update_ts, and that only one extra getTimestamp()
     * call is spent on the lock pass (the second mints the commit ts).
     */
    public function testCommitPessimisticLockTwoRegionsSharesForUpdateTsPerPass(): void
    {
        $region1 = $this->makeRegion(1, '', 'k2'); // holds the primary 'k1'
        $region2 = $this->makeRegion(2, 'k2', ''); // holds 'k2'
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->stubScanRegionLookup([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $tsCalls = 0;
        $this->pdClient->method('getTimestamp')
            ->willReturnCallback(static function () use (&$tsCalls): int {
                ++$tsCalls;
                return 3000 * $tsCalls; // writes, lock pass reuses last, commit ts
            });

        $lockResponse = new PessimisticLockResponse();
        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $forUpdateTsList = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$forUpdateTsList,
                $lockResponse,
                $prewriteResponse,
                $commitResponse,
            ): object {
                if ($method === 'KvGet') {
                    $response = new GetResponse();
                    $response->setNotFound(true);
                    return $response;
                }
                if ($method === 'KvPessimisticLock' && $request instanceof PessimisticLockRequest) {
                    $forUpdateTsList[] = $request->getForUpdateTs();
                    return $lockResponse;
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->get('k1');
        $txn->set('k1', 'v1');
        $txn->get('k2');
        $txn->set('k2', 'v2');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(9000, $txn->getCommitTs());
        // Each read captures its read timestamp; each lock uses the most
        // recent read timestamp, shared by the lock pass.
        $this->assertSame(3, $tsCalls);
        $this->assertCount(2, $forUpdateTsList, 'both regions were locked');
        $this->assertSame([6000, 6000], $forUpdateTsList, 'the read timestamp is shared by the locking pass');
    }

    /**
     * Issue #292 (PERF-05): a pessimistic commit spanning five regions must
     * make one PdClient::getTimestamp() call per buffered write plus one
     * commit timestamp. The locking pass reuses the latest captured timestamp.
     *
     * The spy counts at the PdClientInterface boundary, so it also pins the
     * caller contract independently of the TimestampOracle pool.
     */
    public function testCommitPessimisticLockFiveRegionsUsesCapturedWriteTs(): void
    {
        $regions = [
            $this->makeRegion(1, '', 'k2'),
            $this->makeRegion(2, 'k2', 'k3'),
            $this->makeRegion(3, 'k3', 'k4'),
            $this->makeRegion(4, 'k4', 'k5'),
            $this->makeRegion(5, 'k5', ''),
        ];
        $this->pdClient->method('scanRegions')->willReturn($regions);
        $this->stubScanRegionLookup($regions);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $tsCalls = 0;
        $this->pdClient->method('getTimestamp')
            ->willReturnCallback(static function () use (&$tsCalls): int {
                ++$tsCalls;
                return 3000 * $tsCalls; // buffered writes, lock pass reuses last, commit ts
            });

        $lockResponse = new PessimisticLockResponse();
        $prewriteResponse = new PrewriteResponse();
        $commitResponse = new CommitResponse();

        $forUpdateTsList = [];
        $lockRpcCount = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                \CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest
                |\CrazyGoat\Proto\Kvrpcpb\PrewriteRequest
                |\CrazyGoat\Proto\Kvrpcpb\CommitRequest $request,
            ) use (
                &$forUpdateTsList,
                &$lockRpcCount,
                $lockResponse,
                $prewriteResponse,
                $commitResponse,
            ): object {
                if ($method === 'KvPessimisticLock' && $request instanceof PessimisticLockRequest) {
                    $lockRpcCount++;
                    $forUpdateTsList[] = $request->getForUpdateTs();
                    return $lockResponse;
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->set('k3', 'v3');
        $txn->set('k4', 'v4');
        $txn->set('k5', 'v5');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(6, $tsCalls, 'five writes capture timestamps and one commit timestamp is allocated');
        $this->assertSame(5, $lockRpcCount, 'each region is locked exactly once');
        $this->assertSame([15000, 15000, 15000, 15000, 15000], $forUpdateTsList);
    }

    public function testCommitPessimisticLockBudgetExhaustedThrowsLockWaitTimeout(): void
    {
        $rawKey = 'sensitive-key-219'; // unique key so absence in the message is provable
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $lockInfo = new \CrazyGoat\Proto\Kvrpcpb\LockInfo();
        $lockInfo->setKey($rawKey);
        $lockInfo->setPrimaryLock($rawKey);
        $lockInfo->setLockVersion(1000);

        $keyError = new KeyError();
        $keyError->setLocked($lockInfo);

        $lockResponse = new PessimisticLockResponse();
        $lockResponse->setErrors([$keyError]);

        $methodSequence = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method
            ) use (
                &$methodSequence,
                $lockResponse,
            ): object {
                $methodSequence[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KvCheckTxnStatus' => new \CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse(),
                    'KvResolveLock' => new \CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true, 'maxBackoffMs' => 100]);
        $txn->set($rawKey, 'value');

        try {
            $txn->commit();
            $this->fail('Expected LockWaitTimeoutException was not thrown');
        } catch (LockWaitTimeoutException $e) {
            $this->assertSame($rawKey, $e->getKey());
            $this->assertSame(100, $e->getTimeoutMs());
            // Security: the message must not leak the raw key, only the redacted form.
            $this->assertStringContainsString(KeyRedactor::redact($rawKey), $e->getMessage());
            $this->assertStringNotContainsString($rawKey, $e->getMessage());
        }

        $this->assertNotContains('KvPrewrite', $methodSequence);
        $this->assertNotContains('KvCommit', $methodSequence);
    }

    /**
     * Issue #337 (TEST-17): the pessimistic-lock retry loop must reuse the
     * `for_update_ts` of the locking pass on every retry.
     *
     * The audit issue expected a fresh PD timestamp per attempt, but the
     * implementation deliberately pins the pass timestamp (see the comment
     * in `TwoPhaseCommitter::lockKeysInternal()`): advancing it after a wait
     * would let a stale read-modify-write value pass the later prewrite
     * constraint check, so the caller has to retry the statement to obtain a
     * new read timestamp. This test pins the current contract instead: the
     * retried `KvPessimisticLock` carries the same `for_update_ts` as the
     * first attempt and the retry mints no extra PD timestamp.
     */
    public function testPessimisticLockRetryKeepsForUpdateTsAcrossAttempts(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $tsCalls = 0;
        $this->pdClient->method('getTimestamp')
            ->willReturnCallback(static function () use (&$tsCalls): int {
                ++$tsCalls;
                return 3000 * $tsCalls; // lock pass, then commit ts
            });

        $lockInfo = new LockInfo();
        $lockInfo->setKey('k1');
        $lockInfo->setPrimaryLock('k1');
        $lockInfo->setLockVersion(1000);
        $keyError = new KeyError();
        $keyError->setLocked($lockInfo);
        $lockedResponse = new PessimisticLockResponse();
        $lockedResponse->setErrors([$keyError]);

        // The lock belongs to a transaction that has committed: resolveLock()
        // help-commits it and the retried lock request then succeeds.
        $committedStatus = new CheckTxnStatusResponse();
        $committedStatus->setCommitVersion(2500);

        $forUpdateTsSeen = [];
        $lockCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$forUpdateTsSeen,
                &$lockCalls,
                $lockedResponse,
                $committedStatus,
            ): object {
                if ($method === 'KvPessimisticLock' && $request instanceof PessimisticLockRequest) {
                    ++$lockCalls;
                    $forUpdateTsSeen[] = $request->getForUpdateTs();

                    return $lockCalls === 1 ? $lockedResponse : new PessimisticLockResponse();
                }

                return match ($method) {
                    'KvCheckTxnStatus' => $committedStatus,
                    'KvResolveLock' => new ResolveLockResponse(),
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(6000, $txn->getCommitTs());
        $this->assertSame(2, $lockCalls, 'the locked attempt and exactly one retry');
        $this->assertSame(
            [3000, 3000],
            $forUpdateTsSeen,
            'the locking pass timestamp must not advance across retries',
        );
        $this->assertSame(
            2,
            $tsCalls,
            'only the locking pass and the commit allocate a timestamp; a retry must not',
        );
    }

    /**
     * Issue #337 (TEST-17): the per-region retry loop sleeps
     * `min(100 * 2^attempt, 10000)` ms, clipped to the remaining budget.
     * The loop has no injectable clock, so this pins the computed delay from
     * the debug record instead of wall-clock timing: the delay doubles and
     * the last sleep is clipped to what is left, so a retry never overshoots
     * `maxBackoffMs`.
     *
     * @param list<int> $expectedDelaysMs
     */
    #[DataProvider('pessimisticLockBackoffProvider')]
    public function testPessimisticLockRetryDelayGrowsAndIsCappedByBudget(
        int $maxBackoffMs,
        array $expectedDelaysMs,
    ): void {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('EpochNotMatch');
        $regionError->setEpochNotMatch(new EpochNotMatch());
        $staleResponse = new PessimisticLockResponse();
        $staleResponse->setRegionError($regionError);

        $lockCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(static function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$lockCalls,
                $staleResponse,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    ++$lockCalls;

                    return $staleResponse;
                }

                throw new \RuntimeException("Unexpected method: $method");
            });

        $logger = new ContextRecordingLogger();
        $txn = $this->createTransaction([
            'pessimistic' => true,
            'maxBackoffMs' => $maxBackoffMs,
            'logger' => $logger,
        ]);
        $txn->set('k1', 'v1');

        $startMs = microtime(true) * 1000;
        try {
            $txn->commit();
            $this->fail('Expected RegionException was not thrown');
        } catch (RegionException $e) {
            $this->assertStringContainsString('EpochNotMatch', $e->getMessage());
        }
        $elapsedMs = (microtime(true) * 1000) - $startMs;

        $delays = [];
        foreach ($logger->contextsFor('Pessimistic lock conflict, retrying') as $context) {
            if (!is_int($context['delayMs'] ?? null)) {
                $this->fail('The retry debug record must carry an integer delayMs');
            }
            $delays[] = $context['delayMs'];
        }
        $this->assertSame($expectedDelaysMs, $delays);
        $this->assertSame(count($expectedDelaysMs), $lockCalls, 'one retry per recorded delay');
        // The clipped sleeps stay within the budget; generous slack absorbs
        // a loaded runner while still failing on an uncapped 800 ms sleep.
        $this->assertLessThan($maxBackoffMs + 1000, $elapsedMs);
    }

    /**
     * @return array<string, array{int, list<int>}>
     */
    public static function pessimisticLockBackoffProvider(): array
    {
        return [
            'the only retry is clipped to the remaining budget' => [300, [200, 100]],
            'the delay doubles before the last one is clipped' => [700, [200, 400, 100]],
        ];
    }

    /**
     * Issue #337 (TEST-17): `remainingMs <= 0` is the second exit from the
     * retry loop (the do-while condition normally wins because the delay is
     * clipped to the remaining budget). With `maxBackoffMs = 0` the first
     * Locked response reaches it: the loop logs the warning, breaks, and the
     * post-loop guard turns the still-pending retry into
     * `LockWaitTimeoutException` instead of prewriting unlocked keys.
     */
    public function testPessimisticLockBudgetGuardLogsAndFailsWithoutPrewrite(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $lockInfo = new LockInfo();
        $lockInfo->setKey('k1');
        $lockInfo->setPrimaryLock('k1');
        $lockInfo->setLockVersion(1000);
        $keyError = new KeyError();
        $keyError->setLocked($lockInfo);
        $lockedResponse = new PessimisticLockResponse();
        $lockedResponse->setErrors([$keyError]);

        $methods = [];
        $this->grpc->method('call')
            ->willReturnCallback(static function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$methods,
                $lockedResponse,
            ): object {
                $methods[] = $method;

                return match ($method) {
                    'KvPessimisticLock' => $lockedResponse,
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $logger = new RecordingLogger();
        $txn = $this->createTransaction([
            'pessimistic' => true,
            'maxBackoffMs' => 0,
            'logger' => $logger,
        ]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected LockWaitTimeoutException was not thrown');
        } catch (LockWaitTimeoutException $e) {
            $this->assertSame('k1', $e->getKey());
            $this->assertSame(0, $e->getTimeoutMs());
        }

        $this->assertContains('Pessimistic lock retry budget exhausted', $logger->messages);
        $this->assertNotContains('KvPrewrite', $methods);
        $this->assertNotContains('KvCommit', $methods);
    }

    // ========================================================================
    // batchGet()
    // ========================================================================

    public function testBatchGetReturnsAllWriteSetValuesWithoutGrpc(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');

        $this->grpc->expects($this->never())->method('call');

        $result = $txn->batchGet(['k1', 'k2']);

        $this->assertSame(['k1' => 'v1', 'k2' => 'v2'], $result);
    }

    public function testBatchGetMergesWriteSetAndRemoteInOrder(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $batchGetResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $pair = new KvPair();
        $pair->setKey('k2');
        $pair->setValue('remote-v2');
        $batchGetResponse->setPairs([$pair]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $batchGetResponse): object {
                $methods[] = $method;
                return match ($method) {
                    'KvBatchGet' => $batchGetResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'local-v1');

        $result = $txn->batchGet(['k1', 'k2', 'k3']);

        $this->assertSame(['KvBatchGet'], $methods);
        $this->assertSame('local-v1', $result['k1']);
        $this->assertSame('remote-v2', $result['k2']);
        $this->assertNull($result['k3']);
    }

    public function testBatchGetEmptyInputReturnsEmpty(): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);
        $this->assertSame([], $txn->batchGet([]));
    }

    /**
     * @return iterable<string, array{mixed, string}>
     */
    public static function nonStringNonIntBatchGetKeyProvider(): iterable
    {
        yield 'float' => [1.5, 'float'];
        yield 'bool' => [true, 'bool'];
        yield 'object' => [new \stdClass(), 'stdClass'];
    }

    /**
     * `batchGet()` declares `array<array-key, string|int>`, but a caller can
     * still pass another type at runtime. The reader must reject it with the
     * public `InvalidArgumentException` before any RPC is sent (issue #782).
     * The pin uses an optimistic transaction, whose read path reaches the
     * reader's validation first; a pessimistic transaction casts keys to
     * string before that point, so it is not covered here.
     */
    #[DataProvider('nonStringNonIntBatchGetKeyProvider')]
    public function testOptimisticBatchGetRejectsNonStringNonIntKeyBeforeAnyRpc(mixed $key, string $type): void
    {
        $txn = $this->createTransaction(['pessimistic' => false]);

        $this->pdClient->expects($this->never())->method('getTimestamp');
        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage(sprintf('batchGet: keys must be strings or ints, %s given', $type));

        $txn->batchGet([$key]); // @phpstan-ignore argument.type (the guard exists for runtime-invalid keys)
    }

    public function testBatchGetLockedPairResolvesLockAndRetriesInsteadOfReturningNull(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $locked = new LockInfo();
        $locked->setKey('k1');
        $locked->setPrimaryLock('k1');
        $locked->setLockVersion(2000);
        $keyError = new KeyError();
        $keyError->setLocked($locked);
        $errorPair = new KvPair();
        $errorPair->setError($keyError);
        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $errorResponse->setPairs([$errorPair]);

        $successPair = new KvPair();
        $successPair->setKey('k1');
        $successPair->setValue('after-lock');
        $successResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $successResponse->setPairs([$successPair]);
        $statusResponse = new CheckTxnStatusResponse();
        $statusResponse->setCommitVersion(3000);

        $batchCalls = 0;
        $methods = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$batchCalls,
                &$methods,
                $errorResponse,
                $successResponse,
                $statusResponse,
            ): object {
                $methods[] = $method;
                return match ($method) {
                    'KvBatchGet' => ++$batchCalls === 1 ? $errorResponse : $successResponse,
                    'KvCheckTxnStatus' => $statusResponse,
                    'KvResolveLock' => new ResolveLockResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->batchGet(['k1']);

        $this->assertSame(['k1' => 'after-lock'], $result);
        $this->assertSame(2, $batchCalls);
        $this->assertSame(
            ['KvBatchGet', 'KvCheckTxnStatus', 'KvResolveLock', 'KvBatchGet'],
            $methods,
        );
    }

    /**
     * A per-pair Locked error may omit LockInfo::key; the reader must fall
     * back to the key it asked for so the lock can still be resolved (the
     * `$locked->setKey($fallbackKey)` branch), then retry the batch read.
     */
    public function testBatchGetLockedPairWithoutKeyResolvesUsingTheRequestKey(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $lock = new LockInfo();
        $lock->setPrimaryLock('primary');
        $lock->setLockVersion(900);
        $keyError = new KeyError();
        $keyError->setLocked($lock);
        $errorPair = new KvPair();
        $errorPair->setError($keyError);
        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $errorResponse->setPairs([$errorPair]);

        $successPair = new KvPair();
        $successPair->setKey('k1');
        $successPair->setValue('after-lock');
        $successResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $successResponse->setPairs([$successPair]);

        $statusResponse = new CheckTxnStatusResponse();
        $statusResponse->setCommitVersion(3000);

        $methods = [];
        $batchCalls = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            mixed $request,
        ) use (
            &$methods,
            &$batchCalls,
            $errorResponse,
            $successResponse,
            $statusResponse,
        ): object {
            $methods[] = $method;
            return match ($method) {
                'KvBatchGet' => ++$batchCalls === 1 ? $errorResponse : $successResponse,
                'KvCheckTxnStatus' => $statusResponse,
                'KvResolveLock' => $this->resolveLockResponse($request, ['k1']),
                default => throw new \RuntimeException("Unexpected method: $method"),
            };
        });

        $result = $this->createTransaction(['pessimistic' => false])->batchGet(['k1']);

        $this->assertSame(['k1' => 'after-lock'], $result);
        $this->assertSame(2, $batchCalls);
        $this->assertSame(
            ['KvBatchGet', 'KvCheckTxnStatus', 'KvResolveLock', 'KvBatchGet'],
            $methods,
        );
    }

    /**
     * @param list<string> $expectedKeys
     */
    private function resolveLockResponse(mixed $request, array $expectedKeys): ResolveLockResponse
    {
        $this->assertInstanceOf(ResolveLockRequest::class, $request);
        $this->assertSame($expectedKeys, array_map(
            static fn(string $key): string => $key,
            iterator_to_array($request->getKeys()),
        ));

        return new ResolveLockResponse();
    }

    public function testBatchGetLockedResponseErrorResolvesLockAndRetries(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $locked = new LockInfo();
        $locked->setKey('k1');
        $locked->setPrimaryLock('k1');
        $locked->setLockVersion(2000);
        $keyError = new KeyError();
        $keyError->setLocked($locked);
        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $errorResponse->setError($keyError);

        $successPair = new KvPair();
        $successPair->setKey('k1');
        $successPair->setValue('after-response-lock');
        $successResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $successResponse->setPairs([$successPair]);
        $statusResponse = new CheckTxnStatusResponse();
        $statusResponse->setCommitVersion(3000);

        $batchCalls = 0;
        $methods = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$batchCalls,
                &$methods,
                $errorResponse,
                $successResponse,
                $statusResponse,
            ): object {
                $methods[] = $method;
                return match ($method) {
                    'KvBatchGet' => ++$batchCalls === 1 ? $errorResponse : $successResponse,
                    'KvCheckTxnStatus' => $statusResponse,
                    'KvResolveLock' => new ResolveLockResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $result = $this->createTransaction(['pessimistic' => false])->batchGet(['k1']);

        $this->assertSame(['k1' => 'after-response-lock'], $result);
        $this->assertSame(2, $batchCalls);
        $this->assertSame(
            ['KvBatchGet', 'KvCheckTxnStatus', 'KvResolveLock', 'KvBatchGet'],
            $methods,
        );
    }

    public function testBatchGetNotLeaderUsesRetryExecutorLeaderHint(): void
    {
        $oldRegion = $this->makeRegion(1, '', 'z');
        $this->pdClient->method('scanRegions')->willReturn([$oldRegion]);
        // The cache starts out holding the region on the OLD leader (store 1);
        // the NotLeader hint below switches it to store 2, so the second
        // attempt must talk to store 2. Modelled by state (issue #288) rather
        // than by getByKey() call order: batchResolveRegions() now reads the
        // cache for every key, so a call sequence would be a bet on the number
        // of lookups instead of a statement about the cache.
        $cache = $this->stubStatefulRegionCache([$oldRegion]);
        $this->regionCache->expects($this->never())->method('invalidate');
        $this->regionCache->expects($this->once())->method('switchLeader')
            ->willReturnCallback($cache->switchLeader(...));
        $this->pdClient->method('getStore')->willReturnCallback(
            static function (int $storeId): Store {
                $store = new Store();
                $store->setId($storeId);
                $store->setAddress('127.0.0.1:2016' . $storeId);
                return $store;
            },
        );

        $leader = new \CrazyGoat\Proto\Metapb\Peer();
        $leader->setId(2);
        $leader->setStoreId(2);
        $notLeader = new \CrazyGoat\Proto\Errorpb\NotLeader();
        $notLeader->setRegionId(1);
        $notLeader->setLeader($leader);
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('not leader');
        $regionError->setNotLeader($notLeader);
        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $errorResponse->setRegionError($regionError);

        $successPair = new KvPair();
        $successPair->setKey('k1');
        $successPair->setValue('v1');
        $successResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $successResponse->setPairs([$successPair]);

        $addresses = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (
                string $address,
                string $svc,
                string $method,
            ) use (
                &$addresses,
                $errorResponse,
                $successResponse,
            ): object {
                $addresses[] = $address;
                return match ($method) {
                    'KvBatchGet' => count($addresses) === 1 ? $errorResponse : $successResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $result = $this->createTransaction(['pessimistic' => false])->batchGet(['k1']);

        $this->assertSame(['k1' => 'v1'], $result);
        // Issue #222: the first KvBatchGet failed with NotLeader and the
        // second one (against the hinted leader) succeeded — exactly two RPCs.
        $this->assertCount(2, $addresses, 'the NotLeader must be retried exactly once');
        $this->assertSame(['127.0.0.1:20161', '127.0.0.1:20162'], $addresses);
    }

    /**
     * Issue #222: a fatal region error must surface without a retry. A
     * `KeyNotInRegion` says the cached routing information is wrong, so the
     * executor drops the region (issue #233) and rethrows instead of spending
     * its retry budget on the same request.
     */
    public function testBatchGetDoesNotRetryFatalRegionError(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $keyNotInRegion = new \CrazyGoat\Proto\Errorpb\KeyNotInRegion();
        $keyNotInRegion->setRegionId($this->testRegion->regionId);
        $keyNotInRegion->setKey('k1');
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setKeyNotInRegion($keyNotInRegion);
        $response = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $response->setRegionError($regionError);

        $calls = 0;
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$calls, $response): object {
                $calls++;
                return match ($method) {
                    'KvBatchGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        try {
            $this->createTransaction(['pessimistic' => false])->batchGet(['k1']);
            $this->fail('Expected RegionException was not thrown');
        } catch (RegionException $e) {
            $this->assertSame(
                \CrazyGoat\TiKV\Client\Retry\ErrorKind::KeyNotInRegion,
                $e->errorKind,
            );
        }

        $this->assertSame(1, $calls, 'a fatal region error must not be retried');
    }

    public function testBatchGetRejectsUnhandledPairKeyError(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $keyError = new KeyError();
        $keyError->setTxnNotFound(new \CrazyGoat\Proto\Kvrpcpb\TxnNotFound());
        $pair = new KvPair();
        $pair->setError($keyError);
        $response = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $response->setPairs([$pair]);
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvBatchGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        try {
            $this->createTransaction(['pessimistic' => false])->batchGet(['k1']);
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame('BatchGet failed: TxnNotFound', $e->getMessage());
        }

        $this->assertSame(['KvBatchGet'], $methods);
    }

    public function testBatchGetRejectsResponseLevelKeyError(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $keyError = new KeyError();
        $keyError->setTxnNotFound(new \CrazyGoat\Proto\Kvrpcpb\TxnNotFound());
        $response = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $response->setError($keyError);
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvBatchGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        try {
            $this->createTransaction(['pessimistic' => false])->batchGet(['k1']);
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame('BatchGet failed: TxnNotFound', $e->getMessage());
        }

        $this->assertSame(['KvBatchGet'], $methods);
    }

    public function testBatchGetAcceptsNumericKeysFromArrayKeys(): void
    {
        // PHP coerces integer-like string keys ("12345", "0") to int when
        // an array is built and array_keys() then returns ints; the batch
        // read path must cast them back to strings before hasWriteSetKey()
        // and the proto setter (issue #322).
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $batchGetResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse();
        $pair = new KvPair();
        $pair->setKey('12345');
        $pair->setValue('remote-v1');
        $batchGetResponse->setPairs([$pair]);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                $batchGetResponse,
                &$capturedRequest,
            ): object {
                if ($method === 'KvBatchGet') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvBatchGet' => $batchGetResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('0', 'local-v0');

        $result = $txn->batchGet(array_keys(['12345' => 'x', '0' => 'y']));

        $this->assertSame(['12345' => 'remote-v1', '0' => 'local-v0'], $result);
        // Only the non-write-set key reaches the wire, as the string "12345".
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchGetRequest::class, $capturedRequest);
        $this->assertSame(['12345'], iterator_to_array($capturedRequest->getKeys()));
    }

    // ========================================================================
    // get() — response error handling
    // ========================================================================

    public function testGetWithNotFoundReturnsNull(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(true);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('missing-key');

        $this->assertSame(['KvGet'], $methods);
        $this->assertNull($result);
    }

    public function testGetWithLockKeyInResponseResolvesAndRetries(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $checkTxnStatusResponse = new \CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse();
        $checkTxnStatusResponse->setCommitVersion(0);
        $checkTxnStatusResponse->setLockTtl(0);

        $resolveLockResponse = new \CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse();

        $firstResponse = new GetResponse();
        $lockInfo = new \CrazyGoat\Proto\Kvrpcpb\LockInfo();
        $lockInfo->setKey('key');
        $lockInfo->setLockVersion(999);
        $keyError = new KeyError();
        $keyError->setLocked($lockInfo);
        $firstResponse->setError($keyError);

        $secondResponse = new GetResponse();
        $secondResponse->setNotFound(false);
        $secondResponse->setValue('resolved-value');

        $callCount = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method
            ) use (
                &$callCount,
                $firstResponse,
                $secondResponse,
                $checkTxnStatusResponse,
                $resolveLockResponse,
            ): object {
                $callCount++;
                return match ($method) {
                    'KvGet' => $callCount === 1 ? $firstResponse : $secondResponse,
                    'KvCheckTxnStatus' => $checkTxnStatusResponse,
                    'KvResolveLock' => $resolveLockResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->get('key');

        $this->assertSame('resolved-value', $result);
    }

    public function testGetWithRetryableThrowsTransactionConflict(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $keyError = new KeyError();
        $keyError->setRetryable('optimistic lock not found');
        $response->setError($keyError);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);

        try {
            $txn->get('key');
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('optimistic lock not found', $e->getMessage());
        }

        $this->assertSame(['KvGet'], $methods);
    }

    public function testGetRejectsUnhandledResponseKeyError(): void
    {
        // TXN-16: a KeyError variant the read path does not handle must fail
        // the read instead of falling through to the value extraction and
        // returning '' (which would also be cached as the key's value).
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $keyError = new KeyError();
        $keyError->setTxnNotFound(new TxnNotFound());
        $response->setError($keyError);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false, 'trackReadSet' => true]);

        try {
            $txn->get('key');
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame('Get failed: TxnNotFound', $e->getMessage());
        }

        $this->assertSame(['KvGet'], $methods, 'an unhandled KeyError must not be retried');
        $this->assertSame([], $txn->getReadSet(), 'a failed read must not be cached');
    }

    // ========================================================================
    // commit()
    // ========================================================================

    public function testCommitOptimisticWithKeys(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $methodSequence = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method
            ) use (
                &$methodSequence,
                $prewriteResponse,
                $commitResponse,
            ): object {
                $methodSequence[] = $method;
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(2000, $txn->getCommitTs());
        $this->assertSame(['KvPrewrite', 'KvCommit'], $methodSequence);
    }

    /**
     * Stub the region/PD dependencies and make KvPrewrite answer with a
     * response containing the given failing KeyErrors, in order. KvCommit is
     * stubbed so a test can prove it is never reached via the recorded method
     * sequence.
     *
     * @param list<string> $methodSequence Collected RPC method names, by ref.
     */
    private function stubPrewriteError(array &$methodSequence, KeyError ...$keyErrors): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $prewriteResponse = new PrewriteResponse();
        $prewriteResponse->setErrors($keyErrors);

        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$methodSequence,
                $prewriteResponse,
            ): object {
                $methodSequence[] = $method;
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });
    }

    /**
     * Stub the region/PD dependencies and make KvPrewrite succeed while
     * KvCommit answers with the given (failing) CommitResponse — the commit
     * phase counterpart of {@see stubPrewriteError()} (issue #326).
     *
     * @param list<string> $methodSequence Collected RPC method names, by ref.
     */
    private function stubCommitError(array &$methodSequence, CommitResponse $commitResponse): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$methodSequence,
                $commitResponse,
            ): object {
                $methodSequence[] = $method;
                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });
    }

    /**
     * Stub the region/PD dependencies and make KvPessimisticLock answer with
     * a response containing the given failing KeyErrors, in order. Every
     * other RPC method (KvPrewrite, KvCommit) throws, so a test proves the
     * transaction never proceeds past the failed lock via the recorded
     * method sequence.
     *
     * @param list<string> $methodSequence Collected RPC method names, by ref.
     */
    private function stubPessimisticLockError(array &$methodSequence, KeyError ...$keyErrors): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $lockResponse = new PessimisticLockResponse();
        $lockResponse->setErrors($keyErrors);

        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$methodSequence,
                $lockResponse,
            ): object {
                $methodSequence[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });
    }

    /**
     * Issue #214 (TXN-09): a prewrite KeyError carrying only `deadlock` used
     * to fall through handlePrewriteErrors() and the transaction proceeded
     * to KvCommit. It must raise DeadlockException carrying the deadlock
     * key/hash instead, and no KvCommit may be sent.
     */
    public function testCommitPrewriteDeadlockThrowsAndSkipsCommit(): void
    {
        $deadlock = new Deadlock();
        $deadlock->setDeadlockKeyHash(12345);
        $deadlock->setDeadlockKey('blocking-key');
        $deadlock->setLockTs(999);

        $keyError = new KeyError();
        $keyError->setDeadlock($deadlock);

        $methodSequence = [];
        $this->stubPrewriteError($methodSequence, $keyError);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected DeadlockException was not thrown');
        } catch (DeadlockException $e) {
            $this->assertSame('blocking-key', $e->getDeadlockKey());
            $this->assertSame(12345, $e->getDeadlockKeyHash());
            $this->assertSame(999, $e->getLockTs());
            $this->assertSame('Deadlock detected during prewrite', $e->getMessage());
        }

        $this->assertSame(['KvPrewrite'], $methodSequence);
    }

    /**
     * Issue #214 (TXN-09): when a prewrite response carries several KeyErrors
     * the first one wins — `handlePrewriteErrors()` throws on the first
     * variant it recognises and never inspects the rest.
     */
    public function testCommitPrewriteMultipleErrorsThrowsFirstVariantAndSkipsCommit(): void
    {
        $deadlock = new Deadlock();
        $deadlock->setDeadlockKey('first-key');
        $deadlock->setDeadlockKeyHash(7);
        $deadlock->setLockTs(11);

        $first = new KeyError();
        $first->setDeadlock($deadlock);

        // A later, equally fatal variant that must not be the one reported.
        $second = new KeyError();
        $second->setAbort('second variant must not win');

        $methodSequence = [];
        $this->stubPrewriteError($methodSequence, $first, $second);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected DeadlockException was not thrown');
        } catch (DeadlockException $e) {
            $this->assertSame('first-key', $e->getDeadlockKey());
            $this->assertSame(7, $e->getDeadlockKeyHash());
            $this->assertSame(11, $e->getLockTs());
        }

        $this->assertSame(['KvPrewrite'], $methodSequence);
    }

    /**
     * Issue #214 (TXN-09): an explicitly named prewrite variant that is not
     * one of the kill-switch fields (here `already_exist`) must map to a
     * typed TransactionConflictException, not fall through.
     */
    public function testCommitPrewriteAlreadyExistThrowsTransactionConflictAndSkipsCommit(): void
    {
        $keyError = new KeyError();
        $keyError->setAlreadyExist(new \CrazyGoat\Proto\Kvrpcpb\AlreadyExist());

        $methodSequence = [];
        $this->stubPrewriteError($methodSequence, $keyError);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('Prewrite failed: key already exists', $e->getMessage());
        }

        $this->assertSame(['KvPrewrite'], $methodSequence);
    }

    /**
     * Issue #325 (TEST-05): the `Conflict` branch of `handlePrewriteErrors()`
     * must map a KeyError carrying a WriteConflict to a typed
     * TransactionConflictException and abort before commit — a silent success
     * here would be a lost update.
     */
    public function testCommitPrewriteConflictThrowsTransactionConflictAndSkipsCommit(): void
    {
        $keyError = new KeyError();
        $keyError->setConflict(new \CrazyGoat\Proto\Kvrpcpb\WriteConflict());

        $methodSequence = [];
        $this->stubPrewriteError($methodSequence, $keyError);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('Write conflict during prewrite', $e->getMessage());
        }

        $this->assertSame(['KvPrewrite'], $methodSequence);
    }

    /**
     * Issue #208: if region resolution returns no region, the transaction
     * must fail before sending a prewrite or reporting Committed.
     */
    public function testCommitWithNoRegionsFailsClosedBeforeReportingCommitted(): void
    {
        $this->pdClient->method('scanRegions')->willReturn([]);
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $methodSequence = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methodSequence): object {
                $methodSequence[] = $method;
                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException) {
            // A missing region must never be reported as a successful commit.
        }

        $this->assertNotSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame([], $methodSequence, 'no prewrite or commit RPC may be sent without a resolved region');
    }

    public function testCommitPrewriteUnrecognisedVariantThrowsAndSkipsCommit(): void
    {
        $keyError = new KeyError();
        $keyError->setCommitTsExpired(new \CrazyGoat\Proto\Kvrpcpb\CommitTsExpired());

        $methodSequence = [];
        $this->stubPrewriteError($methodSequence, $keyError);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame('Prewrite failed: CommitTsExpired', $e->getMessage());
        }

        $this->assertSame(['KvPrewrite'], $methodSequence);
    }

    /**
     * Issue #213 (TXN-08): prewrite must run inside the RetryExecutor, so a
     * NotLeader region error on the first attempt is retried against the
     * re-resolved region instead of aborting the whole transaction. The
     * retry must target the NEW leader's store, proving the closure
     * re-resolved the region after the executor's leader switch.
     */
    public function testCommitPrewriteRetriesOnNotLeaderAndResolvesFreshRegion(): void
    {
        $oldRegion = $this->makeRegion(1, '', '');
        $newRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 30,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
        );

        // The cache serves the old leader for the first resolution; after
        // RetryExecutor::handleNotLeader() switches the leader it serves the
        // region with the new leader. Modelled by cache state, not by
        // getByKey() call order (issue #288 — batchResolveRegions() reads the
        // cache for every key, so the number of lookups is an implementation
        // detail, not the thing under test).
        $cache = $this->stubStatefulRegionCache([$oldRegion]);
        $this->regionCache->expects($this->once())->method('switchLeader')
            ->willReturnCallback($cache->switchLeader(...));
        $this->pdClient->method('scanRegions')->willReturn([$oldRegion]);
        // Never reached on this path — handleNotLeader() switches the cached
        // leader instead of dropping the region, so the retry reads the
        // switched entry. Stubbed so a regression that invalidates would
        // surface as a wrong address rather than as a null return.
        $this->pdClient->method('getRegion')->willReturn($newRegion);
        $this->pdClient->method('getStore')->willReturnCallback(
            function (int $storeId): Store {
                $store = new Store();
                $store->setId($storeId);
                $store->setAddress('127.0.0.1:2016' . $storeId);
                return $store;
            },
        );
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $leader = new \CrazyGoat\Proto\Metapb\Peer();
        $leader->setId(30);
        $leader->setStoreId(2);
        $notLeader = new \CrazyGoat\Proto\Errorpb\NotLeader();
        $notLeader->setRegionId(1);
        $notLeader->setLeader($leader);
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('not leader');
        $regionError->setNotLeader($notLeader);

        $prewriteAddresses = [];
        $prewriteCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $svc,
                string $method,
            ) use (
                &$prewriteAddresses,
                &$prewriteCalls,
                $regionError,
            ): object {
                if ($method === 'KvPrewrite') {
                    $prewriteAddresses[] = $address;
                    $prewriteCalls++;
                    if ($prewriteCalls === 1) {
                        $response = new PrewriteResponse();
                        $response->setRegionError($regionError);
                        return $response;
                    }
                    return new PrewriteResponse();
                }
                return match ($method) {
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(2, $prewriteCalls);
        $this->assertSame(['127.0.0.1:20161', '127.0.0.1:20162'], $prewriteAddresses);
    }

    /**
     * Issue #246: a split between grouping and prewrite must not send a key
     * that equals the old region's exclusive end to that region. The
     * EpochNotMatch payload refreshes the cache to [.., k2) + [k2, ..); the
     * retry must split the group and prewrite k1 to region 1 and k2 to
     * region 2, instead of replaying both mutations against region 1.
     */
    public function testCommitPrewriteRegroupsGroupAfterSplitAtExclusiveEnd(): void
    {
        $stale = $this->makeRegion(1, '', '');
        $left = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: '',
            endKey: 'k2',
        );
        $right = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: 'k2',
            endKey: '',
        );

        $cache = $this->stubStatefulRegionCache([$stale]);
        $this->regionCache->method('invalidate')->willReturnCallback($cache->invalidate(...));
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(3000);
        $this->pdClient->method('scanRegions')->willReturn([$stale]);
        // The payload only carries the left half: the boundary key 'k2' is
        // not covered by it and must be resolved through PD per key.
        $this->pdClient->expects($this->once())
            ->method('getRegion')
            ->with('k2')
            ->willReturn($right);

        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(2);

        $leftPeer = new Peer();
        $leftPeer->setId(1);
        $leftPeer->setStoreId(1);
        $protoLeft = new Region();
        $protoLeft->setId(1);
        $protoLeft->setStartKey('');
        $protoLeft->setEndKey('k2');
        $protoLeft->setRegionEpoch($epoch);
        $protoLeft->setPeers([$leftPeer]);

        $payload = new EpochNotMatch();
        $payload->setCurrentRegions([$protoLeft]);
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('epoch not match');
        $regionError->setEpochNotMatch($payload);

        $staleResponse = new PrewriteResponse();
        $staleResponse->setRegionError($regionError);
        $okResponse = new PrewriteResponse();

        /** @var list<PrewriteRequest> $prewriteRequests */
        $prewriteRequests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                mixed $request,
            ) use (
                &$prewriteRequests,
                $left,
                $right,
                $staleResponse,
                $okResponse,
            ): object {
                if ($method === 'KvPrewrite') {
                    self::assertInstanceOf(PrewriteRequest::class, $request);
                    $prewriteRequests[] = $request;
                    if (count($prewriteRequests) === 1) {
                        return $staleResponse;
                    }

                    $context = $request->getContext();
                    $requestRegion = match ($context?->getRegionId()) {
                        1 => $left,
                        2 => $right,
                        default => null,
                    };
                    self::assertInstanceOf(
                        RegionInfo::class,
                        $requestRegion,
                        'unexpected request region id: ' . var_export($context?->getRegionId(), true),
                    );
                    foreach ($request->getMutations() as $mutation) {
                        self::assertTrue(
                            KeyOrder::inRange($mutation->getKey(), $requestRegion->startKey, $requestRegion->endKey),
                            sprintf(
                                'prewrite key %s must be inside the request region [%s, %s)',
                                bin2hex($mutation->getKey()),
                                bin2hex($requestRegion->startKey),
                                bin2hex($requestRegion->endKey),
                            ),
                        );
                    }

                    return $okResponse;
                }

                return match ($method) {
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        // One failed pre-split attempt, then one request per post-split region.
        $this->assertCount(3, $prewriteRequests);

        $retriedLeft = $prewriteRequests[1];
        $this->assertSame(1, $retriedLeft->getContext()?->getRegionId());
        $this->assertCount(1, $retriedLeft->getMutations());
        $this->assertSame('k1', $retriedLeft->getMutations()[0]->getKey());

        $retriedRight = $prewriteRequests[2];
        $this->assertSame(2, $retriedRight->getContext()?->getRegionId());
        $this->assertCount(1, $retriedRight->getMutations());
        $this->assertSame('k2', $retriedRight->getMutations()[0]->getKey());
    }

    /**
     * Issue #213 (TXN-08): a `KeyError.locked` on prewrite is resolved and
     * the prewrite is retried inside the RetryExecutor instead of the
     * `TxnRetryableException` escaping to the caller.
     */
    public function testCommitPrewriteRetriesAfterResolvedLockConflict(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $locked = new LockInfo();
        $locked->setKey('k1');
        $locked->setPrimaryLock('k1');
        $locked->setLockVersion(999);
        $keyError = new KeyError();
        $keyError->setLocked($locked);

        // The blocking transaction already committed at 5000, so resolveLock
        // finalizes the lock with KvResolveLock and the conflict clears.
        $status = new CheckTxnStatusResponse();
        $status->setCommitVersion(5000);

        $methods = [];
        $prewriteCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $svc,
                string $method,
            ) use (
                &$methods,
                &$prewriteCalls,
                $keyError,
                $status,
            ): object {
                $methods[] = $method;
                if ($method === 'KvPrewrite') {
                    $prewriteCalls++;
                    if ($prewriteCalls === 1) {
                        $response = new PrewriteResponse();
                        $response->setErrors([$keyError]);
                        return $response;
                    }
                    return new PrewriteResponse();
                }
                return match ($method) {
                    'KvCheckTxnStatus' => $status,
                    'KvResolveLock' => new ResolveLockResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(2, $prewriteCalls);
        $this->assertSame(
            ['KvPrewrite', 'KvCheckTxnStatus', 'KvResolveLock', 'KvPrewrite', 'KvCommit'],
            $methods,
        );
    }

    public function testSecondaryCommitFailureDoesNotFailCommittedTransaction(): void
    {
        // Issue #215 (TXN-10): once the primary region is committed the
        // transaction is durable in TiKV. A fatal error while committing a
        // secondary region must be logged and swallowed — commit() must not
        // throw, the status must be Committed, and no rollback may be issued.
        $region1 = $this->makeRegion(1, '', 'k2'); // holds the primary 'k1'
        $region2 = $this->makeRegion(2, 'k2', ''); // holds the secondary 'k2'
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->stubScanRegionLookup([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $methodSequence = [];
        $commitCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$methodSequence,
                &$commitCalls,
                $prewriteResponse,
                $commitResponse,
            ): object {
                $methodSequence[] = $method;
                if ($method === 'KvCommit') {
                    $commitCalls++;
                    if ($commitCalls > 1) {
                        // Fatal, non-retryable failure on the secondary region.
                        throw new TiKvException('KeyExists');
                    }
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1'); // primary — region 1
        $txn->set('k3', 'v3'); // secondary — region 2

        $txn->commit(); // must not throw

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(2000, $txn->getCommitTs());
        $this->assertSame(
            ['KvPrewrite', 'KvPrewrite', 'KvCommit', 'KvCommit'],
            $methodSequence,
        );
        // No rollback of the committed transaction may be attempted — not
        // even via __destruct().
        $this->assertNotContains('KvBatchRollback', $methodSequence);
    }

    /**
     * Issue #849: a retried SECONDARY commit must use the refreshed
     * region. The first secondary attempt answers NotLeader with a new
     * leader on store 2; the retry must be re-resolved and sent to
     * store 2. Pre-fix, commitWithRetry() captured the RegionInfo in its
     * closure, so the retry replayed the stale leader store and the
     * secondary locks stayed behind (the failure is swallowed, so the
     * transaction still reads Committed — only the addresses differ).
     */
    public function testSecondaryCommitRetriesOnNotLeaderAndResolvesFreshRegion(): void
    {
        $region1 = $this->makeRegion(1, '', 'k2'); // holds the primary 'k1'
        $region2 = $this->makeRegion(2, 'k2', ''); // holds the secondary 'k3'
        $cache = $this->stubStatefulRegionCache([$region1, $region2]);
        $this->regionCache->method('switchLeader')
            ->willReturnCallback($cache->switchLeader(...));
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturnCallback(
            function (int $storeId): Store {
                $store = new Store();
                $store->setId($storeId);
                $store->setAddress('127.0.0.1:2016' . $storeId);
                return $store;
            },
        );
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $leader = new Peer();
        $leader->setId(22);
        $leader->setStoreId(2);
        $notLeader = new \CrazyGoat\Proto\Errorpb\NotLeader();
        $notLeader->setRegionId(2);
        $notLeader->setLeader($leader);
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('not leader');
        $regionError->setNotLeader($notLeader);
        $staleResponse = new CommitResponse();
        $staleResponse->setRegionError($regionError);

        /** @var list<array{address: string, regionId: int, keys: list<string>}> $commitCalls */
        $commitCalls = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $svc,
                string $method,
                mixed $request,
            ) use (&$commitCalls, $staleResponse): object {
                if ($method === 'KvCommit') {
                    self::assertInstanceOf(CommitRequest::class, $request);
                    $regionId = (int) $request->getContext()?->getRegionId();
                    $keys = array_values(iterator_to_array($request->getKeys()));
                    $commitCalls[] = ['address' => $address, 'regionId' => $regionId, 'keys' => $keys];
                    if ($regionId === 2 && $address === '127.0.0.1:20161') {
                        return $staleResponse;
                    }
                    return new CommitResponse();
                }

                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    default => throw new \RuntimeException("Unexpected method: " . $method),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k3', 'v3');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(
            [
                ['address' => '127.0.0.1:20161', 'regionId' => 1, 'keys' => ['k1']],
                ['address' => '127.0.0.1:20161', 'regionId' => 2, 'keys' => ['k3']],
                ['address' => '127.0.0.1:20162', 'regionId' => 2, 'keys' => ['k3']],
            ],
            $commitCalls,
        );
        $this->assertSame(2, $cache->getById(2)?->leaderStoreId);
    }

    /**
     * Issue #849: a split during a secondary commit retry must be handled.
     * The retry re-resolves the region; when the fresh (post-split) region
     * no longer covers the whole batch, the commit re-groups and sends
     * each key to its own post-split region instead of replaying the
     * whole batch against the stale region.
     */
    public function testSecondaryCommitRegroupsAfterSplitDuringRetry(): void
    {
        $region1 = $this->makeRegion(1, '', 'k2'); // holds the primary 'k1'
        $stale = $this->makeRegion(2, 'k2', ''); // pre-split secondary region
        $left = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: 'k2',
            endKey: 'k5',
        );
        $right = new RegionInfo(
            regionId: 3,
            leaderPeerId: 3,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: 'k5',
            endKey: '',
        );

        $cache = $this->stubStatefulRegionCache([$region1, $stale]);
        $this->regionCache->method('invalidate')->willReturnCallback($cache->invalidate(...));
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getTimestamp')->willReturn(3000);
        // The initial grouping is served from the seeded cache, so the
        // only scanRegions() call is the post-split re-scan inside
        // batchResolveRegions(): PD then serves the new layout.
        $scanCalls = 0;
        $this->pdClient->method('scanRegions')->willReturnCallback(
            function () use (&$scanCalls, $region1, $left, $right): array {
                $scanCalls++;

                return [$region1, $left, $right];
            },
        );

        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(2);
        $leftPeer = new Peer();
        $leftPeer->setId(2);
        $leftPeer->setStoreId(1);
        $protoLeft = new Region();
        $protoLeft->setId(2);
        $protoLeft->setStartKey('k2');
        $protoLeft->setEndKey('k5');
        $protoLeft->setRegionEpoch($epoch);
        $protoLeft->setPeers([$leftPeer]);

        $payload = new EpochNotMatch();
        $payload->setCurrentRegions([$protoLeft]);
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('epoch not match');
        $regionError->setEpochNotMatch($payload);
        $staleResponse = new CommitResponse();
        $staleResponse->setRegionError($regionError);

        /** @var list<CommitRequest> $commitRequests */
        $commitRequests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                mixed $request,
            ) use (
                &$commitRequests,
                $staleResponse,
            ): object {
                if ($method === 'KvCommit') {
                    self::assertInstanceOf(CommitRequest::class, $request);
                    $commitRequests[] = $request;
                    if (count($commitRequests) === 2) {
                        return $staleResponse;
                    }

                    return new CommitResponse();
                }

                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    default => throw new \RuntimeException("Unexpected method: " . $method),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1'); // primary — region 1
        $txn->set('k3', 'v3'); // secondary — stale region 2, then left half
        $txn->set('k9', 'v9'); // secondary — stale region 2, then right half
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(1, $scanCalls, 'exactly one post-split PD re-scan resolves the moved keys');
        $this->assertCount(4, $commitRequests);

        $retriedLeft = $commitRequests[2];
        $this->assertSame(2, $retriedLeft->getContext()?->getRegionId());
        $this->assertSame(['k3'], array_values(iterator_to_array($retriedLeft->getKeys())));

        $retriedRight = $commitRequests[3];
        $this->assertSame(3, $retriedRight->getContext()?->getRegionId());
        $this->assertSame(['k9'], array_values(iterator_to_array($retriedRight->getKeys())));

        $expectedRanges = [1 => [$region1->startKey, $region1->endKey], 2 => [$left->startKey, $left->endKey], 3 => [$right->startKey, $right->endKey]];
        foreach (array_slice($commitRequests, 2) as $request) {
            $regionId = (int) $request->getContext()?->getRegionId();
            [$start, $end] = $expectedRanges[$regionId];
            foreach ($request->getKeys() as $key) {
                self::assertTrue(
                    KeyOrder::inRange($key, $start, $end),
                    sprintf('commit key %s must be inside region %d [%s, %s)', $key, $regionId, $start, $end),
                );
            }
        }
    }
    /**
     * Issue #326 (TEST-06): a KeyError returned by the PRIMARY region's
     * KvCommit must propagate as a TransactionConflictException — the
     * transaction's fate is undecided and the caller must know the commit
     * failed. The status must not read Committed.
     */
    public function testCommitKeyErrorRetryableOnPrimaryThrowsTransactionConflict(): void
    {
        $keyError = new KeyError();
        $keyError->setRetryable('commit ts expired');

        $commitResponse = new CommitResponse();
        $commitResponse->setError($keyError);

        $methodSequence = [];
        $this->stubCommitError($methodSequence, $commitResponse);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('commit ts expired', $e->getMessage());
        }

        $this->assertNotSame(
            TransactionStatus::Committed,
            $txn->getStatus(),
            'a failed primary commit must not mark the transaction committed',
        );
        $this->assertSame(['KvPrewrite', 'KvCommit'], $methodSequence);
    }

    /**
     * Issue #212: an unrecognised commit KeyError must fail closed and never
     * mark the transaction committed.
     */
    public function testCommitUnknownKeyErrorOnPrimaryFailsClosed(): void
    {
        $keyError = new KeyError();
        $keyError->setTxnNotFound(new \CrazyGoat\Proto\Kvrpcpb\TxnNotFound());

        $commitResponse = new CommitResponse();
        $commitResponse->setError($keyError);

        $methodSequence = [];
        $this->stubCommitError($methodSequence, $commitResponse);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame('Commit failed: TxnNotFound', $e->getMessage());
        }

        $this->assertNotSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(['KvPrewrite', 'KvCommit'], $methodSequence);
    }

    /**
     * Issue #326 (TEST-06): the Abort branch of handleCommitError() must also
     * surface as a TransactionConflictException, never as a silent success.
     */
    public function testCommitKeyErrorAbortOnPrimaryThrowsTransactionConflict(): void
    {
        $keyError = new KeyError();
        $keyError->setAbort('txn abort');

        $commitResponse = new CommitResponse();
        $commitResponse->setError($keyError);

        $methodSequence = [];
        $this->stubCommitError($methodSequence, $commitResponse);

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('txn abort', $e->getMessage());
        }

        $this->assertNotSame(
            TransactionStatus::Committed,
            $txn->getStatus(),
            'a failed primary commit must not mark the transaction committed',
        );
        $this->assertSame(['KvPrewrite', 'KvCommit'], $methodSequence);
    }

    /**
     * Issue #326 (TEST-06): the commitTs === null guard in commitForRegionAsync()
     * is defense-in-depth for direct TwoPhaseCommitter users — exercise it
     * directly via reflection (commit() always sets a commitTs first).
     */
    public function testCommitForRegionWithoutCommitTsThrowsInvalidState(): void
    {
        $committer = new \CrazyGoat\TiKV\Client\TxnKv\TwoPhaseCommitter(
            startTs: 1000,
            pessimistic: false,
            priority: 0,
            pdClient: $this->pdClient,
            grpc: $this->grpc,
            regionCache: $this->regionCache,
            regionResolver: $this->regionResolver,
            lockResolver: $this->lockResolver,
            timeoutConfig: new \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig(),
            maxBackoffMs: 20000,
        );

        $state = new TransactionState();
        $state->setWrite('k1', 'v1'); // commitTs deliberately never set

        $method = new \ReflectionMethod(\CrazyGoat\TiKV\Client\TxnKv\TwoPhaseCommitter::class, 'commitForRegionAsync');

        $this->expectException(InvalidStateException::class);
        $this->expectExceptionMessage('commitTs must be set before committing');
        $method->invoke($committer, $this->testRegion, ['k1'], $state);
    }

    /**
     * Issue #326 (TEST-06): commitKeys() must never silently promote an
     * arbitrary region to primary when the transaction's primary key is
     * missing from the resolved region groups — that would break the
     * primary-first invariant. The guard is unreachable through commit()
     * (every write-set key is resolved or the grouper throws, issue #244),
     * so it is exercised directly on commitKeys() via reflection with a
     * state whose primary ('other') is absent from the committed keys.
     */
    public function testCommitKeysWithoutPrimaryKeyInResolvedRegionsFailsClosed(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $committer = new \CrazyGoat\TiKV\Client\TxnKv\TwoPhaseCommitter(
            startTs: 1000,
            pessimistic: false,
            priority: 0,
            pdClient: $this->pdClient,
            grpc: $this->grpc,
            regionCache: $this->regionCache,
            regionResolver: $this->regionResolver,
            lockResolver: $this->lockResolver,
            timeoutConfig: new \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig(),
            maxBackoffMs: 20000,
        );

        $state = new TransactionState();
        $state->setWrite('other', 'v'); // primary, NOT among the committed keys
        $state->setCommitTs(2000);

        $retryExecutor = new \CrazyGoat\TiKV\Client\Retry\RetryExecutor(
            maxBackoffMs: 20000,
            serverBusyBudgetMs: 60000,
            regionCache: $this->regionCache,
            grpc: $this->grpc,
            regionResolver: $this->regionResolver,
            logger: new \Psr\Log\NullLogger(),
        );

        $method = new \ReflectionMethod(\CrazyGoat\TiKV\Client\TxnKv\TwoPhaseCommitter::class, 'commitKeys');

        $this->expectException(InvalidStateException::class);
        $this->expectExceptionMessage('refusing to commit an arbitrary region as primary');
        $method->invoke(
            $committer,
            ['k1'],
            'other',
            $state,
            $retryExecutor,
            static fn(): RetryVerdict => RetryVerdict::pass(),
        );
    }

    public function testRollbackAfterCommitThrows(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvPrewrite' => new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse(),
                'KvCommit' => new \CrazyGoat\Proto\Kvrpcpb\CommitResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->expectException(InvalidStateException::class);
        $this->expectExceptionMessage('Transaction is not active');
        $txn->rollback();
    }

    public function testCommitterRollbackRejectsCommittedState(): void
    {
        // The Transaction::rollback() path is blocked by ensureActive()
        // before the committer is reached; the committer-level guard is
        // defense-in-depth for direct TwoPhaseCommitter users. Exercise it
        // directly on a Committed state (issue #215).
        $state = new TransactionState();
        $state->setStatus(TransactionStatus::Committed);

        $committer = new \CrazyGoat\TiKV\Client\TxnKv\TwoPhaseCommitter(
            startTs: 1000,
            pessimistic: false,
            priority: 0,
            pdClient: $this->pdClient,
            grpc: $this->grpc,
            regionCache: $this->regionCache,
            regionResolver: $this->regionResolver,
            lockResolver: $this->lockResolver,
            timeoutConfig: new \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig(),
            maxBackoffMs: 20000,
        );

        $this->expectException(InvalidStateException::class);
        $this->expectExceptionMessage('commit phase');
        $retryExecutor = new \CrazyGoat\TiKV\Client\Retry\RetryExecutor(
            maxBackoffMs: 20000,
            serverBusyBudgetMs: 60000,
            regionCache: $this->regionCache,
            grpc: $this->grpc,
            regionResolver: $this->regionResolver,
            logger: new \Psr\Log\NullLogger(),
        );
        $committer->rollback($state, $retryExecutor, static fn(): RetryVerdict => RetryVerdict::pass());
    }

    public function testCommitWithNumericStringKeySucceeds(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequest,
                $prewriteResponse,
                $commitResponse,
            ): object {
                if ($method === 'KvPrewrite') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('12345', 'value');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertNotNull($capturedRequest);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PrewriteRequest::class, $capturedRequest);
        $mutations = $capturedRequest->getMutations();
        $this->assertCount(1, $mutations);
        $this->assertSame('12345', $mutations[0]->getKey());
    }

    public function testWriteSetPreservesNumericKeysAsStrings(): void
    {
        // PHP coerces integer-like string keys ("12345", "0") to int
        // array keys; the accessors must string-cast them back so callers
        // only ever see strings (issue #322).
        $state = new TransactionState();
        $state->setWrite('12345', 'v1');
        $state->setWrite('0', 'v2');

        $writeKeys = $state->getWriteKeys();
        $this->assertSame(['12345', '0'], $writeKeys);
        $this->assertSame('12345', $state->getPrimaryKey());
        $this->assertSame('v2', $state->getWriteSetValue('0'));
    }

    public function testCommitPessimisticWithKeys(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        // Without this the batch grouper previously dropped every key
        // silently and the commit "succeeded" without any RPC (issue #244).
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvPrewrite' => $prewriteResponse,
                'KvCommit' => $commitResponse,
                'KvPessimisticLock' => new PessimisticLockResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(3000, $txn->getCommitTs());
    }

    public function testTransportFailureOnPrimaryCommitIsUndetermined(): void
    {
        // Issue #216: a transport-level failure on the primary KvCommit RPC
        // leaves the outcome unknown — the commit may already be applied. The
        // transaction must be closed (no destructor rollback) and the caller
        // must receive UndeterminedCommitException.
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('getTimestamp')->willReturn(3000);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        /** @var list<string> $rpcMethods */
        $rpcMethods = [];
        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();

        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$rpcMethods,
                $prewriteResponse
            ): object {
                $rpcMethods[] = $method;
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => throw new GrpcException('UNAVAILABLE: connection reset', 14),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected UndeterminedCommitException');
        } catch (UndeterminedCommitException $e) {
            $this->assertInstanceOf(GrpcException::class, $e->getPrevious());
        }
        $this->assertSame(TransactionStatus::Undetermined, $txn->getStatus());
        $this->assertNotContains('KvBatchRollback', $rpcMethods);

        // The state is closed: no further rollback can be attempted.
        $this->expectException(InvalidStateException::class);
        $txn->rollback();
    }

    public function testPessimisticLockSendsNumericStringKeyOnWire(): void
    {
        // Pessimistic-lock mutations must carry the numeric-string key as
        // the string "12345" on the wire (issue #322).
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                $prewriteResponse,
                $commitResponse,
                &$capturedRequest,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => new PessimisticLockResponse(),
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('12345', 'v1');
        $txn->set('0', 'v2');
        $txn->commit();

        $this->assertNotNull($capturedRequest);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $capturedRequest);
        $mutations = $capturedRequest->getMutations();
        $this->assertCount(2, $mutations);
        $this->assertSame('12345', $mutations[0]->getKey());
        $this->assertSame('0', $mutations[1]->getKey());
    }

    // ========================================================================
    // priority → Kvrpcpb\Context (issue #441, DIV-05)
    // ========================================================================

    public function testPriorityIsCarriedOnPrewriteAndCommitContexts(): void
    {
        // The transaction's priority option must reach the RPC Context of
        // the prewrite and commit requests (client-go SetPriority semantics).
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $capturedRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequests,
            ): object {
                if ($method === 'KvPrewrite' || $method === 'KvCommit') {
                    $capturedRequests[$method] = $request;
                }
                return match ($method) {
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false, 'priority' => 2]);
        $txn->set('key', 'v');
        $txn->commit();

        $this->assertArrayHasKey('KvPrewrite', $capturedRequests);
        $this->assertArrayHasKey('KvCommit', $capturedRequests);
        $prewriteRequest = $capturedRequests['KvPrewrite'];
        $commitRequest = $capturedRequests['KvCommit'];
        $this->assertInstanceOf(PrewriteRequest::class, $prewriteRequest);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\CommitRequest::class, $commitRequest);
        $prewriteContext = $prewriteRequest->getContext();
        $commitContext = $commitRequest->getContext();
        $this->assertNotNull($prewriteContext);
        $this->assertNotNull($commitContext);
        $this->assertSame(2, $prewriteContext->getPriority());
        $this->assertSame(2, $commitContext->getPriority());
    }

    public function testPriorityIsCarriedOnGetPrewriteAndCommitContexts(): void
    {
        // The transaction's priority must reach the Context of the KvGet read
        // and of the KvPrewrite / KvCommit writes. Before issue #336 only the
        // write path carried it: the read path built its Context through
        // RegionContextFactory::resolveTarget(), which never set the
        // priority, so a transaction begun with 'priority' => High still
        // had its reads scheduled as Normal inside TiKV.
        $this->stubRegionAndStore();

        $capturedRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequests,
            ): object {
                if (in_array($method, ['KvGet', 'KvPrewrite', 'KvCommit'], true)) {
                    $capturedRequests[$method] = $request;
                }
                return match ($method) {
                    'KvGet' => new GetResponse(),
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false, 'priority' => CommandPri::High]);
        $txn->get('k1');
        $txn->set('k1', 'v1');
        $txn->commit();

        $capturedMethods = array_keys($capturedRequests);
        sort($capturedMethods);
        $this->assertSame(['KvCommit', 'KvGet', 'KvPrewrite'], $capturedMethods);

        $getRequest = $capturedRequests['KvGet'];
        $this->assertInstanceOf(GetRequest::class, $getRequest);
        $getContext = $getRequest->getContext();
        $this->assertNotNull($getContext);
        $this->assertSame(CommandPri::High, $getContext->getPriority(), 'priority missing on KvGet');

        $prewriteRequest = $capturedRequests['KvPrewrite'];
        $this->assertInstanceOf(PrewriteRequest::class, $prewriteRequest);
        $prewriteContext = $prewriteRequest->getContext();
        $this->assertNotNull($prewriteContext);
        $this->assertSame(CommandPri::High, $prewriteContext->getPriority(), 'priority missing on KvPrewrite');

        $commitRequest = $capturedRequests['KvCommit'];
        $this->assertInstanceOf(CommitRequest::class, $commitRequest);
        $commitContext = $commitRequest->getContext();
        $this->assertNotNull($commitContext);
        $this->assertSame(CommandPri::High, $commitContext->getPriority(), 'priority missing on KvCommit');
    }

    public function testPriorityIsCarriedOnBatchGetAndScanContexts(): void
    {
        // The read path has three independent context-building call sites —
        // KvGet (pinned by testPriorityIsCarriedOnGetPrewriteAndCommitContexts),
        // KvBatchGet and KvScan. Pinning only one of them would leave the
        // other two free to drop the priority again (issue #336).
        $this->stubRegionAndStore();

        $capturedRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequests,
            ): object {
                if (in_array($method, ['KvBatchGet', 'KvScan'], true)) {
                    $capturedRequests[$method] = $request;
                }
                return match ($method) {
                    'KvBatchGet' => new \CrazyGoat\Proto\Kvrpcpb\BatchGetResponse(),
                    'KvScan' => new ScanResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false, 'priority' => CommandPri::High]);
        $txn->batchGet(['k1', 'k2']);
        $txn->scan('a', 'b', 10);

        $capturedMethods = array_keys($capturedRequests);
        sort($capturedMethods);
        $this->assertSame(['KvBatchGet', 'KvScan'], $capturedMethods);

        $batchGetRequest = $capturedRequests['KvBatchGet'];
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchGetRequest::class, $batchGetRequest);
        $batchGetContext = $batchGetRequest->getContext();
        $this->assertNotNull($batchGetContext);
        $this->assertSame(CommandPri::High, $batchGetContext->getPriority(), 'priority missing on KvBatchGet');

        $scanRequest = $capturedRequests['KvScan'];
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\ScanRequest::class, $scanRequest);
        $scanContext = $scanRequest->getContext();
        $this->assertNotNull($scanContext);
        $this->assertSame(CommandPri::High, $scanContext->getPriority(), 'priority missing on KvScan');
    }

    public function testDefaultPriorityIsNormalOnEveryRequestContext(): void
    {
        // A transaction without a priority option must not put a
        // non-default value on the wire: CommandPri::Normal (0) is the
        // proto3 default, so the requests are byte-identical to the ones
        // sent before the priority was wired in (issue #336).
        $this->stubRegionAndStore();

        $capturedRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequests,
            ): object {
                if (in_array($method, ['KvGet', 'KvPrewrite', 'KvCommit'], true)) {
                    $capturedRequests[$method] = $request;
                }
                return match ($method) {
                    'KvGet' => new GetResponse(),
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->get('k1');
        $txn->set('k1', 'v1');
        $txn->commit();

        $getRequest = $capturedRequests['KvGet'];
        $this->assertInstanceOf(GetRequest::class, $getRequest);
        $getContext = $getRequest->getContext();
        $this->assertNotNull($getContext);
        $this->assertSame(CommandPri::Normal, $getContext->getPriority());

        $prewriteRequest = $capturedRequests['KvPrewrite'];
        $this->assertInstanceOf(PrewriteRequest::class, $prewriteRequest);
        $prewriteContext = $prewriteRequest->getContext();
        $this->assertNotNull($prewriteContext);
        $this->assertSame(CommandPri::Normal, $prewriteContext->getPriority());

        $commitRequest = $capturedRequests['KvCommit'];
        $this->assertInstanceOf(CommitRequest::class, $commitRequest);
        $commitContext = $commitRequest->getContext();
        $this->assertNotNull($commitContext);
        $this->assertSame(CommandPri::Normal, $commitContext->getPriority());
    }

    public function testDefaultPriorityIsNotSerializedOnTheWire(): void
    {
        // CommandPri::Normal (0) is the proto3 default, so a request built
        // without a priority must not carry the field at all — the request
        // bytes stay exactly what they were before issue #336. The reference
        // request is built by hand (not through RegionContextFactory), so the
        // expectation is not derived from the code under test.
        $this->stubRegionAndStore();

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequest,
            ): object {
                if ($method === 'KvGet') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvGet' => new GetResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->get('k1');

        $this->assertInstanceOf(GetRequest::class, $capturedRequest);

        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);
        $peer = new Peer();
        $peer->setId(1);
        $peer->setStoreId(1);
        $referenceContext = new Context();
        $referenceContext->setRegionId(1);
        $referenceContext->setRegionEpoch($epoch);
        $referenceContext->setPeer($peer);

        // Compare the whole serialized request, not only its Context: the
        // promise the name and the changelog make is about the request bytes.
        $reference = new GetRequest();
        $reference->setContext($referenceContext);
        $reference->setKey('k1');
        $reference->setVersion($txn->getStartTs());

        $this->assertSame($reference->serializeToString(), $capturedRequest->serializeToString());
    }

    /**
     * Stub the region, the store and the TSO, so a transaction reaches the
     * gRPC layer with a resolvable region.
     */
    private function stubRegionAndStore(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);
    }

    public function testPriorityIsCarriedOnPessimisticLockContext(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequest,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => new PessimisticLockResponse(),
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true, 'priority' => 1]);
        $txn->set('key', 'v');
        $txn->commit();

        $this->assertNotNull($capturedRequest);
        $this->assertInstanceOf(PessimisticLockRequest::class, $capturedRequest);
        $context = $capturedRequest->getContext();
        $this->assertNotNull($context);
        $this->assertSame(1, $context->getPriority());
    }

    public function testResourceControlIsCarriedOnEveryRequestContext(): void
    {
        // The transaction's resource group and tag must reach the Context of
        // every request the transaction sends (issue #427, GAP-13).
        $this->stubRegionAndStore();

        $capturedRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequests,
            ): object {
                if (in_array($method, ['KvGet', 'KvPrewrite', 'KvCommit'], true)) {
                    if (
                        !$request instanceof GetRequest
                        && !$request instanceof PrewriteRequest
                        && !$request instanceof CommitRequest
                    ) {
                        throw new \RuntimeException("Unexpected request for {$method}");
                    }
                    $capturedRequests[$method] = $request;
                }
                return match ($method) {
                    'KvGet' => new GetResponse(),
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction([
            'pessimistic' => false,
            'resourceControl' => new ResourceControl('tenant-a', 'nightly-job'),
        ]);
        $txn->get('k1');
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(['KvGet', 'KvPrewrite', 'KvCommit'], array_keys($capturedRequests));
        foreach ($capturedRequests as $method => $request) {
            $context = $request->getContext();
            $this->assertNotNull($context, "no Context on {$method}");
            $controlContext = $context->getResourceControlContext();
            $this->assertNotNull($controlContext, "no resource control context on {$method}");
            $this->assertSame('tenant-a', $controlContext->getResourceGroupName(), "wrong group on {$method}");
            $this->assertSame('nightly-job', $context->getResourceGroupTag(), "wrong tag on {$method}");
        }
    }

    public function testDefaultResourceControlLeavesTheContextUnchanged(): void
    {
        $this->stubRegionAndStore();

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequest,
            ): object {
                if ($method === 'KvGet') {
                    $capturedRequest = $request;
                }
                return new GetResponse();
            });

        $this->createTransaction(['pessimistic' => false])->get('k1');

        $this->assertInstanceOf(GetRequest::class, $capturedRequest);
        $context = $capturedRequest->getContext();
        $this->assertNotNull($context);
        $this->assertFalse($context->hasResourceControlContext());
        $this->assertSame('', $context->getResourceGroupTag());
    }

    // ========================================================================
    // rollback()
    // ========================================================================

    public function testRollbackWithPessimisticKeysCallsPessimisticRollbackAndBatchRollback(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $methodSequence = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method
            ) use (
                &$methodSequence,
            ): object {
                $methodSequence[] = $method;
                return match ($method) {
                    'KvPessimisticLock' => new PessimisticLockResponse(),
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');

        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame([], $txn->getWriteSet());
        $this->assertContains('KVPessimisticRollback', $methodSequence);
        $this->assertContains('KvBatchRollback', $methodSequence);
    }

    public function testPriorityIsCarriedOnRollbackContexts(): void
    {
        // The transaction's priority must also reach the Context of the
        // rollback RPCs (PessimisticRollback + BatchRollback) so it is
        // consistent across the transaction's full RPC surface.
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $capturedRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequests,
            ): object {
                if ($method === 'KVPessimisticRollback' || $method === 'KvBatchRollback') {
                    $capturedRequests[$method] = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => new PessimisticLockResponse(),
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true, 'priority' => 1]);
        $txn->set('k1', 'v1');
        $txn->rollback();

        $this->assertArrayHasKey('KVPessimisticRollback', $capturedRequests);
        $this->assertArrayHasKey('KvBatchRollback', $capturedRequests);
        $pessimisticRequest = $capturedRequests['KVPessimisticRollback'];
        $batchRequest = $capturedRequests['KvBatchRollback'];
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class, $pessimisticRequest);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $batchRequest);
        $pessimisticContext = $pessimisticRequest->getContext();
        $batchContext = $batchRequest->getContext();
        $this->assertNotNull($pessimisticContext);
        $this->assertNotNull($batchContext);
        $this->assertSame(1, $pessimisticContext->getPriority());
        $this->assertSame(1, $batchContext->getPriority());
    }

    public function testPriorityIsCarriedOnHeartbeatContext(): void
    {
        // The last unpinned transactional path (issue #669): the heartbeat
        // builds its Context through TwoPhaseCommitter::buildContext(), so
        // it must carry the transaction priority like every other RPC.
        $this->stubRegionAndStore();

        $heartbeatResponse = new \CrazyGoat\Proto\Kvrpcpb\TxnHeartBeatResponse();
        $heartbeatResponse->setLockTtl(15000);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(
                function (
                    string $addr,
                    string $svc,
                    string $method,
                    mixed $request,
                ) use (
                    &$capturedRequest,
                    $heartbeatResponse
                ): object {
                    if ($method === 'KvTxnHeartBeat') {
                        $capturedRequest = $request;
                    }
                    return match ($method) {
                        'KvTxnHeartBeat' => $heartbeatResponse,
                        default => throw new \RuntimeException("Unexpected method: $method"),
                    };
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false, 'priority' => CommandPri::High]);
        $txn->set('key1', 'value1');
        $txn->heartbeat(10000);

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\TxnHeartBeatRequest::class, $capturedRequest);
        $context = $capturedRequest->getContext();
        $this->assertNotNull($context);
        $this->assertSame(CommandPri::High, $context->getPriority(), 'priority missing on TxnHeartBeat');
    }

    public function testRollbackWithNumericPrimaryKeySendsStringKeys(): void
    {
        // The first written key becomes the primary key; a numeric-string
        // primary must reach the KvBatchRollback wire request as the string
        // "12345", not the int 12345 (issue #322).
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$capturedRequest,
            ): object {
                if ($method === 'KvBatchRollback') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('12345', 'v1');
        $txn->set('0', 'v2');

        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $capturedRequest);
        $this->assertSame(['12345', '0'], iterator_to_array($capturedRequest->getKeys()));
    }

    // ========================================================================
    // scan() — write set interaction
    // ========================================================================

    public function testScanFiltersOutDeletedWriteSetKeys(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response = $this->makeScanResponse([
            'k1' => 'v1',
            'k2' => 'v2',
            'k3' => 'v3',
        ]);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->delete('k2');
        $result = $txn->scan('', '');

        $this->assertSame(['KvScan'], $methods);
        $this->assertCount(2, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertSame('k3', $result[1]['key']);
    }

    public function testScanDeletedKeyNotInScannedResultsDoesNotAffectOutput(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->stubScanRegionLookup([$region]);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $response = $this->makeScanResponse(['k1' => 'v1']);
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvScan' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->delete('missing-key');
        $result = $txn->scan('', '');

        $this->assertSame(['KvScan'], $methods);
        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
    }

    // ========================================================================
    // scan() – region re-resolution inside the retried closure (issue #267)
    // ========================================================================

    public function testScanRetriesOnNotLeaderAndResolvesFreshRegion(): void
    {
        $oldRegion = $this->makeRegion(1, 'a', 'z');
        $newRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 30,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'z',
        );

        // The cache serves the old leader once; after the retry executor
        // switches the leader it serves the region with the new leader.
        $this->regionCache->method('getByKey')->willReturnOnConsecutiveCalls($oldRegion, $newRegion);
        $this->regionCache->method('put');
        $this->regionCache->expects($this->once())->method('switchLeader')->willReturn(true);

        $this->pdClient->method('scanRegions')->willReturn([$oldRegion]);
        $this->pdClient->method('getStore')->willReturnCallback(
            function (int $storeId): Store {
                $store = new Store();
                $store->setId($storeId);
                $store->setAddress('127.0.0.1:2016' . $storeId);

                return $store;
            },
        );

        $leader = new \CrazyGoat\Proto\Metapb\Peer();
        $leader->setId(30);
        $leader->setStoreId(2);
        $notLeader = new \CrazyGoat\Proto\Errorpb\NotLeader();
        $notLeader->setRegionId(1);
        $notLeader->setLeader($leader);
        $error = new \CrazyGoat\Proto\Errorpb\Error();
        $error->setMessage('not leader');
        $error->setNotLeader($notLeader);

        $cleanResponse = $this->makeScanResponse(['k1' => 'v1']);
        $staleResponse = new \CrazyGoat\Proto\Kvrpcpb\ScanResponse();
        $staleResponse->setRegionError($error);
        $addresses = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            static function (
                string $address,
                string $svc,
                string $method,
            ) use (
                &$callCount,
                &$addresses,
                $staleResponse,
                $cleanResponse,
            ): object {
                $callCount++;
                $addresses[] = $address;

                return match ($method) {
                    'KvScan' => $callCount === 1 ? $staleResponse : $cleanResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('a', 'z', 100);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertSame(2, $callCount);
        // The retry must target the NEW leader's store: proof that the
        // closure re-resolved the region after the leader switch.
        $this->assertSame(['127.0.0.1:20161', '127.0.0.1:20162'], $addresses);
    }

    public function testScanRetriesOnEpochNotMatchWithNarrowerRange(): void
    {
        $preSplit = $this->makeRegion(1, 'a', 'z');
        $postSplitLower = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: 'a',
            endKey: 'k',
        );
        $postSplitUpper = new RegionInfo(
            regionId: 3,
            leaderPeerId: 3,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: 'k',
            endKey: 'z',
        );

        // The cache serves the stale region for the first resolution and the
        // retry executor's invalidation lookup, then misses so the retry
        // falls back to PD for the post-split region.
        $this->regionCache->method('getByKey')->willReturnOnConsecutiveCalls($preSplit, $preSplit, null, null, null);
        $this->regionCache->method('put');
        $this->regionCache->expects($this->atLeastOnce())->method('invalidate');

        $this->pdClient->method('scanRegions')->willReturn([$preSplit]);
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => $key === 'k' ? $postSplitUpper : $postSplitLower,
        );
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $error = new \CrazyGoat\Proto\Errorpb\Error();
        $error->setMessage('epoch not match');

        $cleanResponse = $this->makeScanResponse(['k1' => 'v1']);

        $staleResponse = new \CrazyGoat\Proto\Kvrpcpb\ScanResponse();
        $staleResponse->setRegionError($error);

        /** @var list<ScanRequest> $capturedRequests */
        $capturedRequests = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            static function (
                string $address,
                string $service,
                string $method,
                mixed $request
            ) use (
                &$callCount,
                &$capturedRequests,
                $staleResponse,
                $cleanResponse,
            ): object {
                $callCount++;
                if ($request instanceof ScanRequest) {
                    $capturedRequests[] = $request;
                }

                return match ($method) {
                    'KvScan' => match (true) {
                        $callCount === 1 => $staleResponse,
                        // The continuation over [k,z) returns no keys.
                        $request instanceof ScanRequest && $request->getStartKey() === 'k' => new ScanResponse(),
                        default => $cleanResponse,
                    },
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('a', 'z', 100);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        // The empty [k,z) continuation is re-asked once (issue #512).
        $this->assertCount(4, $capturedRequests);

        // The retry must use the post-split region and re-clip the range.
        $context = $capturedRequests[1]->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(2, $regionId);
        $this->assertSame('a', $capturedRequests[1]->getStartKey());
        $this->assertSame('k', $capturedRequests[1]->getEndKey());

        // A retry clipped to the fresh region must not silently drop the
        // remainder: the rest of the range is scanned afterwards.
        $context = $capturedRequests[2]->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(3, $regionId);
        $this->assertSame('k', $capturedRequests[2]->getStartKey());
        $this->assertSame('z', $capturedRequests[2]->getEndKey());
    }

    public function testScanContinuesAfterSplitToCoverRemainder(): void
    {
        // The outer region enumeration is stale (it ran before the split):
        // the first attempt against the stale [a,z) fails with
        // EpochNotMatch, the retry resolves the post-split [a,k), and the
        // continuation must then scan [k,z) so keys of the original range
        // are not silently dropped.
        $preSplit = $this->makeRegion(1, 'a', 'z');
        $postSplitLower = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: 'a',
            endKey: 'k',
        );
        $postSplitUpper = new RegionInfo(
            regionId: 3,
            leaderPeerId: 3,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 2,
            startKey: 'k',
            endKey: 'z',
        );

        $this->regionCache->method('getByKey')->willReturnOnConsecutiveCalls($preSplit, $preSplit, null, null);
        $this->regionCache->method('put');
        $this->regionCache->expects($this->atLeastOnce())->method('invalidate');

        $this->pdClient->method('scanRegions')->willReturn([$preSplit]);
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => $key === 'k' ? $postSplitUpper : $postSplitLower,
        );
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $error = new \CrazyGoat\Proto\Errorpb\Error();
        $error->setMessage('epoch not match');

        $staleResponse = new \CrazyGoat\Proto\Kvrpcpb\ScanResponse();
        $staleResponse->setRegionError($error);

        $buildResponse = static function (mixed $request): \CrazyGoat\Proto\Kvrpcpb\ScanResponse {
            $response = new \CrazyGoat\Proto\Kvrpcpb\ScanResponse();
            if ($request instanceof ScanRequest && $request->getStartKey() === 'k') {
                // Continuation over the post-split [k,z).
                $pair = new KvPair();
                $pair->setKey('k3');
                $pair->setValue('v3');
                $response->setPairs([$pair]);
            } else {
                // Retried scan of [a,k) after the split.
                foreach (['k1' => 'v1', 'k2' => 'v2'] as $k => $v) {
                    $pair = new KvPair();
                    $pair->setKey($k);
                    $pair->setValue($v);
                    $response->setPairs([...$response->getPairs(), $pair]);
                }
            }

            return $response;
        };

        /** @var list<ScanRequest> $capturedRequests */
        $capturedRequests = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            static function (
                string $address,
                string $service,
                string $method,
                mixed $request
            ) use (
                &$callCount,
                &$capturedRequests,
                $staleResponse,
                $buildResponse,
            ): object {
                $callCount++;
                if ($request instanceof ScanRequest) {
                    $capturedRequests[] = $request;
                }

                return match ($method) {
                    'KvScan' => $callCount === 1 ? $staleResponse : $buildResponse($request),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $result = $txn->scan('a', 'z', 100);

        // All three keys of the original range are returned, in order.
        $this->assertSame(['k1', 'k2', 'k3'], array_column($result, 'key'));
        $this->assertCount(3, $capturedRequests);

        $context = $capturedRequests[2]->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(3, $regionId);
        $this->assertSame('k', $capturedRequests[2]->getStartKey());
        $this->assertSame('z', $capturedRequests[2]->getEndKey());
    }

    // ========================================================================
    // Retry — budget exhaustion
    // ========================================================================

    public function testExecuteWithRetryExhaustsBudgetAndWrapsOriginalException(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $originalException = new TiKvException('StaleCommand');

        $this->grpc->method('call')
            ->willReturnCallback(
                static fn(string $addr, string $svc, string $method): object => match ($method) {
                    'KvGet' => throw $originalException,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $this->expectException(RetryBudgetExhaustedException::class);

        try {
            $txn = $this->createTransaction(['pessimistic' => false, 'maxBackoffMs' => 1]);
            $txn->get('key');
        } catch (RetryBudgetExhaustedException $e) {
            $this->assertSame($originalException, $e->getPrevious());
            throw $e;
        }
    }

    // ========================================================================
    // get() — read-set tracking is opt-in
    // ========================================================================

    public function testReadSetIsEmptyByDefaultAfterReads(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('some-value');
        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'KvGet' => $response,
            default => throw new \RuntimeException("Unexpected method: $method"),
        });

        $txn = $this->createTransaction(['pessimistic' => false]);

        self::assertSame('some-value', $txn->get('my-key'));
        self::assertSame([], $txn->getReadSet());
        self::assertSame(0, $txn->getReadSetCount());
        self::assertSame(0, $txn->getReadSetSize());
    }


    public function testGetPopulatesReadSet(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(false);
        $response->setValue('some-value');

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false, 'trackReadSet' => true]);
        $txn->get('my-key');

        $this->assertSame(['KvGet'], $methods);
        $this->assertArrayHasKey('my-key', $txn->getReadSet());
        $this->assertSame('some-value', $txn->getReadSet()['my-key']);

        $txn->clearReadSet();

        $this->assertSame([], $txn->getReadSet());
        $this->assertSame(0, $txn->getReadSetCount());
        $this->assertSame(0, $txn->getReadSetSize());
    }

    public function testGetPopulatesReadSetWithNullOnNotFound(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);

        $store = RegionFixtures::store();
        $this->pdClient->method('getStore')->willReturn($store);
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);

        $response = new GetResponse();
        $response->setNotFound(true);

        $methods = [];
        $this->grpc->method('call')->willReturnCallback(
            static function (string $addr, string $svc, string $method) use (&$methods, $response): object {
                $methods[] = $method;
                return match ($method) {
                    'KvGet' => $response,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false, 'trackReadSet' => true]);
        $result = $txn->get('missing');

        $this->assertSame(['KvGet'], $methods);
        $this->assertNull($result);
        $this->assertArrayHasKey('missing', $txn->getReadSet());
        $this->assertNull($txn->getReadSet()['missing']);
    }

    // ========================================================================
    // Pessimistic lock batching
    // ========================================================================

    public function testPessimisticLockBatchesMultipleKeysInSameRegion(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $lockResponse = new PessimisticLockResponse();
        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $lockRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                $lockResponse,
                $prewriteResponse,
                $commitResponse,
                &$lockRequests,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->set('k3', 'v3');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertCount(1, $lockRequests);
        $this->assertInstanceOf(PessimisticLockRequest::class, $lockRequests[0]);
        $keys = [];
        foreach ($lockRequests[0]->getMutations() as $mutation) {
            $keys[] = $mutation->getKey();
        }
        $this->assertSame(['k1', 'k2', 'k3'], $keys);
    }

    public function testPessimisticLockSendsSingleRpcPerRegion(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $lockResponse = new PessimisticLockResponse();
        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $lockRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                $lockResponse,
                $prewriteResponse,
                $commitResponse,
                &$lockRequests,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->set('k4', 'v4');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());

        // One lock RPC per region, each carrying only its own region's keys:
        // k1/k2 sit in region 1 and k4 in region 2.
        $this->assertCount(2, $lockRequests);
        // Region IDs are ints, not keys: $groupedByRegionId keeps the
        // KeyOrder sort rule (issue #900) out of this ksort.
        $groupedByRegionId = [];
        foreach ($lockRequests as $lockRequest) {
            $this->assertInstanceOf(PessimisticLockRequest::class, $lockRequest);
            $context = $lockRequest->getContext();
            $this->assertNotNull($context);
            $keys = [];
            foreach ($lockRequest->getMutations() as $mutation) {
                $keys[] = $mutation->getKey();
            }
            sort($keys, SORT_STRING);
            $groupedByRegionId[$context->getRegionId()] = $keys;
        }
        ksort($groupedByRegionId);
        $this->assertSame([1 => ['k1', 'k2'], 2 => ['k4']], $groupedByRegionId);
    }

    public function testPessimisticLockSetsIsFirstLockTrueOnFirstBatchOnly(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getTimestamp')->willReturn(4000);

        $lockResponse = new PessimisticLockResponse();
        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $capturedRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                $lockResponse,
                $prewriteResponse,
                $commitResponse,
                &$capturedRequests,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $capturedRequests[] = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->set('k4', 'v4');
        $txn->commit();

        $this->assertCount(2, $capturedRequests);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $capturedRequests[0]);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $capturedRequests[1]);
        $this->assertTrue($capturedRequests[0]->getIsFirstLock());
        $this->assertFalse($capturedRequests[1]->getIsFirstLock());
    }

    public function testPessimisticLockBatchSendsAllMutationsInSingleRequest(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(5000);

        $lockResponse = new PessimisticLockResponse();
        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                $lockResponse,
                $prewriteResponse,
                $commitResponse,
                &$capturedRequest,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->set('k3', 'v3');
        $txn->commit();

        $this->assertNotNull($capturedRequest);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $capturedRequest);
        $this->assertCount(3, $capturedRequest->getMutations());
    }

    public function testPessimisticLockDeduplicatesKeys(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(6000);

        $lockResponse = new PessimisticLockResponse();
        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request
            ) use (
                $lockResponse,
                $prewriteResponse,
                $commitResponse,
                &$capturedRequest,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $capturedRequest = $request;
                }
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->delete('k1');
        $txn->set('k1', 'v2');
        $txn->commit();

        $this->assertNotNull($capturedRequest);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $capturedRequest);
        $this->assertCount(1, $capturedRequest->getMutations());
    }

    // ========================================================================
    // 2PC commit ordering and retry (issue #76)
    // ========================================================================

    /**
     * Primary key's region must be committed before any secondary region.
     * TiKV rejects secondary commits that arrive before the primary's
     * commit, leaving the transaction half-committed.  See issue #76.
     */
    public function testCommitPrimaryRegionCommittedBeforeSecondaries(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getTimestamp')->willReturn(5000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        // Capture commit keys per region in invocation order.
        $commitsByRegion = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$commitsByRegion,
                $prewriteResponse,
                $commitResponse,
            ): object {
                if ($method === 'KvCommit' && $request instanceof \CrazyGoat\Proto\Kvrpcpb\CommitRequest) {
                    $context = $request->getContext();
                    $regionId = $context?->getRegionId() ?? -1;
                    $commitsByRegion[] = ['regionId' => $regionId, 'keys' => iterator_to_array($request->getKeys())];
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1'); // primary, in region1
        $txn->set('k2', 'v2'); // primary region1
        $txn->set('k4', 'v4'); // secondary, in region2
        $txn->commit();

        // Primary region (1) must commit first; secondary region (2) after.
        $this->assertCount(2, $commitsByRegion);
        $this->assertSame(1, $commitsByRegion[0]['regionId']);
        $this->assertSame(2, $commitsByRegion[1]['regionId']);
        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
    }

    /**
     * Transient gRPC errors on a SECONDARY commit must be retried by the
     * retry executor (commits are idempotent).  Issue #76: previously a
     * transient secondary error threw after the primary commit, leaving
     * the txn half-committed with no retry.
     */
    public function testCommitSecondaryRegionTransientErrorIsRetriedNotFatal(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getTimestamp')->willReturn(6000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('NotLeader');

        // Fail the FIRST commit on region 2, then succeed.
        $region2CallCount = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$region2CallCount,
                $regionError,
                $prewriteResponse,
                $commitResponse,
            ): object {
                if ($method === 'KvCommit' && $request instanceof \CrazyGoat\Proto\Kvrpcpb\CommitRequest) {
                    $context = $request->getContext();
                    $regionId = $context?->getRegionId() ?? -1;
                    if ($regionId === 2) {
                        $region2CallCount++;
                        if ($region2CallCount === 1) {
                            $resp = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();
                            $resp->setRegionError($regionError);
                            return $resp;
                        }
                    }
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k4', 'v4');
        $txn->commit();

        // The secondary region was retried and eventually committed.
        $this->assertGreaterThanOrEqual(2, $region2CallCount);
        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
    }

    /**
     * Status must be set to Committed if commit returns successfully.
     * Even if secondary commits later fail, the transaction itself is
     * irrevocably committed in TiKV after primary succeeds (commits are
     * idempotent; the retry executor will retry on transient errors).
     *
     * Issue #76 AC: "status set Committed after primary success".
     */
    public function testCommitMarksStatusCommittedOnSuccessfulCommit(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getTimestamp')->willReturn(7000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvPrewrite' => $prewriteResponse,
                'KvCommit' => $commitResponse,
                default => throw new \RuntimeException("Unexpected method: $method"),
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k4', 'v4');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
    }

    /**
     * Bad region errors on the PRIMARY commit must NOT be retried (we
     * could lose the commitTs). The error must propagate up.
     */
    public function testCommitPrimaryRegionErrorIsNotRetriedAndPropagates(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(8000);

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('region not found');

        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();
        $commitResponse->setRegionError($regionError);

        $commitCallCount = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$commitCallCount,
                $prewriteResponse,
                $commitResponse,
            ): object {
                if ($method === 'KvCommit') {
                    $commitCallCount++;
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected RegionException to propagate from primary commit');
        } catch (RegionException) {
            // Expected: error does NOT retry, error propagates.
        }

        // The primary commit must have been attempted exactly once — no retry
        // because re-trying would invalidate the commitTs captured at the
        // start of the commit phase.
        $this->assertSame(1, $commitCallCount);
        $this->assertSame(TransactionStatus::Active, $txn->getStatus());
    }

    /**
     * A second commit() after a failed commit phase must reuse the stored
     * commit timestamp instead of minting a new one, so a single
     * transaction is never committed at two different timestamps.
     *
     * Issue #217 / TXN-12 AC: two commit() calls result in exactly one
     * PdClient::getTimestamp() call for the commit phase.
     */
    public function testCommitRetryReusesCommitTimestampAfterSecondaryFailure(): void
    {
        $region1 = $this->makeRegion(1, '', 'k3');
        $region2 = $this->makeRegion(2, 'k3', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => KeyOrder::lt($key, 'k3') ? $region1 : $region2,
        );
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);

        // Mint a fresh ts per call so a second mint would be detectable.
        $timestampCalls = 0;
        $this->pdClient->method('getTimestamp')->willReturnCallback(function () use (&$timestampCalls): int {
            $timestampCalls++;
            return 9000 + $timestampCalls;
        });

        $prewriteResponse = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
        $commitResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();

        // The secondary region commit fails with a commit-phase key error.
        // Issue #215 (TXN-10): this must NOT fail commit() — the primary is
        // already committed, so the transaction is durable. The single
        // timestamp minted for the primary commit must still be the commit
        // version on the wire for every region.
        $secondaryCommitFailed = false;
        $commitVersions = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                mixed $request,
            ) use (
                &$secondaryCommitFailed,
                &$commitVersions,
                $prewriteResponse,
                $commitResponse,
            ): object {
                if ($method === 'KvCommit' && $request instanceof \CrazyGoat\Proto\Kvrpcpb\CommitRequest) {
                    $context = $request->getContext();
                    $regionId = $context?->getRegionId() ?? -1;
                    $commitVersions[$regionId] = $request->getCommitVersion();
                    if ($regionId === 2 && !$secondaryCommitFailed) {
                        $secondaryCommitFailed = true;
                        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\CommitResponse();
                        $keyError = new KeyError();
                        $keyError->setRetryable('simulated commit failure');
                        $errorResponse->setError($keyError);
                        return $errorResponse;
                    }
                }
                return match ($method) {
                    'KvPrewrite' => $prewriteResponse,
                    'KvCommit' => $commitResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k4', 'v4');

        // The secondary commit failure is logged and swallowed (issue #215).
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        // Exactly one PD timestamp for the whole transaction: the failed
        // secondary region did not trigger a re-mint.
        $this->assertSame(1, $timestampCalls);
        $this->assertSame(9001, $txn->getCommitTs());
        // The primary used the same ts (the secondary request that failed is
        // recorded here too, proving no retry re-minted the timestamp).
        foreach ($commitVersions as $commitTs) {
            $this->assertSame(9001, $commitTs);
        }
    }

    public function testPessimisticRollbackUsesMaxForUpdateTsNotStartTs(): void
    {
        $capturedRollbackForUpdateTs = null;
        $lockCallCount = 0;

        // Set up grpc mock first so Transaction captures it.
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->shimCallAsync($this->grpc);
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                ?\Google\Protobuf\Internal\Message $request = null,
            ) use (
                &$capturedRollbackForUpdateTs,
                &$lockCallCount,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockCallCount++;
                    return new PessimisticLockResponse();
                }
                if (
                    $method === 'KVPessimisticRollback'
                    && $request instanceof \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest
                ) {
                    $capturedRollbackForUpdateTs = $request->getForUpdateTs();
                    return new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse();
                }
                if ($method === 'KvPrewrite') {
                    // Simulate a prewrite failure: return a lock conflict that cannot be resolved
                    // so the commit throws and triggers rollback via __destruct.
                    $response = new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse();
                    $keyError = new \CrazyGoat\Proto\Kvrpcpb\KeyError();
                    $keyError->setRetryable('simulated prewrite failure');
                    $response->setErrors([$keyError]);
                    return $response;
                }
                if ($method === 'KvBatchRollback') {
                    return new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
                }
                return match ($method) {
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        // Return a fresh timestamp (5000) that differs from startTs (1000).
        $this->pdClient->method('getTimestamp')->willReturn(5000);

        // Recreate resolver and lock resolver with the new grpc mock.
        $this->regionResolver = new RegionResolver($this->pdClient, $this->regionCache);
        $this->lockResolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            1000, // matches the transaction startTs below
        );

        $txn = $this->createTransaction([
            'pessimistic' => true,
            'startTs' => 1000,
        ]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');

        // Commit will: (1) acquire pessimistic locks (sets maxForUpdateTs=5000),
        // (2) fail during prewrite, (3) propagate TransactionConflictException.
        try {
            $txn->commit();
        } catch (\CrazyGoat\TiKV\Client\TxnKv\Exception\TransactionConflictException) {
            // Expected: prewrite failure.
        }

        // Explicitly trigger rollback — this is what __destruct would do.
        // After a failed commit the state is still Active, so rollback proceeds.
        $txn->rollback();

        $this->assertGreaterThanOrEqual(1, $lockCallCount, 'Pessimistic locks should have been acquired');
        $this->assertNotNull($capturedRollbackForUpdateTs, 'PessimisticRollbackRequest was not captured');
        // The forUpdateTs must be the fresh PD timestamp (5000), not startTs (1000).
        $this->assertSame(5000, $capturedRollbackForUpdateTs);
    }

    // ========================================================================
    // Pessimistic lock: the resolveLock TTL wait is charged to $elapsedMs (#470)
    // ========================================================================

    public function testPessimisticLockChargesLockWaitToBudget(): void
    {
        // maxBackoffMs = 100: the first locked response triggers resolveLock,
        // whose TTL wait must be charged to $elapsedMs. With the charge the
        // loop exits via the budget guard after ~one resolve; without it
        // (old behaviour) the wait was invisible to the budget.
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $rawKey = 'budget-key-470';
        $lockInfo = new LockInfo();
        $lockInfo->setKey($rawKey);
        $lockInfo->setPrimaryLock($rawKey);
        $lockInfo->setLockVersion(1000);

        $keyError = new KeyError();
        $keyError->setLocked($lockInfo);

        $lockResponse = new PessimisticLockResponse();
        $lockResponse->setErrors([$keyError]);

        $stillActiveStatus = new \CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse();
        $stillActiveStatus->setCommitVersion(0);
        // A 20 s TTL equals the default maxBackoffMs cap: without the #470
        // cap-by-deadline this resolve slept the FULL ttl uncharged.
        $stillActiveStatus->setLockTtl(20000);
        $stillActiveStatus->setAction(\CrazyGoat\Proto\Kvrpcpb\Action::NoAction);

        $resolveLockResponse = new \CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse();

        $lockAttempts = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method
            ) use (
                &$lockAttempts,
                $lockResponse,
                $stillActiveStatus,
                $resolveLockResponse,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockAttempts++;
                }
                return match ($method) {
                    'KvPessimisticLock' => $lockResponse,
                    // Active lock with a 500 ms TTL: resolveLock waits (capped
                    // by the remaining 100 ms budget passed by the committer)
                    // before resolving as rolled back.
                    'KvCheckTxnStatus' => $stillActiveStatus,
                    'KvResolveLock' => $resolveLockResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true, 'maxBackoffMs' => 100]);
        $txn->set($rawKey, 'value');

        $startMs = microtime(true) * 1000;
        try {
            $txn->commit();
            $this->fail('Expected LockWaitTimeoutException was not thrown');
        } catch (LockWaitTimeoutException $e) {
            $this->assertSame(100, $e->getTimeoutMs());
            $this->assertStringNotContainsString($rawKey, $e->getMessage());
        }
        $elapsedMs = (microtime(true) * 1000) - $startMs;

        // The 20 s TTL wait must be capped by the remaining budget (<= 100 ms)
        // and charged to it; the whole commit fails in well under a second.
        // Without #470 the uncharged sleep alone took ~20 s per encounter.
        $this->assertLessThan(2500, $elapsedMs, 'Lock wait must be capped + charged, not silently stretch the budget');

        // The charged wait ends the loop quickly: at most one extra lock
        // attempt after the first resolve. Without the #470 cap+charge, this
        // single encounter slept ~20 s uncharged before the loop exited via
        // the while condition — caught above by the timing assertion.
        $this->assertLessThanOrEqual(2, $lockAttempts);
    }

    public function testPessimisticLockRetriesEpochNotMatchWithReResolvedRegion(): void
    {
        // Issue #500: a RegionException (EpochNotMatch) from the pessimistic
        // lock RPC used to escape pessimisticLockBatch() uncaught and abort
        // the whole transaction. It must instead invalidate the stale region
        // (RegionErrorHandler::check) and retry with a fresh resolution.
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        $freshRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: '',
            peers: [],
        );

        // First attempt uses the region batchResolveRegions() scanned (the
        // cache starts empty); the retry re-resolves with a cache miss —
        // RegionErrorHandler::check() invalidated the stale region — and PD
        // returns the fresh one. Modelled by cache state, not by getByKey()
        // call order (issue #288).
        $cache = $this->stubStatefulRegionCache();
        $this->regionCache->method('invalidate')->willReturnCallback($cache->invalidate(...));
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($freshRegion);
        $this->pdClient->method('scanRegions')->willReturn([$staleRegion]);
        $this->pdClient->method('getTimestamp')->willReturnOnConsecutiveCalls(3000, 4000);

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('EpochNotMatch');
        $regionError->setEpochNotMatch(new \CrazyGoat\Proto\Errorpb\EpochNotMatch());

        $staleResponse = new PessimisticLockResponse();
        $staleResponse->setRegionError($regionError);
        $okResponse = new PessimisticLockResponse();

        $lockRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$lockRequests,
                $staleResponse,
                $okResponse,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                    return count($lockRequests) === 1 ? $staleResponse : $okResponse;
                }
                return match ($method) {
                    'KvPrewrite' => new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse(),
                    'KvCommit' => new \CrazyGoat\Proto\Kvrpcpb\CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->commit();

        // The transaction must commit — the region error was retried, not fatal.
        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertCount(2, $lockRequests);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $lockRequests[0]);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $lockRequests[1]);
        $this->assertSame(3000, $lockRequests[0]->getForUpdateTs());
        $this->assertSame(3000, $lockRequests[1]->getForUpdateTs());

        // The retried request must carry the FRESH epoch (version 5), not the
        // stale one captured before the loop (the #267 stale-capture class).
        $retriedRequest = $lockRequests[1];
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $retriedRequest);
        $retriedContext = $retriedRequest->getContext();
        $this->assertNotNull($retriedContext);
        $this->assertSame(1, $retriedContext->getRegionId());
        $this->assertNotNull($retriedContext->getRegionEpoch());
        $this->assertSame(5, $retriedContext->getRegionEpoch()->getVersion());
    }

    public function testPessimisticLockRetriesNotLeaderWithReResolvedRegion(): void
    {
        // Issue #500: a NotLeader-carrying region error must invalidate the
        // stale leader and retry against the re-resolved region instead of
        // aborting the transaction.
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        $freshRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 2,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );

        // First attempt uses the region batchResolveRegions() scanned (the
        // cache starts empty); check() invalidates it on the NotLeader error,
        // so the retry re-resolves with a cache miss and PD returns the fresh
        // region on the hinted store. Modelled by cache state, not by
        // getByKey() call order (issue #288).
        $cache = $this->stubStatefulRegionCache();
        $this->regionCache->method('invalidate')->willReturnCallback($cache->invalidate(...));
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($freshRegion);
        $this->pdClient->method('scanRegions')->willReturn([$staleRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $notLeader = new \CrazyGoat\Proto\Errorpb\NotLeader();
        $notLeader->setRegionId(1);
        $leader = new \CrazyGoat\Proto\Metapb\Peer();
        $leader->setStoreId(2);
        $notLeader->setLeader($leader);
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('not leader');
        $regionError->setNotLeader($notLeader);

        $staleResponse = new PessimisticLockResponse();
        $staleResponse->setRegionError($regionError);
        $okResponse = new PessimisticLockResponse();

        $invalidatedRegionIds = [];
        $this->regionCache->method('invalidate')
            ->willReturnCallback(static function (int $regionId) use (&$invalidatedRegionIds): void {
                $invalidatedRegionIds[] = $regionId;
            });

        $lockRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$lockRequests,
                $staleResponse,
                $okResponse,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                    return count($lockRequests) === 1 ? $staleResponse : $okResponse;
                }
                return match ($method) {
                    'KvPrewrite' => new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse(),
                    'KvCommit' => new \CrazyGoat\Proto\Kvrpcpb\CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertCount(2, $lockRequests);

        // check() (no retry executor owns this site) must have invalidated
        // the NotLeader-carrying region before the retry.
        $this->assertContains(1, $invalidatedRegionIds);

        // The retried request must target the hinted NEW leader (store 2).
        $retriedRequest = $lockRequests[1];
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $retriedRequest);
        $retriedContext = $retriedRequest->getContext();
        $this->assertNotNull($retriedContext);
        $this->assertNotNull($retriedContext->getPeer());
        $this->assertSame(2, $retriedContext->getPeer()->getStoreId());
    }

    public function testPessimisticLockThrowsRegionExceptionWhenRegionErrorsExhaustBudget(): void
    {
        // Issue #500: when region errors persist until the retry budget runs
        // out, the transaction fails with the RegionException itself — not
        // LockWaitTimeoutException (no lock conflict was ever reported).
        $region = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );

        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('EpochNotMatch');
        $regionError->setEpochNotMatch(new \CrazyGoat\Proto\Errorpb\EpochNotMatch());

        $staleResponse = new PessimisticLockResponse();
        $staleResponse->setRegionError($regionError);

        $this->grpc->method('call')
            ->willReturnCallback(static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvPessimisticLock' => $staleResponse,
                default => throw new \RuntimeException("Unexpected method: $method"),
            });

        $txn = $this->createTransaction(['pessimistic' => true, 'maxBackoffMs' => 100]);
        $txn->set('k1', 'v1');

        try {
            $txn->commit();
            $this->fail('Expected RegionException was not thrown');
        } catch (RegionException $e) {
            $this->assertStringContainsString('EpochNotMatch', $e->getMessage());
        }
    }

    public function testPessimisticLockRegroupsKeysAfterRegionSplit(): void
    {
        // Issue #503: if the region splits while the pessimistic lock is
        // being retried, the re-resolved region no longer covers the whole
        // key group. Before the fix the server kept returning region errors
        // until the retry budget was exhausted and the transaction failed
        // with the last RegionException. The group must instead be
        // re-grouped against the fresh region layout and locked per-region.
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        // After the split: region 1 covers ['', 'k2'), region 2 ['k2', '']
        $splitRegion1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: 'k2',
            peers: [],
        );
        $splitRegion2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: 'k2',
            endKey: '',
            peers: [],
        );

        // Always miss the cache: every re-resolve goes to PD.
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::gte($key, 'k2') ? $splitRegion2 : $splitRegion1,
        );
        // First scanRegions (initial grouping): pre-split region covering
        // both keys. Second scanRegions (re-group after the split): the
        // two split regions.
        $this->pdClient->method('scanRegions')
            ->willReturnOnConsecutiveCalls(
                [$staleRegion],
                [$splitRegion1, $splitRegion2],
                [$splitRegion1, $splitRegion2],
                [$splitRegion1, $splitRegion2],
            );
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('EpochNotMatch');
        $regionError->setEpochNotMatch(new \CrazyGoat\Proto\Errorpb\EpochNotMatch());

        $staleResponse = new PessimisticLockResponse();
        $staleResponse->setRegionError($regionError);
        $okResponse = new PessimisticLockResponse();

        $lockRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$lockRequests,
                $staleResponse,
                $okResponse,
            ): object {
                if ($method === 'KvPessimisticLock') {
                    $lockRequests[] = $request;
                    return count($lockRequests) === 1 ? $staleResponse : $okResponse;
                }
                return match ($method) {
                    'KvPrewrite' => new \CrazyGoat\Proto\Kvrpcpb\PrewriteResponse(),
                    'KvCommit' => new \CrazyGoat\Proto\Kvrpcpb\CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        // 3 lock RPCs: the failed pre-split attempt (both keys in region 1),
        // then one per split region after the re-group.
        $this->assertCount(3, $lockRequests);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $lockRequests[0]);
        $this->assertCount(2, $lockRequests[0]->getMutations());

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $lockRequests[1]);
        $this->assertSame(1, $lockRequests[1]->getContext()?->getRegionId());
        $this->assertCount(1, $lockRequests[1]->getMutations());
        $this->assertSame('k1', $lockRequests[1]->getMutations()[0]->getKey());

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest::class, $lockRequests[2]);
        $this->assertSame(2, $lockRequests[2]->getContext()?->getRegionId());
        $this->assertCount(1, $lockRequests[2]->getMutations());
        $this->assertSame('k2', $lockRequests[2]->getMutations()[0]->getKey());
    }

    public function testPessimisticLockGivesUpAfterTooManyRegroups(): void
    {
        // Issue #503 review: each re-group restores a fresh retry budget;
        // without a cap a pathological repeated split could retry forever.
        // A PD that always answers with a region that does not cover the
        // key group must exhaust the re-group cap and fail the transaction.
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        // Inconsistent answer: claims to cover ''..'k2', which does not
        // contain the whole key group ('k1' and 'k3') while still containing the
        // first key 'k1' (issue #253 rejects a region that misses it) —
        // every re-resolve fails the coverage check.
        $neverCovering = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: 'k2',
            peers: [],
        );

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($neverCovering);
        $this->pdClient->method('scanRegions')->willReturn([$staleRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('EpochNotMatch');
        $regionError->setEpochNotMatch(new \CrazyGoat\Proto\Errorpb\EpochNotMatch());

        $staleResponse = new PessimisticLockResponse();
        $staleResponse->setRegionError($regionError);

        $lockAttempts = 0;
        $this->grpc->method('call')
            ->willReturnCallback(static function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$lockAttempts,
                $staleResponse,
            ): object {
                $lockAttempts++;
                return match ($method) {
                    'KvPessimisticLock' => $staleResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k3', 'v3');

        try {
            $txn->commit();
            $this->fail('Expected RegionException was not thrown');
        } catch (RegionException $e) {
            $this->assertStringContainsString('EpochNotMatch', $e->getMessage());
        }

        // 1 initial attempt + 2 attempts per re-group cycle, capped at 10
        // re-groups — not an unbounded retry loop.
        $this->assertLessThanOrEqual(25, $lockAttempts);
    }

    public function testBatchRollbackRetriesEpochNotMatchWithReResolvedRegion(): void
    {
        // Issue #502: a RegionException (EpochNotMatch) from KvBatchRollback
        // must not burn the whole attempt cap against the stale region
        // captured by groupStringsByRegion() — the retry closure has to
        // re-resolve (the #267/#500 stale-capture class).
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        $freshRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: '',
            peers: [],
        );

        // Consecutive getByKey calls: (1) closure attempt 1 region
        // resolution, (2) RetryExecutor invalidation lookup, (3) closure
        // attempt 2 resolution — null on the third models the cache
        // invalidation, so PD serves the fresh region.
        $this->regionCache->method('getByKey')
            ->willReturnOnConsecutiveCalls($staleRegion, $staleRegion, null, $freshRegion, $freshRegion);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($freshRegion);
        $this->pdClient->method('scanRegions')->willReturn([$staleRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('EpochNotMatch');
        $regionError->setEpochNotMatch(new \CrazyGoat\Proto\Errorpb\EpochNotMatch());

        $staleResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $staleResponse->setRegionError($regionError);
        $okResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();

        $rollbackRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$rollbackRequests,
                $staleResponse,
                $okResponse,
            ): object {
                $rollbackRequests[] = $request;
                return match ($method) {
                    'KvBatchRollback' => count($rollbackRequests) === 1 ? $staleResponse : $okResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->rollback();

        // The rollback must succeed — the region error was retried, not fatal.
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertCount(2, $rollbackRequests);

        // The retried request must carry the FRESH epoch (version 5), not the
        // stale one captured before the retry loop.
        $retriedRequest = $rollbackRequests[1];
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $retriedRequest);
        $retriedContext = $retriedRequest->getContext();
        $this->assertNotNull($retriedContext);
        $this->assertSame(1, $retriedContext->getRegionId());
        $this->assertNotNull($retriedContext->getRegionEpoch());
        $this->assertSame(5, $retriedContext->getRegionEpoch()->getVersion());
    }

    public function testPessimisticRollbackRetriesEpochNotMatchWithReResolvedRegion(): void
    {
        // Issue #502: a RegionException (EpochNotMatch) from
        // KVPessimisticRollback must not burn the whole attempt cap against
        // the stale region captured by groupStringsByRegion() — the retry
        // closure has to re-resolve (the #267/#500 stale-capture class).
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        $freshRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: '',
            peers: [],
        );

        // The cache starts out holding the stale region, which
        // pessimisticRollbackAll resolves for its first attempt. The
        // EpochNotMatch error invalidates it, so attempt 2 misses and resolves
        // through PD (getRegion → the fresh epoch). Modelled by cache state,
        // not by getByKey() call order (issue #288).
        $cache = $this->stubStatefulRegionCache([$staleRegion]);
        $this->regionCache->method('invalidate')->willReturnCallback($cache->invalidate(...));
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($freshRegion);
        $this->pdClient->method('scanRegions')->willReturn([$staleRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('EpochNotMatch');
        $regionError->setEpochNotMatch(new \CrazyGoat\Proto\Errorpb\EpochNotMatch());

        $staleResponse = new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse();
        $staleResponse->setRegionError($regionError);
        $okResponse = new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse();

        $rollbackRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$rollbackRequests,
                $staleResponse,
                $okResponse,
            ): object {
                if ($method === 'KVPessimisticRollback') {
                    $rollbackRequests[] = $request;
                    return count($rollbackRequests) === 1 ? $staleResponse : $okResponse;
                }
                return match ($method) {
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->rollback();

        // The rollback must succeed — the region error was retried, not fatal.
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertCount(2, $rollbackRequests);

        // The retried request must carry the FRESH epoch (version 5), not the
        // stale one captured before the retry loop.
        $retriedRequest = $rollbackRequests[1];
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class, $retriedRequest);
        $retriedContext = $retriedRequest->getContext();
        $this->assertNotNull($retriedContext);
        $this->assertSame(1, $retriedContext->getRegionId());
        $this->assertNotNull($retriedContext->getRegionEpoch());
        $this->assertSame(5, $retriedContext->getRegionEpoch()->getVersion());
    }

    public function testBatchRollbackRegroupsKeysAfterRegionSplit(): void
    {
        // Issue #505: after a region split the re-resolved region no longer
        // covers the whole key group; before the fix the server kept
        // returning region errors until the retry budget was exhausted. The
        // group must instead be re-grouped against the fresh region layout
        // and rolled back per-region.
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        // After the split: region 1 covers ['', 'k2'), region 2 ['k2', '']
        $splitRegion1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: 'k2',
            peers: [],
        );
        $splitRegion2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: 'k2',
            endKey: '',
            peers: [],
        );

        // Always miss the cache: every resolve goes to PD.
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::gte($key, 'k2') ? $splitRegion2 : $splitRegion1,
        );
        // First scanRegions (initial grouping): pre-split region covering
        // both keys. Second scanRegions (re-group after the split): the two
        // split regions.
        $this->pdClient->method('scanRegions')
            ->willReturnOnConsecutiveCalls(
                [$staleRegion],
                [$splitRegion1, $splitRegion2],
                [$splitRegion1, $splitRegion2],
                [$splitRegion1, $splitRegion2],
            );
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $rollbackRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$rollbackRequests,
            ): object {
                $rollbackRequests[] = $request;
                return match ($method) {
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        // 2 rollback RPCs: one per split region after the re-group.
        $this->assertCount(2, $rollbackRequests);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $rollbackRequests[0]);
        $this->assertSame(1, $rollbackRequests[0]->getContext()?->getRegionId());
        $this->assertCount(1, $rollbackRequests[0]->getKeys());
        $this->assertSame('k1', $rollbackRequests[0]->getKeys()[0]);

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $rollbackRequests[1]);
        $this->assertSame(2, $rollbackRequests[1]->getContext()?->getRegionId());
        $this->assertCount(1, $rollbackRequests[1]->getKeys());
        $this->assertSame('k2', $rollbackRequests[1]->getKeys()[0]);
    }

    public function testBatchRollbackGivesUpAfterTooManyRegroups(): void
    {
        // Issue #505 review: each re-group restores a fresh retry budget;
        // without a cap a pathological repeated split could retry forever.
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        // Inconsistent answer: claims to cover ''..'k2', which does not
        // contain the whole key group ('k1' and 'k3') while still containing the
        // first key 'k1' (issue #253 rejects a region that misses it) —
        // every resolve fails the coverage check.
        $neverCovering = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: 'k2',
            peers: [],
        );

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($neverCovering);
        $this->pdClient->method('scanRegions')->willReturn([$staleRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $this->grpc->method('call')
            ->willReturnCallback(
                static fn(string $addr, string $svc, string $method): object => match ($method) {
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('k1', 'v1');
        $txn->set('k3', 'v3');

        try {
            $txn->rollback();
            $this->fail('Expected RegionException was not thrown');
        } catch (\CrazyGoat\TiKV\Client\Exception\RegionException $e) {
            $this->assertStringContainsString(
                'Region split repeatedly invalidated the rollback group',
                $e->getMessage(),
            );
        }
    }

    public function testPessimisticRollbackRegroupsKeysAfterRegionSplit(): void
    {
        // Issue #505: the same split-regroup recovery as batchRollback(),
        // exercised through pessimisticRollbackAll().
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        $splitRegion1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: 'k2',
            peers: [],
        );
        $splitRegion2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: 'k2',
            endKey: '',
            peers: [],
        );

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::gte($key, 'k2') ? $splitRegion2 : $splitRegion1,
        );
        $this->pdClient->method('scanRegions')
            ->willReturnOnConsecutiveCalls(
                [$staleRegion],
                [$splitRegion1, $splitRegion2],
                [$splitRegion1, $splitRegion2],
                [$splitRegion1, $splitRegion2],
            );
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $rollbackRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$rollbackRequests,
            ): object {
                if ($method === 'KVPessimisticRollback') {
                    $rollbackRequests[] = $request;
                    return new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse();
                }
                return match ($method) {
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        // 2 pessimistic rollback RPCs: one per split region after the
        // re-group.
        $this->assertCount(2, $rollbackRequests);
        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class, $rollbackRequests[0]);
        $this->assertSame(1, $rollbackRequests[0]->getContext()?->getRegionId());
        $this->assertCount(1, $rollbackRequests[0]->getKeys());
        $this->assertSame('k1', $rollbackRequests[0]->getKeys()[0]);

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class, $rollbackRequests[1]);
        $this->assertSame(2, $rollbackRequests[1]->getContext()?->getRegionId());
        $this->assertCount(1, $rollbackRequests[1]->getKeys());
        $this->assertSame('k2', $rollbackRequests[1]->getKeys()[0]);
    }

    public function testBatchRollbackRegroupsOnlyTheSignallingSubBatchAndLaterOnes(): void
    {
        // Issue #791: with several sub-batches per region the re-group must
        // re-send only the signalling sub-batch and the calls dispatched after
        // it. The earlier, already-sent sub-batch of the same region must not
        // be duplicated, and the lookup must use dispatch order rather than
        // the old region-ID key.
        [$staleRegion, $splitRegion1, $splitRegion2] = $this->splitAtK4Regions();

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::gte($key, 'k4') ? $splitRegion2 : $splitRegion1,
        );
        // The initial grouping resolves the pre-split region; every later
        // grouping (the re-group) sees the two split regions.
        $scanCalls = 0;
        $this->pdClient->method('scanRegions')->willReturnCallback(
            static function () use (&$scanCalls, $staleRegion, $splitRegion1, $splitRegion2): array {
                $scanCalls++;
                return $scanCalls === 1 ? [$staleRegion] : [$splitRegion1, $splitRegion2];
            },
        );
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $rollbackRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$rollbackRequests,
            ): object {
                if ($method === 'KvBatchRollback') {
                    $rollbackRequests[] = $request;
                }
                return match ($method) {
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false, 'maxTxnBatchCount' => 2]);
        foreach (['k1', 'k2', 'k3', 'k4'] as $index => $key) {
            $txn->set($key, 'v' . $index);
        }
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        // Fan-out 1 sends [k1, k2] and the [k3, k4] call signals the split.
        // The re-group sends [k3] (region 1) and [k4] (region 2), so the
        // already-sent [k1, k2] is not repeated.
        $this->assertCount(3, $rollbackRequests);

        $sentKeys = [];
        foreach ($rollbackRequests as $request) {
            $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $request);
            foreach ($request->getKeys() as $key) {
                $sentKeys[] = $key;
            }
        }
        $this->assertSame(['k1', 'k2', 'k3', 'k4'], $sentKeys);

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $rollbackRequests[0]);
        $this->assertSame(1, $rollbackRequests[0]->getContext()?->getRegionId());
        $this->assertSame(['k1', 'k2'], iterator_to_array($rollbackRequests[0]->getKeys()));

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $rollbackRequests[1]);
        $this->assertSame(1, $rollbackRequests[1]->getContext()?->getRegionId());
        $this->assertSame(['k3'], iterator_to_array($rollbackRequests[1]->getKeys()));

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest::class, $rollbackRequests[2]);
        $this->assertSame(2, $rollbackRequests[2]->getContext()?->getRegionId());
        $this->assertSame(['k4'], iterator_to_array($rollbackRequests[2]->getKeys()));
    }

    public function testPessimisticRollbackRegroupsOnlyTheSignallingSubBatchAndLaterOnes(): void
    {
        // Issue #791: the same sub-batch-scoped re-group through
        // pessimisticRollbackAll().
        [$staleRegion, $splitRegion1, $splitRegion2] = $this->splitAtK4Regions();

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::gte($key, 'k4') ? $splitRegion2 : $splitRegion1,
        );
        $scanCalls = 0;
        $this->pdClient->method('scanRegions')->willReturnCallback(
            static function () use (&$scanCalls, $staleRegion, $splitRegion1, $splitRegion2): array {
                $scanCalls++;
                return $scanCalls === 1 ? [$staleRegion] : [$splitRegion1, $splitRegion2];
            },
        );
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $rollbackRequests = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
                object $request,
            ) use (
                &$rollbackRequests,
            ): object {
                if ($method === 'KVPessimisticRollback') {
                    $rollbackRequests[] = $request;
                }
                return match ($method) {
                    'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true, 'maxTxnBatchCount' => 2]);
        foreach (['k1', 'k2', 'k3', 'k4'] as $index => $key) {
            $txn->set($key, 'v' . $index);
        }
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        // Same partition as the batch-rollback test: [k1, k2] then the
        // re-grouped [k3] and [k4].
        $this->assertCount(3, $rollbackRequests);

        $sentKeys = [];
        foreach ($rollbackRequests as $request) {
            $this->assertInstanceOf(
                \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class,
                $request,
            );
            foreach ($request->getKeys() as $key) {
                $sentKeys[] = $key;
            }
        }
        $this->assertSame(['k1', 'k2', 'k3', 'k4'], $sentKeys);

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class, $rollbackRequests[0]);
        $this->assertSame(1, $rollbackRequests[0]->getContext()?->getRegionId());
        $this->assertSame(['k1', 'k2'], iterator_to_array($rollbackRequests[0]->getKeys()));

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class, $rollbackRequests[1]);
        $this->assertSame(1, $rollbackRequests[1]->getContext()?->getRegionId());
        $this->assertSame(['k3'], iterator_to_array($rollbackRequests[1]->getKeys()));

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest::class, $rollbackRequests[2]);
        $this->assertSame(2, $rollbackRequests[2]->getContext()?->getRegionId());
        $this->assertSame(['k4'], iterator_to_array($rollbackRequests[2]->getKeys()));
    }

    public function testPessimisticRollbackGivesUpAfterTooManyRegroups(): void
    {
        // Issue #505: the regroup cap applies to pessimisticRollbackAll()
        // too.
        $staleRegion = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [],
        );
        $neverCovering = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 5,
            startKey: '',
            endKey: 'k2',
            peers: [],
        );

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($neverCovering);
        $this->pdClient->method('scanRegions')->willReturn([$staleRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);

        $this->grpc->method('call')
            ->willReturnCallback(static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KVPessimisticRollback' => new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k3', 'v3');

        try {
            $txn->rollback();
            $this->fail('Expected RegionException was not thrown');
        } catch (\CrazyGoat\TiKV\Client\Exception\RegionException $e) {
            $this->assertStringContainsString(
                'Region split repeatedly invalidated the rollback group',
                $e->getMessage(),
            );
        }
    }

    // ========================================================================
    // handleRollbackError() — key errors returned inside rollback responses
    // (issue #333, TEST-13)
    // ========================================================================

    private function setUpRollbackRegionMocking(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->testRegion);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($this->testRegion);
        $this->pdClient->method('scanRegions')->willReturn([$this->testRegion]);
        $this->pdClient->method('getTimestamp')->willReturn(3000);
    }

    /**
     * Issue #231 (TXN-26): a rollback whose RPC fails is still terminal. The
     * status must read RolledBack, the buffered write set must be dropped, and
     * the destructor must not repeat the failing rollback.
     */
    public function testFailedRollbackLeavesTransactionTerminalAndDestructorDoesNotRetry(): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $keyError = new KeyError();
        $keyError->setAbort('simulated rollback failure');
        $errorResponse->setError($keyError);
        $rollbackCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $addr,
                string $service,
                string $method,
            ) use (
                &$rollbackCalls,
                $errorResponse,
            ): object {
                return match ($method) {
                    'KvBatchRollback' => $rollbackCalls++ === 0
                        ? $errorResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key', 'value');

        try {
            $txn->rollback();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException) {
            // The exception still propagates to the caller.
        }

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame([], $txn->getWriteSet());
        $this->assertNull($txn->getCommitTs());
        $this->assertSame(1, $rollbackCalls);

        // The destructor sees a terminal transaction and issues no second
        // rollback for the same failed cleanup.
        $txn->__destruct();
        $this->assertSame(1, $rollbackCalls);
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
    }

    /**
     * Issue #287 (GRPC-28): the destructor's rollback failure is logged
     * through a guard, so a logger that throws cannot replace it with a
     * fatal error from the destructor.
     */
    public function testDestructorSwallowsAThrowingLoggerWhenRollbackFails(): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $keyError = new KeyError();
        $keyError->setAbort('simulated rollback failure');
        $errorResponse->setError($keyError);
        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'KvBatchRollback' => $errorResponse,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $txn = $this->createTransaction([
            'pessimistic' => false,
            'logger' => new ThrowingLogger(),
        ]);
        $txn->set('key', 'value');

        $txn->__destruct();

        // The throwing logger must not escape the destructor; the failed
        // rollback still leaves the transaction terminal (issue #231).
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
    }

    /**
     * Issue #287 (GRPC-28): a rollback is a network round trip, so the
     * destructor skips it once PHP is shutting down. The transaction keeps
     * its locks until the lock TTL expires instead of calling into ext-grpc
     * during module shutdown.
     */
    public function testDestructorSkipsRollbackDuringShutdown(): void
    {
        $this->grpc->expects($this->never())->method('call');
        $logger = new RecordingLogger();

        ShutdownState::markShutdown();
        try {
            $txn = $this->createTransaction([
                'pessimistic' => false,
                'logger' => $logger,
            ]);
            $txn->set('key', 'value');

            $txn->__destruct();

            $this->assertSame(TransactionStatus::Active, $txn->getStatus());
            $this->assertContains('Transaction rollback skipped during shutdown', $logger->messages);

            // Destroy the object while the flag is still set, so the second
            // destructor run also stays off the network.
            unset($txn);
        } finally {
            ShutdownState::resetForTests();
        }
    }

    public function testRollbackEncounteringLockResolvesItAndRetries(): void
    {
        $this->setUpRollbackRegionMocking();

        $lockInfo = new LockInfo();
        $lockInfo->setKey('key1');
        $lockInfo->setLockVersion(999);

        $lockedResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $keyError = new KeyError();
        $keyError->setLocked($lockInfo);
        $lockedResponse->setError($keyError);

        $checkTxnStatusResponse = new \CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse();
        // The locking transaction expired and was rolled back (explicit
        // action; a zeroed NoAction status is undetermined since #846):
        // the resolver rolls its lock back via KvResolveLock.
        $checkTxnStatusResponse->setCommitVersion(0);
        $checkTxnStatusResponse->setLockTtl(0);
        $checkTxnStatusResponse->setAction(Action::TTLExpireRollback);

        $resolveLockResponse = new \CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse();

        $methods = [];
        $batchRollbackCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$methods,
                &$batchRollbackCalls,
                $lockedResponse,
                $checkTxnStatusResponse,
                $resolveLockResponse,
            ): object {
                $methods[] = $method;
                return match ($method) {
                    'KvBatchRollback' => $batchRollbackCalls++ === 0
                        ? $lockedResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    'KvCheckTxnStatus' => $checkTxnStatusResponse,
                    'KvResolveLock' => $resolveLockResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        // The Locked branch resolves the blocking lock and throws a
        // TxnRetryableException so the retry executor re-runs the rollback —
        // the second KvBatchRollback succeeds and rollback() returns cleanly.
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame(2, $batchRollbackCalls);
        // The lock was resolved between the two rollback attempts: rollback,
        // then CheckTxnStatus + ResolveLock, then the successful retry.
        $this->assertSame(
            ['KvBatchRollback', 'KvCheckTxnStatus', 'KvResolveLock', 'KvBatchRollback'],
            $methods,
        );
    }

    public function testRollbackRetryableErrorIsRetried(): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $keyError = new KeyError();
        $keyError->setRetryable('simulated rollback failure');
        $errorResponse->setError($keyError);

        $batchRollbackCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$batchRollbackCalls,
                $errorResponse,
            ): object {
                return match ($method) {
                    'KvBatchRollback' => $batchRollbackCalls++ === 0
                        ? $errorResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        // The Retryable branch throws TxnRetryableException, which the retry
        // executor backs off on and then re-runs the rollback.
        $txn->rollback();
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame(2, $batchRollbackCalls);
    }

    public function testRollbackAbortErrorThrowsTransactionConflict(): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $keyError = new KeyError();
        $keyError->setAbort('simulated abort');
        $errorResponse->setError($keyError);

        $this->grpc->method('call')
            ->willReturnCallback(static fn(string $addr, string $svc, string $method): object => match ($method) {
                'KvBatchRollback' => $errorResponse,
                default => throw new \RuntimeException("Unexpected method: $method"),
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        try {
            $txn->rollback();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertStringContainsString('Abort during rollback', $e->getMessage());
        }
    }

    public function testRollbackAbortWinsOverCompatibilityRetryable(): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $keyError = new KeyError();
        $keyError->setAbort('simulated abort');
        $keyError->setRetryable('simulated retryable');
        $errorResponse->setError($keyError);

        $batchRollbackCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$batchRollbackCalls,
                $errorResponse,
            ): object {
                return match ($method) {
                    'KvBatchRollback' => $batchRollbackCalls++ === 0
                        ? $errorResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        try {
            $txn->rollback();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertStringContainsString('Abort during rollback', $e->getMessage());
        }

        // A fatal abort is checked before the compatibility string, so the
        // co-set `retryable` must not cause a retry.
        $this->assertSame(1, $batchRollbackCalls);
    }

    public function testPessimisticRollbackErrorsAreHandled(): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse();
        $keyError = new KeyError();
        $keyError->setRetryable('simulated pessimistic rollback failure');
        $errorResponse->setErrors([$keyError]);

        $pessimisticRollbackCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$pessimisticRollbackCalls,
                $errorResponse,
            ): object {
                return match ($method) {
                    'KVPessimisticRollback' => $pessimisticRollbackCalls++ === 0
                        ? $errorResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse(),
                    'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('key1', 'value1');

        // pessimisticRollbackAll() routes per-key errors through
        // handleRollbackError(); a retryable one is retried and then
        // succeeds, before the final batch rollback.
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame(2, $pessimisticRollbackCalls);
    }

    /**
     * @return array<string, array{0: callable(KeyError): void}>
     */
    public static function alreadyGoneRollbackKeyErrorProvider(): array
    {
        return [
            'txn_not_found' => [
                static function (KeyError $error): void {
                    $error->setTxnNotFound(new TxnNotFound());
                },
            ],
            'txn_lock_not_found' => [
                static function (KeyError $error): void {
                    $error->setTxnLockNotFound(new TxnLockNotFound());
                },
            ],
            // Newer TiKV co-sets the compatibility string with the structured
            // variant; the structured variant must win (review point 1).
            'txn_lock_not_found + retryable' => [
                static function (KeyError $error): void {
                    $error->setTxnLockNotFound(new TxnLockNotFound());
                    $error->setRetryable('txn lock not found');
                },
            ],
        ];
    }

    /**
     * The two "already gone" variants are the only rollback KeyErrors that
     * mean there is nothing left to clean up (issue #559).
     *
     * @param callable(KeyError): void $setVariant
     */
    #[DataProvider('alreadyGoneRollbackKeyErrorProvider')]
    public function testRollbackTreatsAlreadyGoneKeyErrorAsConfirmedRollback(
        callable $setVariant,
    ): void {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $keyError = new KeyError();
        $setVariant($keyError);
        $errorResponse->setError($keyError);

        $batchRollbackCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$batchRollbackCalls,
                $errorResponse,
            ): object {
                return match ($method) {
                    'KvBatchRollback' => $batchRollbackCalls++ === 0
                        ? $errorResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        // The lock is already gone, so the error confirms the rollback
        // instead of triggering a retry.
        $txn->rollback();

        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame(1, $batchRollbackCalls);
        $this->assertSame([], $txn->getWriteSet());
    }

    /**
     * @return array<string, array{0: KeyError, 1: string}>
     */
    public static function unrecognisedRollbackKeyErrorProvider(): array
    {
        $primaryMismatch = new KeyError();
        $primaryMismatch->setPrimaryMismatch(new PrimaryMismatch());

        return [
            'empty payload' => [new KeyError(), 'unknown error during rollback'],
            'primary_mismatch' => [$primaryMismatch, 'PrimaryMismatch'],
        ];
    }

    /**
     * A rollback response carrying a variant the client does not handle must
     * not be reported as a successful rollback (issue #559).
     */
    #[DataProvider('unrecognisedRollbackKeyErrorProvider')]
    public function testRollbackUnrecognisedKeyErrorFailsClosed(KeyError $keyError, string $description): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $errorResponse->setError($keyError);

        $batchRollbackCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$batchRollbackCalls,
                $errorResponse,
            ): object {
                return match ($method) {
                    'KvBatchRollback' => $batchRollbackCalls++ === 0
                        ? $errorResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        try {
            $txn->rollback();
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame(TiKvException::class, $e::class);
            $this->assertSame('Rollback failed: ' . $description, $e->getMessage());
        }

        // A fatal variant is not retried, and the attempted rollback still
        // makes the transaction terminal (issue #231): the buffered write set
        // is dropped and a second rollback is rejected without an RPC.
        $this->assertSame(1, $batchRollbackCalls);
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame([], $txn->getWriteSet());

        try {
            $txn->rollback();
            $this->fail('A failed rollback must not be retried');
        } catch (InvalidStateException $e) {
            $this->assertSame('Transaction is not active', $e->getMessage());
        }
        $this->assertSame(1, $batchRollbackCalls);
    }

    /**
     * @return array<string, array{0: KeyError}>
     */
    public static function rollbackConflictKeyErrorProvider(): array
    {
        $conflict = new KeyError();
        $conflict->setConflict(new WriteConflict());

        $conflictWithRetryable = new KeyError();
        $conflictWithRetryable->setConflict(new WriteConflict());
        $conflictWithRetryable->setRetryable('write conflict');

        return [
            'conflict' => [$conflict],
            'conflict + retryable' => [$conflictWithRetryable],
        ];
    }

    /**
     * TiKV co-sets the compatibility `retryable` string with `conflict`; the
     * structured variant must win and fail as a write conflict instead of
     * entering the retry loop (review point 1).
     */
    #[DataProvider('rollbackConflictKeyErrorProvider')]
    public function testRollbackConflictFailsAsTransactionConflict(KeyError $keyError): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse();
        $errorResponse->setError($keyError);

        $batchRollbackCalls = 0;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$batchRollbackCalls,
                $errorResponse,
            ): object {
                return match ($method) {
                    'KvBatchRollback' => $batchRollbackCalls++ === 0
                        ? $errorResponse
                        : new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => false]);
        $txn->set('key1', 'value1');

        try {
            $txn->rollback();
            $this->fail('Expected TransactionConflictException was not thrown');
        } catch (TransactionConflictException $e) {
            $this->assertSame('Write conflict during rollback', $e->getMessage());
        }

        // The structured conflict is fatal: the co-set `retryable` string
        // must not turn it into a retry loop. The attempted rollback is still
        // terminal (issue #231).
        $this->assertSame(1, $batchRollbackCalls);
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame([], $txn->getWriteSet());
    }

    public function testPessimisticRollbackUnrecognisedKeyErrorFailsClosedBeforeBatchRollback(): void
    {
        $this->setUpRollbackRegionMocking();

        $errorResponse = new \CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse();
        $keyError = new KeyError();
        $keyError->setPrimaryMismatch(new PrimaryMismatch());
        $errorResponse->setErrors([$keyError]);

        $methods = [];
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $addr,
                string $svc,
                string $method,
            ) use (
                &$methods,
                $errorResponse,
            ): object {
                $methods[] = $method;
                return match ($method) {
                    'KVPessimisticRollback' => $errorResponse,
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            });

        $txn = $this->createTransaction(['pessimistic' => true]);
        $txn->set('key1', 'value1');

        try {
            $txn->rollback();
            $this->fail('Expected TiKvException was not thrown');
        } catch (TiKvException $e) {
            $this->assertSame(TiKvException::class, $e::class);
            $this->assertSame('Rollback failed: PrimaryMismatch', $e->getMessage());
        }

        // The pessimistic rollback failed before the batch rollback was
        // attempted, the variant was not retried, and the transaction is
        // still terminal (issue #231).
        $this->assertSame(['KVPessimisticRollback'], $methods);
        $this->assertSame(TransactionStatus::RolledBack, $txn->getStatus());
        $this->assertSame([], $txn->getWriteSet());
    }
}
