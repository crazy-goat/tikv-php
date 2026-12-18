<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\TxnKv;

use CrazyGoat\Proto\Errorpb\Error;
use CrazyGoat\Proto\Errorpb\NotLeader;
use CrazyGoat\Proto\Kvrpcpb\CheckSecondaryLocksRequest;
use CrazyGoat\Proto\Kvrpcpb\CheckSecondaryLocksResponse;
use CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse;
use CrazyGoat\Proto\Kvrpcpb\CommitRequest;
use CrazyGoat\Proto\Kvrpcpb\CommitResponse;
use CrazyGoat\Proto\Kvrpcpb\KeyError;
use CrazyGoat\Proto\Kvrpcpb\LockInfo;
use CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest;
use CrazyGoat\Proto\Kvrpcpb\PrewriteRequest;
use CrazyGoat\Proto\Kvrpcpb\PrewriteRequest\PessimisticAction;
use CrazyGoat\Proto\Kvrpcpb\PrewriteResponse;
use CrazyGoat\Proto\Kvrpcpb\ResolveLockRequest;
use CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Retry\BackoffType;
use CrazyGoat\TiKV\Client\Retry\ErrorKind;
use CrazyGoat\TiKV\Client\TxnKv\Exception\TxnRetryableException;
use CrazyGoat\TiKV\Client\TxnKv\LockResolver;
use CrazyGoat\TiKV\Client\TxnKv\Transaction;
use CrazyGoat\TiKV\Client\TxnKv\TransactionStatus;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;

/**
 * Unit tests for one-phase commit and async commit support (issue #419).
 */
class OnePhaseAsyncCommitTest extends TestCase
{
    use MockGrpcCallAsyncShim;

    private const START_TS = 1000;

    private PdClientInterface&MockObject $pdClient;
    private GrpcClientInterface&MockObject $grpc;
    private RegionCacheInterface&MockObject $regionCache;
    private RegionResolver $regionResolver;

    /** @var list<PrewriteRequest> */
    private array $prewriteRequests = [];
    /** @var list<CommitRequest> */
    private array $commitRequests = [];

    protected function setUp(): void
    {
        $this->pdClient = $this->createMock(PdClientInterface::class);
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->shimCallAsync($this->grpc);
        $this->regionCache = $this->createMock(RegionCacheInterface::class);
        $this->regionResolver = new RegionResolver($this->pdClient, $this->regionCache);
        $this->prewriteRequests = [];
        $this->commitRequests = [];
    }

    private function makeStore(): Store
    {
        $store = new Store();
        $store->setId(1);
        $store->setAddress('127.0.0.1:20160');
        return $store;
    }

    private function makeRegion(int $id, string $startKey, string $endKey): RegionInfo
    {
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
     * @param RegionInfo[] $regions regions sorted by startKey
     */
    private function stubRegionLookup(array $regions): void
    {
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($regions): ?RegionInfo {
                foreach ($regions as $region) {
                    if (KeyOrder::inRange($key, $region->startKey, $region->endKey)) {
                        return $region;
                    }
                }

                return null;
            },
        );
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($regions[0]);
        $this->pdClient->method('scanRegions')->willReturn($regions);
    }

    /**
     * @param array{enable1Pc?: bool, enableAsyncCommit?: bool} $options
     */
    private function createTransaction(array $options = []): Transaction
    {
        return new Transaction(
            txnId: 'test-txn-1',
            startTs: self::START_TS,
            pessimistic: false,
            priority: 0,
            pdClient: $this->pdClient,
            grpc: $this->grpc,
            regionCache: $this->regionCache,
            lockResolver: new LockResolver(
                $this->grpc,
                $this->regionResolver,
                $this->regionCache,
                $this->pdClient,
                self::START_TS,
            ),
            regionResolver: $this->regionResolver,
            enable1Pc: $options['enable1Pc'] ?? false,
            enableAsyncCommit: $options['enableAsyncCommit'] ?? false,
        );
    }

    private function mockGrpc(PrewriteResponse $prewriteResponse): void
    {
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use ($prewriteResponse): object {
            if ($request instanceof PrewriteRequest) {
                $this->prewriteRequests[] = $request;
            }
            if ($request instanceof CommitRequest) {
                $this->commitRequests[] = $request;
            }
            return match ($method) {
                'KvPrewrite' => $prewriteResponse,
                'KvCommit' => new CommitResponse(),
                'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            };
        });
    }

    public function testOnePhaseCommitSingleRegionSkipsCommitPhase(): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);

        $response = new PrewriteResponse();
        $response->setOnePcCommitTs(5000);
        $response->setMinCommitTs(self::START_TS);
        $this->mockGrpc($response);

        // One-phase commit must not allocate a commit timestamp from PD.
        $this->pdClient->expects($this->never())->method('getTimestamp');

        $txn = $this->createTransaction(['enable1Pc' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(5000, $txn->getCommitTs());
        $this->assertCount(1, $this->prewriteRequests);
        $this->assertTrue($this->prewriteRequests[0]->getTryOnePc());
        $this->assertFalse($this->prewriteRequests[0]->getUseAsyncCommit());
        $this->assertSame(self::START_TS + 1, (int) $this->prewriteRequests[0]->getMinCommitTs());
    }

    public function testPessimisticPrewriteDefersConstraintCheckForBufferedWrites(): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);

        $response = new PrewriteResponse();
        $this->pdClient->method('getTimestamp')->willReturnOnConsecutiveCalls(1200, 1400);
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use ($response): object {
            if ($request instanceof PessimisticLockRequest) {
                return new \CrazyGoat\Proto\Kvrpcpb\PessimisticLockResponse();
            }
            if ($request instanceof PrewriteRequest) {
                $this->prewriteRequests[] = $request;
            }
            return match ($method) {
                'KvPrewrite' => $response,
                'KvCommit' => new CommitResponse(),
                'KvBatchRollback' => new \CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            };
        });

        $txn = new Transaction(
            txnId: 'test-txn-pessimistic-constraint',
            startTs: self::START_TS,
            pessimistic: true,
            priority: 0,
            pdClient: $this->pdClient,
            grpc: $this->grpc,
            regionCache: $this->regionCache,
            lockResolver: new LockResolver(
                $this->grpc,
                $this->regionResolver,
                $this->regionCache,
                $this->pdClient,
                self::START_TS,
            ),
            regionResolver: $this->regionResolver,
            eagerPessimisticLocks: false,
        );

        $txn->set('k1', 'stale-value');
        $txn->commit();

        self::assertCount(1, $this->prewriteRequests);
        self::assertSame(
            [PessimisticAction::DO_CONSTRAINT_CHECK],
            iterator_to_array($this->prewriteRequests[0]->getPessimisticActions()),
        );
        self::assertSame(1200, (int) $this->prewriteRequests[0]->getForUpdateTs());
        self::assertSame(TransactionStatus::Committed, $txn->getStatus());
    }

    public function testOnePhaseCommitDeclinedFallsBackToTwoPhase(): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);

        $response = new PrewriteResponse();
        // TiKV declines 1PC by answering one_pc_commit_ts = 0.
        $response->setOnePcCommitTs(0);
        $this->mockGrpc($response);

        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $txn = $this->createTransaction(['enable1Pc' => true]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(2000, $txn->getCommitTs());
        $this->assertCount(1, $this->commitRequests);
        $this->assertTrue($this->prewriteRequests[0]->getTryOnePc());
    }

    public function testOnePhaseCommitNotUsedForMultiRegionTransaction(): void
    {
        $region1 = $this->makeRegion(1, '', 'k2'); // holds the primary 'k1'
        $region2 = $this->makeRegion(2, 'k2', '');
        $this->stubRegionLookup([$region1, $region2]);

        $response = new PrewriteResponse();
        $this->mockGrpc($response);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $txn = $this->createTransaction(['enable1Pc' => true]);
        $txn->set('k1', 'v1');
        $txn->set('k2', 'v2');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        foreach ($this->prewriteRequests as $request) {
            $this->assertFalse($request->getTryOnePc());
        }
        $this->assertCount(2, $this->commitRequests);
    }

    public function testCommitOptionsDefaultToOff(): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);

        $response = new PrewriteResponse();
        $this->mockGrpc($response);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $txn = $this->createTransaction();
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertFalse($this->prewriteRequests[0]->getTryOnePc());
        $this->assertFalse($this->prewriteRequests[0]->getUseAsyncCommit());
        $this->assertCount(1, $this->commitRequests);
    }

    public function testAsyncCommitDerivesCommitTsFromMinCommitTs(): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);

        $response = new PrewriteResponse();
        $response->setMinCommitTs(4500);
        $this->mockGrpc($response);

        // Async commit must not allocate a commit timestamp from PD and
        // must not run the commit phase.
        $this->pdClient->expects($this->never())->method('getTimestamp');

        $txn = $this->createTransaction(['enableAsyncCommit' => true]);
        $txn->set('k1', 'v1'); // primary
        $txn->set('k2', 'v2'); // secondary
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        // Derived: max over the prewrite responses' min_commit_ts (no +1 —
        // TiKV writes the data at min_commit_ts, and a reader may be
        // granted exactly that timestamp by PD).
        $this->assertSame(4500, $txn->getCommitTs());
        $this->assertCount(0, $this->commitRequests);

        $request = $this->prewriteRequests[0];
        $this->assertTrue($request->getUseAsyncCommit());
        $this->assertFalse($request->getTryOnePc());
        $this->assertSame(['k2'], iterator_to_array($request->getSecondaries()));
        $this->assertSame(self::START_TS + 1, (int) $request->getMinCommitTs());
        $this->assertSame(self::START_TS + 15000, (int) $request->getMaxCommitTs());
    }

    public function testAsyncCommitDeclinedFallsBackToTwoPhase(): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);

        $response = new PrewriteResponse();
        // TiKV declines async commit by answering min_commit_ts = 0.
        $this->mockGrpc($response);
        $this->pdClient->method('getTimestamp')->willReturn(2000);

        $txn = $this->createTransaction(['enableAsyncCommit' => true]);
        $txn->set('k1', 'v1');
        $txn->commit();

        $this->assertSame(TransactionStatus::Committed, $txn->getStatus());
        $this->assertSame(2000, $txn->getCommitTs());
        $this->assertCount(1, $this->commitRequests);
        $this->assertTrue($this->prewriteRequests[0]->getUseAsyncCommit());
    }

    // ========================================================================
    // LockResolver — async-commit lock resolution via CheckSecondaryLocks
    // ========================================================================

    private function makeAsyncLock(): LockInfo
    {
        $lock = new LockInfo();
        $lock->setKey('s1');
        $lock->setLockVersion(self::START_TS);
        $lock->setPrimaryLock('p');
        $lock->setUseAsyncCommit(true);
        $lock->setMinCommitTs(4500);
        $lock->setSecondaries(['s2']);
        return $lock;
    }

    public function testResolveAsyncCommitLockUsesCheckSecondaryLocks(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getTimestamp')->willReturn(999999);

        // CheckTxnStatus: lock still active (commitVersion 0). Give a tiny
        // TTL so a buggy fallback would not hang the test.
        $status = new CheckTxnStatusResponse();
        $status->setCommitVersion(0);
        $status->setLockTtl(30);
        $secondary = new CheckSecondaryLocksResponse();
        // All secondaries resolved: transaction committed at 5555.
        $secondary->setCommitTs(5555);
        $resolved = new ResolveLockResponse();

        /** @var list<CheckSecondaryLocksRequest> $captured */
        $captured = [];
        /** @var array<string, ?int> $timeouts */
        $timeouts = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $status],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $secondary],
            ['method' => 'KvResolveLock', 'response' => $resolved],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
            ?string $responseClass = null,
            ?int $timeoutMs = null,
        ) use (
            &$captured,
            &$timeouts,
            &$queue,
            &$index
        ): object {
            if ($request instanceof CheckSecondaryLocksRequest) {
                $captured[] = $request;
            }
            $timeouts[$method] = $timeoutMs;
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock('p', $this->makeAsyncLock(), 500);

        $this->assertCount(1, $captured);
        $this->assertSame(['s2'], iterator_to_array($captured[0]->getKeys()));
        $this->assertSame(self::START_TS, (int) $captured[0]->getStartVersion());
        // The async-commit secondary check shares the resolution deadline
        // (issue #569, N1).
        $this->assertNotNull($timeouts['KvCheckSecondaryLocks'] ?? null);
        $this->assertGreaterThan(0, $timeouts['KvCheckSecondaryLocks']);
        $this->assertLessThanOrEqual(500, $timeouts['KvCheckSecondaryLocks']);
    }

    public function testResolveAsyncCommitLockStillActiveHelpCommits(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getTimestamp')->willReturn(999999);

        $status1 = new CheckTxnStatusResponse();
        $status1->setCommitVersion(0);
        $status1->setLockTtl(3000);
        // A secondary is still locked: the transaction is undecided, but
        // the reader may help-commit it at max(min_commit_ts) — exactly
        // client-go's resolveAsyncResolveData() after checkAllSecondaries().
        $secondaryLock = new LockInfo();
        $secondaryLock->setKey('s2');
        $secondaryLock->setLockVersion(self::START_TS);
        $secondaryLock->setUseAsyncCommit(true);
        $secondaryLock->setMinCommitTs(4600);
        $locked = new CheckSecondaryLocksResponse();
        $locked->setLocks([$secondaryLock]);
        $resolved = new ResolveLockResponse();

        /** @var list<CheckSecondaryLocksRequest|ResolveLockRequest> $captured */
        $captured = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $status1],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $locked],
            ['method' => 'KvResolveLock', 'response' => $resolved],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (
            &$captured,
            &$queue,
            &$index
        ): object {
            if (
                $request instanceof CheckSecondaryLocksRequest
                || $request instanceof ResolveLockRequest
            ) {
                $captured[] = $request;
            }
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock('p', $this->makeAsyncLock());

        // CheckSecondaryLocks ran, then the help-commit ResolveLock finalized
        // the transaction at max(primary 4500, secondary 4600) = 4600 — no
        // TTL wait, no second CheckTxnStatus.
        $this->assertCount(2, $captured);
        $this->assertSame(['s2'], iterator_to_array($captured[0]->getKeys()));
        $this->assertSame(self::START_TS, (int) $captured[0]->getStartVersion());
        $this->assertInstanceOf(ResolveLockRequest::class, $captured[1]);
        $this->assertSame(self::START_TS, (int) $captured[1]->getStartVersion());
        $this->assertSame(4600, (int) $captured[1]->getCommitVersion());
    }

    public function testErroredCheckSecondaryLocksIsRetryableAndResolvesNothing(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getLowResolutionTimestamp')->willReturn((1 << 42) | 999);

        $status = new CheckTxnStatusResponse();
        $status->setCommitVersion(0);
        $status->setLockTtl(3000);

        $keyError = new KeyError();
        $keyError->setRetryable('secondary check failed');
        $secondary = new CheckSecondaryLocksResponse();
        $secondary->setError($keyError);

        /** @var list<string> $methods */
        $methods = [];
        /** @var list<ResolveLockRequest> $resolves */
        $resolves = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $status],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $secondary],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (
            &$methods,
            &$resolves,
            &$queue,
            &$index,
        ): object {
            $methods[] = $method;
            if ($request instanceof ResolveLockRequest) {
                $resolves[] = $request;
            }
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );

        try {
            $resolver->resolveLock('p', $this->makeAsyncLock());
            $this->fail('Expected an errored CheckSecondaryLocks to request a retry');
        } catch (TxnRetryableException $e) {
            $this->assertSame(BackoffType::TxnLock, $e->backoffType);
            $this->assertStringContainsString(
                'CheckSecondaryLocks failed: retryable: secondary check failed',
                $e->getMessage(),
            );
        }

        $this->assertSame(['KvCheckTxnStatus', 'KvCheckSecondaryLocks'], $methods);
        $this->assertSame([], $resolves, 'an errored secondary check must never drive a rollback');
    }

    public function testRegionErrorWhileGroupingSecondariesPropagates(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): ?RegionInfo => $key === 'p' ? $region : null,
        );
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willThrowException(
            new RegionException('RegionResolver', 'PD scan failed', errorKind: ErrorKind::RegionNotFound),
        );
        $this->pdClient->method('getLowResolutionTimestamp')->willReturn((1 << 42) | 999);

        $status = new CheckTxnStatusResponse();
        $status->setCommitVersion(0);
        $status->setLockTtl(3000);

        /** @var list<string> $methods */
        $methods = [];
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
        ) use (
            &$methods,
            $status,
        ): object {
            $methods[] = $method;
            if ($method === 'KvCheckTxnStatus') {
                return $status;
            }
            throw new \RuntimeException("Unexpected method: $method");
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );

        try {
            $resolver->resolveLock('p', $this->makeAsyncLock());
            $this->fail('Expected the grouping region error to propagate');
        } catch (RegionException $e) {
            $this->assertSame(ErrorKind::RegionNotFound, $e->errorKind);
        }

        $this->assertSame(
            ['KvCheckTxnStatus'],
            $methods,
            'a grouping failure must not fall through to a secondary check or a rollback',
        );
    }

    public function testGenuineRolledBackSecondaryResolvesAtCommitTsZero(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getLowResolutionTimestamp')->willReturn((1 << 42) | 999);

        $status = new CheckTxnStatusResponse();
        $status->setCommitVersion(0);
        $status->setLockTtl(3000);

        // No locks returned: every secondary is gone, so the transaction was
        // rolled back (commit_ts 0).
        $secondary = new CheckSecondaryLocksResponse();

        /** @var list<ResolveLockRequest> $resolves */
        $resolves = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $status],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $secondary],
            ['method' => 'KvResolveLock', 'response' => new ResolveLockResponse()],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (
            &$resolves,
            &$queue,
            &$index,
        ): object {
            if ($request instanceof ResolveLockRequest) {
                $resolves[] = $request;
            }
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock('p', $this->makeAsyncLock());

        $this->assertCount(1, $resolves);
        $this->assertSame(0, (int) $resolves[0]->getCommitVersion());
        $this->assertSame(self::START_TS, (int) $resolves[0]->getStartVersion());
    }

    public function testErroredAsyncCommitResolveIsRetryableAndRecordsNothing(): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);
        $this->pdClient->method('getLowResolutionTimestamp')->willReturn((1 << 42) | 999);

        $keyError = new KeyError();
        $keyError->setRetryable('region is busy');
        $erroredResolve = new ResolveLockResponse();
        $erroredResolve->setError($keyError);

        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $this->makeUndecidedStatusResponse()],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $this->makeLockedSecondaryResponse()],
            ['method' => 'KvResolveLock', 'response' => $erroredResolve],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (
            &$queue,
            &$index
        ): object {
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );

        try {
            $resolver->resolveLock('p', $this->makeAsyncLock());
            $this->fail('Expected an errored async-commit resolve to request a retry');
        } catch (TxnRetryableException $e) {
            $this->assertSame(BackoffType::TxnLock, $e->backoffType);
            $this->assertStringContainsString(
                'ResolveLock failed: retryable: region is busy',
                $e->getMessage(),
            );
        }

        $this->assertTrue(
            $resolver->getResolvedLockTracker()->isEmpty(),
            'an errored async-commit resolve must not be recorded as resolved',
        );
    }

    public function testRegionErrorWhileGroupingAsyncCommitKeysPropagates(): void
    {
        $region = $this->makeRegion(1, '', '');
        // Only 's2' (secondary check) is cached; 'p' resolves through the
        // stubbed PD getRegion for the status check. The finalization
        // groups ['s2', 'p'] (issue #845: primary, not the encountered
        // lock key) and 'p' is a cache miss there: the PD scan fails, and
        // that failure must reach the caller instead of being reported as
        // a resolved lock.
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): ?RegionInfo => $key === 's2' ? $region : null,
        );
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willThrowException(
            new RegionException('RegionResolver', 'PD scan failed', errorKind: ErrorKind::RegionNotFound),
        );
        $this->pdClient->method('getLowResolutionTimestamp')->willReturn((1 << 42) | 999);

        /** @var list<string> $methods */
        $methods = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $this->makeUndecidedStatusResponse()],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $this->makeLockedSecondaryResponse()],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (
            &$methods,
            &$queue,
            &$index
        ): object {
            $methods[] = $method;
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );

        try {
            $resolver->resolveLock('p', $this->makeAsyncLock());
            $this->fail('Expected the async-commit grouping region error to propagate');
        } catch (RegionException $e) {
            $this->assertSame(ErrorKind::RegionNotFound, $e->errorKind);
        }

        $this->assertSame(
            ['KvCheckTxnStatus', 'KvCheckSecondaryLocks'],
            $methods,
            'a grouping failure must not be reported as a successful resolve',
        );
        $this->assertTrue(
            $resolver->getResolvedLockTracker()->isEmpty(),
            'a grouping failure must not be recorded as resolved',
        );
    }

    /**
     * Issue #845: when the encountered lock is a secondary in region 2
     * and the primary lives in region 1, finalizing the async-commit
     * transaction must send KvResolveLock to BOTH regions. Grouping by
     * the encountered lock key ('x1', region 2) instead of the primary
     * ('a1', region 1) would leave the primary lock behind.
     */
    public function testResolveAsyncCommitLocksContactsThePrimaryRegion(): void
    {
        $region1 = $this->makeRegion(1, '', 'm'); // holds the primary 'a1'
        $region2 = $this->makeRegion(2, 'm', ''); // holds the encountered secondary 'x1' and 'x2'
        $this->stubRegionLookup([$region1, $region2]);
        $this->pdClient->method('getTimestamp')->willReturn(999999);

        $lock = new LockInfo();
        $lock->setKey('x1');
        $lock->setLockVersion(self::START_TS);
        $lock->setPrimaryLock('a1');
        $lock->setUseAsyncCommit(true);
        $lock->setMinCommitTs(4500);
        $lock->setSecondaries(['x2']);

        $secondaryLock = new LockInfo();
        $secondaryLock->setKey('x2');
        $secondaryLock->setLockVersion(self::START_TS);
        $secondaryResponse = new CheckSecondaryLocksResponse();
        $secondaryResponse->setLocks([$secondaryLock]);
        $resolved = new ResolveLockResponse();

        /** @var list<int> $resolveRegionIds */
        $resolveRegionIds = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $this->makeUndecidedStatusResponse()],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $secondaryResponse],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (&$resolveRegionIds, &$queue, &$index, $resolved): object {
            if ($request instanceof ResolveLockRequest) {
                $context = $request->getContext();
                $resolveRegionIds[] = $context === null ? -1 : (int) $context->getRegionId();
                return $resolved;
            }
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock('a1', $lock);

        sort($resolveRegionIds);
        $this->assertSame(
            [1, 2],
            $resolveRegionIds,
            'both the primary region (1) and the secondary region (2) must receive KvResolveLock',
        );
    }

    /**
     * Issue #1103: a conforming writer puts use_async_commit and the
     * secondaries list only on the primary lock, so a reader that meets a
     * secondary lock first must take them from CheckTxnStatus.lock_info.
     */
    public function testResolveAsyncCommitLockReadsPrimaryInfoFromLockInfo(): void
    {
        $region = $this->makeRegion(1, '', '');
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->makeStore());
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getLowResolutionTimestamp')->willReturn((1 << 42) | 999);

        // The encountered lock is a secondary: it carries neither the async
        // flag nor the secondaries list.
        $lock = new LockInfo();
        $lock->setKey('s1');
        $lock->setLockVersion(self::START_TS);
        $lock->setPrimaryLock('p');
        $lock->setMinCommitTs(4400);
        $this->assertFalse($lock->getUseAsyncCommit());
        $this->assertSame([], iterator_to_array($lock->getSecondaries()));

        $primaryInfo = new LockInfo();
        $primaryInfo->setKey('p');
        $primaryInfo->setLockVersion(self::START_TS);
        $primaryInfo->setPrimaryLock('p');
        $primaryInfo->setUseAsyncCommit(true);
        $primaryInfo->setMinCommitTs(4500);
        $primaryInfo->setSecondaries(['s2']);

        $status = new CheckTxnStatusResponse();
        $status->setCommitVersion(0);
        $status->setLockTtl(3000);
        $status->setLockInfo($primaryInfo);

        // The secondary is still locked: the transaction is undecided and
        // the help-commit ts is max over the primary's lock_info min_commit_ts
        // (4500) and the secondary lock's (4300), not over the encountered
        // lock's min_commit_ts (4400).
        $secondaryLock = new LockInfo();
        $secondaryLock->setKey('s2');
        $secondaryLock->setLockVersion(self::START_TS);
        $secondaryLock->setMinCommitTs(4300);
        $secondary = new CheckSecondaryLocksResponse();
        $secondary->setLocks([$secondaryLock]);

        /** @var list<CheckSecondaryLocksRequest> $captured */
        $captured = [];
        /** @var list<ResolveLockRequest> $resolves */
        $resolves = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $status],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $secondary],
            ['method' => 'KvResolveLock', 'response' => new ResolveLockResponse()],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (
            &$captured,
            &$resolves,
            &$queue,
            &$index
        ): object {
            if ($request instanceof CheckSecondaryLocksRequest) {
                $captured[] = $request;
            }
            if ($request instanceof ResolveLockRequest) {
                $resolves[] = $request;
            }
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock('p', $lock);

        $this->assertCount(1, $captured);
        $this->assertSame(['s2'], iterator_to_array($captured[0]->getKeys()));
        $this->assertCount(1, $resolves);
        $this->assertSame(4500, (int) $resolves[0]->getCommitVersion());
    }

    /**
     * Issue #1141: async-commit finalization sends one KvResolveLock per
     * region, so every resolved region must be invalidated, not only the
     * region of the encountered lock.
     */
    public function testResolveAsyncCommitInvalidatesEveryResolvedRegion(): void
    {
        $region1 = $this->makeRegion(1, '', 'm'); // holds the primary 'a1'
        $region2 = $this->makeRegion(2, 'm', ''); // holds the secondary 'x2'
        $this->stubRegionLookup([$region1, $region2]);
        $this->pdClient->method('getTimestamp')->willReturn(999999);

        $lock = new LockInfo();
        $lock->setKey('a1');
        $lock->setLockVersion(self::START_TS);
        $lock->setPrimaryLock('a1');
        $lock->setUseAsyncCommit(true);
        $lock->setMinCommitTs(4500);
        $lock->setSecondaries(['x2']);

        $secondaryLock = new LockInfo();
        $secondaryLock->setKey('x2');
        $secondaryLock->setLockVersion(self::START_TS);
        $secondaryResponse = new CheckSecondaryLocksResponse();
        $secondaryResponse->setLocks([$secondaryLock]);
        $resolved = new ResolveLockResponse();

        /** @var list<int> $resolveRegionIds */
        $resolveRegionIds = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $this->makeUndecidedStatusResponse()],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $secondaryResponse],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (&$resolveRegionIds, &$queue, &$index, $resolved): object {
            if ($request instanceof ResolveLockRequest) {
                $context = $request->getContext();
                $resolveRegionIds[] = $context === null ? -1 : (int) $context->getRegionId();
                return $resolved;
            }
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        /** @var list<array{int, string}> $invalidations */
        $invalidations = [];
        $this->regionCache->method('invalidate')->willReturnCallback(
            static function (int $regionId, string $reason) use (&$invalidations): void {
                $invalidations[] = [$regionId, $reason];
            },
        );

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock('a1', $lock);

        sort($resolveRegionIds);
        $this->assertSame([1, 2], $resolveRegionIds);
        sort($invalidations);
        $this->assertSame(
            [[1, 'lock_resolve'], [2, 'lock_resolve']],
            $invalidations,
            'every region that receives KvResolveLock must be invalidated',
        );
    }

    /**
     * Issue #1152: invalidation must use the RegionInfo sent to
     * KvResolveLock, even when the cache serves a newer region for the key
     * when the RPC returns.
     */
    public function testResolveAsyncCommitInvalidatesRpcRegionWhenCacheChanges(): void
    {
        $region1 = $this->makeRegion(1, '', 'm'); // holds the primary 'a1'
        $region2 = $this->makeRegion(2, 'm', ''); // holds the secondary 'x2'
        $newerRegion1 = $this->makeRegion(11, '', 'm');
        $newerRegion2 = $this->makeRegion(12, 'm', '');

        $cacheState = new \stdClass();
        $cacheState->changed = false;
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($region1, $region2, $newerRegion1, $newerRegion2, $cacheState): ?RegionInfo {
                foreach ($cacheState->changed ? [$newerRegion1, $newerRegion2] : [$region1, $region2] as $region) {
                    if (KeyOrder::inRange($key, $region->startKey, $region->endKey)) {
                        return $region;
                    }
                }

                return null;
            },
        );
        $this->pdClient->method('getStore')->willReturn($this->makeStore());

        $lock = new LockInfo();
        $lock->setKey('a1');
        $lock->setLockVersion(self::START_TS);
        $lock->setPrimaryLock('a1');
        $lock->setUseAsyncCommit(true);
        $lock->setMinCommitTs(4500);
        $lock->setSecondaries(['x2']);

        $secondaryLock = new LockInfo();
        $secondaryLock->setKey('x2');
        $secondaryLock->setLockVersion(self::START_TS);
        $secondaryResponse = new CheckSecondaryLocksResponse();
        $secondaryResponse->setLocks([$secondaryLock]);
        $resolved = new ResolveLockResponse();

        /** @var list<int> $resolveRegionIds */
        $resolveRegionIds = [];
        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $this->makeUndecidedStatusResponse()],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $secondaryResponse],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (&$resolveRegionIds, &$queue, &$index, $cacheState, $resolved): object {
            if ($request instanceof ResolveLockRequest) {
                $context = $request->getContext();
                $resolveRegionIds[] = $context === null ? -1 : (int) $context->getRegionId();
                $cacheState->changed = true;
                return $resolved;
            }
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        /** @var list<array{int, string}> $invalidations */
        $invalidations = [];
        $this->regionCache->method('invalidate')->willReturnCallback(
            static function (int $regionId, string $reason) use (&$invalidations): void {
                $invalidations[] = [$regionId, $reason];
            },
        );

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock('a1', $lock);

        sort($resolveRegionIds);
        $this->assertSame([1, 2], $resolveRegionIds);
        sort($invalidations);
        $this->assertSame(
            [[1, 'lock_resolve'], [2, 'lock_resolve']],
            $invalidations,
            'invalidation must use the region sent to KvResolveLock, not a fresh cache lookup',
        );
    }

    private function makeUndecidedStatusResponse(): CheckTxnStatusResponse
    {
        $status = new CheckTxnStatusResponse();
        $status->setCommitVersion(0);
        $status->setLockTtl(3000);

        return $status;
    }

    private function makeLockedSecondaryResponse(): CheckSecondaryLocksResponse
    {
        $secondaryLock = new LockInfo();
        $secondaryLock->setKey('s2');
        $secondaryLock->setLockVersion(self::START_TS);
        $locked = new CheckSecondaryLocksResponse();
        $locked->setLocks([$secondaryLock]);

        return $locked;
    }

    private function makeNotLeaderResolveResponse(): ResolveLockResponse
    {
        $notLeader = new NotLeader();
        $notLeader->setRegionId(1);
        $regionError = new Error();
        $regionError->setMessage('not leader');
        $regionError->setNotLeader($notLeader);
        $response = new ResolveLockResponse();
        $response->setRegionError($regionError);

        return $response;
    }

    /**
     * Drive an async-commit lock whose finalizing KvResolveLock answers
     * NotLeader. The flag decides who owns the NotLeader drop (issue #568).
     */
    private function resolveAsyncCommitAgainstNotLeader(bool $notLeaderOwnedByRetryExecutor): void
    {
        $this->stubRegionLookup([$this->makeRegion(1, '', '')]);

        $queue = [
            ['method' => 'KvCheckTxnStatus', 'response' => $this->makeUndecidedStatusResponse()],
            ['method' => 'KvCheckSecondaryLocks', 'response' => $this->makeLockedSecondaryResponse()],
            ['method' => 'KvResolveLock', 'response' => $this->makeNotLeaderResolveResponse()],
        ];
        $index = 0;
        $this->grpc->method('call')->willReturnCallback(function (
            string $addr,
            string $svc,
            string $method,
            ?object $request = null,
        ) use (
            &$queue,
            &$index
        ): object {
            $call = $queue[$index++] ?? null;
            if ($call === null || $call['method'] !== $method) {
                throw new \RuntimeException("Unexpected method at $index: $method");
            }
            return $call['response'];
        });

        $resolver = new LockResolver(
            $this->grpc,
            $this->regionResolver,
            $this->regionCache,
            $this->pdClient,
            self::START_TS,
        );
        $resolver->resolveLock(
            'p',
            $this->makeAsyncLock(),
            notLeaderOwnedByRetryExecutor: $notLeaderOwnedByRetryExecutor,
        );
    }

    public function testAsyncCommitResolveNotLeaderLeavesRegionCachedWhenExecutorOwned(): void
    {
        // The enclosing RetryExecutor's handleNotLeader() owns the drop and
        // can switch to the hinted leader; check() must not invalidate here.
        $this->regionCache->expects($this->never())->method('invalidate');
        $this->expectException(RegionException::class);

        $this->resolveAsyncCommitAgainstNotLeader(true);
    }

    public function testAsyncCommitResolveNotLeaderInvalidatesWhenNotOwnedByRetryExecutor(): void
    {
        // No retry executor wraps this call, so check() must self-invalidate
        // with 'not_leader' before throwing, as it already does on the
        // CheckTxnStatus / CheckSecondaryLocks paths.
        $this->regionCache->expects($this->once())
            ->method('invalidate')
            ->with(1, 'not_leader');
        $this->expectException(RegionException::class);

        $this->resolveAsyncCommitAgainstNotLeader(false);
    }
}
