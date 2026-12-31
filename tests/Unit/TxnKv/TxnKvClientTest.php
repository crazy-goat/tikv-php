<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\TxnKv;

use CrazyGoat\Proto\Kvrpcpb\CommandPri;
use CrazyGoat\Proto\Kvrpcpb\CommitRequest;
use CrazyGoat\Proto\Kvrpcpb\CommitResponse;
use CrazyGoat\Proto\Kvrpcpb\GetRequest;
use CrazyGoat\Proto\Kvrpcpb\GetResponse;
use CrazyGoat\Proto\Kvrpcpb\PrewriteRequest;
use CrazyGoat\Proto\Kvrpcpb\PrewriteResponse;
use CrazyGoat\TiKV\Client\Batch\BatchAsyncExecutor;
use CrazyGoat\TiKV\Client\Cache\StoreHealthTracker;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\ClientClosedException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Observability\InMemoryMetrics;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\TxnKv\Transaction;
use CrazyGoat\TiKV\Client\TxnKv\TransactionState;
use CrazyGoat\TiKV\Client\TxnKv\TransactionStatus;
use CrazyGoat\TiKV\Client\TxnKv\TxnKvClient;
use CrazyGoat\TiKV\Tests\Unit\Support\RegionFixtures;
use PHPUnit\Framework\TestCase;

class TxnKvClientTest extends TestCase
{
    use MockGrpcCallAsyncShim;

    public function testCreateThrowsOnEmptyPdEndpoints(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('PD endpoints array must not be empty');
        TxnKvClient::create([]);
    }

    public function testCreateRejectsTheSlowLogOption(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['slowLog'] is not supported by TxnKvClient");

        TxnKvClient::create(['pd:2379'], options: ['slowLog' => ['readThresholdMs' => 10]]);
    }

    public function testCreateRejectsAnyNonNullSlowLogValueBeforeParsingIt(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['slowLog'] is not supported by TxnKvClient");

        TxnKvClient::create(['pd:2379'], options: ['slowLog' => 'readThresholdMs=10']);
    }

    public function testCreateAcceptsAnExplicitlyNullSlowLogOption(): void
    {
        $client = TxnKvClient::create(['pd:2379'], options: ['slowLog' => null]);

        $this->assertInstanceOf(TxnKvClient::class, $client);
        $client->close();
    }

    public function testConstruction(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);

        $this->assertInstanceOf(TxnKvClient::class, $client);
    }

    public function testGetMetricsReturnsInjectedInstance(): void
    {
        $metrics = new InMemoryMetrics();
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
            metrics: $metrics,
        );

        $this->assertSame($metrics, $client->getMetrics());
    }

    public function testPdClientReturnsTheInstanceUsedForTimestamps(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->expects($this->once())
            ->method('getTimestamp')
            ->willReturn(1000);
        $client = new TxnKvClient($pdClient, $this->createMock(GrpcClientInterface::class));

        $this->assertSame($pdClient, $client->pdClient());

        // The accessor hands out the very client begin() uses, so a caller
        // reusing it for extra PD calls does not open a second connection.
        $txn = $client->begin();
        $txn->rollback();
    }

    public function testCreatePassesMetricsOptionToClient(): void
    {
        $metrics = new InMemoryMetrics();
        $client = TxnKvClient::create(
            ['pd:2379'],
            options: ['metrics' => $metrics],
        );

        $this->assertSame($metrics, $client->getMetrics());
        $client->close();
    }

    public function testBeginRejectsNonBoolEagerPessimisticLocks(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['eagerPessimisticLocks'] must be a bool");
        $client->begin(['eagerPessimisticLocks' => 'yes']); // @phpstan-ignore argument.type
    }

    public function testTransactionsShareOneResolvedStatusCache(): void
    {
        $region = RegionFixtures::region();
        $store = RegionFixtures::store();
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(5000);
        $pdClient->method('getLowResolutionTimestamp')->willReturn(5000);
        $pdClient->method('getStore')->willReturn($store);
        $pdClient->method('getRegion')->willReturn($region);
        $pdClient->method('scanRegions')->willReturn([$region]);

        $lock = new \CrazyGoat\Proto\Kvrpcpb\LockInfo();
        $lock->setKey('k1');
        $lock->setPrimaryLock('k1');
        $lock->setLockVersion(2000);
        $keyError = new \CrazyGoat\Proto\Kvrpcpb\KeyError();
        $keyError->setLocked($lock);
        $lockedResponse = new GetResponse();
        $lockedResponse->setError($keyError);
        $valueResponse = new GetResponse();
        $valueResponse->setValue('v');
        $status = new \CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse();
        $status->setCommitVersion(3000);

        $statusChecks = 0;
        $locksServed = 0;
        $grpc = $this->createMock(GrpcClientInterface::class);
        $this->shimCallAsync($grpc);
        $grpc->method('call')->willReturnCallback(
            function (
                string $a,
                string $s,
                string $method
            ) use (
                &$statusChecks,
                &$locksServed,
                $lockedResponse,
                $valueResponse,
                $status,
            ): object {
                return match ($method) {
                    'KvGet' => $locksServed++ % 2 === 0 ? $lockedResponse : $valueResponse,
                    'KvCheckTxnStatus' => $this->countAndReturn($statusChecks, $status),
                    'KvResolveLock' => new \CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse(),
                    default => throw new \RuntimeException('Unexpected ' . $method),
                };
            },
        );

        $client = new TxnKvClient($pdClient, $grpc);
        foreach ([1, 2] as $_) {
            $txn = $client->begin(['pessimistic' => false]);
            $this->assertSame('v', $txn->get('k1'));
            $txn->rollback();
        }

        $this->assertSame(2, intdiv($locksServed, 2), 'both transactions met the lock');
        $this->assertSame(1, $statusChecks, 'the second transaction reuses the cached outcome');
    }

    public function testBeginDefaultsToPessimistic(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $client = new TxnKvClient($pdClient, $this->createMock(GrpcClientInterface::class));

        // Issue #182: the issue called the pessimistic default a defect in
        // itself ("Pessimistic is the begin() default"), so the default is a
        // contract of its own. Until this test existed, flipping
        // `$options['pessimistic'] ?? true` to `?? false` passed the whole
        // Unit suite: every other test names the mode explicitly, and the two
        // mode tests below pass it in.
        $txn = $client->begin();

        $this->assertTrue($txn->isPessimistic());
        $txn->rollback();
    }

    public function testBeginDefaultsToEagerPessimisticLocks(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $client = new TxnKvClient($pdClient, $this->createMock(GrpcClientInterface::class));

        $txn = $client->begin();
        $property = new \ReflectionProperty(Transaction::class, 'eagerPessimisticLocks');

        $this->assertTrue($property->getValue($txn));
        $txn->rollback();
    }

    public function testBeginCanDisableEagerPessimisticLocks(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $client = new TxnKvClient($pdClient, $this->createMock(GrpcClientInterface::class));

        $txn = $client->begin(['eagerPessimisticLocks' => false]);
        $property = new \ReflectionProperty(Transaction::class, 'eagerPessimisticLocks');

        $this->assertFalse($property->getValue($txn));
        $txn->rollback();
    }

    public function testCloseThrowsOnBeginAfterClose(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $client->close();

        $this->expectException(ClientClosedException::class);
        $client->begin();
    }

    public function testBeginReturnsActiveTransaction(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin();

        $this->assertInstanceOf(Transaction::class, $txn);
        $this->assertSame(TransactionStatus::Active, $txn->getStatus());
        $this->assertSame(1000, $txn->getStartTs());
    }

    public function testBeginWithPessimisticMode(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(2000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['pessimistic' => true]);

        $this->assertTrue($txn->isPessimistic());
    }

    public function testBeginWithOptimisticMode(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(3000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['pessimistic' => false]);

        $this->assertFalse($txn->isPessimistic());
    }

    // ========================================================================
    // beginOptimistic() / beginPessimistic() — issue #439
    // ========================================================================

    public function testBeginOptimisticCreatesAnOptimisticTransaction(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginOptimistic();

        $this->assertFalse($txn->isPessimistic());
        $this->assertSame(TransactionStatus::Active, $txn->getStatus());
        $this->assertSame(6000, $txn->getStartTs());
    }

    public function testBeginPessimisticCreatesAPessimisticTransaction(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(7000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginPessimistic();

        $this->assertTrue($txn->isPessimistic());
        $this->assertSame(TransactionStatus::Active, $txn->getStatus());
        $this->assertSame(7000, $txn->getStartTs());
    }

    public function testBeginOptimisticKeepsThePriorityOption(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(8000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginOptimistic(['priority' => CommandPri::High]);

        $this->assertFalse($txn->isPessimistic());
        $this->assertSame(CommandPri::High, $txn->getPriority());
    }

    public function testBeginPessimisticKeepsThePriorityOption(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(9000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginPessimistic(['priority' => CommandPri::Low]);

        $this->assertTrue($txn->isPessimistic());
        $this->assertSame(CommandPri::Low, $txn->getPriority());
    }

    public function testBeginOptimisticAcceptsARedundantPessimisticOption(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(10000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginOptimistic(['pessimistic' => false]);

        $this->assertFalse($txn->isPessimistic());
    }

    public function testBeginOptimisticRejectsAContradictingPessimisticOption(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(11000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("beginOptimistic() fixes the transaction mode");
        $client->beginOptimistic(['pessimistic' => true]);
    }

    public function testBeginPessimisticRejectsAContradictingPessimisticOption(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(12000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("beginPessimistic() fixes the transaction mode");
        $client->beginPessimistic(['pessimistic' => false]);
    }

    public function testBeginOptimisticThrowsAfterClose(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $client->close();

        $this->expectException(ClientClosedException::class);
        $client->beginOptimistic();
    }

    public function testBeginOptimisticReportsTheClosedClientBeforeAContradictingOption(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $client->close();

        // The closed client comes first, exactly as in begin(): the mode
        // check must not hide the reason why no transaction can be started.
        $this->expectException(ClientClosedException::class);
        $client->beginOptimistic(['pessimistic' => true]);
    }

    public function testBeginOptimisticSharesTheValidationOfBegin(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(13000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);

        // The option handling stays in begin(), so the new entry points
        // reject a malformed option with the same error as begin() does.
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['enable1Pc'] must be a bool");
        $client->beginOptimistic(['enable1Pc' => 'yes']); // @phpstan-ignore argument.type
    }

    public function testBeginPessimisticForwardsTheLockWaitTime(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(14000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginPessimistic(['lockWaitTimeMs' => 250]);
        $property = new \ReflectionProperty(Transaction::class, 'lockWaitTimeMs');

        $this->assertSame(250, $property->getValue($txn));
    }

    public function testBeginOptimisticForwardsTheLockWaitTime(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(15000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginOptimistic(['lockWaitTimeMs' => 250]);
        $property = new \ReflectionProperty(Transaction::class, 'lockWaitTimeMs');

        $this->assertSame(250, $property->getValue($txn));
    }

    // ========================================================================
    // Cluster ID
    // ========================================================================

    public function testGetClusterIdReturnsNullWhenNotDiscovered(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);

        $this->assertNull($client->getClusterId());
    }

    public function testGetClusterIdReturnsDiscoveredId(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(67890);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);

        $this->assertSame(67890, $client->getClusterId());
    }

    // ========================================================================
    // close()
    // ========================================================================

    public function testCloseCallsGrpcAndPdClientClose(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $pdCloses = 0;
        $pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): void {
                ++$pdCloses;
            });

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpcCloses = 0;
        $grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): void {
                ++$grpcCloses;
            });

        $client = new TxnKvClient($pdClient, $grpc, ownsGrpcClient: true, ownsPdClient: true);
        $client->close();

        $this->assertSame(1, $grpcCloses);
        $this->assertSame(1, $pdCloses);
    }

    public function testReapIdleChannelsForwardsToTheTransport(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('reapIdleChannels');

        (new TxnKvClient($pdClient, $grpc))->reapIdleChannels();
    }

    public function testReapIdleChannelsIsANoOpAfterClose(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('reapIdleChannels');

        $client = new TxnKvClient($pdClient, $grpc);
        $client->close();
        $client->reapIdleChannels();
    }

    public function testCloseIdempotent(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $pdCloses = 0;
        $pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): void {
                ++$pdCloses;
            });

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpcCloses = 0;
        $grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): void {
                ++$grpcCloses;
            });

        $client = new TxnKvClient($pdClient, $grpc, ownsGrpcClient: true, ownsPdClient: true);
        $client->close();
        $client->close(); // second close must not throw or call close again

        $this->assertSame(1, $grpcCloses, 'the gRPC transport must be closed exactly once');
        $this->assertSame(1, $pdCloses, 'the PD client must be closed exactly once');
    }

    public function testCloseContinuesWhenGrpcCloseThrows(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $pdCloses = 0;
        $pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): void {
                ++$pdCloses;
            });

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpcCloses = 0;
        $grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): never {
                ++$grpcCloses;
                throw new \RuntimeException('grpc boom');
            });

        $client = new TxnKvClient($pdClient, $grpc, ownsGrpcClient: true, ownsPdClient: true);
        $client->close();

        $this->assertSame(1, $grpcCloses);
        $this->assertSame(1, $pdCloses, 'a throwing gRPC close must not skip the PD close');
    }

    public function testCloseContinuesWhenPdCloseThrows(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $pdCloses = 0;
        $pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): never {
                ++$pdCloses;
                throw new \RuntimeException('pd boom');
            });

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpcCloses = 0;
        $grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): void {
                ++$grpcCloses;
            });

        $client = new TxnKvClient($pdClient, $grpc, ownsGrpcClient: true, ownsPdClient: true);
        $client->close();

        $this->assertSame(1, $grpcCloses, 'a throwing PD close must not undo the gRPC close');
        $this->assertSame(1, $pdCloses);
    }

    public function testCloseSwallowsBothSubCloseExceptions(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $pdCloses = 0;
        $pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): never {
                ++$pdCloses;
                throw new \RuntimeException('pd boom');
            });

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpcCloses = 0;
        $grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): never {
                ++$grpcCloses;
                throw new \RuntimeException('grpc boom');
            });

        $client = new TxnKvClient($pdClient, $grpc, ownsGrpcClient: true, ownsPdClient: true);
        $client->close();

        $this->assertSame(1, $grpcCloses);
        $this->assertSame(1, $pdCloses);
    }

    // ========================================================================
    // begin() — priority option (stored on the transaction, sent on the wire)
    // ========================================================================

    public function testBeginWithPriorityReachesTheRpcContext(): void
    {
        // The priority option must reach the wire, not only the transaction
        // object: the previous version of this test (then named
        // testBeginWithPriorityPropagatesToTransaction) asserted
        // $txn->getPriority() alone — a constructor round-trip that stayed
        // green while the value never left the client (issue #336).
        //
        // The exhaustive per-RPC priority matrix deliberately lives in
        // TransactionTest (testPriorityIsCarriedOnGetPrewriteAndCommitContexts(),
        // ::testPriorityIsCarriedOnBatchGetAndScanContexts(),
        // ::testPriorityIsCarriedOnPessimisticLockContext() and
        // ::testPriorityIsCarriedOnRollbackContexts()), which build the
        // transaction directly. The overlap here on KvGet / KvPrewrite /
        // KvCommit is intentional: this is the only test that drives
        // TxnKvClient::begin(), so it proves the option survives the client
        // entry point into the RPC contexts — a break in begin() fails here
        // and nowhere else (issue #686). The stored value itself is pinned by
        // testBeginWithPriorityStoresHighOnTransaction() (issue #778).
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(4000);
        $pdClient->method('getClusterId')->willReturn(null);
        $pdClient->method('getRegion')->willReturn(RegionFixtures::region());
        $pdClient->method('getStore')->willReturn(RegionFixtures::store());

        $capturedRequests = [];
        $grpc = $this->createMock(GrpcClientInterface::class);
        $this->shimCallAsync($grpc);
        $grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method, mixed $request) use (&$capturedRequests): object {
                if (in_array($method, ['KvGet', 'KvPrewrite', 'KvCommit'], true)) {
                    $capturedRequests[$method] = $request;
                }

                return match ($method) {
                    'KvGet' => new GetResponse(),
                    'KvPrewrite' => new PrewriteResponse(),
                    'KvCommit' => new CommitResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['pessimistic' => false, 'priority' => CommandPri::High]);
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

    public function testBeginResourceGroupOverridesTheClientDefault(): void
    {
        // begin() overrides one resource-control field without dropping the
        // client-wide default for the other (issue #427).
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(4000);
        $pdClient->method('getClusterId')->willReturn(null);
        $pdClient->method('getRegion')->willReturn(RegionFixtures::region());
        $pdClient->method('getStore')->willReturn(RegionFixtures::store());

        $capturedRequest = null;
        $grpc = $this->createMock(GrpcClientInterface::class);
        $this->shimCallAsync($grpc);
        $grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method, mixed $request) use (&$capturedRequest): object {
                if ($method === 'KvGet') {
                    $capturedRequest = $request;
                }

                return new GetResponse();
            },
        );

        $client = new TxnKvClient(
            $pdClient,
            $grpc,
            resourceControl: new ResourceControl('client-group', 'client-tag'),
        );
        $txn = $client->begin(['pessimistic' => false, 'resourceGroup' => 'txn-group']);
        $txn->get('k1');

        $this->assertInstanceOf(GetRequest::class, $capturedRequest);
        $context = $capturedRequest->getContext();
        $this->assertNotNull($context);
        $controlContext = $context->getResourceControlContext();
        $this->assertNotNull($controlContext);
        $this->assertSame('txn-group', $controlContext->getResourceGroupName());
        $this->assertSame('client-tag', $context->getResourceGroupTag());
    }

    public function testBeginRejectsAnInvalidResourceGroup(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("begin() options['resourceGroup'] must be a string");
        $client->begin(['resourceGroup' => 42]); // @phpstan-ignore argument.type
    }

    public function testBeginWithoutPriorityStoresNormalOnTransaction(): void
    {
        // A constructor round-trip, not a wire-level guarantee: begin() must
        // store CommandPri::Normal on the Transaction when no priority option
        // is given. The Context of a default-priority request is pinned by
        // TransactionTest::testDefaultPriorityIsNormalOnEveryRequestContext().
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(5000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin();

        $this->assertSame(CommandPri::Normal, $txn->getPriority());
    }

    public function testBeginWithPriorityStoresHighOnTransaction(): void
    {
        // The stored-value counterpart of
        // testBeginWithoutPriorityStoresNormalOnTransaction(): begin() must
        // keep a valid CommandPri on the Transaction. The wire-level guarantee
        // lives in testBeginWithPriorityReachesTheRpcContext(); this test only
        // pins the constructor round-trip.
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(5500);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['priority' => CommandPri::High]);

        $this->assertSame(CommandPri::High, $txn->getPriority());
    }

    // ========================================================================
    // begin() — pessimistic-lock wait timeout (issue #443, DIV-07)
    // ========================================================================

    public function testBeginWithLockWaitTimePropagatesToTransaction(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['lockWaitTimeMs' => 250]);
        $property = new \ReflectionProperty(Transaction::class, 'lockWaitTimeMs');

        $this->assertSame(250, $property->getValue($txn));
    }

    // ========================================================================
    // begin() — configurable lock TTLs (issue #429, GAP-15)
    // ========================================================================

    public function testBeginForwardsTheConfiguredLockTtls(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['optimisticLockTtlMs' => 5000, 'pessimisticLockTtlMs' => 20000]);

        $this->assertSame(5000, (new \ReflectionProperty(Transaction::class, 'optimisticLockTtlMs'))->getValue($txn));
        $this->assertSame(20000, (new \ReflectionProperty(Transaction::class, 'pessimisticLockTtlMs'))->getValue($txn));
    }

    public function testBeginUsesTheDefaultLockTtls(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->beginOptimistic();

        $this->assertSame(10000, (new \ReflectionProperty(Transaction::class, 'optimisticLockTtlMs'))->getValue($txn));
        $this->assertSame(30000, (new \ReflectionProperty(Transaction::class, 'pessimisticLockTtlMs'))->getValue($txn));
    }

    /**
     * Issue #851: begin() warns when the write timeout reaches the lock
     * TTL — at equality a single write RPC can already consume the whole
     * lock lifetime. Boundary: equal warns, just below stays silent.
     */
    public function testBeginWarnsWhenWriteTimeoutEqualsLockTtl(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);
        $logger = $this->createMock(\Psr\Log\LoggerInterface::class);
        $logger->expects($this->once())->method('warning')
            ->with(
                $this->stringContains('issue #851'),
                ['writeTimeoutMs' => 10000, 'lockTtlMs' => 10000, 'pessimistic' => false],
            );

        $client = new TxnKvClient(
            $pdClient,
            $grpc,
            logger: $logger,
            timeoutConfig: new \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig(writeTimeoutMs: 10000),
        );
        $client->begin(['pessimistic' => false]);
    }

    public function testBeginWarnsWhenWriteTimeoutExceedsLockTtl(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);
        $logger = $this->createMock(\Psr\Log\LoggerInterface::class);
        $logger->expects($this->once())->method('warning')
            ->with(
                $this->stringContains('issue #851'),
                ['writeTimeoutMs' => 20000, 'lockTtlMs' => 10000, 'pessimistic' => false],
            );

        $client = new TxnKvClient(
            $pdClient,
            $grpc,
            logger: $logger,
            timeoutConfig: new \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig(writeTimeoutMs: 20000),
        );
        $client->begin(['pessimistic' => false]);
    }

    public function testBeginStaysSilentWhenWriteTimeoutIsBelowLockTtl(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);
        $logger = $this->createMock(\Psr\Log\LoggerInterface::class);
        $logger->expects($this->never())->method('warning')
            ->with($this->stringContains('issue #851'));

        $client = new TxnKvClient(
            $pdClient,
            $grpc,
            logger: $logger,
            timeoutConfig: new \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig(writeTimeoutMs: 9999),
        );
        $client->begin(['pessimistic' => false]);
    }

    /**
     * Issue #851: the pessimistic mode compares against the pessimistic
     * TTL, so the default write timeout (5000) stays silent against the
     * default pessimistic TTL (30000) and warns at equality only.
     */
    public function testBeginWarnsInPessimisticModeAtEquality(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);
        $logger = $this->createMock(\Psr\Log\LoggerInterface::class);
        $logger->expects($this->once())->method('warning')
            ->with(
                $this->stringContains('issue #851'),
                ['writeTimeoutMs' => 30000, 'lockTtlMs' => 30000, 'pessimistic' => true],
            );

        $client = new TxnKvClient(
            $pdClient,
            $grpc,
            logger: $logger,
            timeoutConfig: new \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig(writeTimeoutMs: 30000),
        );
        $client->begin(['pessimistic' => true]);
    }
    /**
     * @return iterable<string, array{string, mixed, string}>
     */
    public static function invalidLockTtlProvider(): iterable
    {
        foreach (['optimisticLockTtlMs', 'pessimisticLockTtlMs'] as $key) {
            yield $key . ' zero' => [$key, 0, "options['$key'] must be between 1 and 120000"];
            yield $key . ' negative' => [$key, -1, "options['$key'] must be between 1 and 120000"];
            yield $key . ' above cap' => [$key, 120001, "options['$key'] must be between 1 and 120000"];
            yield $key . ' string' => [$key, '5000', "options['$key'] must be an int (milliseconds), string given"];
        }
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('invalidLockTtlProvider')]
    public function testBeginRejectsAnInvalidLockTtl(string $key, mixed $value, string $message): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new TxnKvClient($pdClient, $grpc);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage($message);
        $client->begin([$key => $value]); // @phpstan-ignore argument.type
    }

    public function testBeginWithoutLockWaitTimeUsesTheDefault(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin();
        $property = new \ReflectionProperty(Transaction::class, 'lockWaitTimeMs');

        $this->assertSame(Transaction::DEFAULT_LOCK_WAIT_TIME_MS, $property->getValue($txn));
    }

    public function testBeginRejectsNonIntLockWaitTime(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['lockWaitTimeMs'] must be an int");
        $client->begin(['lockWaitTimeMs' => '250']); // @phpstan-ignore argument.type
    }

    public function testBeginRejectsNegativeLockWaitTime(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['lockWaitTimeMs'] must be >= 0");
        $client->begin(['lockWaitTimeMs' => -1]);
    }

    public function testBeginPassesPriorityToTheLockResolver(): void
    {
        // Issue #668: begin() must wire the validated priority into the
        // LockResolver it builds for the transaction, or every
        // lock-resolution RPC keeps CommandPri::Normal.
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(7000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['priority' => \CrazyGoat\Proto\Kvrpcpb\CommandPri::High]);

        $resolverProperty = new \ReflectionProperty(Transaction::class, 'lockResolver');
        $lockResolver = $resolverProperty->getValue($txn);
        $this->assertIsObject($lockResolver);
        $priorityProperty = new \ReflectionProperty($lockResolver, 'priority');

        $this->assertSame(
            \CrazyGoat\Proto\Kvrpcpb\CommandPri::High,
            $priorityProperty->getValue($lockResolver),
        );
    }

    public function testBeginRejectsUnknownPriority(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(
            "options['priority'] must be one of CommandPri::Normal (0), CommandPri::Low (1), "
            . 'CommandPri::High (2); 5 given',
        );
        $client->begin(['priority' => 5]);
    }

    public function testBeginRejectsNonIntPriority(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(
            "options['priority'] must be one of CommandPri::Normal (0), CommandPri::Low (1), "
            . 'CommandPri::High (2)',
        );
        $client->begin(['priority' => 'high']); // @phpstan-ignore argument.type
    }

    /** @return iterable<string, array{int}> */
    public static function acceptedPriorityProvider(): iterable
    {
        yield 'Normal' => [0];
        yield 'Low' => [1];
        yield 'High' => [2];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('acceptedPriorityProvider')]
    public function testBeginAcceptsEveryCommandPriValue(int $priority): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $txn = $client->begin(['priority' => $priority]);

        $property = new \ReflectionProperty(Transaction::class, 'priority');
        $this->assertSame($priority, $property->getValue($txn));
    }

    public function testClientWideLockWaitTimeIsInheritedByBegin(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc, lockWaitTimeMs: 250);
        $txn = $client->begin();
        $property = new \ReflectionProperty(Transaction::class, 'lockWaitTimeMs');

        $this->assertSame(250, $property->getValue($txn));
    }

    public function testBeginLockWaitTimeOverridesTheClientWideDefault(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc, lockWaitTimeMs: 250);
        $txn = $client->begin(['lockWaitTimeMs' => 750]);
        $property = new \ReflectionProperty(Transaction::class, 'lockWaitTimeMs');

        $this->assertSame(750, $property->getValue($txn));
    }

    public function testConstructorRejectsANegativeClientWideLockWaitTime(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('lockWaitTimeMs must be >= 0');

        new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
            lockWaitTimeMs: -1,
        );
    }

    public function testCreateForwardsTheClientWideLockWaitTime(): void
    {
        $client = TxnKvClient::create(['pd:2379'], options: ['lockWaitTimeMs' => 250]);
        $property = new \ReflectionProperty(TxnKvClient::class, 'lockWaitTimeMs');

        $this->assertSame(250, $property->getValue($client));
        $client->close();
    }

    public function testCreateForwardsStoreHealthOptionsToTheTracker(): void
    {
        $client = TxnKvClient::create(['pd:2379'], options: [
            'grpcClient' => $this->createMock(GrpcClientInterface::class),
            'storeHealthFailureThreshold' => 2,
            'storeHealthCooldownMs' => 2500,
            'storeHealthFailureWindowMs' => 30000,
            'storeHealthSlowThresholdMs' => 750,
        ]);

        $resolver = (new \ReflectionProperty(TxnKvClient::class, 'regionResolver'))->getValue($client);
        self::assertInstanceOf(RegionResolver::class, $resolver);
        $tracker = (new \ReflectionProperty(RegionResolver::class, 'storeHealth'))->getValue($resolver);
        self::assertInstanceOf(StoreHealthTracker::class, $tracker);
        self::assertSame(2, (new \ReflectionProperty(StoreHealthTracker::class, 'failureThreshold'))->getValue($tracker));
        self::assertSame(2500, (new \ReflectionProperty(StoreHealthTracker::class, 'cooldownMs'))->getValue($tracker));
        self::assertSame(30000, (new \ReflectionProperty(StoreHealthTracker::class, 'failureWindowMs'))->getValue($tracker));
        self::assertSame(750, (new \ReflectionProperty(StoreHealthTracker::class, 'slowResponseThresholdMs'))->getValue($tracker));

        $client->close();
    }

    public function testCreateUsesStoreHealthDefaults(): void
    {
        $client = TxnKvClient::create(['pd:2379'], options: [
            'grpcClient' => $this->createMock(GrpcClientInterface::class),
        ]);

        $resolver = (new \ReflectionProperty(TxnKvClient::class, 'regionResolver'))->getValue($client);
        self::assertInstanceOf(RegionResolver::class, $resolver);
        $tracker = (new \ReflectionProperty(RegionResolver::class, 'storeHealth'))->getValue($resolver);
        self::assertInstanceOf(StoreHealthTracker::class, $tracker);
        self::assertSame(3, (new \ReflectionProperty(StoreHealthTracker::class, 'failureThreshold'))->getValue($tracker));
        self::assertSame(1000, (new \ReflectionProperty(StoreHealthTracker::class, 'cooldownMs'))->getValue($tracker));
        self::assertSame(60000, (new \ReflectionProperty(StoreHealthTracker::class, 'failureWindowMs'))->getValue($tracker));
        self::assertSame(0, (new \ReflectionProperty(StoreHealthTracker::class, 'slowResponseThresholdMs'))->getValue($tracker));

        $client->close();
    }

    /**
     * @return iterable<string, array{string, mixed, string}>
     */
    public static function invalidStoreHealthOptionProvider(): iterable
    {
        yield 'threshold zero' => ['storeHealthFailureThreshold', 0, "options['storeHealthFailureThreshold'] must be >= 1"];
        yield 'threshold string' => ['storeHealthFailureThreshold', '3', "options['storeHealthFailureThreshold'] must be an int, string given"];
        yield 'cooldown negative' => ['storeHealthCooldownMs', -1, "options['storeHealthCooldownMs'] must be >= 0"];
        yield 'window zero' => ['storeHealthFailureWindowMs', 0, "options['storeHealthFailureWindowMs'] must be >= 1"];
        yield 'slow threshold negative' => ['storeHealthSlowThresholdMs', -1, "options['storeHealthSlowThresholdMs'] must be >= 0"];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('invalidStoreHealthOptionProvider')]
    public function testCreateRejectsAnInvalidStoreHealthOption(string $key, mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage($message);

        TxnKvClient::create(['pd:2379'], options: ['grpcClient' => $this->createMock(GrpcClientInterface::class), $key => $value]);
    }

    public function testV2CreateRejectsAnInvalidStoreHealthOptionBeforeAnyPdRpc(): void
    {
        // Issue #914 (review): with API V2 the keyspace resolution costs
        // a PD RPC; the configuration error must still win.
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['storeHealthFailureThreshold'] must be >= 1");

        TxnKvClient::create(['127.0.0.1:2379'], options: [
            'apiVersion' => 2,
            'storeHealthFailureThreshold' => 0,
        ]);
    }

    // ========================================================================
    // begin() — prewrite/commit fan-out concurrency cap (issue #789)
    // ========================================================================

    public function testBeginForwardsTheMaxConcurrency(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin(['maxConcurrency' => 4]);
        $property = new \ReflectionProperty(Transaction::class, 'maxConcurrency');

        $this->assertSame(4, $property->getValue($txn));
    }

    public function testBeginWithoutMaxConcurrencyUsesTheDefault(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc);
        $txn = $client->begin();
        $property = new \ReflectionProperty(Transaction::class, 'maxConcurrency');

        $this->assertSame(BatchAsyncExecutor::DEFAULT_MAX_CONCURRENCY, $property->getValue($txn));
    }

    public function testClientWideMaxConcurrencyIsInheritedByBegin(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc, maxConcurrency: 3);
        $txn = $client->begin();
        $property = new \ReflectionProperty(Transaction::class, 'maxConcurrency');

        $this->assertSame(3, $property->getValue($txn));
    }

    public function testBeginMaxConcurrencyOverridesTheClientWideDefault(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(6000);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $client = new TxnKvClient($pdClient, $grpc, maxConcurrency: 3);
        $txn = $client->begin(['maxConcurrency' => 8]);
        $property = new \ReflectionProperty(Transaction::class, 'maxConcurrency');

        $this->assertSame(8, $property->getValue($txn));
    }

    public function testCreateForwardsTheClientWideMaxConcurrency(): void
    {
        $client = TxnKvClient::create(['pd:2379'], options: ['maxConcurrency' => 5]);
        $property = new \ReflectionProperty(TxnKvClient::class, 'maxConcurrency');

        $this->assertSame(5, $property->getValue($client));
        $client->close();
    }

    public function testCreateRejectsANonPositiveMaxConcurrency(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['maxConcurrency'] must be >= 1");

        TxnKvClient::create(['pd:2379'], options: ['maxConcurrency' => 0]);
    }

    public function testCreateRejectsANonIntMaxConcurrency(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['maxConcurrency'] must be an int");

        TxnKvClient::create(['pd:2379'], options: ['maxConcurrency' => '16']);
    }

    public function testConstructorRejectsANonPositiveClientWideMaxConcurrency(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('maxConcurrency must be >= 1');

        new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
            maxConcurrency: 0,
        );
    }

    public function testBeginRejectsANonPositiveMaxConcurrency(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['maxConcurrency'] must be >= 1");
        $client->begin(['maxConcurrency' => 0]);
    }

    public function testBeginRejectsANonIntMaxConcurrency(): void
    {
        $client = new TxnKvClient(
            $this->createMock(PdClientInterface::class),
            $this->createMock(GrpcClientInterface::class),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['maxConcurrency'] must be an int");
        $client->begin(['maxConcurrency' => '4']); // @phpstan-ignore argument.type
    }

    private function countAndReturn(int &$counter, object $response): object
    {
        $counter++;

        return $response;
    }

    public function testBeginTracksTheClockReadingTakenBeforeTheStartTimestamp(): void
    {
        $nowMs = 1_000_000;
        $pdClient = $this->createMock(PdClientInterface::class);
        // The start timestamp fetch takes 250 ms, as a slow PD round trip would.
        $pdClient->method('getTimestamp')->willReturnCallback(static function () use (&$nowMs): int {
            $nowMs += 250;

            return 2000;
        });
        $client = new TxnKvClient(
            $pdClient,
            $this->createMock(GrpcClientInterface::class),
            clock: static function () use (&$nowMs): int {
                return $nowMs;
            },
        );

        $transaction = $client->begin();

        $stateProperty = new \ReflectionProperty(Transaction::class, 'state');
        $state = $stateProperty->getValue($transaction);
        $this->assertInstanceOf(TransactionState::class, $state);
        $this->assertSame(1_000_000, $state->getStartedAtMs());
        $this->assertSame(1_000_250, $nowMs);
    }
}
