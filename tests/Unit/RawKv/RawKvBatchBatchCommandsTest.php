<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\RawKv;

use CrazyGoat\Proto\Kvrpcpb\KeyError;
use CrazyGoat\Proto\Kvrpcpb\KvPair;
use CrazyGoat\Proto\Kvrpcpb\RawBatchGetResponse;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\Proto\Tikvpb\BatchCommandsRequest;
use CrazyGoat\Proto\Tikvpb\BatchCommandsResponse;
use CrazyGoat\TiKV\Client\Batch\BatchCommands\BatchCommandsMultiplexer;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\BatchDeadlineExceededException;
use CrazyGoat\TiKV\Client\Exception\KeyErrorException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\RawKv\RawKvBatch;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Tests\Unit\Batch\FakeBatchCommandsTransport;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

/**
 * Pure-PHP half of the RawKvBatch BatchCommands integration (issue #418):
 * the multiplexed path is exercised against the fake transport seam — no
 * ext-grpc involved, so this class runs in the Unit suite. The flag-off
 * identity and unary-fallback tests (which exercise the real unary
 * dispatch, Grpc\Call) live in RawKvBatchBatchCommandsGrpcTest (Grpc
 * suite, same rule as RawKvBatchTest — PR #484).
 */
final class RawKvBatchBatchCommandsTest extends TestCase
{
    private GrpcClientInterface&MockObject $grpc;
    private RegionCacheInterface&MockObject $regionCache;
    private PdClientInterface&MockObject $pdClient;

    protected function setUp(): void
    {
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->regionCache = $this->createMock(RegionCacheInterface::class);
        $this->pdClient = $this->createMock(PdClientInterface::class);
    }

    private function region(int $id, string $startKey, string $endKey): RegionInfo
    {
        return new RegionInfo(
            regionId: $id,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: $startKey,
            endKey: $endKey,
        );
    }

    private function stubCluster(): void
    {
        // Region 1: ['', 'm'), region 2: ['m', '') — both led by store 1.
        $regions = [
            1 => $this->region(1, '', 'm'),
            2 => $this->region(2, 'm', ''),
        ];
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $regions[1] : $regions[2],
        );
        $this->pdClient->method('scanRegions')->willReturn(array_values($regions));
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');
        $this->pdClient->method('getStore')->willReturn($store);
    }

    private function createRawKvBatch(?BatchCommandsMultiplexer $multiplexer, ?TimeoutConfig $timeoutConfig = null): RawKvBatch
    {
        return new RawKvBatch(
            $this->grpc,
            new RegionResolver($this->pdClient, $this->regionCache),
            $timeoutConfig ?? new TimeoutConfig(),
            new NullLogger(),
            batchCommands: $multiplexer,
        );
    }

    private function createRetryExecutor(int $maxAttempts = 1): RetryExecutor
    {
        return new RetryExecutor(
            20000,
            600000,
            $this->regionCache,
            $this->grpc,
            new RegionResolver($this->pdClient, $this->regionCache),
            new NullLogger(),
            $maxAttempts,
        );
    }

    public function testBatchGetMultiplexesOneRoundTripPerStore(): void
    {
        $this->stubCluster();
        // The multiplexed path never touches the unary gRPC layer.
        $this->grpc->expects($this->never())->method('getChannel');

        $fake = new FakeBatchCommandsTransport();
        $batch = $this->createRawKvBatch(new BatchCommandsMultiplexer($fake));

        // Two regions → two sub-batches, both on the same store: the AC is
        // ONE BatchCommands round trip instead of two unary RawBatchGet RPCs
        // (the wall-clock/RPC-count reduction pattern of the #295 fan-out
        // tests, counted at the transport seam).
        $results = $batch->batchGet(['a', 'z'], $this->createRetryExecutor());

        self::assertCount(1, $fake->exchanges, 'two sub-batches on one store must share one stream round trip');
        self::assertCount(2, $fake->exchanges[0]['ids']);
        self::assertSame('v:a', $results['a'], 'out-of-order responses must be correlated back to the right entry');
        self::assertSame('v:z', $results['z']);
    }

    /**
     * Issue #303 (PERF-16): the multiplexed path defers the per-pair KeyError
     * check to the value-collection loop, so a pair error must still be
     * raised. The exception escapes directly (not wrapped in
     * BatchPartialFailureException), exactly as before.
     */
    public function testBatchGetMultiplexedPerPairErrorIsRaised(): void
    {
        $this->stubCluster();
        $this->grpc->expects($this->never())->method('getChannel');

        $responder = static function (
            string $address,
            BatchCommandsRequest $request,
            array $requestIds,
        ): array {
            $keyError = new KeyError();
            $keyError->setRetryable('too old');
            $pair = new KvPair();
            $pair->setKey('a');
            $pair->setError($keyError);

            $rawBatchGet = new RawBatchGetResponse();
            $rawBatchGet->setPairs([$pair]);

            $oneof = new BatchCommandsResponse\Response();
            $oneof->setRawBatchGet($rawBatchGet);

            $ids = array_reverse($requestIds);
            $wire = new BatchCommandsResponse();
            $wire->setRequestIds($ids);
            $wire->setResponses(array_fill(0, count($ids), $oneof));

            return [$wire];
        };

        $batch = $this->createRawKvBatch(new BatchCommandsMultiplexer(
            new FakeBatchCommandsTransport($responder),
        ));

        $this->expectException(KeyErrorException::class);
        $this->expectExceptionMessage('retryable: too old');

        $batch->batchGet(['a'], $this->createRetryExecutor());
    }

    public function testBatchPutMultiplexesWritesToOneRoundTrip(): void
    {
        $this->stubCluster();
        $this->grpc->expects($this->never())->method('getChannel');

        $fake = new FakeBatchCommandsTransport();
        $batch = $this->createRawKvBatch(new BatchCommandsMultiplexer($fake));

        $batch->batchPut(['a' => 'va', 'z' => 'vz'], 60, $this->createRetryExecutor());

        self::assertCount(1, $fake->exchanges, 'batchPut sub-batches on one store must share one stream round trip');
        self::assertCount(2, $fake->exchanges[0]['ids']);
    }

    /**
     * Issue #855: the batch deadline is anchored at operation entry, so
     * time spent resolving regions counts. When it is already exhausted
     * before the multiplexed dispatch, no store is dispatched and the
     * pending fallback reports BatchDeadlineExceededException.
     */
    public function testBatchGetMultiplexedDeadlineExhaustedBeforeDispatch(): void
    {
        $this->stubClusterWithSlowScan();
        $this->grpc->expects($this->never())->method('getChannel');

        $fake = new FakeBatchCommandsTransport();
        $batch = $this->createRawKvBatch(new BatchCommandsMultiplexer($fake), $this->tinyTimeouts(10));

        try {
            $batch->batchGet(['a', 'z'], $this->createRetryExecutor());
            self::fail('Expected BatchDeadlineExceededException');
        } catch (BatchDeadlineExceededException $e) {
            self::assertSame(10, $e->getDeadlineMs());
        }

        self::assertCount(0, $fake->exchanges, 'no store may be dispatched past the batch deadline');
    }

    /**
     * Issue #855: the remaining budget is re-checked between stores. The
     * first store round trip consumes the whole budget, so the second
     * store is never dispatched and the operation reports the deadline.
     */
    public function testBatchGetMultiplexedDeadlineStopsBetweenStores(): void
    {
        $this->stubTwoStoreCluster();
        $this->grpc->expects($this->never())->method('getChannel');

        $fake = new FakeBatchCommandsTransport();
        $fake->delayMs = 60;
        $batch = $this->createRawKvBatch(new BatchCommandsMultiplexer($fake), $this->tinyTimeouts(40));

        $this->expectException(BatchDeadlineExceededException::class);

        try {
            $batch->batchGet(['a', 'z'], $this->createRetryExecutor());
        } finally {
            self::assertCount(1, $fake->exchanges, 'the second store must not be dispatched past the deadline');
        }
    }

    /**
     * Issue #855: with the batch deadline disabled (0) the multiplexed
     * path keeps dispatching every store, slow round trips included.
     */
    public function testBatchGetMultiplexedWithoutDeadlineDispatchesEveryStore(): void
    {
        $this->stubTwoStoreCluster();
        $this->grpc->expects($this->never())->method('getChannel');

        $fake = new FakeBatchCommandsTransport();
        $fake->delayMs = 25;
        $batch = $this->createRawKvBatch(new BatchCommandsMultiplexer($fake), $this->tinyTimeouts(0));

        $results = $batch->batchGet(['a', 'z'], $this->createRetryExecutor());

        self::assertCount(2, $fake->exchanges);
        self::assertSame('v:a', $results['a']);
        self::assertSame('v:z', $results['z']);
    }

    /**
     * Issue #855 review: a stream failure on one store falls back only
     * that store's entries; the answered store keeps its multiplexed
     * response instead of being discarded and re-run unary.
     */
    public function testBatchGetSecondStoreStreamFailureFallsBackOnlyThatStore(): void
    {
        $this->stubTwoStoreCluster();

        $fake = new FakeBatchCommandsTransport();
        $fake->throwForAddress = 'tikv2:20160';
        $batch = $this->createRawKvBatch(new BatchCommandsMultiplexer($fake));

        // Unary fallback for the failed store only: one RawBatchGet round
        // trip answering the 'z' sub-batch.
        $pair = new KvPair();
        $pair->setKey('z');
        $pair->setValue('v:z');
        $unaryResponse = new RawBatchGetResponse();
        $unaryResponse->setPairs([$pair]);
        $this->grpc->method('callAsync')->willReturnCallback(
            static fn(string $addr, string $service, string $method): GrpcFuture => match ($method) {
                'RawBatchGet' => GrpcFuture::fromWaiter(static fn(): RawBatchGetResponse => $unaryResponse),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $results = $batch->batchGet(['a', 'z'], $this->createRetryExecutor());

        self::assertSame('v:a', $results['a'], 'the answered store keeps its multiplexed response');
        self::assertSame('v:z', $results['z'], 'the failed store recovers on the unary path');
        self::assertCount(2, $fake->exchanges, 'both stores were attempted on the stream');
    }
    private function tinyTimeouts(int $batchDeadlineMs): TimeoutConfig
    {
        // TimeoutConfig requires a positive batch deadline to be at least
        // every fan-out per-call timeout (issue #275), so pin them all.
        return new TimeoutConfig(
            writeTimeoutMs: 10,
            batchReadTimeoutMs: 10,
            batchWriteTimeoutMs: 10,
            scanTimeoutMs: 10,
            deleteRangeTimeoutMs: 10,
            checksumTimeoutMs: 10,
            ingestTimeoutMs: 10,
            batchDeadlineMs: $batchDeadlineMs,
        );
    }

    private function stubClusterWithSlowScan(): void
    {
        $regions = [
            1 => $this->region(1, '', 'm'),
            2 => $this->region(2, 'm', ''),
        ];
        // Region resolution alone blows the 10 ms budget of the test above:
        // every cache lookup takes 25 ms of wall time.
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($regions): RegionInfo {
                usleep(25_000);

                return KeyOrder::lt($key, 'm') ? $regions[1] : $regions[2];
            },
        );
        $this->pdClient->method('scanRegions')->willReturn(array_values($regions));
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');
        $this->pdClient->method('getStore')->willReturn($store);
    }

    private function stubTwoStoreCluster(): void
    {
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: '',
        );
        $regions = [1 => $this->region(1, '', 'm'), 2 => $region2];
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $regions[1] : $regions[2],
        );
        $this->pdClient->method('scanRegions')->willReturn(array_values($regions));
        $this->pdClient->method('getStore')->willReturnCallback(
            static function (int $storeId): Store {
                $store = new Store();
                $store->setId($storeId);
                $store->setAddress('tikv' . $storeId . ':20160');

                return $store;
            },
        );
    }
}
