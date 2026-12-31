<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\RawKv;

use CrazyGoat\Proto\Errorpb\Error;
use CrazyGoat\Proto\Errorpb\NotLeader;
use CrazyGoat\Proto\ImportSstpb\IngestResponse;
use CrazyGoat\Proto\ImportSstpb\RawWriteResponse;
use CrazyGoat\Proto\ImportSstpb\SSTMeta;
use CrazyGoat\Proto\ImportSstpb\SwitchModeResponse;
use CrazyGoat\Proto\Kvrpcpb\KeyRange;
use CrazyGoat\Proto\Kvrpcpb\KvPair;
use CrazyGoat\Proto\Kvrpcpb\RawBatchDeleteResponse;
use CrazyGoat\Proto\Kvrpcpb\RawBatchGetRequest;
use CrazyGoat\Proto\Kvrpcpb\RawBatchGetResponse;
use CrazyGoat\Proto\Kvrpcpb\RawBatchPutResponse;
use CrazyGoat\Proto\Kvrpcpb\RawBatchScanRequest;
use CrazyGoat\Proto\Kvrpcpb\RawBatchScanResponse;
use CrazyGoat\Proto\Kvrpcpb\RawCASResponse;
use CrazyGoat\Proto\Kvrpcpb\RawChecksumRequest;
use CrazyGoat\Proto\Kvrpcpb\RawChecksumResponse;
use CrazyGoat\Proto\Kvrpcpb\RawDeleteRangeRequest;
use CrazyGoat\Proto\Kvrpcpb\RawDeleteRangeResponse;
use CrazyGoat\Proto\Kvrpcpb\RawDeleteResponse;
use CrazyGoat\Proto\Kvrpcpb\RawGetKeyTTLResponse;
use CrazyGoat\Proto\Kvrpcpb\RawGetRequest;
use CrazyGoat\Proto\Kvrpcpb\RawGetResponse;
use CrazyGoat\Proto\Kvrpcpb\RawPutRequest;
use CrazyGoat\Proto\Kvrpcpb\RawPutResponse;
use CrazyGoat\Proto\Kvrpcpb\RawScanRequest;
use CrazyGoat\Proto\Kvrpcpb\RawScanResponse;
use CrazyGoat\Proto\Metapb\Peer;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Cache\StoreHealthTracker;
use CrazyGoat\TiKV\Client\Codec\CodecV2;
use CrazyGoat\TiKV\Client\Codec\Mode;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException;
use CrazyGoat\TiKV\Client\Exception\CasIndeterminateException;
use CrazyGoat\TiKV\Client\Exception\ClientClosedException;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\HealthCheckException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\InvalidStateException;
use CrazyGoat\TiKV\Client\Exception\NotLeaderHint;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Exception\ScanLimitExceededException;
use CrazyGoat\TiKV\Client\Exception\StoreNotFoundException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\ApiV2GrpcClient;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\Observability\InMemoryMetrics;
use CrazyGoat\TiKV\Client\Observability\MetricsInterface;
use CrazyGoat\TiKV\Client\Observability\NoOpMetrics;
use CrazyGoat\TiKV\Client\RawKv\CasResult;
use CrazyGoat\TiKV\Client\RawKv\ChecksumResult;
use CrazyGoat\TiKV\Client\RawKv\KeyTtl;
use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use CrazyGoat\TiKV\Client\RawKv\RawKvScanner;
use CrazyGoat\TiKV\Client\RawKv\ScanIterator;
use CrazyGoat\TiKV\Client\RawKv\SstIngestor;
use CrazyGoat\TiKV\Client\Region\Dto\PeerInfo;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Retry\ErrorKind;
use CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Tests\Unit\Grpc\GrpcExtensionGate;
use CrazyGoat\TiKV\Tests\Unit\Support\DeadEndpointGrpcFuture;
use Google\Protobuf\Internal\Message;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

class RawKvClientTest extends TestCase
{
    use GrpcExtensionGate;

    private PdClientInterface&MockObject $pdClient;
    private GrpcClientInterface&MockObject $grpc;
    private RegionCacheInterface&MockObject $regionCache;
    private RawKvClient $client;

    private function defaultRegion(): RegionInfo
    {
        return new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
        );
    }

    private function defaultStore(): Store
    {
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');
        return $store;
    }

    protected function setUp(): void
    {
        $this->pdClient = $this->createMock(PdClientInterface::class);
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->regionCache = $this->createMock(RegionCacheInterface::class);
        $this->client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            // The lifecycle tests below pin the close() contract on a client
            // that owns its connections; ownership of hand-assembled clients
            // is covered by RawKvClientOwnershipTest (issue #204).
            ownsGrpcClient: true,
            ownsPdClient: true,
        );
    }

    /**
     * Future over a mocked gRPC call resolving with the given response.
     * Requires the grpc extension (a real \Grpc\Call mock drives it).
     *
     * @param list<string>|null $events When given, records a 'wait' entry each
     *                                  time the future is awaited.
     */
    private function okFuture(Message $response, ?array &$events = null): GrpcFuture
    {
        $this->requireGrpcExtension();

        $call = $this->createMock(\Grpc\Call::class);
        $call->method('startBatch')->willReturnCallback(
            function () use ($response, &$events): array {
                if (is_array($events)) {
                    $events[] = 'wait';
                }

                return [
                    'status' => ['code' => 0, 'details' => 'OK'],
                    'message' => $response->serializeToString(),
                ];
            },
        );

        return new GrpcFuture($call, $response::class);
    }

    private function scanResponseWithKeys(string ...$keys): RawScanResponse
    {
        $pairs = [];
        foreach ($keys as $key) {
            $pair = new KvPair();
            $pair->setKey($key);
            $pair->setValue('v-' . $key);
            $pairs[] = $pair;
        }

        $response = new RawScanResponse();
        $response->setKvs($pairs);

        return $response;
    }

    /**
     * Pin that a rejected argument never reaches the wire: neither PD nor a
     * store may be asked for anything (issue #310).
     */
    private function expectNoRpc(): void
    {
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->pdClient->expects($this->never())->method('getStore');
        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');
    }

    // ========================================================================
    // Cluster ID
    // ========================================================================

    public function testGetClusterIdReturnsNullWhenNotDiscovered(): void
    {
        $this->pdClient->method('getClusterId')->willReturn(null);

        $this->assertNull($this->client->getClusterId());
    }

    public function testGetClusterIdReturnsDiscoveredId(): void
    {
        $this->pdClient->method('getClusterId')->willReturn(12345);

        $this->assertSame(12345, $this->client->getClusterId());
    }

    // ========================================================================
    // Health check
    // ========================================================================

    public function testHealthCheckReturnsLearnedClusterId(): void
    {
        $this->pdClient->expects($this->once())->method('ping')->willReturn(12345);

        $this->assertSame(12345, $this->client->healthCheck());
    }

    public function testHealthCheckReturnsNullWhenPdHasNoClusterIdHeader(): void
    {
        $this->pdClient->expects($this->once())->method('ping')->willReturn(null);

        $this->assertNull($this->client->healthCheck());
    }

    public function testHealthCheckThrowsHealthCheckExceptionOnTransportError(): void
    {
        $this->pdClient->expects($this->once())->method('ping')->willThrowException(
            new GrpcException(details: 'connection refused', grpcStatusCode: 14),
        );

        $this->expectException(HealthCheckException::class);
        $this->expectExceptionMessage('PD health check failed');
        $this->client->healthCheck();
    }

    public function testHealthCheckRethrowsClientClosedException(): void
    {
        $this->client->close();

        $this->expectException(ClientClosedException::class);
        $this->client->healthCheck();
    }

    // ========================================================================
    // Metrics
    // ========================================================================

    public function testGetMetricsReturnsNoOpByDefault(): void
    {
        $this->assertInstanceOf(NoOpMetrics::class, $this->client->getMetrics());
    }

    public function testGetMetricsReturnsInjectedInstance(): void
    {
        $metrics = new InMemoryMetrics();
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            metrics: $metrics,
        );

        $this->assertSame($metrics, $client->getMetrics());
    }

    /**
     * The default-construction path must yield a fully working NoOp backend:
     * it accepts every call — empty, negative, binary and oversized arguments
     * included — and records nothing. The InMemoryMetrics half proves the
     * calls are real, so the empty state is the no-op's behaviour rather than
     * the calls being inert.
     */
    public function testNoOpMetricsRecordsNothingForAnyInput(): void
    {
        $exercise = static function (MetricsInterface $metrics): void {
            $metrics->rpcStarted('');
            $metrics->rpcCompleted('', -1.0, false);
            $metrics->retryAttempted("\x00\xff");
            $metrics->regionCacheHit(str_repeat('x', 10_000));
            $metrics->regionCacheMiss("\x00");
            $metrics->regionInvalidated('');
            $metrics->storeHealthChanged(-1, false);
        };

        $metrics = $this->client->getMetrics();
        self::assertInstanceOf(NoOpMetrics::class, $metrics);

        $exercise($metrics);

        self::assertSame([], (array) $metrics, 'NoOpMetrics must not record anything');

        $real = new InMemoryMetrics();
        $exercise($real);

        self::assertSame(1, $real->getRpcStarted(''));
        self::assertSame(1, $real->getRpcFailed(''));
        self::assertSame(-1.0, $real->getMeanLatencyMs(''));
        self::assertSame(1, $real->getRetries("\x00\xff"));
        self::assertSame(1, $real->getCacheHits(str_repeat('x', 10_000)));
        self::assertSame(1, $real->getCacheMisses("\x00"));
        self::assertSame(1, $real->getInvalidations(''));
        self::assertFalse($real->isStoreHealthy(-1));
    }

    public function testCreateAcceptsMetricsOption(): void
    {
        $metrics = new InMemoryMetrics();
        $client = RawKvClient::create(
            ['pd:2379'],
            options: ['metrics' => $metrics],
        );

        $this->assertSame($metrics, $client->getMetrics());
        $client->close();
    }

    public function testCreateForwardsMaxIngestSizeToTheIngestor(): void
    {
        $client = RawKvClient::create(
            ['pd:2379'],
            options: ['grpcClient' => $this->grpc, 'maxIngestSize' => 5],
        );

        self::assertSame(5, (new \ReflectionProperty(RawKvClient::class, 'maxIngestSize'))->getValue($client));
        $ingestor = (new \ReflectionProperty(RawKvClient::class, 'ingestor'))->getValue($client);
        self::assertInstanceOf(SstIngestor::class, $ingestor);
        self::assertSame(5, (new \ReflectionProperty(SstIngestor::class, 'maxIngestSize'))->getValue($ingestor));

        $client->close();
    }

    /**
     * @return iterable<string, array{mixed, string}>
     */
    public static function invalidMaxIngestSizeProvider(): iterable
    {
        yield 'string' => ['5', "options['maxIngestSize'] must be an int, string given"];
        yield 'negative' => [-1, "options['maxIngestSize'] must be >= 0"];
    }

    #[DataProvider('invalidMaxIngestSizeProvider')]
    public function testCreateRejectsAnInvalidMaxIngestSize(mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage($message);

        RawKvClient::create(
            ['pd:2379'],
            options: ['grpcClient' => $this->grpc, 'maxIngestSize' => $value],
        );
    }

    public function testCreateForwardsStoreHealthOptionsToTheTracker(): void
    {
        $client = RawKvClient::create(
            ['pd:2379'],
            options: [
                'grpcClient' => $this->grpc,
                'storeHealthFailureThreshold' => 1,
                'storeHealthCooldownMs' => 5000,
                'storeHealthFailureWindowMs' => 12345,
                'storeHealthSlowThresholdMs' => 250,
            ],
        );

        $tracker = $this->storeHealthTrackerOf($client);
        self::assertSame(1, (new \ReflectionProperty(StoreHealthTracker::class, 'failureThreshold'))->getValue($tracker));
        self::assertSame(5000, (new \ReflectionProperty(StoreHealthTracker::class, 'cooldownMs'))->getValue($tracker));
        self::assertSame(12345, (new \ReflectionProperty(StoreHealthTracker::class, 'failureWindowMs'))->getValue($tracker));
        self::assertSame(250, (new \ReflectionProperty(StoreHealthTracker::class, 'slowResponseThresholdMs'))->getValue($tracker));

        $client->close();
    }

    public function testCreateUsesStoreHealthDefaults(): void
    {
        $client = RawKvClient::create(
            ['pd:2379'],
            options: ['grpcClient' => $this->grpc],
        );

        $tracker = $this->storeHealthTrackerOf($client);
        self::assertSame(3, (new \ReflectionProperty(StoreHealthTracker::class, 'failureThreshold'))->getValue($tracker));
        self::assertSame(1000, (new \ReflectionProperty(StoreHealthTracker::class, 'cooldownMs'))->getValue($tracker));
        self::assertSame(60000, (new \ReflectionProperty(StoreHealthTracker::class, 'failureWindowMs'))->getValue($tracker));
        self::assertSame(0, (new \ReflectionProperty(StoreHealthTracker::class, 'slowResponseThresholdMs'))->getValue($tracker));

        $client->close();
    }

    public function testStoreHealthThresholdOneDemotesOnTheFirstFailure(): void
    {
        $client = RawKvClient::create(
            ['pd:2379'],
            options: [
                'grpcClient' => $this->grpc,
                'storeHealthFailureThreshold' => 1,
            ],
        );
        $resolver = (new \ReflectionProperty(RawKvClient::class, 'regionResolver'))->getValue($client);
        self::assertInstanceOf(RegionResolver::class, $resolver);
        $cache = (new \ReflectionProperty(RawKvClient::class, 'regionCache'))->getValue($client);
        self::assertInstanceOf(\CrazyGoat\TiKV\Client\Cache\RegionCache::class, $cache);
        $cache->put(new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'b',
        ));

        $resolver->recordStoreFailure(1);

        self::assertNull($cache->getById(1));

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

    #[DataProvider('invalidStoreHealthOptionProvider')]
    public function testCreateRejectsAnInvalidStoreHealthOption(string $key, mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage($message);

        RawKvClient::create(
            ['pd:2379'],
            options: ['grpcClient' => $this->grpc, $key => $value],
        );
    }

    public function testV2CreateRejectsAnInvalidStoreHealthOptionBeforeAnyPdRpc(): void
    {
        // Issue #914 (review): with API V2 the keyspace resolution costs
        // a PD RPC; the configuration error must still win.
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['storeHealthFailureThreshold'] must be >= 1");

        RawKvClient::create(['127.0.0.1:2379'], options: [
            'apiVersion' => 2,
            'storeHealthFailureThreshold' => 0,
        ]);
    }

    private function storeHealthTrackerOf(RawKvClient $client): StoreHealthTracker
    {
        $resolver = (new \ReflectionProperty(RawKvClient::class, 'regionResolver'))->getValue($client);
        self::assertInstanceOf(RegionResolver::class, $resolver);
        $tracker = (new \ReflectionProperty(RegionResolver::class, 'storeHealth'))->getValue($resolver);
        self::assertInstanceOf(StoreHealthTracker::class, $tracker);

        return $tracker;
    }

    // ========================================================================
    // Lifecycle
    // ========================================================================

    public function testCreateThrowsOnEmptyPdEndpoints(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('PD endpoints array must not be empty');
        RawKvClient::create([]);
    }

    public function testCreateRejectsNonInterfaceMetricsOption(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage("options['metrics'] must be an instance of MetricsInterface");
        RawKvClient::create(['pd:2379'], options: ['metrics' => new \stdClass()]);
    }

    public function testReapIdleChannelsForwardsToTheTransport(): void
    {
        $this->grpc->expects($this->once())->method('reapIdleChannels');

        $this->client->reapIdleChannels();
    }

    public function testReapIdleChannelsIsANoOpAfterClose(): void
    {
        $this->grpc->expects($this->never())->method('reapIdleChannels');

        $this->client->close();
        $this->client->reapIdleChannels();
    }

    public function testCloseIsIdempotent(): void
    {
        // A second close() must not close the gRPC transport or PD client
        // again: closing a gRPC channel twice is undefined behaviour in the C
        // extension (issue #344).
        $grpcCloses = 0;
        $this->grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): void {
                ++$grpcCloses;
            });
        $pdCloses = 0;
        $this->pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): void {
                ++$pdCloses;
            });

        $this->client->close();
        $this->client->close();
        $this->client->close();

        $this->assertSame(1, $grpcCloses, 'the gRPC transport must be closed exactly once');
        $this->assertSame(1, $pdCloses, 'the PD client must be closed exactly once');
    }

    public function testCloseContinuesWhenGrpcCloseThrows(): void
    {
        $grpcCloses = 0;
        $this->grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): never {
                ++$grpcCloses;
                throw new \RuntimeException('grpc boom');
            });
        $pdCloses = 0;
        $this->pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): void {
                ++$pdCloses;
            });

        $this->client->close();

        $this->assertSame(1, $grpcCloses);
        $this->assertSame(1, $pdCloses, 'a throwing gRPC close must not skip the PD close');
    }

    public function testCloseContinuesWhenPdCloseThrows(): void
    {
        $grpcCloses = 0;
        $this->grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): void {
                ++$grpcCloses;
            });
        $pdCloses = 0;
        $this->pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): never {
                ++$pdCloses;
                throw new \RuntimeException('pd boom');
            });

        $this->client->close();

        $this->assertSame(1, $grpcCloses, 'a throwing PD close must not undo the gRPC close');
        $this->assertSame(1, $pdCloses);
    }

    public function testCloseSwallowsBothSubCloseExceptions(): void
    {
        $grpcCloses = 0;
        $this->grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): never {
                ++$grpcCloses;
                throw new \RuntimeException('grpc boom');
            });
        $pdCloses = 0;
        $this->pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): never {
                ++$pdCloses;
                throw new \RuntimeException('pd boom');
            });

        $this->client->close();

        $this->assertSame(1, $grpcCloses);
        $this->assertSame(1, $pdCloses);
    }

    public function testCloseIsIdempotentAfterSubCloseThrows(): void
    {
        $grpcCloses = 0;
        $this->grpc->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$grpcCloses): never {
                ++$grpcCloses;
                throw new \RuntimeException('grpc boom');
            });
        $pdCloses = 0;
        $this->pdClient->expects($this->once())
            ->method('close')
            ->willReturnCallback(static function () use (&$pdCloses): never {
                ++$pdCloses;
                throw new \RuntimeException('pd boom');
            });

        $this->client->close();
        $this->client->close();

        $this->assertSame(1, $grpcCloses, 'a failed first close must still mark the client closed');
        $this->assertSame(1, $pdCloses, 'a failed first close must still mark the client closed');
    }

    // ========================================================================
    // ClientClosedException on all operations
    // ========================================================================

    /**
     * @param array<mixed> $args
     */
    #[DataProvider('closedOperationsProvider')]
    public function testThrowsClientClosedExceptionWhenClosed(string $method, array $args): void
    {
        $this->client->close();

        $this->expectException(ClientClosedException::class);
        $this->expectExceptionMessage('Client is closed');

        $this->client->{$method}(...$args);
    }

    /** @return iterable<string, array{string, array<mixed>}> */
    public static function closedOperationsProvider(): iterable
    {
        yield 'get' => ['get', ['key']];
        yield 'put' => ['put', ['key', 'value']];
        yield 'delete' => ['delete', ['key']];
        yield 'batchGet' => ['batchGet', [['k1', 'k2']]];
        yield 'batchPut' => ['batchPut', [['k1' => 'v1']]];
        yield 'batchDelete' => ['batchDelete', [['k1']]];
        yield 'scan' => ['scan', ['start', 'end']];
        yield 'scanPrefix' => ['scanPrefix', ['prefix']];
        yield 'reverseScan' => ['reverseScan', ['start', 'end']];
        yield 'deleteRange' => ['deleteRange', ['start', 'end']];
        yield 'deletePrefix' => ['deletePrefix', ['prefix']];
        yield 'getKeyTTL' => ['getKeyTTL', ['key']];
        yield 'getKeyTTLResult' => ['getKeyTTLResult', ['key']];
        yield 'compareAndSwap' => ['compareAndSwap', ['key', 'old', 'new']];
        yield 'putIfAbsent' => ['putIfAbsent', ['key', 'value']];
        yield 'checksum' => ['checksum', ['start', 'end']];
        yield 'batchScan' => ['batchScan', [[['a', 'b']], 10]];
        yield 'scanIterator' => ['scanIterator', ['start', 'end']];
        yield 'scanPrefixIterator' => ['scanPrefixIterator', ['prefix']];
        yield 'ingest' => ['ingest', [['key' => 'value']]];
        yield 'getClusterId' => ['getClusterId', []];
    }

    // ========================================================================
    // Input validation
    // ========================================================================

    public function testGetThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key must not be empty');
        $this->client->get('');
    }

    public function testGetThrowsOnOversizedKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->get($key);
    }

    public function testPutThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->put('', 'value');
    }

    public function testPutThrowsOnOversizedKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->client->put($key, 'value');
    }

    public function testPutThrowsOnOversizedValue(): void
    {
        $value = str_repeat('a', RawKvClient::MAX_VALUE_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->client->put('key', $value);
    }

    public function testDeleteThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->delete('');
    }

    public function testBatchGetThrowsOnEmptyKeyInList(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->batchGet(['valid', '']);
    }

    public function testBatchPutThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->batchPut(['' => 'value']);
    }

    public function testBatchPutThrowsOnOversizedValue(): void
    {
        $value = str_repeat('a', RawKvClient::MAX_VALUE_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->client->batchPut(['key' => $value]);
    }

    public function testBatchDeleteThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->batchDelete(['valid', '']);
    }

    public function testBatchGetThrowsOnOversizedKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->batchGet([$key]);
    }

    public function testBatchDeleteThrowsOnOversizedKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->batchDelete([$key]);
    }

    public function testScanThrowsOnOversizedStartKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->scan($key, 'end');
    }

    public function testScanThrowsOnOversizedEndKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->scan('start', $key);
    }

    public function testReverseScanThrowsOnOversizedStartKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->reverseScan($key, 'end');
    }

    public function testReverseScanThrowsOnOversizedEndKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->reverseScan('start', $key);
    }

    public function testPutAcceptsKeyAtExactlyMaxKeySize(): void
    {
        $key = str_repeat('k', RawKvClient::MAX_KEY_SIZE);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use ($key): RawPutResponse {
                    $this->assertInstanceOf(RawPutRequest::class, $request);
                    $this->assertSame($key, $request->getKey());

                    return new RawPutResponse();
                },
            );

        $this->client->put($key, 'value');
    }

    public function testPutAcceptsValueAtExactlyMaxValueSize(): void
    {
        $value = str_repeat('v', RawKvClient::MAX_VALUE_SIZE);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use ($value): RawPutResponse {
                    $this->assertInstanceOf(RawPutRequest::class, $request);
                    $this->assertSame($value, $request->getValue());

                    return new RawPutResponse();
                },
            );

        $this->client->put('key', $value);
    }

    public function testGetAcceptsKeyAtExactlyMaxKeySize(): void
    {
        $key = str_repeat('k', RawKvClient::MAX_KEY_SIZE);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use ($key): RawGetResponse {
                    $this->assertInstanceOf(RawGetRequest::class, $request);
                    $this->assertSame($key, $request->getKey());

                    $response = new RawGetResponse();
                    $response->setValue('value');

                    return $response;
                },
            );

        $this->assertSame('value', $this->client->get($key));
    }

    public function testScanAcceptsStartAndEndKeysAtExactlyMaxKeySize(): void
    {
        $startKey = str_repeat('a', RawKvClient::MAX_KEY_SIZE);
        $endKey = str_repeat('b', RawKvClient::MAX_KEY_SIZE);
        $region = $this->defaultRegion();

        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');
        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (
                    $startKey,
                    $endKey,
                    $response,
                ): RawScanResponse {
                    $this->assertInstanceOf(RawScanRequest::class, $request);
                    $this->assertSame($startKey, $request->getStartKey());
                    $this->assertSame($endKey, $request->getEndKey());

                    return $response;
                },
            );

        $result = $this->client->scan($startKey, $endKey, 10);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
    }

    public function testReverseScanAcceptsStartAndEndKeysAtExactlyMaxKeySize(): void
    {
        $startKey = str_repeat('b', RawKvClient::MAX_KEY_SIZE);
        $endKey = str_repeat('a', RawKvClient::MAX_KEY_SIZE);
        $region = $this->defaultRegion();

        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');
        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (
                    $startKey,
                    $endKey,
                    $response,
                ): RawScanResponse {
                    $this->assertInstanceOf(RawScanRequest::class, $request);
                    $this->assertSame($startKey, $request->getStartKey());
                    $this->assertSame($endKey, $request->getEndKey());
                    $this->assertTrue($request->getReverse());

                    return $response;
                },
            );

        $result = $this->client->reverseScan($startKey, $endKey, 10);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
    }

    /**
     * @param array<mixed> $args
     */
    #[DataProvider('reversedRangeProvider')]
    public function testReversedRangeIsRejectedBeforeAnyRpc(string $method, array $args): void
    {
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->pdClient->expects($this->never())->method('getRegion');
        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Invalid range in ' . $method);

        $this->client->{$method}(...$args);
    }

    /** @return iterable<string, array{string, array<mixed>}> */
    public static function reversedRangeProvider(): iterable
    {
        yield 'scan' => ['scan', ['z', 'a']];
        yield 'reverseScan' => ['reverseScan', ['a', 'z']];
        yield 'deleteRange' => ['deleteRange', ['z', 'a']];
        yield 'checksum' => ['checksum', ['z', 'a']];
        yield 'scanIterator' => ['scanIterator', ['z', 'a']];
        yield 'batchScan' => ['batchScan', [[['z', 'a']], 10]];
        yield 'batchScan with one reversed range' => ['batchScan', [[['a', 'b'], ['z', 'a']], 10]];
    }

    public function testCompareAndSwapThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->compareAndSwap('', 'old', 'new');
    }

    public function testCompareAndSwapThrowsOnOversizedValue(): void
    {
        $value = str_repeat('a', RawKvClient::MAX_VALUE_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->client->compareAndSwap('key', null, $value);
    }

    // ========================================================================
    // get()
    // ========================================================================

    public function testGetReturnsValue(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('hello');

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertSame('hello', $this->client->get('key'));
    }

    public function testGetReturnsNullForMissingKey(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setNotFound(true);
        $response->setValue('');

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertNull($this->client->get('missing'));
    }

    public function testGetDistinguishesAnEmptyValueFromAMissingKey(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $emptyValue = new RawGetResponse();
        $emptyValue->setNotFound(false);
        $emptyValue->setValue('');

        $missingKey = new RawGetResponse();
        $missingKey->setNotFound(true);
        $missingKey->setValue('');

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($emptyValue, $missingKey);

        // A stored empty value is not a missing key: the ?string contract
        // distinguishes '' (present) from null (absent).
        $this->assertSame('', $this->client->get('empty'));
        $this->assertNull($this->client->get('missing'));
    }

    public function testGetThrowsStoreNotFoundWhenStoreIsNull(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn(null);

        $this->expectException(StoreNotFoundException::class);

        $this->client->get('key');
    }

    // ========================================================================
    // put()
    // ========================================================================

    public function testPutCallsGrpc(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->with(
                'tikv1:20160',
                'tikvpb.Tikv',
                'RawPut',
                $this->isInstanceOf(Message::class),
                RawPutResponse::class,
            )
            ->willReturn(new RawPutResponse());

        $this->client->put('key', 'value');
    }

    public function testPutSendsAnEmptyValueUnchanged(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ): RawPutResponse {
                    $this->assertInstanceOf(RawPutRequest::class, $request);
                    $this->assertSame('key', $request->getKey());
                    $this->assertSame('', $request->getValue());

                    return new RawPutResponse();
                },
            );

        $this->client->put('key', '');
    }

    // ========================================================================
    // delete()
    // ========================================================================

    public function testDeleteCallsGrpc(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawDelete' => new RawDeleteResponse(),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->client->delete('key');
    }

    // ========================================================================
    // batchGet()
    // ========================================================================

    public function testBatchGetEmptyReturnsEmpty(): void
    {
        $this->assertSame([], $this->client->batchGet([]));
    }

    public function testBatchGetDispatchesExactlyOneRpcForSameRegionKeys(): void
    {
        $this->requireGrpcExtension();

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);

        // Exactly one RawBatchGet RPC for the two-key single-region batch:
        // guards against a regression that would silently drop keys before
        // any RPC (issue #244). A *successful* batchGet response (ordered
        // results, null for missing keys) cannot be driven end-to-end in
        // unit tests because RawKvBatch builds real gRPC calls (see
        // docs/helpers/faq.md) — that mapping is pinned by the E2E suite
        // (RawKvE2ETest::testBatchPutAndBatchGet / testBatchGetReturnsKeysInOrder).
        //
        // maxBackoffMs=1 makes the wait-phase retry (#183) abort on the first
        // backoff (TiKvRpc base 100 ms > 1 ms) before re-dispatching, so
        // callAsync() is called exactly once for the one sub-batch.
        $this->grpc->expects($this->exactly(1))
            ->method('callAsync')
            ->willReturnCallback(DeadEndpointGrpcFuture::callback());

        // No TiKV server in unit tests: the request reaches the transport
        // layer and fails at connection time (issue #322 pattern).
        $this->expectException(BatchPartialFailureException::class);

        (new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, maxBackoffMs: 1))
            ->batchGet(['k1', 'k2']);
    }

    public function testBatchGetAcceptsNumericStringKeys(): void
    {
        $this->requireGrpcExtension();

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->grpc->method('callAsync')->willReturnCallback(DeadEndpointGrpcFuture::callback());

        // Pre-fix: int keys from array_keys() hit validateKeyNotEmpty(string)
        // and throw a TypeError. Post-fix the keys are normalized and the
        // batch reaches the transport layer; with no TiKV server the batch
        // fails at connection time (issue #322). maxBackoffMs=1 aborts the
        // #183 wait-phase retry before re-dispatching.
        $this->expectException(BatchPartialFailureException::class);

        (new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, maxBackoffMs: 1))
            ->batchGet(array_keys(['12345' => 'v1', '0' => 'v2']));
    }

    public function testBatchGetThrowsOnNonStringKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Batch keys must be strings or ints, bool given');
        $this->client->batchGet([true]); // @phpstan-ignore argument.type
    }

    public function testCloseDuringInFlightBatchGetLetsDispatchedSubRequestsFinish(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response1 = new RawBatchGetResponse();
        $pair1 = new KvPair();
        $pair1->setKey('a1');
        $pair1->setValue('v1');
        $response1->setPairs([$pair1]);

        $response2 = new RawBatchGetResponse();
        $pair2 = new KvPair();
        $pair2->setKey('z1');
        $pair2->setValue('v2');
        $response2->setPairs([$pair2]);

        $closed = false;
        /** @var list<string> $events */
        $events = [];
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                    string $responseClass,
                    ?int $timeoutMs = null,
                ) use (
                    $response1,
                    $response2,
                    &$closed,
                    &$events,
                ): GrpcFuture {
                    /** @var RawBatchGetRequest $request */
                    $response = $request->getKeys()[0] === 'a1' ? $response1 : $response2;
                    $events[] = 'dispatch';

                    return GrpcFuture::fromWaiter(function () use ($response, &$closed, &$events): Message {
                        if (!$closed) {
                            $closed = true;
                            $events[] = 'close';
                            $this->client->close();
                        }

                        return $response;
                    });
                },
            );

        // Both sub-requests are dispatched before the first wait; closing the
        // client while they are in flight must not cancel work that already
        // reached the wire. New operations are rejected by the closed guard
        // (closedOperationsProvider).
        $this->assertSame(['a1' => 'v1', 'z1' => 'v2'], $this->client->batchGet(['a1', 'z1']));
        $this->assertTrue($closed);
        $this->assertSame(['dispatch', 'dispatch', 'close'], $events);
    }

    public function testCloseDuringFirstBatchWindowPreventsSecondWindowDispatch(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response1 = new RawBatchGetResponse();
        $pair1 = new KvPair();
        $pair1->setKey('a1');
        $pair1->setValue('v1');
        $response1->setPairs([$pair1]);

        // maxConcurrency 1 puts the two regions in separate windows: the
        // second one must never be dispatched once the first window's
        // waiter closed the client (issue #783).
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            maxConcurrency: 1,
            ownsGrpcClient: true,
            ownsPdClient: true,
        );

        $closed = false;
        /** @var list<string> $events */
        $events = [];
        $this->grpc->expects($this->once())
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                    string $responseClass,
                    ?int $timeoutMs = null,
                ) use (
                    $response1,
                    $client,
                    &$closed,
                    &$events,
                ): GrpcFuture {
                    $events[] = 'dispatch';

                    return GrpcFuture::fromWaiter(function () use ($response1, $client, &$closed, &$events): Message {
                        if (!$closed) {
                            $closed = true;
                            $events[] = 'close';
                            $client->close();
                        }

                        return $response1;
                    });
                },
            );

        try {
            $client->batchGet(['a1', 'z1']);
            $this->fail('Expected ClientClosedException was not thrown');
        } catch (ClientClosedException) {
        }

        $this->assertTrue($closed);
        $this->assertSame(['dispatch', 'close'], $events);
    }

    /** @return iterable<string, array{string}> */
    public static function writeBatchGuardProvider(): iterable
    {
        yield 'batchPut' => ['batchPut'];
        yield 'batchDelete' => ['batchDelete'];
    }

    #[DataProvider('writeBatchGuardProvider')]
    public function testCloseDuringFirstWriteBatchWindowPreventsSecondWindowDispatch(string $operation): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            maxConcurrency: 1,
            ownsGrpcClient: true,
            ownsPdClient: true,
        );

        $closed = false;
        // The first window's waiter closes the client. The second window must
        // not be dispatched, so the write applied only the first region's
        // sub-batch (issue #783).
        $this->grpc->expects($this->once())
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                    string $responseClass,
                    ?int $timeoutMs = null,
                ) use (
                    $client,
                    &$closed,
                    $operation,
                ): GrpcFuture {
                    return GrpcFuture::fromWaiter(function () use ($client, &$closed, $operation): Message {
                        if (!$closed) {
                            $closed = true;
                            $client->close();
                        }

                        return $operation === 'batchPut'
                            ? new RawBatchPutResponse()
                            : new RawBatchDeleteResponse();
                    });
                },
            );

        try {
            if ($operation === 'batchPut') {
                $client->batchPut(['a1' => 'v1', 'z1' => 'v2']);
            } else {
                $client->batchDelete(['a1', 'z1']);
            }
            $this->fail('Expected ClientClosedException was not thrown');
        } catch (ClientClosedException) {
        }

        $this->assertTrue($closed);
    }

    // ========================================================================
    // batchPut()
    // ========================================================================

    public function testBatchPutEmptyIsNoop(): void
    {
        $this->grpc->expects($this->never())->method('call');
        $this->client->batchPut([]);
    }

    public function testBatchPutAcceptsNumericStringKeys(): void
    {
        $this->requireGrpcExtension();

        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->grpc->method('callAsync')->willReturnCallback(DeadEndpointGrpcFuture::callback());

        // Pre-fix: PHP coerces the "12345"/"0" array keys to int, so
        // validateKeyNotEmpty(string) throws a TypeError here. Post-fix the
        // wire pairs are built and the request only fails at the transport
        // layer, because there is no TiKV server in unit tests. maxBackoffMs=1
        // aborts the #183 wait-phase retry before re-dispatching.
        //
        // Covers all four key shapes from issue #192/RAW-07: a coercible
        // decimal key ("12345"), a decimal key that collapses to int 0
        // ("0"), a leading-zero key that PHP keeps as a string ("0123") and
        // an arbitrary binary key ("\x00\xff").
        $this->expectException(BatchPartialFailureException::class);

        // PHP models a literal "12345"/"0" array key as int; build the pairs
        // through a string-typed key so the map reaches batchPut() with its
        // declared contract (numeric-string keys must survive to the wire).
        $pairs = $this->stringKeyedPairs('12345', 'v')
            + $this->stringKeyedPairs('0', 'w')
            + $this->stringKeyedPairs('0123', 'x')
            + $this->stringKeyedPairs("\x00\xff", 'y');
        (new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, maxBackoffMs: 1))
            ->batchPut($pairs);
    }

    /**
     * @return array<string, string>
     */
    private function stringKeyedPairs(string $key, string $value): array
    {
        return [$key => $value];
    }

    // ========================================================================
    // batchDelete()
    // ========================================================================

    public function testBatchDeleteEmptyIsNoop(): void
    {
        $this->grpc->expects($this->never())->method('call');
        $this->client->batchDelete([]);
    }

    public function testBatchDeleteAcceptsNumericStringKeys(): void
    {
        $this->requireGrpcExtension();

        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->grpc->method('callAsync')->willReturnCallback(DeadEndpointGrpcFuture::callback());

        // Pre-fix: int keys from array_keys() hit validateKeyNotEmpty(string)
        // and throw a TypeError. Post-fix the keys are normalized and the
        // batch only fails at the transport layer, because there is no TiKV
        // server in unit tests (issue #322). maxBackoffMs=1 aborts the #183
        // wait-phase retry before re-dispatching.
        $this->expectException(BatchPartialFailureException::class);

        (new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, maxBackoffMs: 1))
            ->batchDelete(array_keys(['12345' => 'v1', '0' => 'v2']));
    }

    public function testBatchDeleteThrowsOnNonStringKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Batch keys must be strings or ints, bool given');
        $this->client->batchDelete([true]); // @phpstan-ignore argument.type
    }

    // ========================================================================
    // scan()
    // ========================================================================

    public function testScanLimitZeroAppliesMaxScanRowsGuard(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair1 = new KvPair();
        $pair1->setKey('k1');
        $pair1->setValue('v1');
        $pair2 = new KvPair();
        $pair2->setKey('k2');
        $pair2->setValue('v2');

        $response = new RawScanResponse();
        $response->setKvs([$pair1, $pair2]);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawScan' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        // limit 0 no longer silently caps at MAX_SCAN_LIMIT; the whole range
        // is collected and a guard throws when it exceeds options['maxScanRows']
        // (issue #191).
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            maxScanRows: 1,
        );

        try {
            $client->scan('k', 'l', 0);
            $this->fail('Expected ScanLimitExceededException was not thrown');
        } catch (ScanLimitExceededException $e) {
            $this->assertSame(1, $e->getMaxRows());
            $this->assertSame(2, $e->getScannedRows());
        }
    }

    public function testScanLimitExceedingMaxThrowsException(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit (10241) exceeds maximum allowed scan limit of 10240');

        $this->client->scan('k', 'l', RawKvClient::MAX_SCAN_LIMIT + 1);
    }

    public function testReverseScanLimitExceedingMaxThrowsException(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit (99999) exceeds maximum allowed scan limit of 10240');

        $this->client->reverseScan('l', 'k', 99999);
    }

    public function testCloseDuringUnboundedScanPreventsNextPageFetch(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // A full page makes scanUnbounded() want a second page; the first
        // page's response closes the client, so the guard must stop the
        // second RawScan before it reaches the wire (issue #783).
        $pairs = [];
        for ($i = 0; $i < RawKvScanner::MAX_SCAN_LIMIT; $i++) {
            $pair = new KvPair();
            $pair->setKey(sprintf('k%05d', $i));
            $pair->setValue('v');
            $pairs[] = $pair;
        }
        $fullPage = new RawScanResponse();
        $fullPage->setKvs($pairs);

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(function () use ($fullPage): Message {
                $this->client->close();

                return $fullPage;
            });

        try {
            $this->client->scan('a', 'z', 0);
            $this->fail('Expected ClientClosedException was not thrown');
        } catch (ClientClosedException) {
        }
    }

    public function testCloseDuringUnboundedReverseScanPreventsNextPageFetch(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // Mirror of the forward test: a full reverse page makes
        // reverseScanUnbounded() want the next page, which must not reach the
        // wire after the first page closed the client (issue #783).
        $pairs = [];
        for ($i = 0; $i < RawKvScanner::MAX_SCAN_LIMIT; $i++) {
            $pair = new KvPair();
            $pair->setKey(sprintf('k%05d', $i));
            $pair->setValue('v');
            $pairs[] = $pair;
        }
        $fullPage = new RawScanResponse();
        $fullPage->setKvs($pairs);

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(function () use ($fullPage): Message {
                $this->client->close();

                return $fullPage;
            });

        try {
            $this->client->reverseScan('z', 'a', 0);
            $this->fail('Expected ClientClosedException was not thrown');
        } catch (ClientClosedException) {
        }
    }

    public function testCloseDuringScanPageRegionWindowPreventsNextWindowDispatch(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // One limit-0 page spans both regions; maxConcurrency 1 splits the
        // page into two execution windows. Closing during the first must stop
        // the second before it resolves a region or opens a RawScan
        // (issue #783).
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            maxConcurrency: 1,
            ownsGrpcClient: true,
            ownsPdClient: true,
        );

        $closed = false;
        $this->grpc->expects($this->once())
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                    string $responseClass,
                    ?int $timeoutMs = null,
                ) use (
                    $client,
                    &$closed,
                ): GrpcFuture {
                    $response = new RawScanResponse();
                    $pair = new KvPair();
                    $pair->setKey('a1');
                    $pair->setValue('v');
                    $response->setKvs([$pair]);

                    return GrpcFuture::fromWaiter(function () use ($response, $client, &$closed): Message {
                        if (!$closed) {
                            $closed = true;
                            $client->close();
                        }

                        return $response;
                    });
                },
            );

        try {
            $client->scan('a', 'z', 0);
            $this->fail('Expected ClientClosedException was not thrown');
        } catch (ClientClosedException) {
        }

        $this->assertTrue($closed);
    }

    public function testCloseDuringFailedScanWindowPreventsSequentialFallbackDispatch(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $region2]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('not leader');
        $errorResponse = new RawScanResponse();
        $errorResponse->setRegionError($error);

        // Both regions of the fan-out window answer with a region error,
        // which sends the page into the sequential fallback. The first
        // waiter closes the client, so the fallback must re-check before
        // its first segment instead of dispatching the sync RawScan calls
        // on the closed transport (issue #783).
        $client = $this->client;
        $closed = false;
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(
                static function () use ($errorResponse, $client, &$closed): GrpcFuture {
                    return GrpcFuture::fromWaiter(
                        static function () use ($errorResponse, $client, &$closed): Message {
                            if (!$closed) {
                                $closed = true;
                                $client->close();
                            }

                            return $errorResponse;
                        },
                    );
                },
            );
        $this->grpc->expects($this->never())->method('call');

        try {
            $this->client->scan('a', 'z', 0, false);
            $this->fail('Expected ClientClosedException was not thrown');
        } catch (ClientClosedException) {
        }

        $this->assertTrue($closed);
    }

    public function testScanReturnsResults(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        // Issue #911: only the empty page ends an unbounded scan, so
        // the stub answers the follow-up page with an empty response.
        $scanCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method) use ($response, &$scanCalls): object {
                return match ($method) {
                    'RawScan' => ++$scanCalls === 1 ? $response : new RawScanResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $result = $this->client->scan('k', 'l');

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertSame('v1', $result[0]['value']);
    }

    public function testScanWithEmptyEndKeySendsAnEmptyEndKey(): void
    {
        $region = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('z');
        $pair->setValue('v-z');
        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        // Issue #911: the follow-up page (empty response) ends the scan.
        $scanCalls = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use ($response, &$scanCalls): RawScanResponse {
                    $this->assertInstanceOf(RawScanRequest::class, $request);
                    if (++$scanCalls === 1) {
                        $this->assertSame('a', $request->getStartKey());
                        $this->assertSame('', $request->getEndKey());

                        return $response;
                    }

                    return new RawScanResponse();
                },
            );

        $result = $this->client->scan('a', '');

        $this->assertSame(['z'], array_column($result, 'key'));
    }

    // ========================================================================
    // deletePrefix()
    // ========================================================================

    public function testDeletePrefixThrowsOnEmptyPrefix(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->deletePrefix('');
    }

    public function testDeletePrefixThrowsOnAllFFPrefix(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('0xFF bytes');
        $this->client->deletePrefix("\xff\xff");
    }

    public function testDeletePrefixThrowsOnSingleFFByte(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->deletePrefix("\xff");
    }

    // ========================================================================
    // scanPrefix()
    // ========================================================================

    public function testScanPrefixDelegatesToScan(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('prefix_key1');
        $pair->setValue('v1');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $scanCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method) use ($response, &$scanCalls): object {
                return match ($method) {
                    'RawScan' => ++$scanCalls === 1 ? $response : new RawScanResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $result = $this->client->scanPrefix('prefix_');

        $this->assertCount(1, $result);
        $this->assertSame('prefix_key1', $result[0]['key']);
        $this->assertSame('v1', $result[0]['value']);
    }

    public function testScanPrefixWithKeyOnly(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $scanCalls = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (string $addr, string $service, string $method) use ($response, &$scanCalls): object {
                return match ($method) {
                    'RawScan' => ++$scanCalls === 1 ? $response : new RawScanResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                };
            },
        );

        $result = $this->client->scanPrefix('k', 0, true);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertNull($result[0]['value']);
    }

    // ========================================================================
    // scanIterator() / scanPrefixIterator()
    // ========================================================================

    public function testScanIteratorReturnsScanIterator(): void
    {
        $iterator = $this->client->scanIterator('a', 'z');

        $this->assertInstanceOf(ScanIterator::class, $iterator);
    }

    public function testScanPrefixIteratorReturnsScanIterator(): void
    {
        $iterator = $this->client->scanPrefixIterator('prefix_');

        $this->assertInstanceOf(ScanIterator::class, $iterator);
    }

    public function testScanIteratorObtainedBeforeCloseThrowsWhenIteratedAfterClose(): void
    {
        $iterator = $this->client->scanIterator('a', 'z');

        $this->client->close();

        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');

        $this->expectException(ClientClosedException::class);
        $this->expectExceptionMessage('Client is closed');

        $iterator->valid();
    }

    public function testScanPrefixIteratorObtainedBeforeCloseThrowsWhenIteratedAfterClose(): void
    {
        $iterator = $this->client->scanPrefixIterator('prefix_');

        $this->client->close();

        $this->grpc->expects($this->never())->method('call');
        $this->grpc->expects($this->never())->method('callAsync');

        $this->expectException(ClientClosedException::class);
        $this->expectExceptionMessage('Client is closed');

        $iterator->valid();
    }

    public function testScanIteratorThrowsClientClosedExceptionWhenClosedMidIteration(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);

        // Exactly one page is fetched before the client is closed; a second
        // page fetch would be an RPC on a closed channel (issue #344).
        $this->grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawScan' => $this->scanResponseWithKeys('k1', 'k2'),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $iterator = $this->client->scanIterator('a', 'z', 2);

        $this->assertTrue($iterator->valid());
        $this->assertSame('k1', $iterator->key());

        $this->client->close();

        // Walk off the buffered page; the next page fetch must fail closed
        // instead of issuing a RawScan.
        $iterator->next();
        $this->assertSame('k2', $iterator->key());

        $this->expectException(ClientClosedException::class);
        $this->expectExceptionMessage('Client is closed');

        $iterator->next();
    }

    public function testScanPrefixIteratorThrowsClientClosedExceptionWhenClosedMidIteration(): void
    {
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);

        $this->grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawScan' => $this->scanResponseWithKeys('prefix_k1', 'prefix_k2'),
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $iterator = $this->client->scanPrefixIterator('prefix_', 2);

        $this->assertTrue($iterator->valid());
        $this->client->close();

        $iterator->next();
        $this->expectException(ClientClosedException::class);

        $iterator->next();
    }

    // ========================================================================
    // reverseScan()
    // ========================================================================

    public function testReverseScanReturnsResultsInDescendingOrder(): void
    {
        $region = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairs = [];
        foreach (['c', 'b', 'a'] as $k) {
            $pair = new KvPair();
            $pair->setKey($k);
            $pair->setValue('v_' . $k);
            $pairs[] = $pair;
        }

        $response = new RawScanResponse();
        $response->setKvs($pairs);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawScan' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $result = $this->client->reverseScan('z', 'a');

        $this->assertCount(3, $result);
        $this->assertSame('c', $result[0]['key']);
        $this->assertSame('b', $result[1]['key']);
        $this->assertSame('a', $result[2]['key']);
    }

    public function testReverseScanWithEmptyEndKeyScansToTheStartOfTheKeyspace(): void
    {
        $lower = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: 'm',
        );
        $upper = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 'z',
        );

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $lower : $upper,
        );
        $this->regionCache->method('getRegionBelow')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::gt($key, 'm') ? $upper : $lower,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$lower, $upper]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $requests = [];
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (&$requests): GrpcFuture {
                    $this->assertInstanceOf(RawScanRequest::class, $request);
                    $requests[] = $request;

                    $response = new RawScanResponse();
                    if ($request->getStartKey() === 'z') {
                        $pair = new KvPair();
                        $pair->setKey('c');
                        $pair->setValue('v-c');
                        $response->setKvs([$pair]);
                    } else {
                        $pair = new KvPair();
                        $pair->setKey('a');
                        $pair->setValue('v-a');
                        $response->setKvs([$pair]);
                    }

                    // Unbounded reverse scans fan out through callAsync();
                    // return a concrete future instead of letting PHPUnit
                    // double the final GrpcFuture class.
                    return GrpcFuture::fromWaiter(static fn(): Message => $response);
                },
            );

        // Issue #911: the follow-up page runs the sequential path and
        // its empty response ends the scan.
        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                fn(string $addr, string $service, string $method): object => match ($method) {
                    'RawScan' => new RawScanResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $result = $this->client->reverseScan('z', '');

        $this->assertSame(['c', 'a'], array_column($result, 'key'));
        $this->assertSame('m', $requests[1]->getStartKey());
        $this->assertSame('', $requests[1]->getEndKey(), 'the lower bound of the last region is unbounded');
    }

    // ========================================================================
    // deleteRange()
    // ========================================================================

    #[DataProvider('sameStartEndRangeProvider')]
    public function testDeleteRangeWithSameStartEndReturnsEarly(string $startKey, string $endKey): void
    {
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->grpc->expects($this->never())->method('call');

        $this->client->deleteRange($startKey, $endKey);
    }

    /** @return iterable<string, array{string, string}> */
    public static function sameStartEndRangeProvider(): iterable
    {
        yield 'non-empty' => ['a', 'a'];
        yield 'both empty' => ['', ''];
    }

    public function testDeleteRangeWithEmptyEndKeyDeletesThroughTheFinalRegion(): void
    {
        $first = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $last = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $first : $last,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$first, $last]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $requests = [];
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (&$requests): GrpcFuture {
                    $this->assertInstanceOf(RawDeleteRangeRequest::class, $request);
                    $requests[] = $request;

                    return GrpcFuture::completed(new RawDeleteRangeResponse());
                },
            );

        $this->client->deleteRange('a', '');

        $this->assertSame(
            [['a', 'm'], ['m', '']],
            array_map(
                static fn(RawDeleteRangeRequest $request): array => [
                    $request->getStartKey(),
                    $request->getEndKey(),
                ],
                $requests,
            ),
        );
    }

    public function testDeleteRangeScansRegionsInBoundedBatches(): void
    {
        // Issue #671: every PD scanRegions() call must carry the bounded
        // RegionScanBatch::MAX_REGIONS limit (never 0 = unbounded), and a
        // range spanning more than one batch must still be fully covered.
        $regions = [];
        for ($i = 0; $i < 40; $i++) {
            $regions[] = new RegionInfo(
                regionId: $i + 1,
                leaderPeerId: 1,
                leaderStoreId: 1,
                epochConfVer: 1,
                epochVersion: 1,
                startKey: sprintf('%02d', $i),
                endKey: $i === 39 ? '' : sprintf('%02d', $i + 1),
            );
        }

        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($regions): RegionInfo {
                foreach ($regions as $region) {
                    $inRegion = KeyOrder::gte($key, $region->startKey)
                        && ($region->endKey === '' || KeyOrder::lt($key, $region->endKey));
                    if ($inRegion) {
                        return $region;
                    }
                }
                return $regions[0];
            },
        );
        $this->regionCache->method('put');

        $limits = [];
        $this->pdClient->method('scanRegions')->willReturnCallback(
            function (string $startKey, string $endKey, int $limit) use (&$limits, $regions): array {
                $limits[] = $limit;
                $this->assertGreaterThan(0, $limit, 'scanRegions limit must be positive');
                $this->assertLessThanOrEqual(\CrazyGoat\TiKV\Client\Region\RegionScanBatch::MAX_REGIONS, $limit);
                $remaining = array_values(array_filter(
                    $regions,
                    static fn(RegionInfo $region): bool => $region->endKey === ''
                        || KeyOrder::gt($region->endKey, $startKey),
                ));
                return array_slice($remaining, 0, $limit);
            },
        );
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $requests = [];
        $this->grpc->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (&$requests): GrpcFuture {
                    $requests[] = $request;
                    return GrpcFuture::completed(new RawDeleteRangeResponse());
                },
            );

        $this->client->deleteRange('00', '');

        $this->assertSame([32, 32], $limits, 'two bounded PD calls for 40 regions');
        $this->assertCount(40, $requests);
        $ranges = [];
        foreach ($requests as $request) {
            self::assertInstanceOf(RawDeleteRangeRequest::class, $request);
            $ranges[] = [(string) $request->getStartKey(), (string) $request->getEndKey()];
        }
        // Ranges are [start, end] pairs: order bytewise by start key.
        usort($ranges, static fn(array $a, array $b): int => KeyOrder::cmp($a[0], $b[0]));
        $this->assertSame(['00', '01'], $ranges[0]);
        $this->assertSame(['39', ''], $ranges[39]);
    }
    // ========================================================================
    // batchScan()
    // ========================================================================

    public function testBatchScanMultipleRangesReturnsCorrectShape(): void
    {
        $region = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair1 = new KvPair();
        $pair1->setKey('k1');
        $pair1->setValue('v1');

        $pair2 = new KvPair();
        // k1 is in [a,m), m1 is in [m,z): the flat response is split by the
        // clipped range bounds, so the fixture keys must respect them.
        $pair2->setKey('m1');
        $pair2->setValue('v2');

        $response = new RawBatchScanResponse();
        $response->setKvs([$pair1, $pair2]);

        // Both ranges live in the same region: one RawBatchScan carries both
        // clipped ranges, and the flat response is split back per range
        // (issue #433).
        $requests = [];
        $this->grpc->expects($this->once())
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (
                    &$requests,
                    $response,
                ): GrpcFuture {
                    $this->assertSame('RawBatchScan', $method);
                    $this->assertInstanceOf(RawBatchScanRequest::class, $request);
                    $requests[] = $request;

                    return $this->okFuture($response);
                },
            );

        $result = $this->client->batchScan([['a', 'm'], ['m', 'z']], 10);

        $this->assertCount(2, $result);
        $this->assertCount(1, $result[0]);
        $this->assertSame('k1', $result[0][0]['key']);
        $this->assertCount(1, $result[1]);
        $this->assertSame('m1', $result[1][0]['key']);
        $this->assertSame(
            [['a', 'm'], ['m', 'z']],
            array_map(
                static fn(KeyRange $range): array => [$range->getStartKey(), $range->getEndKey()],
                iterator_to_array($requests[0]->getRanges()),
            ),
        );
    }

    public function testBatchScanWithEmptyEndKeyScansToInfinity(): void
    {
        $first = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $last = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: '',
        );

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $first : $last,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$first, $last]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $requests = [];
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (&$requests): GrpcFuture {
                    $this->assertSame('RawBatchScan', $method);
                    $this->assertInstanceOf(RawBatchScanRequest::class, $request);
                    $requests[] = $request;

                    $response = new RawBatchScanResponse();
                    $pair = new KvPair();
                    $pair->setKey($request->getRanges()[0]->getStartKey() === 'a' ? 'k1' : 'm2');
                    $pair->setValue('v');
                    $response->setKvs([$pair]);

                    return GrpcFuture::completed($response);
                },
            );

        $result = $this->client->batchScan([['a', '']], 10);

        $this->assertCount(1, $result);
        $this->assertSame(['k1', 'm2'], array_column($result[0], 'key'));
        $this->assertSame('m', $requests[1]->getRanges()[0]->getStartKey());
        $this->assertSame('', $requests[1]->getRanges()[0]->getEndKey());
    }

    public function testBatchScanWithBothBoundsEmptyScansToInfinity(): void
    {
        $first = new RegionInfo(1, 1, 1, 1, 1, '', 'm');
        $last = new RegionInfo(2, 1, 1, 1, 1, 'm', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $first : $last,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$first, $last]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $requests = [];
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (&$requests): GrpcFuture {
                    $this->assertSame('RawBatchScan', $method);
                    $this->assertInstanceOf(RawBatchScanRequest::class, $request);
                    $requests[] = $request;

                    $pair = new KvPair();
                    $pair->setKey($request->getRanges()[0]->getStartKey() === '' ? 'k1' : 'm2');
                    $pair->setValue('v');
                    $response = new RawBatchScanResponse();
                    $response->setKvs([$pair]);

                    return GrpcFuture::completed($response);
                },
            );

        $result = $this->client->batchScan([['', '']], 10);

        $this->assertSame(['k1', 'm2'], array_column($result[0], 'key'));
        $this->assertSame('', $requests[0]->getRanges()[0]->getStartKey());
        $this->assertSame('m', $requests[0]->getRanges()[0]->getEndKey());
        $this->assertSame('m', $requests[1]->getRanges()[0]->getStartKey());
        $this->assertSame('', $requests[1]->getRanges()[0]->getEndKey());
    }

    // ========================================================================

    public function testBatchScanThrowsOnInvalidEachLimit(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->client->batchScan([['a', 'b']], 0);
    }

    public function testBatchScanThrowsOnEachLimitExceedingMax(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('eachLimit (10241) exceeds maximum allowed scan limit of 10240');

        $this->client->batchScan([['a', 'b']], RawKvClient::MAX_SCAN_LIMIT + 1);
    }

    public function testBatchScanThrowsOnInvalidRangeFormat(): void
    {
        $this->expectNoRpc();

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Invalid range in batchScan at index 0');

        $this->client->batchScan([['only-one']], 10); // @phpstan-ignore argument.type
    }

    /**
     * A malformed range is rejected before it is destructured, so the caller
     * gets a descriptive exception instead of an "Undefined array key 1"
     * warning followed by a TypeError (issue #516).
     *
     * @param array<mixed> $ranges
     */
    #[DataProvider('malformedBatchRangeProvider')]
    public function testBatchScanRejectsMalformedRangeBeforeAnyRpc(array $ranges, int $index): void
    {
        $this->expectNoRpc();

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(sprintf('Invalid range in batchScan at index %d', $index));

        $this->client->batchScan($ranges, 10); // @phpstan-ignore argument.type
    }

    /** @return iterable<string, array{array<mixed>, int}> */
    public static function malformedBatchRangeProvider(): iterable
    {
        yield 'one element' => [[['only-one']], 0];
        yield 'three elements' => [[['a', 'b', 'c']], 0];
        yield 'non-string start key' => [[[1, 'b']], 0];
        yield 'null end key' => [[['a', null]], 0];
        yield 'associative keys' => [[['start' => 'a', 'end' => 'b']], 0];
        yield 'non-array range' => [['a-b'], 0];
        yield 'second range malformed' => [[['a', 'b'], ['only-one']], 1];
    }

    public function testBatchScanEmptyReturnsEmpty(): void
    {
        $this->assertSame([], $this->client->batchScan([], 10));
    }

    // ========================================================================
    // scan() – unbounded multi-region fan-out (issue #293)
    // ========================================================================

    public function testUnboundedMultiRegionScanDispatchesEverySendBeforeAwaiting(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $region2]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        // The warm cache covers the whole range: no PD scanRegions() at all.
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair1 = new KvPair();
        $pair1->setKey('k1');
        $pair1->setValue('v1');
        $pair2 = new KvPair();
        $pair2->setKey('k2');
        $pair2->setValue('v2');

        $response1 = new RawScanResponse();
        $response1->setKvs([$pair1]);
        $response2 = new RawScanResponse();
        $response2->setKvs([$pair2]);

        /** @var list<string> $events */
        $events = [];
        $responses = [$response1, $response2];
        // Issue #911: the follow-up page (empty responses once the
        // queue is drained) ends the unbounded loop — the stubbed
        // region chain still yields both regions, so two more sends.
        $this->grpc->expects($this->exactly(4))->method('callAsync')->willReturnCallback(
            function () use (&$responses, &$events): GrpcFuture {
                $events[] = 'dispatch';

                return $this->okFuture(array_shift($responses) ?? new RawScanResponse(), $events);
            },
        );

        $result = $this->client->scan('a', 'z', 0, false);

        $this->assertSame(['k1', 'k2'], array_column($result, 'key'));
        // Both RawScan sends are issued (dispatch) before either response is
        // awaited, and the results are concatenated in region order. The
        // follow-up page of issue #911 fans out the same way and waits.
        $this->assertSame(['dispatch', 'dispatch', 'wait', 'wait', 'dispatch', 'dispatch', 'wait', 'wait'], $events);
    }

    public function testUnboundedScanFallsBackToSequentialOnRegionError(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $region2]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('not leader');
        $regionError = new RawScanResponse();
        $regionError->setRegionError($error);

        // The region error sits on the DATA-BEARING region and the other
        // parallel response is empty: without the guard parseScanPairs()
        // would drop k1 and the final assertion would be [] — so passing it
        // proves the sequential fallback actually ran.
        $asyncResponses = [$regionError, new RawScanResponse()];
        $this->grpc->method('callAsync')->willReturnCallback(
            function () use (&$asyncResponses): GrpcFuture {
                return $this->okFuture(array_shift($asyncResponses) ?? new RawScanResponse());
            },
        );

        // The fan-out never uses the synchronous call path; the sequential
        // fallback does, so assert it was exercised (not vacuous).
        $this->grpc->expects($this->atLeastOnce())->method('call')->willReturnCallback(
            function (string $address, string $service, string $method, Message $request): Message {
                $response = new RawScanResponse();
                /** @var RawScanRequest $request */
                if ($request->getStartKey() === 'a') {
                    $pair = new KvPair();
                    $pair->setKey('k1');
                    $pair->setValue('v1');
                    $response->setKvs([$pair]);
                }

                return $response;
            },
        );

        $result = $this->client->scan('a', 'z', 0, false);

        $this->assertSame(['k1'], array_column($result, 'key'));
    }

    public function testUnboundedScanSplitContinuationUsesRemainingBudget(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 'z',
        );
        // The last enumerated region shrank to [m, q) before the send: the
        // fan-out must continue from 'q' to 'z' with the real budget.
        $shrunkenRegion2 = new RegionInfo(
            regionId: 3,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 2,
            epochVersion: 2,
            startKey: 'm',
            endKey: 'q',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $region2]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($region1, $region2, $shrunkenRegion2): RegionInfo {
                if (strcmp($key, 'm') < 0) {
                    return $region1;
                }

                return strcmp($key, 'q') < 0 ? $shrunkenRegion2 : $region2;
            },
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair1 = new KvPair();
        $pair1->setKey('k1');
        $pair1->setValue('v1');
        $pair2 = new KvPair();
        $pair2->setKey('k2');
        $pair2->setValue('v2');

        $response1 = new RawScanResponse();
        $response1->setKvs([$pair1]);
        $response2 = new RawScanResponse();
        $response2->setKvs([$pair2]);

        $asyncResponses = [$response1, $response2];
        $this->grpc->method('callAsync')->willReturnCallback(
            function () use (&$asyncResponses): GrpcFuture {
                return $this->okFuture(array_shift($asyncResponses) ?? new RawScanResponse());
            },
        );

        /** @var list<RawScanRequest> $syncRequests */
        $syncRequests = [];
        $this->grpc->expects($this->atLeastOnce())->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (&$syncRequests): Message {
                /** @var RawScanRequest $request */
                $syncRequests[] = $request;

                return new RawScanResponse();
            },
        );

        $result = $this->client->scan('a', 'z', 0, false);

        $this->assertSame(['k1', 'k2'], array_column($result, 'key'));
        $this->assertNotEmpty($syncRequests);
        // The continuation must carry the real remaining budget: 0 would be
        // treated as "unbounded" by executeScanForRegion() and issue a full
        // unbounded wire read of the remainder before trimming.
        $this->assertSame('q', $syncRequests[0]->getStartKey());
        $this->assertGreaterThan(0, $syncRequests[0]->getLimit());
    }

    public function testUnboundedScanFanOutIsWindowedAndStopsWhenBudgetExhausted(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 't',
        );
        $region3 = new RegionInfo(
            regionId: 3,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 't',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $region2, $region3]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($region1, $region2, $region3): RegionInfo {
                if (KeyOrder::lt($key, 'm')) {
                    return $region1;
                }

                return KeyOrder::lt($key, 't') ? $region2 : $region3;
            },
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // Concurrency cap of 2 over 3 regions: only the first window is
        // dispatched before the page budget is exhausted by that window's
        // data, so the third region is not part of the first page. Because
        // limit 0 now paginates (issue #191), only the first two calls carry
        // data; the follow-up pages return empty so the scan terminates.
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            maxConcurrency: 2,
        );

        $pairs = [];
        for ($i = 0; $i < RawKvClient::MAX_SCAN_LIMIT; $i++) {
            $pair = new KvPair();
            $pair->setKey(sprintf('k%05d', $i));
            $pair->setValue('v');
            $pairs[] = $pair;
        }
        $full = new RawScanResponse();
        $full->setKvs($pairs);

        /** @var list<RawScanRequest> $requests */
        $requests = [];
        $callCount = 0;
        // Index of the first follow-up-page dispatch (an empty response).
        // Everything captured before it belongs to the first page's window.
        $firstEmptyAt = null;
        $this->grpc->method('callAsync')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (
                &$requests,
                &$callCount,
                &$firstEmptyAt,
                $full,
            ): GrpcFuture {
                /** @var RawScanRequest $request */
                $requests[] = $request;
                $callCount++;

                if ($callCount > 2) {
                    $firstEmptyAt ??= count($requests) - 1;

                    return $this->okFuture(new RawScanResponse());
                }

                return $this->okFuture($full);
            },
        );

        $result = $client->scan('a', 'z', 0, false);

        $this->assertCount(RawKvClient::MAX_SCAN_LIMIT, $result);
        // The first page's window covers only region 1 ('a') and region 2
        // ('m'); region 3 ('t') is never dispatched in the same window.
        $this->assertGreaterThanOrEqual(2, count($requests));
        $this->assertSame('a', $requests[0]->getStartKey());
        $this->assertSame('m', $requests[1]->getStartKey());
        // Every dispatched region carries the (positive) remaining budget,
        // never an unbounded/zero limit.
        $this->assertGreaterThan(0, $requests[0]->getLimit());
        $this->assertGreaterThan(0, $requests[1]->getLimit());
        // Pin the first-page window composition: the follow-up page starts
        // with an empty response, so every request captured before it must be
        // exactly regions 1 and 2 — region 3 ('t') excluded.
        $this->assertNotNull($firstEmptyAt);
        $firstWindow = array_slice($requests, 0, $firstEmptyAt);
        $this->assertCount(2, $firstWindow);
        $this->assertSame(
            ['a', 'm'],
            array_map(
                static fn(RawScanRequest $request): string => $request->getStartKey(),
                $firstWindow,
            ),
        );
        // The window above is derived from the mock's call counter, so it
        // cannot on its own prove region 3 ('t') was excluded: whatever is
        // dispatched third is by construction the boundary array_slice()
        // cuts at. The third request is the *next page's* first dispatch,
        // carrying the page-1 continuation cursor ('k10239' . "\x00"), not
        // region 3 ('t'). If the per-window cap were removed, region 3 would
        // be dispatched in the first window and this start key would be 't'.
        $this->assertSame('k10239' . "\x00", $requests[2]->getStartKey());
    }

    public function testUnboundedScanPaginatesAcrossMultipleRegionsInParallelPages(): void
    {
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 't',
        );
        $region3 = new RegionInfo(
            regionId: 3,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 't',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $region2, $region3]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($region1, $region2, $region3): RegionInfo {
                if (KeyOrder::lt($key, 'm')) {
                    return $region1;
                }

                return KeyOrder::lt($key, 't') ? $region2 : $region3;
            },
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // The production page size (MAX_SCAN_LIMIT = 10240) is too large for a
        // small deterministic test, so inject a scanner with a two-row page
        // budget; the client's own concurrency cap is separate and must also
        // be set on the scanner.
        $scanner = new RawKvScanner(
            $this->pdClient,
            $this->grpc,
            new RegionResolver($this->pdClient, $this->regionCache),
            new TimeoutConfig(),
            maxBackoffMs: 20000,
            serverBusyBudgetMs: 600000,
            regionCache: $this->regionCache,
            logger: new NullLogger(),
            maxConcurrency: 2,
            scanPageSize: 2,
        );
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $this->regionCache,
            scanner: $scanner,
            maxConcurrency: 2,
        );

        // Page 1 spans regions 1 ('a') and 2 ('m'), one row each → a full
        // two-row page; region 3 is never dispatched in the first window.
        // The cursor then advances past region 2's last key, so page 2 again
        // spans two segments (the remainder of region 2, then region 3):
        // region 2 yields nothing and region 3 yields the final row, a short
        // page. Both pages exercise the parallel branch; the empty
        // follow-up page (issue #911) then ends the scan.
        /** @var list<RawScanRequest> $requests */
        $requests = [];
        $this->grpc->method('callAsync')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (&$requests): GrpcFuture {
                /** @var RawScanRequest $request */
                $requests[] = $request;

                $response = match ($request->getStartKey()) {
                    'a' => $this->scanResponseWithKeys('k0'),
                    'm' => $this->scanResponseWithKeys('m0'),
                    't' => $this->scanResponseWithKeys('t0'),
                    default => new RawScanResponse(),
                };

                return $this->okFuture($response);
            },
        );

        // Issue #911 follow-up page: only region 3's remainder is left,
        // so the scan takes the sequential path; answer it empty.
        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(
                fn(string $addr, string $service, string $method): object => match ($method) {
                    'RawScan' => new RawScanResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $result = $client->scan('a', 'z', 0, false);

        $this->assertSame(['k0', 'm0', 't0'], array_column($result, 'key'));

        // Page 1 fan-out: regions 1 and 2. Page 2 fan-out: the clipped
        // remainder of region 2 (starting at the advanced cursor) and region
        // 3.
        $this->assertCount(4, $requests);
        $this->assertSame('a', $requests[0]->getStartKey());
        $this->assertSame('m', $requests[1]->getStartKey());
        $this->assertSame('m0' . "\x00", $requests[2]->getStartKey());
        $this->assertSame('t', $requests[3]->getStartKey());
    }

    public function testBatchScanRetriesSubRangeOnRegionError(): void
    {
        $region = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: '',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region]);
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('epoch not match');
        $errorResponse = new RawScanResponse();
        $errorResponse->setRegionError($error);

        // The concurrent batchScan send reports a region error; the sub-range
        // must be re-run through the sequential retrying path rather than
        // returned as a silently partial result.
        $this->grpc->method('callAsync')->willReturnCallback(
            fn(): GrpcFuture => $this->okFuture($errorResponse),
        );

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');
        $clean = new RawScanResponse();
        $clean->setKvs([$pair]);

        $this->grpc->expects($this->atLeastOnce())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawScan' => $clean,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $result = $this->client->batchScan([['a', 'z']], 10);

        $this->assertSame('k1', $result[0][0]['key']);
    }

    public function testBatchScanFallsBackSequentiallyOnPerPairKeyError(): void
    {
        // The batchScan waiter parses the async response through
        // parseScanPairs(); a per-pair KeyError there must re-run the
        // sub-range through the sequential retrying path (issue #631).
        $region = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: '',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region]);
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairError = new \CrazyGoat\Proto\Kvrpcpb\KeyError();
        $pairError->setRetryable('too old');
        $badPair = new KvPair();
        $badPair->setKey('k1');
        $badPair->setError($pairError);
        $badResponse = new RawScanResponse();
        $badResponse->setKvs([$badPair]);

        $this->grpc->method('callAsync')->willReturnCallback(
            fn(): GrpcFuture => $this->okFuture($badResponse),
        );

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');
        $clean = new RawScanResponse();
        $clean->setKvs([$pair]);

        $this->grpc->expects($this->atLeastOnce())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawScan' => $clean,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $result = $this->client->batchScan([['a', 'z']], 10);

        $this->assertSame('k1', $result[0][0]['key']);
    }
    public function testBatchScanFallsBackWhenMiddleRegionShrankAfterEnumeration(): void
    {
        // The cached chain is stale: the middle region still claims [m, t)
        // while getByKey() already sees it split into [m, q) + [q, t). A
        // RawBatchScan sent to the stale region returns a region error (its
        // epoch changed), so the whole call falls back to the per-range
        // RawScan path, which re-resolves the shrunken middle and covers
        // [q, t) instead of dropping it.
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $staleMiddle = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 't',
        );
        $shrunkenMiddle = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 2,
            epochVersion: 2,
            startKey: 'm',
            endKey: 'q',
        );
        $middleTail = new RegionInfo(
            regionId: 3,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 2,
            epochVersion: 2,
            startKey: 'q',
            endKey: 't',
        );
        $region4 = new RegionInfo(
            regionId: 4,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 't',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $staleMiddle, $region4]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($region1, $shrunkenMiddle, $middleTail, $region4): RegionInfo {
                if (strcmp($key, 'm') < 0) {
                    return $region1;
                }
                if (strcmp($key, 'q') < 0) {
                    return $shrunkenMiddle;
                }

                return strcmp($key, 't') < 0 ? $middleTail : $region4;
            },
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // One RawBatchScan per enumerated region. The middle send reaches the
        // stale [m, t) region and is answered with a region error because its
        // epoch changed; the other two regions answer normally. The fallback
        // then re-runs the whole call through the per-range RawScan path,
        // which must cover the shrunken middle in full.
        $scanResponseFor = (fn(string $start): RawScanResponse => match ($start) {
            'a' => $this->scanResponseWithKeys('a1'),
            'm' => $this->scanResponseWithKeys('m1'),
            'q' => $this->scanResponseWithKeys('q1', 's1'),
            't' => $this->scanResponseWithKeys('t1'),
            default => new RawScanResponse(),
        });

        /** @var list<RawScanRequest> $syncRequests */
        $syncRequests = [];
        $this->grpc->method('callAsync')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (
                &$syncRequests,
                $scanResponseFor
            ): GrpcFuture {
                if ($method === 'RawScan') {
                    /** @var RawScanRequest $request */
                    $syncRequests[] = $request;

                    return $this->okFuture($scanResponseFor($request->getStartKey()));
                }

                $this->assertSame('RawBatchScan', $method);
                $this->assertInstanceOf(RawBatchScanRequest::class, $request);
                $start = $request->getRanges()[0]->getStartKey();

                $response = new RawBatchScanResponse();
                if ($start === 'm') {
                    $error = new Error();
                    $error->setNotLeader(new NotLeader());
                    $response->setRegionError($error);
                } else {
                    $pair = new KvPair();
                    $pair->setKey($start === 'a' ? 'a1' : 't1');
                    $pair->setValue('v');
                    $response->setKvs([$pair]);
                }

                return $this->okFuture($response);
            },
        );

        // The shrunken middle's continuation goes through the sequential
        // retrying path, which uses the synchronous call().
        $this->grpc->expects($this->atLeastOnce())->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (
                &$syncRequests,
                $scanResponseFor
            ): Message {
                /** @var RawScanRequest $request */
                $syncRequests[] = $request;

                return $scanResponseFor($request->getStartKey());
            },
        );

        $result = $this->client->batchScan([['a', 'z']], 10);

        // q1/s1 prove [q, t) was not dropped by the stale middle region.
        $this->assertSame(
            ['a1', 'm1', 'q1', 's1', 't1'],
            array_column($result[0], 'key'),
        );
        $starts = array_map(
            static fn(RawScanRequest $request): string => $request->getStartKey(),
            $syncRequests,
        );
        $this->assertContains('m', $starts);
        $this->assertContains('q', $starts);
    }

    public function testUnboundedScanFallsBackToSequentialWhenMiddleRegionShrank(): void
    {
        // Same stale-chain/shrunken-middle setup as the batchScan case, but
        // driven through the unbounded fan-out (scanSegmentsInParallel): the
        // non-final shrunken segment must trigger the sequential fallback so
        // the whole [a, z) page is covered without a hole.
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $staleMiddle = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 't',
        );
        $shrunkenMiddle = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 2,
            epochVersion: 2,
            startKey: 'm',
            endKey: 'q',
        );
        $middleTail = new RegionInfo(
            regionId: 3,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 2,
            epochVersion: 2,
            startKey: 'q',
            endKey: 't',
        );
        $region4 = new RegionInfo(
            regionId: 4,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 't',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $staleMiddle, $region4]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($region1, $shrunkenMiddle, $middleTail, $region4): RegionInfo {
                if (strcmp($key, 'm') < 0) {
                    return $region1;
                }
                if (strcmp($key, 'q') < 0) {
                    return $shrunkenMiddle;
                }

                return strcmp($key, 't') < 0 ? $middleTail : $region4;
            },
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // Concurrent sends are discarded once the fallback fires.
        $this->grpc->method('callAsync')->willReturnCallback(
            fn(): GrpcFuture => $this->okFuture(new RawScanResponse()),
        );

        /** @var list<string> $syncStarts */
        $syncStarts = [];
        $this->grpc->expects($this->atLeastOnce())->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (&$syncStarts): Message {
                /** @var RawScanRequest $request */
                $syncStarts[] = $request->getStartKey();

                return match ($request->getStartKey()) {
                    'a' => $this->scanResponseWithKeys('a1'),
                    'm' => $this->scanResponseWithKeys('m1'),
                    'q' => $this->scanResponseWithKeys('q1', 's1'),
                    't' => $this->scanResponseWithKeys('t1'),
                    default => new RawScanResponse(),
                };
            },
        );

        $result = $this->client->scan('a', 'z', 0, false);

        $this->assertSame(
            ['a1', 'm1', 'q1', 's1', 't1'],
            array_column($result, 'key'),
        );
        // The fallback re-scans the page sequentially from the first segment;
        // issue #911 adds one follow-up page past the last row.
        $this->assertSame(['a', 'm', 'q', 't', 't1' . "\x00"], $syncStarts);
    }

    public function testParallelScanFallsBackSequentiallyOnPerPairKeyError(): void
    {
        // A per-pair KeyError in a parallel-scan response reaches
        // parseScanPairs() outside the RetryExecutor; the scan must fall
        // back to the sequential path instead of failing (issue #631).
        $region1 = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'a',
            endKey: 'm',
        );
        $region2 = new RegionInfo(
            regionId: 2,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'm',
            endKey: 'z',
        );

        $this->regionCache->method('getRegionsInRange')->willReturn([$region1, $region2]);
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $region1 : $region2,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairError = new \CrazyGoat\Proto\Kvrpcpb\KeyError();
        $pairError->setRetryable('too old');
        $badPair = new KvPair();
        $badPair->setKey('a1');
        $badPair->setError($pairError);
        $badResponse = new RawScanResponse();
        $badResponse->setKvs([$badPair]);

        $this->grpc->method('callAsync')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use ($badResponse): GrpcFuture {
                /** @var RawScanRequest $request */
                $response = $request->getStartKey() === 'a'
                    ? $badResponse
                    : $this->scanResponseWithKeys('m1');
                return $this->okFuture($response);
            },
        );

        /** @var list<string> $syncStarts */
        $syncStarts = [];
        // Two fallback segments plus the issue #911 follow-up page.
        $this->grpc->expects($this->exactly(3))->method('call')->willReturnCallback(
            function (string $address, string $service, string $method, Message $request) use (&$syncStarts): Message {
                /** @var RawScanRequest $request */
                $syncStarts[] = $request->getStartKey();

                return match ($request->getStartKey()) {
                    'a' => $this->scanResponseWithKeys('a1'),
                    'm' => $this->scanResponseWithKeys('m1'),
                    default => new RawScanResponse(),
                };
            },
        );

        $result = $this->client->scan('a', 'z', 0, false);

        $this->assertSame(['a1', 'm1'], array_column($result, 'key'));
        $this->assertSame(['a', 'm', 'm1' . "\x00"], $syncStarts);
    }
    // ========================================================================
    // compareAndSwap()
    // ========================================================================

    public function testCompareAndSwapSuccess(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawCASResponse();
        $response->setSucceed(true);
        $response->setPreviousNotExist(false);
        $response->setPreviousValue('old');

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $result = $this->client->compareAndSwap('key', 'old', 'new');

        $this->assertInstanceOf(CasResult::class, $result);
        $this->assertTrue($result->swapped);
        $this->assertSame('old', $result->previousValue);
    }

    public function testCompareAndSwapFailure(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawCASResponse();
        $response->setSucceed(false);
        $response->setPreviousNotExist(false);
        $response->setPreviousValue('actual');

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $result = $this->client->compareAndSwap('key', 'wrong', 'new');

        $this->assertFalse($result->swapped);
        $this->assertSame('actual', $result->previousValue);
    }

    public function testCompareAndSwapDoesNotRetryOnGrpcException(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // A CAS is not idempotent: a transport error means the outcome is
        // indeterminate (the write may have been applied server-side), so it
        // must propagate to the caller instead of being retried (issue #239).
        // The typed exception keeps the transport failure as `previous`.
        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => throw new GrpcException('Deadline Exceeded', 4), default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $this->client->compareAndSwap('key', 'old', 'new');
            self::fail('Expected CasIndeterminateException');
        } catch (CasIndeterminateException $e) {
            $previous = $e->getPrevious();
            self::assertInstanceOf(GrpcException::class, $previous);
            self::assertSame(4, $previous->grpcStatusCode);
            self::assertSame(4, $e->getGrpcStatusCode());
            self::assertStringContainsString('indeterminate', $e->getMessage());
        }
    }

    /**
     * Issue #853: a CAS answered with `errorpb.UndeterminedResult` must
     * not be retried as a routine region miss — the server may have
     * applied the swap, and re-sending a CAS against the new state
     * reports a false failure. Exactly one RPC goes out and the caller
     * gets a CasIndeterminateException with the RegionException kept as
     * `previous`.
     */
    public function testCompareAndSwapDoesNotRetryOnUndeterminedResult(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setUndeterminedResult(new \CrazyGoat\Proto\Errorpb\UndeterminedResult());
        $response = new RawCASResponse();
        $response->setRegionError($error);

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $this->client->compareAndSwap('key', 'old', 'new');
            self::fail('Expected CasIndeterminateException');
        } catch (CasIndeterminateException $e) {
            $previous = $e->getPrevious();
            self::assertInstanceOf(\CrazyGoat\TiKV\Client\Exception\RegionException::class, $previous);
            self::assertSame(
                \CrazyGoat\TiKV\Client\Retry\ErrorKind::UndeterminedResult,
                $previous->errorKind,
            );
            self::assertStringContainsString('UndeterminedResult', $e->getMessage());
            self::assertStringContainsString('indeterminate', $e->getMessage());
        }
    }
    /**
     * Issue #853 (Where-to-start): every gRPC status on the CAS RPC maps
     * to exactly one outcome — indeterminate statuses surface
     * CasIndeterminateException, definitive rejections stay a plain
     * GrpcException — and the CAS is sent exactly once either way. OK (0)
     * is excluded: a success status never throws.
     *
     * @return iterable<string, array{int, bool}>
     */
    public static function casTransportStatusProvider(): iterable
    {
        foreach ([3, 5, 6, 7, 8, 9, 11, 12, 16] as $code) {
            yield "definitive {$code}" => [$code, false];
        }
        foreach ([1, 2, 4, 10, 13, 14, 15, 99] as $code) {
            yield "indeterminate {$code}" => [$code, true];
        }
    }

    #[DataProvider('casTransportStatusProvider')]
    public function testCompareAndSwapTransportStatusMapping(int $statusCode, bool $indeterminate): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => throw new GrpcException('status', $statusCode),
                default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $this->client->compareAndSwap('key', 'old', 'new');
            self::fail('Expected an exception');
        } catch (CasIndeterminateException $e) {
            self::assertTrue($indeterminate, "status {$statusCode} must stay a plain GrpcException");
            self::assertSame($statusCode, $e->getGrpcStatusCode());
        } catch (GrpcException $e) {
            self::assertFalse($indeterminate, "status {$statusCode} must be indeterminate");
            self::assertSame($statusCode, $e->grpcStatusCode);
        }
    }

    /**
     * Issue #853: putIfAbsent inherits the UndeterminedResult conversion
     * through compareAndSwap (one RPC, CasIndeterminateException).
     */
    public function testPutIfAbsentUndeterminedResultIsIndeterminate(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setUndeterminedResult(new \CrazyGoat\Proto\Errorpb\UndeterminedResult());
        $response = new RawCASResponse();
        $response->setRegionError($error);

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $this->client->putIfAbsent('lock:resource', 'owner-1');
            self::fail('Expected CasIndeterminateException');
        } catch (CasIndeterminateException $e) {
            self::assertStringContainsString('indeterminate', $e->getMessage());
        }
    }
    public function testCompareAndSwapDefinitiveTransportFailureBeforeTheWriteStaysGrpcException(): void
    {
        $this->client->setAtomicForCAS(true);

        // A PD transport failure while resolving the region happens before
        // the CAS request is sent: no swap was attempted, so this must not be
        // reported as an indeterminate CAS outcome.
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')
            ->willThrowException(new GrpcException('connection refused', 14));

        $this->grpc->expects($this->never())->method('call');

        $this->expectException(GrpcException::class);

        $this->client->compareAndSwap('key', 'old', 'new');
    }

    public function testCompareAndSwapApplicationLevelRejectionStaysGrpcException(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // UNAUTHENTICATED / PERMISSION_DENIED / INVALID_ARGUMENT and friends
        // reject the request before it is applied: the swap definitively did
        // not happen, so this must not look like an indeterminate outcome.
        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => throw new GrpcException('Unauthenticated', 16), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $this->expectException(GrpcException::class);

        $this->client->compareAndSwap('key', 'old', 'new');
    }

    public function testCompareAndSwapStillRetriesRegionErrors(): void
    {
        $this->client->setAtomicForCAS(true);

        $region = $this->regionWithPeers();
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('switchLeader')->willReturn(true);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $leader = new Peer();
        $leader->setId(30);
        $leader->setStoreId(3);

        $notLeader = new NotLeader();
        $notLeader->setRegionId(1);
        $notLeader->setLeader($leader);

        $error = new Error();
        $error->setMessage('not leader');
        $error->setNotLeader($notLeader);

        $errorResponse = new RawCASResponse();
        $errorResponse->setRegionError($error);

        $successResponse = new RawCASResponse();
        $successResponse->setSucceed(true);
        $successResponse->setPreviousNotExist(true);

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($errorResponse, $successResponse);

        $result = $this->client->compareAndSwap('key', null, 'new');

        $this->assertTrue($result->swapped);
        $this->assertNull($result->previousValue);
    }

    // ========================================================================
    // putIfAbsent()
    // ========================================================================

    public function testPutIfAbsentReturnsNullOnSuccess(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawCASResponse();
        $response->setSucceed(true);
        $response->setPreviousNotExist(true);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertNull($this->client->putIfAbsent('key', 'value'));
    }

    public function testPutIfAbsentReturnsExistingValue(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawCASResponse();
        $response->setSucceed(false);
        $response->setPreviousNotExist(false);
        $response->setPreviousValue('existing');

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertSame('existing', $this->client->putIfAbsent('key', 'value'));
    }

    public function testPutIfAbsentPropagatesCasIndeterminateException(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $previous = new GrpcException('Unavailable', 14);
        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => throw $previous, default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $this->client->putIfAbsent('lock:resource', 'owner-1');
            self::fail('Expected CasIndeterminateException');
        } catch (CasIndeterminateException $e) {
            self::assertSame($previous, $e->getPrevious());
            self::assertSame(14, $e->getGrpcStatusCode());
        }
    }

    // ========================================================================
    // checksum()
    // ========================================================================

    public function testChecksumReturnsResult(): void
    {
        $region = new RegionInfo(1, 1, 1, 1, 1, 'a', 'z');
        // checksum() pre-populates the cache from scanRegions(); the per-region
        // retried closure then resolves the region from that cache (issue #190).
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawChecksumResponse();
        $response->setChecksum(12345);
        $response->setTotalKvs(3);
        $response->setTotalBytes(100);

        // checksum() fans out its per-region send via callAsync (issue #295).
        $this->grpc->method('callAsync')
            ->willReturnCallback(fn(): GrpcFuture => $this->okFuture($response));

        $result = $this->client->checksum('a', 'z');

        $this->assertInstanceOf(ChecksumResult::class, $result);
        $this->assertSame(12345, $result->checksum);
        $this->assertSame(3, $result->totalKvs);
        $this->assertSame(100, $result->totalBytes);
    }

    /**
     * Regression test for issue #718: checksum() used to call
     * RawKvRangeOps::checksum() without the configured column family, so a
     * client with a non-default CF returned the default CF's checksum.
     * RawChecksum has no column-family field, so the only correct answer is
     * to refuse instead of returning a checksum of different data.
     */
    public function testChecksumDoesNotDoubleCountARegionMergedBetweenBatches(): void
    {
        // Issue #671 follow-up: a merge between two PD batches produces a
        // region that starts below the cursor. Clipping each batch at its
        // own cursor keeps its segment from the cursor on — the below-
        // cursor part was already covered by the first batch and must not
        // be checksummed a second time (a duplicated CRC64-XOR segment
        // would cancel itself out of the result).
        $firstBatch = [];
        for ($i = 0; $i < 32; $i++) {
            $firstBatch[] = new RegionInfo(
                $i + 1,
                1,
                1,
                1,
                1,
                sprintf('%02d', $i),
                sprintf('%02d', $i + 1),
            );
        }
        $merged = new RegionInfo(900, 1, 1, 1, 1, '00', '99');
        $tail = new RegionInfo(41, 1, 1, 1, 1, '99', '');
        $all = [...$firstBatch, $merged, $tail];

        $this->regionCache->method('getByKey')->willReturnCallback(
            static function (string $key) use ($all): RegionInfo {
                foreach ($all as $region) {
                    if (KeyOrder::gte($key, $region->startKey) && ($region->endKey === '' || KeyOrder::lt($key, $region->endKey))) {
                        return $region;
                    }
                }
                return $all[0];
            },
        );
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturnCallback(
            static fn(string $cursor): array => $cursor === '32' ? [$merged, $tail] : $firstBatch,
        );
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawChecksumResponse();
        $response->setChecksum(0);
        $response->setTotalKvs(1);
        $response->setTotalBytes(1);

        $ranges = [];
        $this->grpc->method('callAsync')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (&$ranges, $response): GrpcFuture {
                $this->assertInstanceOf(RawChecksumRequest::class, $request);
                $range = $request->getRanges()[0];
                $ranges[] = [$range->getStartKey(), $range->getEndKey()];
                return GrpcFuture::completed($response);
            },
        );

        $this->client->checksum('00', '');

        $this->assertCount(34, $ranges);
        $this->assertSame(['31', '32'], $ranges[31]);
        $this->assertSame(['32', '99'], $ranges[32], 'merged region must be clipped to the batch cursor');
        $this->assertSame(['99', ''], $ranges[33]);
    }
    public function testChecksumWithAColumnFamilyIsRejected(): void
    {
        $this->client->setColumnFamily('write');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(
            'RawChecksum has no column-family field, so checksumming "write" is not supported; '
            . 'checksum() reads only the default column family'
        );

        $this->client->checksum('a', 'z');
    }

    /**
     * `'default'` names the same column family RawChecksum reads, so it must
     * not be a hard error (N1 in the #718 review).
     */
    public function testChecksumWithTheDefaultColumnFamilyNameIsAccepted(): void
    {
        $this->client->setColumnFamily('default');

        $region = new RegionInfo(1, 1, 1, 1, 1, 'a', 'z');
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawChecksumResponse();
        $response->setChecksum(7);
        $response->setTotalKvs(1);
        $response->setTotalBytes(2);
        $this->grpc->method('callAsync')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawChecksum' => GrpcFuture::completed($response), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $result = $this->client->checksum('a', 'z');

        self::assertSame(7, $result->checksum);
    }

    public function testChecksumWithEmptyEndKeyCoversTheFinalRegion(): void
    {
        $first = new RegionInfo(1, 1, 1, 1, 1, 'a', 'm');
        $last = new RegionInfo(2, 1, 1, 1, 1, 'm', '');

        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): RegionInfo => KeyOrder::lt($key, 'm') ? $first : $last,
        );
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$first, $last]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $requests = [];
        $checksums = [0b1010, 0b0101];
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(
                function (
                    string $address,
                    string $service,
                    string $method,
                    Message $request,
                ) use (
                    &$requests,
                    &$checksums,
                ): GrpcFuture {
                    $this->assertInstanceOf(RawChecksumRequest::class, $request);
                    $requests[] = $request;

                    $response = new RawChecksumResponse();
                    $response->setChecksum((int) array_shift($checksums));
                    $response->setTotalKvs(2);
                    $response->setTotalBytes(10);

                    return GrpcFuture::completed($response);
                },
            );

        $result = $this->client->checksum('a', '');

        $this->assertSame(0b1111, $result->checksum);
        $this->assertSame(4, $result->totalKvs);
        $this->assertSame(20, $result->totalBytes);
        $this->assertCount(2, $requests);
        $this->assertSame('a', $requests[0]->getRanges()[0]->getStartKey());
        $this->assertSame('m', $requests[0]->getRanges()[0]->getEndKey());
        $this->assertSame('m', $requests[1]->getRanges()[0]->getStartKey());
        $this->assertSame('', $requests[1]->getRanges()[0]->getEndKey());
    }

    // ========================================================================
    // getKeyTTL()
    // ========================================================================

    public function testGetKeyTTLReturnsValue(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetKeyTTLResponse();
        $response->setTtl(42);
        $response->setNotFound(false);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGetKeyTTL' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertSame(42, $this->client->getKeyTTL('key'));
    }

    public function testGetKeyTTLReturnsNullWhenNotFound(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetKeyTTLResponse();
        $response->setNotFound(true);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGetKeyTTL' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertNull($this->client->getKeyTTL('missing'));
    }

    public function testGetKeyTTLReturnsNullWhenZero(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetKeyTTLResponse();
        $response->setTtl(0);
        $response->setNotFound(false);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGetKeyTTL' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertNull($this->client->getKeyTTL('no-ttl'));
    }

    public function testGetKeyTTLResultDistinguishesMissingFromNoTtl(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $missing = new RawGetKeyTTLResponse();
        $missing->setNotFound(true);

        $noTtl = new RawGetKeyTTLResponse();
        $noTtl->setNotFound(false);
        $noTtl->setTtl(0);

        $this->grpc->method('call')->willReturnOnConsecutiveCalls($missing, $noTtl);

        $missingResult = $this->client->getKeyTTLResult('missing');
        $noTtlResult = $this->client->getKeyTTLResult('no-ttl');

        $this->assertInstanceOf(KeyTtl::class, $missingResult);
        $this->assertFalse($missingResult->exists);
        $this->assertNull($missingResult->ttlSeconds);

        $this->assertInstanceOf(KeyTtl::class, $noTtlResult);
        $this->assertTrue($noTtlResult->exists);
        $this->assertNull($noTtlResult->ttlSeconds);
    }

    public function testGetKeyTTLResultReturnsTtl(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetKeyTTLResponse();
        $response->setTtl(42);
        $response->setNotFound(false);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGetKeyTTL' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $result = $this->client->getKeyTTLResult('key');

        $this->assertTrue($result->exists);
        $this->assertSame(42, $result->ttlSeconds);
    }

    public function testGetKeyTTLThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/^Key must not be empty in getKeyTTL$/');
        $this->client->getKeyTTL('');
    }

    public function testGetKeyTTLResultThrowsOnEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/^Key must not be empty in getKeyTTLResult$/');
        $this->client->getKeyTTLResult('');
    }

    public function testGetKeyTTLThrowsOnOversizedKey(): void
    {
        $key = str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1);
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key size');
        $this->client->getKeyTTL($key);
    }

    // ========================================================================
    // Retry / backoff
    // ========================================================================

    public function testRaftEntryTooLargeThrowsImmediately(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('RaftEntryTooLarge'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('RaftEntryTooLarge');
        $this->client->get('key');
    }

    public function testKeyNotInRegionThrowsImmediately(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('KeyNotInRegion'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('KeyNotInRegion');
        $this->client->get('key');
    }

    public function testEpochNotMatchRetriesImmediately(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('found');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('EpochNotMatch')),
                $response,
            );

        $result = $this->client->get('key');
        $this->assertSame('found', $result);
    }

    public function testBudgetExceededThrowsRetryBudgetExhaustedWithLastException(): void
    {
        $client = new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, 0, new NullLogger(), 0);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('ServerIsBusy'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $client->get('key');
            self::fail('The exhausted ServerBusy budget must throw');
        } catch (RetryBudgetExhaustedException $e) {
            self::assertStringContainsString('ServerBusy budget', $e->getMessage());
            self::assertSame(
                'ServerIsBusy',
                $e->getPrevious()?->getMessage(),
                'The original ServerIsBusy error must not be lost',
            );
        }
    }

    public function testGrpcExceptionTriggersRetry(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('recovered');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new GrpcException('connection reset', 14)),
                $response,
            );

        $result = $this->client->get('key');
        $this->assertSame('recovered', $result);
    }

    public function testRetryLogsWarningOnRetriableError(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $client = new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, 20000, $logger);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('ok');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('EpochNotMatch')),
                $response,
            );

        $logger->expects($this->once())
            ->method('warning')
            ->with('Retrying operation', $this->callback(fn(array $context): bool => is_string($context['key'])
                && str_contains($context['key'], 'bytes')
                && ! str_contains($context['key'], 'key')
                && $context['attempt'] === 0
                // EpochNotMatch has a small jittered backoff since #241
                // (base 2 ms): the sleep is non-zero but still small.
                && $context['backoffType'] === 'EpochNotMatch'
                && $context['sleepMs'] >= 1
                && $context['sleepMs'] <= 2));

        $client->get('key');
    }

    public function testRetryLogsCacheInvalidation(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $client = new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, 20000, $logger);

        $region = $this->defaultRegion();
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('ok');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('EpochNotMatch')),
                $response,
            );

        $logger->expects($this->once())
            ->method('info')
            ->with('Invalidated region on retry', $this->callback(fn(array $context): bool => is_string($context['key'])
                && str_contains($context['key'], 'bytes')
                && ! str_contains($context['key'], 'key')
                && $context['regionId'] === 1));

        $client->get('key');
    }

    public function testBudgetExhaustedLogsError(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $client = new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, 0, $logger, 0);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('ServerIsBusy'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $logger->expects($this->once())
            ->method('error')
            ->with('ServerBusy budget exhausted', $this->callback(fn(array $context): bool => is_string($context['key'])
                && str_contains($context['key'], 'bytes')
                && ! str_contains($context['key'], 'key')
                && $context['serverBusyBudgetMs'] === 0));

        $this->expectException(TiKvException::class);
        $client->get('key');
    }

    public function testFatalErrorLogsError(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $client = new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, 20000, $logger);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('RaftEntryTooLarge'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $logger->expects($this->once())
            ->method('error')
            ->with('Fatal error, not retrying', $this->callback(fn(array $context): bool => is_string($context['key'])
                && str_contains($context['key'], 'bytes')
                && ! str_contains($context['key'], 'key')
                && $context['error'] === 'RaftEntryTooLarge'));

        $this->expectException(TiKvException::class);
        $client->get('key');
    }

    public function testGrpcExceptionClosesChannel(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $client = new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, 20000, $logger);

        $region = $this->defaultRegion();
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('recovered');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new GrpcException('connection reset', 14)),
                $response,
            );

        $this->grpc->expects($this->once())
            ->method('closeChannel')
            ->with('tikv1:20160');

        $client->get('key');
    }

    /**
     * Regression (issue #248, REG-17): the write path must report the store
     * its failed attempt targeted. If the region cache's leader changes
     * between the attempt and the catch block, closing the cached leader
     * tears down a healthy channel and leaves the failing one open.
     */
    public function testPutClosesTheTargetStoreChannelNotAChangedCachedLeader(): void
    {
        $client = new RawKvClient($this->pdClient, $this->grpc, $this->regionCache, 20000, new NullLogger());

        $firstAttemptRegion = $this->defaultRegion();
        $changedCachedLeader = new RegionInfo(
            regionId: 2,
            leaderPeerId: 2,
            leaderStoreId: 2,
            epochConfVer: 1,
            epochVersion: 1,
        );
        // getRegionInfo() for the attempt, the catch block's getByKey(), then
        // the retry's getRegionInfo().
        $this->regionCache->method('getByKey')
            ->willReturnOnConsecutiveCalls($firstAttemptRegion, $changedCachedLeader, $firstAttemptRegion);
        $this->regionCache->method('invalidate');
        $this->regionCache->method('put');

        $this->pdClient->method('getStore')->willReturnCallback(static function (int $storeId): Store {
            $store = new Store();
            $store->setId($storeId);
            $store->setAddress($storeId === 2 ? 'tikv2:20160' : 'tikv1:20160');

            return $store;
        });

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new GrpcException('connection reset', 14)),
                new RawPutResponse(),
            );

        $this->grpc->expects($this->once())
            ->method('closeChannel')
            ->with('tikv1:20160');

        $client->put('key', 'value');
    }

    // ========================================================================
    // NotLeader handling
    // ========================================================================

    private function regionWithPeers(): RegionInfo
    {
        return new RegionInfo(
            regionId: 1,
            leaderPeerId: 10,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
            peers: [
                new PeerInfo(peerId: 10, storeId: 1),
                new PeerInfo(peerId: 20, storeId: 2),
                new PeerInfo(peerId: 30, storeId: 3),
            ],
        );
    }

    public function testNotLeaderWithHintSwitchesLeaderAndRetries(): void
    {
        $region = $this->regionWithPeers();
        $this->regionCache->method('getByKey')->willReturn($region);

        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->regionCache->expects($this->once())
            ->method('switchLeader')
            ->with(1, 3)
            ->willReturn(true);

        $leader = new Peer();
        $leader->setId(30);
        $leader->setStoreId(3);

        $notLeader = new NotLeader();
        $notLeader->setRegionId(1);
        $notLeader->setLeader($leader);

        $error = new Error();
        $error->setMessage('not leader');
        $error->setNotLeader($notLeader);

        $errorResponse = new RawGetResponse();
        $errorResponse->setRegionError($error);

        $successResponse = new RawGetResponse();
        $successResponse->setValue('found');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($errorResponse, $successResponse);

        $result = $this->client->get('key');
        $this->assertSame('found', $result);
    }

    public function testNotLeaderWithoutHintInvalidatesRegion(): void
    {
        $region = $this->regionWithPeers();
        $this->regionCache->method('getByKey')->willReturn($region);

        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->regionCache->expects($this->once())
            ->method('invalidate')
            ->with(1);

        $this->regionCache->expects($this->never())
            ->method('switchLeader');

        $notLeader = new NotLeader();
        $notLeader->setRegionId(1);

        $error = new Error();
        $error->setMessage('not leader');
        $error->setNotLeader($notLeader);

        $errorResponse = new RawGetResponse();
        $errorResponse->setRegionError($error);

        $successResponse = new RawGetResponse();
        $successResponse->setValue('found');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($errorResponse, $successResponse);

        $result = $this->client->get('key');
        $this->assertSame('found', $result);
    }

    public function testNotLeaderWithUnknownPeerInvalidatesRegion(): void
    {
        $region = $this->regionWithPeers();
        $this->regionCache->method('getByKey')->willReturn($region);

        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->regionCache->expects($this->once())
            ->method('switchLeader')
            ->with(1, 99)
            ->willReturn(false);

        $this->regionCache->expects($this->once())
            ->method('invalidate')
            ->with(1);

        $leader = new Peer();
        $leader->setId(99);
        $leader->setStoreId(99);

        $notLeader = new NotLeader();
        $notLeader->setRegionId(1);
        $notLeader->setLeader($leader);

        $error = new Error();
        $error->setMessage('not leader');
        $error->setNotLeader($notLeader);

        $errorResponse = new RawGetResponse();
        $errorResponse->setRegionError($error);

        $successResponse = new RawGetResponse();
        $successResponse->setValue('found');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($errorResponse, $successResponse);

        $result = $this->client->get('key');
        $this->assertSame('found', $result);
    }

    public function testRegionErrorSurfacesEpochNotMatch(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('epoch not match');
        $error->setEpochNotMatch(new \CrazyGoat\Proto\Errorpb\EpochNotMatch());

        $errorResponse = new RawGetResponse();
        $errorResponse->setRegionError($error);

        $successResponse = new RawGetResponse();
        $successResponse->setValue('ok');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($errorResponse, $successResponse);

        $result = $this->client->get('key');
        $this->assertSame('ok', $result);
    }

    public function testTypedNotLeaderRegionExceptionIsRetried(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('recovered');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new RegionException(
                    'test',
                    'NotLeader',
                    notLeader: new NotLeaderHint(regionId: 1),
                    errorKind: ErrorKind::NotLeader,
                )),
                $response,
            );

        $result = $this->client->get('key');
        $this->assertSame('recovered', $result);
    }

    public function testBackoffTypeNotLeaderSleepValues(): void
    {
        $this->assertSame(2, \CrazyGoat\TiKV\Client\Retry\BackoffType::NotLeader->baseMs());
        $this->assertSame(500, \CrazyGoat\TiKV\Client\Retry\BackoffType::NotLeader->capMs());
        $this->assertTrue(\CrazyGoat\TiKV\Client\Retry\BackoffType::NotLeader->equalJitter());
        $sleep = \CrazyGoat\TiKV\Client\Retry\BackoffType::NotLeader->sleepMs(0);
        // Equal jitter on base 2 ms: delay is in [1, 2] (issue #242).
        $this->assertGreaterThanOrEqual(1, $sleep);
        $this->assertLessThanOrEqual(2, $sleep);
    }

    // ========================================================================
    // Atomic for CAS mode
    // ========================================================================

    public function testAtomicForCASDisabledByDefault(): void
    {
        $this->assertFalse($this->client->isAtomicForCAS());
    }

    public function testSetAtomicForCASReturnsSelf(): void
    {
        $result = $this->client->setAtomicForCAS(true);

        $this->assertSame($this->client, $result);
    }

    public function testSetAtomicForCAS(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->assertTrue($this->client->isAtomicForCAS());
    }

    public function testPutSetsForCasWhenAtomicEnabled(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                $this->anything(),
                $this->callback(function (Message $request): bool {
                    if ($request instanceof \CrazyGoat\Proto\Kvrpcpb\RawPutRequest) {
                        return $request->getForCas() === true;
                    }
                    return false;
                }),
                $this->anything(),
                $this->anything(),
            )
            ->willReturnCallback(
                fn(string $addr, string $service, string $method): object => match ($method) {
                    'RawPut' => new RawPutResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $this->client->put('key', 'value');
    }

    public function testPutDoesNotSetForCasWhenAtomicDisabled(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                $this->anything(),
                $this->callback(function (Message $request): bool {
                    if ($request instanceof \CrazyGoat\Proto\Kvrpcpb\RawPutRequest) {
                        return $request->getForCas() === false;
                    }
                    return false;
                }),
                $this->anything(),
                $this->anything(),
            )
            ->willReturnCallback(
                fn(string $addr, string $service, string $method): object => match ($method) {
                    'RawPut' => new RawPutResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $this->client->put('key', 'value');
    }

    public function testDeleteSetsForCasWhenAtomicEnabled(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                $this->anything(),
                $this->callback(function (Message $request): bool {
                    if ($request instanceof \CrazyGoat\Proto\Kvrpcpb\RawDeleteRequest) {
                        return $request->getForCas() === true;
                    }
                    return false;
                }),
                $this->anything(),
                $this->anything(),
            )
            ->willReturnCallback(
                fn(string $addr, string $service, string $method): object => match ($method) {
                    'RawDelete' => new RawDeleteResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $this->client->delete('key');
    }

    public function testDeleteDoesNotSetForCasWhenAtomicDisabled(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                $this->anything(),
                $this->callback(function (Message $request): bool {
                    if ($request instanceof \CrazyGoat\Proto\Kvrpcpb\RawDeleteRequest) {
                        return $request->getForCas() === false;
                    }
                    return false;
                }),
                $this->anything(),
                $this->anything(),
            )
            ->willReturnCallback(
                fn(string $addr, string $service, string $method): object => match ($method) {
                    'RawDelete' => new RawDeleteResponse(),
                    default => throw new \RuntimeException("Unexpected method: $method"),
                },
            );

        $this->client->delete('key');
    }

    public function testCompareAndSwapRequiresAtomicMode(): void
    {
        $this->expectException(InvalidStateException::class);
        // Verbatim message: the docs quote it for log searches (issue #367).
        $this->expectExceptionMessage('CompareAndSwap requires atomic mode (enable via setAtomicForCAS(true))');

        $this->client->compareAndSwap('key', 'old', 'new');
    }

    public function testCompareAndSwapWorksWhenAtomicEnabled(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawCASResponse();
        $response->setSucceed(true);
        $response->setPreviousValue('old');

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $result = $this->client->compareAndSwap('key', 'old', 'new');

        $this->assertTrue($result->swapped);
    }

    public function testPutIfAbsentRequiresAtomicMode(): void
    {
        $this->expectException(InvalidStateException::class);
        // Verbatim message: the docs quote it for log searches (issue #367).
        $this->expectExceptionMessage('CompareAndSwap requires atomic mode (enable via setAtomicForCAS(true))');

        $this->client->putIfAbsent('key', 'value');
    }

    public function testPutIfAbsentWorksWhenAtomicEnabled(): void
    {
        $this->client->setAtomicForCAS(true);

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawCASResponse();
        $response->setSucceed(true);
        $response->setPreviousNotExist(true);

        $this->grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'RawCompareAndSwap' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $this->assertNull($this->client->putIfAbsent('key', 'value'));
    }

    // ========================================================================
    // Column family
    // ========================================================================

    public function testGetColumnFamilyDefaultIsEmpty(): void
    {
        $this->assertSame('', $this->client->getColumnFamily());
    }

    public function testSetColumnFamilyReturnsSelf(): void
    {
        $result = $this->client->setColumnFamily('write');

        $this->assertSame($this->client, $result);
    }

    public function testSetGetColumnFamilyRoundTrip(): void
    {
        $this->client->setColumnFamily('lock');

        $this->assertSame('lock', $this->client->getColumnFamily());
    }

    public function testGetWithColumnFamilySetsCfOnRequest(): void
    {
        $this->client->setColumnFamily('write');

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('hello');

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                $request,
                string $responseClass,
                ?int $timeoutMs,
            ) use (
                &$capturedRequest,
                $response
            ): \CrazyGoat\Proto\Kvrpcpb\RawGetResponse {
                $capturedRequest = $request;
                return $response;
            });

        $this->client->get('key');

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\RawGetRequest::class, $capturedRequest);
        $this->assertSame('write', $capturedRequest->getCf());
    }

    public function testGetWithoutColumnFamilyDoesNotSetCf(): void
    {
        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('hello');

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                $request,
                string $responseClass,
                ?int $timeoutMs,
            ) use (
                &$capturedRequest,
                $response
            ): \CrazyGoat\Proto\Kvrpcpb\RawGetResponse {
                $capturedRequest = $request;
                return $response;
            });

        $this->client->get('key');

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\RawGetRequest::class, $capturedRequest);
        $this->assertSame('', $capturedRequest->getCf());
    }

    public function testPutWithColumnFamilySetsCfOnRequest(): void
    {
        $this->client->setColumnFamily('default');

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                $request,
                string $responseClass,
                ?int $timeoutMs,
            ) use (&$capturedRequest): \CrazyGoat\Proto\Kvrpcpb\RawPutResponse {
                $capturedRequest = $request;
                return new RawPutResponse();
            });

        $this->client->put('key', 'value');

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\RawPutRequest::class, $capturedRequest);
        $this->assertSame('default', $capturedRequest->getCf());
    }

    public function testDeleteWithColumnFamilySetsCfOnRequest(): void
    {
        $this->client->setColumnFamily('lock');

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                $request,
                string $responseClass,
                ?int $timeoutMs,
            ) use (&$capturedRequest): \CrazyGoat\Proto\Kvrpcpb\RawDeleteResponse {
                $capturedRequest = $request;
                return new RawDeleteResponse();
            });

        $this->client->delete('key');

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\RawDeleteRequest::class, $capturedRequest);
        $this->assertSame('lock', $capturedRequest->getCf());
    }

    public function testGetKeyTTLWithColumnFamilySetsCfOnRequest(): void
    {
        $this->client->setColumnFamily('write');

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetKeyTTLResponse();
        $response->setTtl(100);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                $request,
                string $responseClass,
                ?int $timeoutMs,
            ) use (
                &$capturedRequest,
                $response
            ): \CrazyGoat\Proto\Kvrpcpb\RawGetKeyTTLResponse {
                $capturedRequest = $request;
                return $response;
            });

        $this->client->getKeyTTL('key');

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\RawGetKeyTTLRequest::class, $capturedRequest);
        $this->assertSame('write', $capturedRequest->getCf());
    }

    public function testCompareAndSwapWithColumnFamilySetsCfOnRequest(): void
    {
        $this->client->setAtomicForCAS(true);
        $this->client->setColumnFamily('default');

        $this->regionCache->method('getByKey')->willReturn(null);
        $this->regionCache->method('put');
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawCASResponse();
        $response->setSucceed(true);

        $capturedRequest = null;
        $this->grpc->method('call')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                $request,
                string $responseClass,
                ?int $timeoutMs,
            ) use (
                &$capturedRequest,
                $response
            ): \CrazyGoat\Proto\Kvrpcpb\RawCASResponse {
                $capturedRequest = $request;
                return $response;
            });

        $this->client->compareAndSwap('key', 'old', 'new');

        $this->assertInstanceOf(\CrazyGoat\Proto\Kvrpcpb\RawCASRequest::class, $capturedRequest);
        $this->assertSame('default', $capturedRequest->getCf());
    }

    // ========================================================================
    // Ingest (SST bulk import)
    // ========================================================================

    public function testIngestWithEmptyArrayDoesNothing(): void
    {
        $this->grpc->expects($this->never())->method('call');

        $this->client->ingest([]);
    }

    /**
     * Regression test for issue #718: ingest() did not pass the client's
     * column family to SstIngestor, so every SST landed in the default CF.
     */
    public function testIngestWithColumnFamilySetsCfNameOnSstMeta(): void
    {
        $this->client->setColumnFamily('write');

        $this->pdClient->method('getAllStores')->willReturn([$this->defaultStore()]);
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');

        $this->grpc->method('callAsync')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'SwitchMode' => GrpcFuture::completed(new SwitchModeResponse()), default => throw new \RuntimeException("Unexpected method: $method")
        });
        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Ingest' => new IngestResponse(), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $writeResponse = new RawWriteResponse();
        $writeResponse->setMetas([new SSTMeta()]);

        $captured = null;
        $this->grpc->method('callStreaming')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                iterable $requests,
            ) use (
                $writeResponse,
                &$captured,
            ): Message {
                $captured = $requests;

                return $writeResponse;
            });

        $this->client->ingest(['key' => 'value']);

        self::assertNotNull($captured);
        $requests = iterator_to_array($captured, false);
        $meta = $requests[0]->getMeta();
        self::assertNotNull($meta);
        self::assertSame('write', $meta->getCfName());
    }

    /**
     * Regression test for B1 in the #718 review: SstIngestor always sends
     * `SSTMeta.cf_name = "default"`, which the API V2 transformer used to
     * reject, so every V2 ingest() failed after switching stores into import
     * mode.
     */
    public function testIngestWithDefaultColumnFamilyWorksOnApiV2(): void
    {
        $codec = new CodecV2(Mode::Raw, 0x010203, 'tenant-a');
        $client = new RawKvClient(
            $this->pdClient,
            new ApiV2GrpcClient($this->grpc, $codec, Mode::Raw),
            $this->regionCache,
            codec: $codec,
        );

        $this->pdClient->method('getAllStores')->willReturn([$this->defaultStore()]);
        $this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());
        $this->regionCache->method('getByKey')->willReturn($this->defaultRegion());
        $this->regionCache->method('put');

        $this->grpc->method('callAsync')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'SwitchMode' => GrpcFuture::completed(new SwitchModeResponse()), default => throw new \RuntimeException("Unexpected method: $method")
        });
        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Ingest' => new IngestResponse(), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $writeResponse = new RawWriteResponse();
        $writeResponse->setMetas([new SSTMeta()]);

        $captured = null;
        $this->grpc->method('callStreaming')
            ->willReturnCallback(function (
                string $address,
                string $service,
                string $method,
                iterable $requests,
            ) use (
                $writeResponse,
                &$captured,
            ): Message {
                $captured = $requests;

                return $writeResponse;
            });

        $client->ingest(['key' => 'value']);

        self::assertNotNull($captured);
        $requests = iterator_to_array($captured, false);
        $meta = $requests[0]->getMeta();
        self::assertNotNull($meta);
        self::assertSame('default', $meta->getCfName());
    }

    /**
     * N3 in the #718 review: a custom CF on API V2 must fail before
     * switchStoresMode, not after every store has been put into import mode.
     */
    public function testIngestWithACustomColumnFamilyFailsBeforeSwitchingStoresOnApiV2(): void
    {
        $codec = new CodecV2(Mode::Raw, 0x010203, 'tenant-a');
        $client = new RawKvClient(
            $this->pdClient,
            new ApiV2GrpcClient($this->grpc, $codec, Mode::Raw),
            $this->regionCache,
            codec: $codec,
        );
        $client->setColumnFamily('write');

        $this->grpc->expects($this->never())->method('callAsync');
        $this->grpc->expects($this->never())->method('callStreaming');
        $this->grpc->expects($this->never())->method('call');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('API V2 supports only the keyspace default column family');

        $client->ingest(['key' => 'value']);
    }

    public function testIngestAcceptsNumericStringKey(): void
    {
        // Pre-fix (issue #192/RAW-07): PHP coerces the "12345" array key to
        // int, so the foreach in ingest() passed it to
        // validateKeyNotEmpty(string) and threw a TypeError before the SST
        // pipeline ever started. A sentinel from the first downstream step
        // (getAllStores) proves the numeric key cleared validation and the
        // map reached the ingestor with its declared contract.
        $sentinel = new GrpcException(details: 'reached ingestor', grpcStatusCode: 14);
        $this->pdClient->expects($this->once())->method('getAllStores')->willThrowException($sentinel);

        try {
            // Build the pairs through a string-typed key so the map reaches
            // ingest() with the documented array<string, string> contract.
            $pairs = $this->stringKeyedPairs('12345', 'v')
                + $this->stringKeyedPairs('0123', 'x')
                + $this->stringKeyedPairs("\x00\xff", 'y');
            $this->client->ingest($pairs);
            self::fail('Expected the numeric key to clear validation and reach the ingestor');
        } catch (GrpcException $e) {
            self::assertSame($sentinel, $e);
        }
    }

    public function testMaxScanLimitAliasesScannerConstant(): void
    {
        self::assertSame(
            RawKvScanner::MAX_SCAN_LIMIT,
            RawKvClient::MAX_SCAN_LIMIT,
            'The public iterator bound must stay equal to the wire-enforced scan bound.',
        );
    }

    public function testScanIteratorAcceptsBatchSizeAtScannerMaxScanLimit(): void
    {
        $iterator = $this->client->scanIterator('a', 'z', RawKvScanner::MAX_SCAN_LIMIT);

        self::assertInstanceOf(ScanIterator::class, $iterator);
    }

    public function testIngestValidatesEmptyKey(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Key must not be empty in ingest');
        $this->client->ingest(['' => 'value']);
    }

    public function testIngestValidatesKeySize(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('exceeds maximum allowed size');
        $this->client->ingest([str_repeat('a', RawKvClient::MAX_KEY_SIZE + 1) => 'value']);
    }

    public function testIngestValidatesValueSize(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('exceeds maximum allowed size');
        $this->client->ingest(['key' => str_repeat('a', RawKvClient::MAX_VALUE_SIZE + 1)]);
    }
}
