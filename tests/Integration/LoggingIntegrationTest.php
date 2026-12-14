<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Integration;

use CrazyGoat\Proto\Kvrpcpb\GetResponse;
use CrazyGoat\Proto\Kvrpcpb\KvPair;
use CrazyGoat\Proto\Kvrpcpb\RawDeleteRangeResponse;
use CrazyGoat\Proto\Kvrpcpb\RawGetResponse;
use CrazyGoat\Proto\Kvrpcpb\RawPutResponse;
use CrazyGoat\Proto\Kvrpcpb\RawScanResponse;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Cache\RegionCache;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Observability\InMemoryMetrics;
use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException;
use CrazyGoat\TiKV\Client\TxnKv\TxnKvClient;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use Google\Protobuf\Internal\Message;
use Monolog\Handler\TestHandler;
use Monolog\Level;
use Monolog\Logger;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;

class LoggingIntegrationTest extends TestCase
{
    private PdClientInterface&MockObject $pdClient;
    private GrpcClientInterface&MockObject $grpc;
    private TestHandler $testHandler;
    private Logger $logger;

    private function defaultRegion(): RegionInfo
    {
        return new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: '',
            endKey: '',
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
        $this->testHandler = new TestHandler();
        $this->logger = new Logger('tikv-test', [$this->testHandler]);
    }

    public function testSuccessfulGetLogsCacheMissAndCached(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $client = new RawKvClient($this->pdClient, $this->grpc, $cache, 20000, $this->logger);

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('hello');
        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawGet' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $result = $client->get('mykey');

        $this->assertSame('hello', $result);
        $this->assertTrue($this->testHandler->hasDebugThatContains('Region cache miss'));
        $this->assertTrue($this->testHandler->hasDebugThatContains('Region cached'));
    }

    public function testCacheHitLogsDebug(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $client = new RawKvClient($this->pdClient, $this->grpc, $cache, 20000, $this->logger);

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('hello');
        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawGet' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $client->get('mykey');
        $client->get('mykey');

        $this->assertTrue($this->testHandler->hasDebugThatContains('Region cache hit'));
    }

    public function testRetryLogsWarningWithMonolog(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $metrics = new InMemoryMetrics();
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $cache,
            20000,
            $this->logger,
            metrics: $metrics,
        );

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('recovered');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('EpochNotMatch')),
                $response,
            );

        $result = $client->get('retrykey');

        $this->assertSame('recovered', $result);
        $this->assertGreaterThan(0, $metrics->getCacheMisses('region_resolution'));
        $this->assertGreaterThan(0, $metrics->getRetries('EpochNotMatch'));
        $this->assertTrue($this->testHandler->hasWarningThatContains('Retrying operation'));
        $this->assertTrue($this->testHandler->hasInfoThatContains('Invalidated region on retry'));
    }

    public function testTxnRetryMetricsAreInjected(): void
    {
        $this->pdClient->method('getTimestamp')->willReturn(1000);
        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new GetResponse();
        $response->setValue('transaction-value');
        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('EpochNotMatch')),
                $response,
            );

        $metrics = new InMemoryMetrics();
        $client = new TxnKvClient(
            $this->pdClient,
            $this->grpc,
            metrics: $metrics,
        );
        $txn = $client->begin(['pessimistic' => false]);

        $this->assertSame('transaction-value', $txn->get('txn-metric-key'));
        $this->assertGreaterThan(0, $metrics->getCacheMisses('region_resolution'));
        $this->assertGreaterThan(0, $metrics->getRetries('EpochNotMatch'));
        $txn->rollback();
    }

    public function testScanLogsRetryWarning(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $metrics = new InMemoryMetrics();
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $cache,
            20000,
            $this->logger,
            metrics: $metrics,
        );

        $region = $this->defaultRegion();
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $scanResponse = new RawScanResponse();
        $kv = new KvPair();
        $kv->setKey('found');
        $kv->setValue('data');
        $scanResponse->setKvs([$kv]);

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('EpochNotMatch')),
                $scanResponse,
            );

        $result = $client->scan('a', 'z', 10);

        $this->assertCount(1, $result);
        $this->assertSame('found', $result[0]['key']);
        $this->assertGreaterThan(0, $metrics->getCacheMisses('region_resolution'));
        $this->assertGreaterThan(0, $metrics->getRetries('EpochNotMatch'));
        $this->assertTrue($this->testHandler->hasWarningThatContains('Retrying operation'));
    }

    public function testDeleteRangeLogsRetryWarning(): void
    {
        if (!extension_loaded('grpc')) {
            $this->markTestSkipped('gRPC extension not available');
        }

        $cache = new RegionCache(logger: $this->logger);
        $metrics = new InMemoryMetrics();
        $client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            $cache,
            20000,
            $this->logger,
            metrics: $metrics,
        );

        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $region = $this->defaultRegion();
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getRegion')->willReturn($region);

        $deleteRangeResponse = new RawDeleteRangeResponse();

        // deleteRange() fans its per-region send out through callAsync()
        // (issue #295). The first send attempt fails with a retryable
        // EpochNotMatch from the dispatch closure and is retried by the
        // RetryExecutor, which logs the "Retrying operation" warning.
        $attempts = 0;
        $this->grpc->expects($this->exactly(2))
            ->method('callAsync')
            ->willReturnCallback(function () use (&$attempts, $deleteRangeResponse): GrpcFuture {
                $attempts++;
                if ($attempts === 1) {
                    throw new TiKvException('EpochNotMatch');
                }

                return $this->okFuture($deleteRangeResponse);
            });

        $client->deleteRange('a', 'z');

        $this->assertGreaterThan(0, $metrics->getRetries('EpochNotMatch'));
        $this->assertTrue($this->testHandler->hasWarningThatContains('Retrying operation'));
    }

    /**
     * Future over a mocked gRPC call resolving with the given response.
     */
    private function okFuture(Message $response): GrpcFuture
    {
        $call = $this->createMock(\Grpc\Call::class);
        $call->method('startBatch')->willReturn([
            'status' => ['code' => 0, 'details' => 'OK'],
            'message' => $response->serializeToString(),
        ]);

        return new GrpcFuture($call, $response::class);
    }

    public function testFatalErrorLogsErrorWithMonolog(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $client = new RawKvClient($this->pdClient, $this->grpc, $cache, 20000, $this->logger);

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('RaftEntryTooLarge'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $client->get('bigkey');
        } catch (TiKvException) {
        }

        $this->assertTrue($this->testHandler->hasErrorThatContains('Fatal error, not retrying'));
    }

    public function testBudgetExhaustedLogsErrorWithMonolog(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $client = new RawKvClient($this->pdClient, $this->grpc, $cache, 0, $this->logger, 0);

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('ServerIsBusy'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        try {
            $client->get('busykey');
        } catch (TiKvException) {
        }

        $this->assertTrue($this->testHandler->hasErrorThatContains('budget exhausted'));
    }

    /**
     * Issue #269 (GRPC-10): exception messages are a logging channel too.
     * Before the fix, RetryBudgetExhaustedException embedded the raw key
     * while the immediately preceding log record from the same method
     * redacted it. This test is pure PHP — the GrpcClientInterface is
     * mocked and no real channel or ext-grpc is needed. DataIsNotReady is
     * the only zero-backoff class, so the 30-attempt cap fires in
     * milliseconds without sleeping.
     */
    public function testRetryBudgetExceptionMessageDoesNotContainRawKey(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $client = new RawKvClient($this->pdClient, $this->grpc, $cache, 20000, $this->logger);

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'RawGet' => throw new TiKvException('DataIsNotReady'), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $rawKey = 'user_email:alice@example.com';

        $caught = null;
        try {
            $client->get($rawKey);
        } catch (TiKvException $e) {
            $caught = $e;
        }

        $this->assertInstanceOf(RetryBudgetExhaustedException::class, $caught);
        $this->assertStringNotContainsString($rawKey, $caught->getMessage());
        $this->assertStringContainsString(KeyRedactor::redact($rawKey), $caught->getMessage());
        // Raw key is still available to code, but not in the message.
        $this->assertSame($rawKey, $caught->getRawKey());
    }

    public function testLogContextContainsRedactedKey(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $client = new RawKvClient($this->pdClient, $this->grpc, $cache, 20000, $this->logger);

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $response = new RawGetResponse();
        $response->setValue('recovered');

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('EpochNotMatch')),
                $response,
            );

        $client->get('contextkey');

        $warningRecords = array_filter(
            $this->testHandler->getRecords(),
            fn(\Monolog\LogRecord $record): bool => $record->level === Level::Warning
                && str_contains($record->message, 'Retrying'),
        );

        $this->assertNotEmpty($warningRecords);
        $record = reset($warningRecords);
        $this->assertInstanceOf(\Monolog\LogRecord::class, $record);
        // The context carries the same keyed-hash token the redactor produces
        // for this key, so log lines about one key correlate, and the token is
        // not a reversible encoding of the raw key (issue #279, GRPC-20).
        $this->assertArrayHasKey('key', $record->context);
        $key = $record->context['key'];
        $this->assertIsString($key);
        $this->assertSame(KeyRedactor::redact('contextkey'), $key);
        $this->assertMatchesRegularExpression('/\A#[0-9a-f]{16} \(10 bytes\)\z/', $key);
        // The old default put the hex of the first 8 bytes in the token slot;
        // the keyed hash must not reproduce that encoding (issue #279).
        $this->assertStringNotContainsString('contextkey', $key);
        $this->assertStringNotContainsString(bin2hex('contextkey'), $key);
        $this->assertNotSame(bin2hex(substr('contextkey', 0, 8)), substr($key, 1, 16));
        $this->assertSame(0, $record->context['attempt']);
        $this->assertSame('EpochNotMatch', $record->context['backoffType']);
        $sleepMs = $record->context['sleepMs'];
        $this->assertIsInt($sleepMs);
        // Equal jitter on attempt 0: [base/2, base] = [1, 2] ms.
        $this->assertGreaterThanOrEqual(1, $sleepMs);
        $this->assertLessThanOrEqual(2, $sleepMs);
        $this->assertArrayHasKey('totalBackoffMs', $record->context);
    }

    public function testRegionCacheInvalidationLogContainsRegionId(): void
    {
        $cache = new RegionCache(logger: $this->logger);
        $client = new RawKvClient($this->pdClient, $this->grpc, $cache, 20000, $this->logger);

        $this->pdClient->method('getRegion')->willReturn($this->defaultRegion());
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // Second call must return a RawPutResponse — RawKvCrud::put()'s typed
        // closure expects one; a RawGetResponse here throws a TypeError.
        $response = new RawPutResponse();

        $this->grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new TiKvException('RegionNotFound')),
                $response,
            );

        $client->put('regionkey', 'value');

        $infoRecords = array_filter(
            $this->testHandler->getRecords(),
            fn(\Monolog\LogRecord $record): bool => $record->level === Level::Info
                && str_contains($record->message, 'Invalidated region'),
        );

        $this->assertNotEmpty($infoRecords);
        $record = reset($infoRecords);
        $this->assertInstanceOf(\Monolog\LogRecord::class, $record);
        // Structured log must carry the invalidated region id…
        $this->assertSame(1, $record->context['regionId']);
        // …and the message must identify the invalidation reason (the retry path).
        $this->assertSame('Invalidated region on retry', $record->message);
    }
}
