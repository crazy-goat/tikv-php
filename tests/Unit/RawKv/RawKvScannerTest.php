<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\RawKv;

use Closure;
use CrazyGoat\Proto\Errorpb\Error;
use CrazyGoat\Proto\Errorpb\NotLeader;
use CrazyGoat\Proto\Kvrpcpb\KvPair;
use CrazyGoat\Proto\Kvrpcpb\RawScanRequest;
use CrazyGoat\Proto\Kvrpcpb\RawScanResponse;
use CrazyGoat\Proto\Metapb\Peer;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\TiKV\Client\Cache\RegionCache;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\ScanLimitExceededException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\RawKv\RawKvScanner;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Retry\BackoffType;
use CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\Retry\RetryVerdict;
use CrazyGoat\TiKV\Client\TxnKv\LockResolver;
use CrazyGoat\TiKV\Client\TxnKv\TransactionState;
use CrazyGoat\TiKV\Client\TxnKv\TxnReader;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use Google\Protobuf\Internal\Message;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class RawKvScannerTest extends TestCase
{
    private PdClientInterface&MockObject $pdClient;
    private GrpcClientInterface&MockObject $grpc;
    private RegionCacheInterface&MockObject $regionCache;
    private RegionResolver $regionResolver;
    private RawKvScanner $scanner;

    private function defaultRegion(
        string $startKey = '',
        string $endKey = '',
        int $regionId = 1,
    ): RegionInfo {
        return new RegionInfo(
            regionId: $regionId,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: $startKey,
            endKey: $endKey,
        );
    }

    private function defaultStore(int $storeId = 1): Store
    {
        $store = new Store();
        $store->setId($storeId);
        $store->setAddress('tikv' . $storeId . ':20160');
        return $store;
    }

    protected function setUp(): void
    {
        $this->pdClient = $this->createMock(PdClientInterface::class);
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->regionCache = $this->createMock(RegionCacheInterface::class);
        $this->regionResolver = new RegionResolver($this->pdClient, $this->regionCache);

        $this->scanner = $this->makeScanner();
    }

    /**
     * Build a scanner against the shared mocks. The page-size parameter is a
     * test seam so multi-page `limit: 0` behaviour can be exercised without
     * materialising 10240-row pages (issue #191).
     */
    private function makeScanner(
        int $maxScanRows = RawKvScanner::DEFAULT_MAX_SCAN_ROWS,
        int $scanPageSize = RawKvScanner::MAX_SCAN_LIMIT,
        int $retryDeadlineMs = RetryExecutor::DEFAULT_RETRY_DEADLINE_MS,
        ?Closure $retryClassifier = null,
    ): RawKvScanner {
        return new RawKvScanner(
            $this->pdClient,
            $this->grpc,
            $this->regionResolver,
            new TimeoutConfig(),
            maxBackoffMs: 20000,
            serverBusyBudgetMs: 600000,
            regionCache: $this->regionCache,
            logger: new NullLogger(),
            retryDeadlineMs: $retryDeadlineMs,
            maxScanRows: $maxScanRows,
            scanPageSize: $scanPageSize,
            retryClassifier: $retryClassifier,
        );
    }

    /**
     * Build a RawScanResponse carrying one KvPair per key.
     *
     * @param list<string> $keys
     */
    private function scanResponseWithKeys(array $keys): RawScanResponse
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
     * Simulate the region cache being populated with the given regions
     * (scan() caches the scanRegions() result), so the retried closure
     * resolves regions through the cache like in production.
     *
     * @param RegionInfo[] $regions regions sorted by startKey
     */
    private function stubRegionLookup(array $regions): void
    {
        $this->regionCache->method('getByKey')->willReturnCallback(
            static fn(string $key): ?RegionInfo => self::findRegion($regions, $key),
        );
        $this->regionCache->method('getRegionBelow')->willReturnCallback(
            static fn(string $key): ?RegionInfo => self::findRegionBelow($regions, $key),
        );
    }

    /**
     * @param RegionInfo[] $regions
     */
    private static function findRegion(array $regions, string $key): ?RegionInfo
    {
        foreach ($regions as $region) {
            if (KeyOrder::inRange($key, $region->startKey, $region->endKey)) {
                return $region;
            }
        }

        return null;
    }

    /**
     * The region a reverse scan reads next: the one holding the greatest key
     * strictly less than $key (the same choice RegionCache::getRegionBelow()
     * makes, including its gap guard).
     *
     * @param RegionInfo[] $regions
     */
    private static function findRegionBelow(array $regions, string $key): ?RegionInfo
    {
        $best = null;
        foreach ($regions as $region) {
            if (KeyOrder::gte($region->startKey, $key)) {
                continue;
            }
            if ($region->endKey !== '' && KeyOrder::lte($region->endKey, $region->startKey)) {
                continue;
            }
            if ($best === null || KeyOrder::gte($region->startKey, $best->startKey)) {
                $best = $region;
            }
        }

        if ($best === null) {
            return null;
        }
        if ($best->endKey !== '' && KeyOrder::lt($best->endKey, $key)) {
            return null;
        }

        return $best;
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
    // scan() – multi-region correctness
    // ========================================================================

    public function testScanSingleRegionReturnsAllPairs(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair1 = new KvPair();
        $pair1->setKey('key1');
        $pair1->setValue('val1');

        $pair2 = new KvPair();
        $pair2->setKey('key2');
        $pair2->setValue('val2');

        $response = new RawScanResponse();
        $response->setKvs([$pair1, $pair2]);

        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawScan' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $result = $this->scanner->scan('a', 'z', 100, false);

        $this->assertCount(2, $result);
        $this->assertSame('key1', $result[0]['key']);
        $this->assertSame('val1', $result[0]['value']);
        $this->assertSame('key2', $result[1]['key']);
        $this->assertSame('val2', $result[1]['value']);
    }

    public function testScanSingleKeyRangeSendsTheSuccessorBoundAndReturnsOneKey(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('k');
        $pair->setValue('v');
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
                ) use ($response): RawScanResponse {
                    $this->assertInstanceOf(RawScanRequest::class, $request);
                    $this->assertSame('k', $request->getStartKey());
                    $this->assertSame("k\x00", $request->getEndKey());

                    return $response;
                },
            );

        $result = $this->scanner->scan('k', "k\x00", 100, false);

        $this->assertSame([['key' => 'k', 'value' => 'v']], $result);
    }

    public function testScanMultipleRegionsMergesResultsInOrder(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairR1a = new KvPair();
        $pairR1a->setKey('key_a');
        $pairR1a->setValue('val_a');

        $pairR1b = new KvPair();
        $pairR1b->setKey('key_b');
        $pairR1b->setValue('val_b');

        $response1 = new RawScanResponse();
        $response1->setKvs([$pairR1a, $pairR1b]);

        $pairR2a = new KvPair();
        $pairR2a->setKey('key_m');
        $pairR2a->setValue('val_m');

        $pairR2b = new KvPair();
        $pairR2b->setKey('key_n');
        $pairR2b->setValue('val_n');

        $response2 = new RawScanResponse();
        $response2->setKvs([$pairR2a, $pairR2b]);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response1, $response2);

        $result = $this->scanner->scan('a', 'z', 100, false);

        $this->assertCount(4, $result);
        $this->assertSame('key_a', $result[0]['key']);
        $this->assertSame('key_b', $result[1]['key']);
        $this->assertSame('key_m', $result[2]['key']);
        $this->assertSame('key_n', $result[3]['key']);
    }

    public function testScanMultipleRegionsRespectsLimit(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairs1 = [];
        for ($i = 0; $i < 3; $i++) {
            $pair = new KvPair();
            $pair->setKey('r1_key' . $i);
            $pair->setValue('r1_val' . $i);
            $pairs1[] = $pair;
        }
        $response1 = new RawScanResponse();
        $response1->setKvs($pairs1);

        $pairs2 = [];
        for ($i = 0; $i < 5; $i++) {
            $pair = new KvPair();
            $pair->setKey('r2_key' . $i);
            $pair->setValue('r2_val' . $i);
            $pairs2[] = $pair;
        }
        $response2 = new RawScanResponse();
        $response2->setKvs($pairs2);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response1, $response2);

        $result = $this->scanner->scan('a', 'z', 3, false);

        $this->assertCount(3, $result);
        $this->assertSame('r1_key0', $result[0]['key']);
        $this->assertSame('r1_key1', $result[1]['key']);
        $this->assertSame('r1_key2', $result[2]['key']);
    }

    public function testScanMultipleRegionsAggregatesAcrossRegions(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairs1 = [];
        for ($i = 0; $i < 2; $i++) {
            $pair = new KvPair();
            $pair->setKey('r1_key' . $i);
            $pair->setValue('r1_val' . $i);
            $pairs1[] = $pair;
        }
        $response1 = new RawScanResponse();
        $response1->setKvs($pairs1);

        $pairs2 = [];
        for ($i = 0; $i < 3; $i++) {
            $pair = new KvPair();
            $pair->setKey('r2_key' . $i);
            $pair->setValue('r2_val' . $i);
            $pairs2[] = $pair;
        }
        $response2 = new RawScanResponse();
        $response2->setKvs($pairs2);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response1, $response2);

        $result = $this->scanner->scan('a', 'z', 100, false);

        $this->assertCount(5, $result);
        $this->assertSame('r1_key0', $result[0]['key']);
        $this->assertSame('r1_key1', $result[1]['key']);
        $this->assertSame('r2_key0', $result[2]['key']);
        $this->assertSame('r2_key1', $result[3]['key']);
        $this->assertSame('r2_key2', $result[4]['key']);
    }

    public function testScanEmptyRegionIsSkipped(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $emptyResponse = new RawScanResponse();
        $emptyResponse->setKvs([]);

        $pair = new KvPair();
        $pair->setKey('key_from_r2');
        $pair->setValue('val_from_r2');

        $response2 = new RawScanResponse();
        $response2->setKvs([$pair]);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($emptyResponse, $response2);

        $result = $this->scanner->scan('a', 'z', 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('key_from_r2', $result[0]['key']);
    }

    public function testScanKeyOnlyReturnsNullValues(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawScan' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $result = $this->scanner->scan('a', 'z', 100, true);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertNull($result[0]['value']);
    }

    // ========================================================================
    // reverseScan() – multi-region correctness
    // ========================================================================

    public function testReverseScanMultipleRegionsMergesResultsInOrder(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairR2a = new KvPair();
        $pairR2a->setKey('key_y');
        $pairR2a->setValue('val_y');

        $pairR2b = new KvPair();
        $pairR2b->setKey('key_x');
        $pairR2b->setValue('val_x');

        $response2 = new RawScanResponse();
        $response2->setKvs([$pairR2a, $pairR2b]);

        $pairR1a = new KvPair();
        $pairR1a->setKey('key_l');
        $pairR1a->setValue('val_l');

        $pairR1b = new KvPair();
        $pairR1b->setKey('key_k');
        $pairR1b->setValue('val_k');

        $response1 = new RawScanResponse();
        $response1->setKvs([$pairR1a, $pairR1b]);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response2, $response1);

        $result = $this->scanner->reverseScan('z', 'a', 100, false);

        $this->assertCount(4, $result);
        $this->assertSame('key_y', $result[0]['key']);
        $this->assertSame('key_x', $result[1]['key']);
        $this->assertSame('key_l', $result[2]['key']);
        $this->assertSame('key_k', $result[3]['key']);
    }

    // ========================================================================
    // scanPrefix() – delegates to scan()
    // ========================================================================

    public function testScanPrefixDelegatesToScanWithCorrectRange(): void
    {
        $region = $this->defaultRegion('prefix', "prefix\xFF");
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('prefix_key1');
        $pair->setValue('v1');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawScan' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $result = $this->scanner->scanPrefix('prefix', 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('prefix_key1', $result[0]['key']);
    }

    // ========================================================================
    // scanLimit validation
    // ========================================================================

    // ========================================================================
    // limit: 0 paginates the whole range (issue #191)
    //
    // limit 0 used to be normalised to MAX_SCAN_LIMIT: a range with more
    // rows was silently truncated to 10240 with no indication. It now pages
    // internally, and a configurable maxScanRows guard throws
    // ScanLimitExceededException rather than truncating. The page-size seam
    // keeps these tests small (no 10240-row pages).
    // ========================================================================

    public function testScanLimitZeroPaginatesPastAPageBoundary(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // Issue #911: the short second page no longer ends the scan;
        // the empty third page does.
        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k0', 'k1', 'k2']),
            $this->scanResponseWithKeys(['k3', 'k4']),
            new RawScanResponse(),
        );

        $result = $this->makeScanner(scanPageSize: 3)->scan('a', 'z', 0, false);

        $this->assertSame(['k0', 'k1', 'k2', 'k3', 'k4'], array_column($result, 'key'));
    }

    public function testScanLimitZeroStopsAfterEmptyPageAtExactPageBoundary(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // First page is exactly the page size; the follow-up page is empty,
        // so the scan must stop instead of looping.
        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k0', 'k1', 'k2']),
            new RawScanResponse(),
        );

        $result = $this->makeScanner(scanPageSize: 3)->scan('a', 'z', 0, false);

        $this->assertSame(['k0', 'k1', 'k2'], array_column($result, 'key'));
    }

    public function testScanLimitZeroContinuesPastKeyEndingIn0xFF(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // A key ending in 0xFF is the continuation trap: the next request
        // must start at lastKey . "\x00" (not a byte-increment that would
        // overflow, nor a bare lastKey that would re-read the same row).
        $lastKey = "k1\xFF";
        /** @var list<RawScanRequest> $requests */
        $requests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request,
            ) use (
                $lastKey,
                &$requests,
            ): Message {
                /** @var RawScanRequest $request */
                $requests[] = $request;

                return count($requests) === 1
                    ? $this->scanResponseWithKeys([$lastKey])
                    : new RawScanResponse();
            },
        );

        $result = $this->makeScanner(scanPageSize: 1)->scan('a', 'z', 0, false);

        $this->assertSame([$lastKey], array_column($result, 'key'));
        $this->assertCount(2, $requests);
        $this->assertSame($lastKey . "\x00", $requests[1]->getStartKey());
    }

    public function testScanPrefixLimitZeroPaginatesLikeScan(): void
    {
        $region = $this->defaultRegion('p', 'q');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['p0', 'p1']),
            $this->scanResponseWithKeys(['p2']),
            new RawScanResponse(),
        );

        $result = $this->makeScanner(scanPageSize: 2)->scanPrefix('p', 0, false);

        $this->assertSame(['p0', 'p1', 'p2'], array_column($result, 'key'));
    }

    public function testScanLimitZeroAllowsExactlyMaxScanRows(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k0', 'k1', 'k2']),
            $this->scanResponseWithKeys(['k3', 'k4']),
            new RawScanResponse(),
        );

        $result = $this->makeScanner(maxScanRows: 5, scanPageSize: 3)->scan('a', 'z', 0, false);

        $this->assertCount(5, $result);
    }

    public function testScanLimitZeroThrowsWhenMaxScanRowsExceeded(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k0', 'k1', 'k2']),
            $this->scanResponseWithKeys(['k3', 'k4', 'k5']),
        );

        try {
            $this->makeScanner(maxScanRows: 4, scanPageSize: 3)->scan('a', 'z', 0, false);
            $this->fail('Expected ScanLimitExceededException was not thrown');
        } catch (ScanLimitExceededException $e) {
            $this->assertSame(4, $e->getMaxRows());
            $this->assertSame(6, $e->getScannedRows());
            $this->assertStringContainsString('exceeding the configured maximum of 4', $e->getMessage());
        }
    }

    public function testReverseScanLimitZeroPaginatesPastAPageBoundary(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k3', 'k2']),
            $this->scanResponseWithKeys(['k1', 'k0']),
            new RawScanResponse(),
        );

        $result = $this->makeScanner(scanPageSize: 2)->reverseScan('z', 'a', 0, false);

        $this->assertSame(['k3', 'k2', 'k1', 'k0'], array_column($result, 'key'));
    }

    public function testReverseScanLimitZeroThrowsWhenMaxScanRowsExceeded(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k3', 'k2']),
            $this->scanResponseWithKeys(['k1', 'k0']),
        );

        try {
            $this->makeScanner(maxScanRows: 3, scanPageSize: 2)->reverseScan('z', 'a', 0, false);
            $this->fail('Expected ScanLimitExceededException was not thrown');
        } catch (ScanLimitExceededException $e) {
            $this->assertSame(3, $e->getMaxRows());
            $this->assertSame(4, $e->getScannedRows());
        }
    }


    /**
     * Issue #911: a short page is not proof of exhaustion. The scan
     * must continue past a short-then-full sequence and stop only on
     * the empty page.
     */
    public function testScanLimitZeroContinuesPastShortPages(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k0']),
            $this->scanResponseWithKeys(['k1', 'k2', 'k3']),
            $this->scanResponseWithKeys(['k4']),
            new RawScanResponse(),
        );

        $result = $this->makeScanner(scanPageSize: 3)->scan('a', 'z', 0, false);

        $this->assertSame(['k0', 'k1', 'k2', 'k3', 'k4'], array_column($result, 'key'));
    }

    public function testReverseScanLimitZeroContinuesPastShortPages(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k4']),
            $this->scanResponseWithKeys(['k3', 'k2', 'k1']),
            $this->scanResponseWithKeys(['k0']),
            new RawScanResponse(),
        );

        $result = $this->makeScanner(scanPageSize: 3)->reverseScan('z', 'a', 0, false);

        $this->assertSame(['k4', 'k3', 'k2', 'k1', 'k0'], array_column($result, 'key'));
    }

    /**
     * Issue #911: with the short-page exit gone, a server re-answering
     * the same page must fail the cursor guard instead of looping.
     */
    public function testScanLimitZeroThrowsWhenCursorDoesNotAdvance(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $this->grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->scanResponseWithKeys(['k0', 'k1', 'k2']),
            $this->scanResponseWithKeys(['k0', 'k1', 'k2']),
        );

        try {
            $this->makeScanner(scanPageSize: 3)->scan('a', 'z', 0, false);
            $this->fail('Expected the cursor guard to throw');
        } catch (TiKvException $e) {
            $this->assertStringContainsString('Scan cursor did not advance', $e->getMessage());
        }
    }
    public function testScanLimitExceedingMaxThrows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit (10241) exceeds maximum allowed scan limit of 10240');

        $this->scanner->scan('a', 'z', RawKvScanner::MAX_SCAN_LIMIT + 1, false);
    }

    // ========================================================================
    // scanLimit validation – negative limits (issue #332)
    //
    // validateScanLimit() previously passed any negative value straight
    // through to RawScanRequest::setLimit(), a uint32 protobuf field.
    // setLimit(-1) serialises to 4294967295, so TiKV received an
    // effectively unbounded scan. TxnReader::normalizeScanLimit() already
    // rejected negatives — the two paths disagreed and no test covered it.
    // ========================================================================

    /**
     * @param int $limit a negative limit (the scanner signature is typed
     *                   int, so the negative value arrives via the provider)
     */
    #[DataProvider('negativeLimitProvider')]
    public function testNegativeScanLimitThrows(int $limit): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit must be 0 or greater');

        $this->scanner->scan('a', 'z', $limit, false);
    }

    /** @return iterable<string, array{int}> */
    public static function negativeLimitProvider(): iterable
    {
        yield 'minus one' => [-1];
        yield 'minus large' => [-10240];
        yield 'int min' => [PHP_INT_MIN];
    }

    public function testReverseScanNegativeLimitThrows(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit must be 0 or greater');

        $this->scanner->reverseScan('z', 'a', -1, false);
    }

    public function testScanPrefixNegativeLimitThrows(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Scan limit must be 0 or greater');

        $this->scanner->scanPrefix('prefix', -1, false);
    }

    public function testBatchScanNegativeEachLimitThrows(): void
    {
        // batchScan() uses a `<= 0` guard and a distinct message; assert
        // THAT existing contract rather than the scan() message.
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('eachLimit must be greater than 0');

        $this->scanner->batchScan([['a', 'z']], -1, false);
    }

    public function testScanIteratorNegativeBatchSizeThrows(): void
    {
        // ScanIterator's constructor uses a `<= 0` guard with its own
        // message; assert that existing contract.
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('batchSize must be greater than 0');

        $this->scanner->scanIterator('a', 'z', -1, false);
    }

    public function testScanPrefixIteratorNegativeBatchSizeThrows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('batchSize must be greater than 0');

        $this->scanner->scanPrefixIterator('prefix', -1, false);
    }

    // ========================================================================
    // scanLimit validation – boundary values (issue #332)
    // ========================================================================

    public function testScanLimitOneSucceeds(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        /** @var list<RawScanRequest> $capturedRequests */
        $capturedRequests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (string $a, string $s, string $m, Message $request) use ($response, &$capturedRequests): Message {
                $capturedRequests[] = $request;

                return $response;
            },
        );

        $result = $this->scanner->scan('a', 'z', 1, false);

        // limit 1 must reach the wire as setLimit(1), not be capped or dropped.
        $this->assertCount(1, $result);
        $this->assertCount(1, $capturedRequests);
        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[0]);
        $this->assertSame(1, $capturedRequests[0]->getLimit());
    }

    public function testScanLimitAtMaxSucceeds(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // Mock returns one pair; MAX_SCAN_LIMIT is not exceeded, so the
        // request completes and setLimit() carries MAX_SCAN_LIMIT.
        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        /** @var list<RawScanRequest> $capturedRequests */
        $capturedRequests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (string $a, string $s, string $m, Message $request) use ($response, &$capturedRequests): Message {
                $capturedRequests[] = $request;

                return $response;
            },
        );

        $result = $this->scanner->scan('a', 'z', RawKvScanner::MAX_SCAN_LIMIT, false);

        $this->assertCount(1, $result);
        $this->assertCount(1, $capturedRequests);
        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[0]);
        $this->assertSame(RawKvScanner::MAX_SCAN_LIMIT, $capturedRequests[0]->getLimit());
    }

    /**
     * `limit: 0` means "the whole range" and pages internally since issue
     * #191, but every page must still carry the MAX_SCAN_LIMIT row budget on
     * the wire. A zero or negative wire limit is what makes a RawScan
     * unbounded (issue #310).
     */
    public function testScanLimitZeroSendsMaxScanLimitAsThePerPageBudget(): void
    {
        $region = $this->defaultRegion('a', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        /** @var list<RawScanRequest> $requests */
        $requests = [];
        $this->grpc->method('call')->willReturnCallback(
            function (string $address, string $service, string $method, Message $request) use (&$requests): Message {
                /** @var RawScanRequest $request */
                $requests[] = $request;

                return new RawScanResponse();
            },
        );

        $this->assertSame([], $this->scanner->scan('a', 'z', 0, false));
        $this->assertCount(1, $requests);
        $this->assertSame(RawKvScanner::MAX_SCAN_LIMIT, $requests[0]->getLimit());
    }

    // ========================================================================
    // scanLimit validation – RawKvScanner and TxnReader agree (issue #332)
    //
    // TxnReader::normalizeScanLimit() already rejected negatives with the
    // exact message now used by RawKvScanner::validateScanLimit(). Assert
    // the two code paths throw the identical message string for -1 so a
    // future drift is caught.
    // ========================================================================

    public function testScannerAndTxnReaderUseSameNegativeLimitMessage(): void
    {
        $scannerMessage = $this->captureNegativeLimitMessage(
            fn(): array => $this->scanner->scan('a', 'z', -1, false),
        );

        // TxnReader::normalizeScanLimit() already rejected negatives with
        // this exact message; build a real reader. The negative-limit
        // guard fires before any gRPC call, so the lock resolver is never
        // exercised and the mocks are unused for this assertion.
        $lockResolver = new LockResolver(
            grpc: $this->grpc,
            regionResolver: $this->regionResolver,
            regionCache: $this->regionCache,
            pdClient: $this->pdClient,
            callerStartTs: 1000,
        );
        $txnReader = new TxnReader(
            startTs: 1000,
            grpc: $this->grpc,
            pdClient: $this->pdClient,
            regionResolver: $this->regionResolver,
            timeoutConfig: new TimeoutConfig(),
            lockResolver: $lockResolver,
            regionCache: $this->regionCache,
        );

        $state = new TransactionState();
        $retryExecutor = new RetryExecutor(
            20000,
            600000,
            $this->regionCache,
            $this->grpc,
            $this->regionResolver,
            new NullLogger(),
        );
        $classifier = static fn(): RetryVerdict => RetryVerdict::pass();

        $txnReaderMessage = $this->captureNegativeLimitMessage(
            fn(): array => $txnReader->scan(
                'a',
                'z',
                -1,
                $state,
                $retryExecutor,
                $classifier,
            ),
        );

        $this->assertSame(
            $scannerMessage,
            $txnReaderMessage,
            'RawKvScanner and TxnReader must use the same error message for a negative scan limit',
        );
        $this->assertSame('Scan limit must be 0 or greater', $txnReaderMessage);
    }

    private function captureNegativeLimitMessage(callable $fn): string
    {
        try {
            $fn();
        } catch (InvalidArgumentException $e) {
            return $e->getMessage();
        }

        $this->fail('Expected InvalidArgumentException was not thrown');
    }

    // ========================================================================
    // scan() – empty end key (unbounded)
    // ========================================================================

    public function testScanWithEmptyEndKeyScansThroughAllRegions(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);
        $region3 = $this->defaultRegion('z', '', regionId: 3);

        $this->stubRegionLookup([$region1, $region2, $region3]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2, $region3]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairR1 = new KvPair();
        $pairR1->setKey('key_a');
        $pairR1->setValue('val_a');

        $pairR2 = new KvPair();
        $pairR2->setKey('key_m');
        $pairR2->setValue('val_m');

        $pairR3 = new KvPair();
        $pairR3->setKey('key_z');
        $pairR3->setValue('val_z');

        $response1 = new RawScanResponse();
        $response1->setKvs([$pairR1]);

        $response2 = new RawScanResponse();
        $response2->setKvs([$pairR2]);

        $response3 = new RawScanResponse();
        $response3->setKvs([$pairR3]);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response1, $response2, $response3);

        // End key '' means unbounded → should scan all regions
        $result = $this->scanner->scan('a', '', 100, false);

        $this->assertCount(3, $result);
        $this->assertSame('key_a', $result[0]['key']);
        $this->assertSame('key_m', $result[1]['key']);
        $this->assertSame('key_z', $result[2]['key']);
    }

    public function testScanWithBothBoundsEmptyTreatsTheEmptyEndKeyAsInfinity(): void
    {
        $region = $this->defaultRegion('', 'z');
        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('key_a');
        $pair->setValue('val_a');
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
                ) use ($response): RawScanResponse {
                    $this->assertInstanceOf(RawScanRequest::class, $request);
                    $this->assertSame('', $request->getStartKey());
                    $this->assertSame(
                        'z',
                        $request->getEndKey(),
                        'an empty end key means +infinity, not an empty range',
                    );

                    return $response;
                },
            );

        $result = $this->scanner->scan('', '', 100, false);

        $this->assertSame([['key' => 'key_a', 'value' => 'val_a']], $result);
    }

    public function testReverseScanWithBothBoundsEmptyReturnsNoRowsWithoutRpc(): void
    {
        // [end, start) == ['', '') is empty. The clipper's empty-end sentinel
        // also marks an unbounded region end, so without an explicit guard the
        // first region would be scanned instead.
        $this->expectNoRpc();

        $this->assertSame([], $this->scanner->reverseScan('', '', 100, false));
    }

    public function testReverseScanWithAnEmptyStartKeyAndNonEmptyEndKeyThrowsBeforeRpc(): void
    {
        // Reverse scan has no +infinity upper-bound sentinel: an empty start
        // key is the keyspace minimum, so '' sorts before every non-empty
        // lower bound and the range is reversed. Reject it instead of issuing
        // a RawScan whose empty start_key returns nothing (RAW-09, #194).
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('an empty start key is not a valid upper bound');

        $this->scanner->reverseScan('', 'a', 100, false);
    }

    public function testReverseScanRejectsAnEmptyStartKeyAcrossTwoRegionsBeforeRpc(): void
    {
        // REG-23 (#254): the empty upper bound is rejected before the clipper
        // or any region lookup, so the two-region layout below is configured
        // only to make the acceptance scenario explicit — it is deliberately
        // never consulted. Without this entry guard the range would reach the
        // clipper, which yields no sub-range at all (every region is skipped),
        // and the caller would silently get no rows.
        $this->stubRegionLookup([
            $this->defaultRegion('a', 'm', regionId: 1),
            $this->defaultRegion('m', 'z', regionId: 2),
        ]);

        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('an empty start key is not a valid upper bound');

        $this->scanner->reverseScan('', 'a', 100, false);
    }

    // ========================================================================
    // scan() – limit spanning three regions
    // ========================================================================

    public function testScanLimitSpanningThreeRegions(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);
        $region3 = $this->defaultRegion('z', '', regionId: 3);

        $this->stubRegionLookup([$region1, $region2, $region3]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2, $region3]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairs1 = [];
        for ($i = 0; $i < 5; $i++) {
            $pair = new KvPair();
            $pair->setKey("r1_key{$i}");
            $pair->setValue("r1_val{$i}");
            $pairs1[] = $pair;
        }
        $response1 = new RawScanResponse();
        $response1->setKvs($pairs1);

        $pairs2 = [];
        for ($i = 0; $i < 3; $i++) {
            $pair = new KvPair();
            $pair->setKey("r2_key{$i}");
            $pair->setValue("r2_val{$i}");
            $pairs2[] = $pair;
        }
        $response2 = new RawScanResponse();
        $response2->setKvs($pairs2);

        // Region 3: remaining limit is 2, so only return 2 pairs (TiKV would enforce the limit)
        $pairs3 = [];
        for ($i = 0; $i < 2; $i++) {
            $pair = new KvPair();
            $pair->setKey("r3_key{$i}");
            $pair->setValue("r3_val{$i}");
            $pairs3[] = $pair;
        }
        $response3 = new RawScanResponse();
        $response3->setKvs($pairs3);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response1, $response2, $response3);

        // Limit 10: take 5 from r1, 3 from r2, 2 from r3
        $result = $this->scanner->scan('a', '', 10, false);

        $this->assertCount(10, $result);
        // r1 results
        $this->assertSame('r1_key0', $result[0]['key']);
        $this->assertSame('r1_key4', $result[4]['key']);
        // r2 results
        $this->assertSame('r2_key0', $result[5]['key']);
        $this->assertSame('r2_key2', $result[7]['key']);
        // r3 results (only 2 of 4 in real TiKV, but mock returns exactly 2)
        $this->assertSame('r3_key0', $result[8]['key']);
        $this->assertSame('r3_key1', $result[9]['key']);
    }

    // ========================================================================
    // scan() – non-aligned key range clipping
    // ========================================================================

    public function testScanWithNonAlignedRangeClipsToRegionBoundaries(): void
    {
        $region1 = $this->defaultRegion('b', 'n', regionId: 1);
        $region2 = $this->defaultRegion('n', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // scan from 'a' to 'z' — region1 starts at 'b', so scanStart should be 'b' (region->startKey)
        // region1 ends at 'n', region2 starts at 'n', so second region scanStart = 'n'
        $pairR1 = new KvPair();
        $pairR1->setKey('key_b');
        $pairR1->setValue('val_b');

        $pairR2 = new KvPair();
        $pairR2->setKey('key_n');
        $pairR2->setValue('val_n');

        $response1 = new RawScanResponse();
        $response1->setKvs([$pairR1]);

        $response2 = new RawScanResponse();
        $response2->setKvs([$pairR2]);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response1, $response2);

        // startKey 'a' is before region1->startKey 'b', so scanStart becomes 'b'
        $result = $this->scanner->scan('a', 'z', 100, false);

        $this->assertCount(2, $result);
        $this->assertSame('key_b', $result[0]['key']);
        $this->assertSame('key_n', $result[1]['key']);
    }

    public function testScanWithStartKeyInsideRegionClipsStartCorrectly(): void
    {
        $region = $this->defaultRegion('a', 'z', regionId: 1);

        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // scan from 'm' to 'z' — startKey 'm' > region->startKey 'a', so scanStart = 'm'
        $pair = new KvPair();
        $pair->setKey('key_m');
        $pair->setValue('val_m');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawScan' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $result = $this->scanner->scan('m', 'z', 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('key_m', $result[0]['key']);
    }

    public function testScanWithEndKeyInsideRegionClipsEndCorrectly(): void
    {
        $region = $this->defaultRegion('a', 'z', regionId: 1);

        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // scan from 'a' to 'm' — endKey 'm' < region->endKey 'z', so scanEnd = 'm'
        $pair = new KvPair();
        $pair->setKey('key_a');
        $pair->setValue('val_a');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawScan' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $result = $this->scanner->scan('a', 'm', 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('key_a', $result[0]['key']);
    }

    // ========================================================================
    // reverseScan() – limit spanning regions
    // ========================================================================

    public function testReverseScanWithLimitSpanningRegions(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairs2 = [];
        for ($i = 0; $i < 3; $i++) {
            $pair = new KvPair();
            $pair->setKey("r2_key{$i}");
            $pair->setValue("r2_val{$i}");
            $pairs2[] = $pair;
        }
        $response2 = new RawScanResponse();
        $response2->setKvs($pairs2);

        $pairs1 = [];
        for ($i = 0; $i < 2; $i++) {
            $pair = new KvPair();
            $pair->setKey("r1_key{$i}");
            $pair->setValue("r1_val{$i}");
            $pairs1[] = $pair;
        }
        $response1 = new RawScanResponse();
        $response1->setKvs($pairs1);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($response2, $response1);

        // Reverse scan from 'z' to 'a', limit 5: take 3 from r2, 2 from r1
        $result = $this->scanner->reverseScan('z', 'a', 5, false);

        $this->assertCount(5, $result);
        $this->assertSame('r2_key0', $result[0]['key']);
        $this->assertSame('r2_key2', $result[2]['key']);
        $this->assertSame('r1_key0', $result[3]['key']);
        $this->assertSame('r1_key1', $result[4]['key']);
    }

    public function testReverseScanLimitStopsWithinFirstRegion(): void
    {
        $region1 = $this->defaultRegion('a', 'm', regionId: 1);
        $region2 = $this->defaultRegion('m', 'z', regionId: 2);

        $this->stubRegionLookup([$region1, $region2]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region1, $region2]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        // Limit 2, all satisfied from r2 (first region in reverse order).
        // Mock returns only 2 pairs because TiKV would enforce the limit.
        $pairs2 = [];
        for ($i = 0; $i < 2; $i++) {
            $pair = new KvPair();
            $pair->setKey("r2_key{$i}");
            $pair->setValue("r2_val{$i}");
            $pairs2[] = $pair;
        }
        $response2 = new RawScanResponse();
        $response2->setKvs($pairs2);

        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawScan' => $response2, default => throw new \RuntimeException("Unexpected method: $method")
        });

        // Limit 2, all satisfied from r2 (first region in reverse order)
        $result = $this->scanner->reverseScan('z', 'a', 2, false);

        $this->assertCount(2, $result);
        $this->assertSame('r2_key0', $result[0]['key']);
        $this->assertSame('r2_key1', $result[1]['key']);
    }

    // ========================================================================
    // scanPrefix() – all-0xFF prefix
    // ========================================================================

    public function testScanPrefixWithAllFFPrefixProducesEmptyEndKey(): void
    {
        // All-0xFF prefix → calculatePrefixEndKey returns ''
        // This exercises the scan('prefix', '', ...) path with unbounded end key
        $region = $this->defaultRegion('a', '', regionId: 1);

        $this->stubRegionLookup([$region]);
        $this->regionCache->method('put');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pair = new KvPair();
        $pair->setKey('some_key');
        $pair->setValue('some_val');

        $response = new RawScanResponse();
        $response->setKvs([$pair]);

        $this->grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'RawScan' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        // Prefix consisting entirely of 0xFF bytes → endKey becomes ''
        $result = $this->scanner->scanPrefix("\xff\xff\xff", 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('some_key', $result[0]['key']);
    }

    // ========================================================================
    // scan() – region re-resolution inside the retried closure (issue #267)
    // ========================================================================

    public function testScanRetriesOnNotLeaderAndResolvesFreshRegion(): void
    {
        $oldRegion = $this->defaultRegion('a', 'z', regionId: 1);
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
            fn(int $storeId): Store => $this->defaultStore($storeId),
        );

        $leader = new Peer();
        $leader->setId(30);
        $leader->setStoreId(2);
        $notLeader = new NotLeader();
        $notLeader->setRegionId(1);
        $notLeader->setLeader($leader);
        $error = new Error();
        $error->setMessage('not leader');
        $error->setNotLeader($notLeader);

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');
        $cleanResponse = new RawScanResponse();
        $cleanResponse->setKvs([$pair]);

        $addresses = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (string $address) use (
                &$callCount,
                &$addresses,
                $error,
                $cleanResponse,
            ): Message {
                $callCount++;
                $addresses[] = $address;

                return $callCount === 1 ? $this->responseWithRegionError($error) : $cleanResponse;
            },
        );

        $result = $this->scanner->scan('a', 'z', 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertSame(2, $callCount);
        // The retry must target the NEW leader's store: proof that the
        // closure re-resolved the region after the leader switch.
        $this->assertSame(['tikv1:20160', 'tikv2:20160'], $addresses);
    }

    public function testScanRetriesOnEpochNotMatchWithNarrowerRange(): void
    {
        $preSplit = $this->defaultRegion('a', 'z', regionId: 1);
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
        $this->regionCache->method('getRegionBelow')->willReturnCallback(
            static fn(string $key): ?RegionInfo => $key === 'z' ? $preSplit : null,
        );
        $this->regionCache->method('getByKey')->willReturnOnConsecutiveCalls($preSplit, $preSplit, null, null);
        $this->regionCache->method('put');
        $this->regionCache->expects($this->atLeastOnce())->method('invalidate');

        $this->pdClient->method('scanRegions')->willReturn([$preSplit]);
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => $key === 'k' ? $postSplitUpper : $postSplitLower,
        );
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('epoch not match');

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        /** @var list<Message> $capturedRequests */
        $capturedRequests = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request
            ) use (
                &$callCount,
                &$capturedRequests,
                $error,
                $pair,
            ): Message {
                $callCount++;
                $capturedRequests[] = $request;

                if ($callCount === 1) {
                    return $this->responseWithRegionError($error);
                }

                // The continuation over [k,z) returns no keys.
                $response = new RawScanResponse();
                /** @var RawScanRequest $request */
                if ($request->getStartKey() !== 'k') {
                    $response->setKvs([$pair]);
                }

                return $response;
            },
        );

        $result = $this->scanner->scan('a', 'z', 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertCount(3, $capturedRequests);

        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[1]);
        $secondRequest = $capturedRequests[1];
        // The retry must use the post-split region and re-clip the range.
        $context = $secondRequest->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(2, $regionId);
        $this->assertSame('a', $secondRequest->getStartKey());
        $this->assertSame('k', $secondRequest->getEndKey());

        // A retry clipped to the fresh region must not silently drop the
        // remainder: the rest of the range is scanned afterwards.
        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[2]);
        $thirdRequest = $capturedRequests[2];
        $context = $thirdRequest->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(3, $regionId);
        $this->assertSame('k', $thirdRequest->getStartKey());
        $this->assertSame('z', $thirdRequest->getEndKey());
    }

    public function testScanContinuesAfterSplitToCoverRemainder(): void
    {
        // The outer region enumeration is stale (it ran before the split):
        // the first attempt against the stale [a,z) fails with
        // EpochNotMatch, the retry resolves the post-split [a,k), and the
        // continuation must then scan [k,z) so keys of the original range
        // are not silently dropped.
        $preSplit = $this->defaultRegion('a', 'z', regionId: 1);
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

        $this->regionCache->method('getRegionBelow')->willReturnCallback(
            static fn(string $key): ?RegionInfo => $key === 'z' ? $preSplit : null,
        );
        $this->regionCache->method('getByKey')->willReturnOnConsecutiveCalls($preSplit, $preSplit, null, null);
        $this->regionCache->method('put');
        $this->regionCache->expects($this->atLeastOnce())->method('invalidate');

        $this->pdClient->method('scanRegions')->willReturn([$preSplit]);
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => $key === 'k' ? $postSplitUpper : $postSplitLower,
        );
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('epoch not match');

        $k1 = new KvPair();
        $k1->setKey('k1');
        $k1->setValue('v1');
        $k2 = new KvPair();
        $k2->setKey('k2');
        $k2->setValue('v2');
        $k3 = new KvPair();
        $k3->setKey('k3');
        $k3->setValue('v3');

        /** @var list<Message> $capturedRequests */
        $capturedRequests = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request
            ) use (
                &$callCount,
                &$capturedRequests,
                $error,
                $k1,
                $k2,
                $k3,
            ): Message {
                $callCount++;
                $capturedRequests[] = $request;

                if ($callCount === 1) {
                    return $this->responseWithRegionError($error);
                }

                $response = new RawScanResponse();
                /** @var RawScanRequest $request */
                if ($request->getStartKey() === 'k') {
                    $response->setKvs([$k3]);
                } else {
                    $response->setKvs([$k1, $k2]);
                }

                return $response;
            },
        );

        $result = $this->scanner->scan('a', 'z', 100, false);

        // All three keys of the original range are returned, in order.
        $this->assertSame(['k1', 'k2', 'k3'], array_column($result, 'key'));
        $this->assertCount(3, $capturedRequests);

        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[2]);
        $continuation = $capturedRequests[2];
        $context = $continuation->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(3, $regionId);
        $this->assertSame('k', $continuation->getStartKey());
        $this->assertSame('z', $continuation->getEndKey());
    }

    public function testReverseScanRetriesOnEpochNotMatchAndClipsStartKey(): void
    {
        $preSplit = $this->defaultRegion('a', 'z', regionId: 1);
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
        $this->regionCache->method('getRegionBelow')->willReturnCallback(
            static fn(string $key): ?RegionInfo => $key === 'z' ? $preSplit : null,
        );
        $this->regionCache->method('getByKey')->willReturnOnConsecutiveCalls($preSplit, $preSplit, null, null);
        $this->regionCache->method('put');
        $this->regionCache->expects($this->atLeastOnce())->method('invalidate');

        $this->pdClient->method('scanRegions')->willReturn([$preSplit]);
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => $key === 'k' ? $postSplitUpper : $postSplitLower,
        );
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('epoch not match');

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        /** @var list<Message> $capturedRequests */
        $capturedRequests = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request
            ) use (
                &$callCount,
                &$capturedRequests,
                $error,
                $pair,
            ): Message {
                $callCount++;
                $capturedRequests[] = $request;

                if ($callCount === 1) {
                    return $this->responseWithRegionError($error);
                }

                // Only the first (clipped) reverse batch returns keys; the
                // higher remainder [k,z) is scanned but empty here.
                $response = new RawScanResponse();
                /** @var RawScanRequest $request */
                if ($request->getStartKey() !== 'z') {
                    $response->setKvs([$pair]);
                }

                return $response;
            },
        );

        $result = $this->scanner->reverseScan('z', 'a', 100, false);

        $this->assertCount(1, $result);
        $this->assertSame('k1', $result[0]['key']);
        $this->assertCount(3, $capturedRequests);

        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[1]);
        $secondRequest = $capturedRequests[1];
        // Reverse scans resolve the region on the range end ('a') and clip
        // the wire start (upper) key down to the post-split region's end.
        $context = $secondRequest->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(2, $regionId);
        $this->assertSame('k', $secondRequest->getStartKey());
        $this->assertSame('a', $secondRequest->getEndKey());
        $this->assertTrue($secondRequest->getReverse());

        // The remainder [k,z) must still be scanned, not silently dropped.
        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[2]);
        $thirdRequest = $capturedRequests[2];
        $context = $thirdRequest->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(3, $regionId);
        $this->assertSame('z', $thirdRequest->getStartKey());
        $this->assertSame('k', $thirdRequest->getEndKey());
        $this->assertTrue($thirdRequest->getReverse());
    }

    public function testReverseScanContinuesAfterSplitToCoverRemainder(): void
    {
        // Stale outer enumeration: the first reverse-scan attempt against
        // [a,z) fails with EpochNotMatch; the retry resolves the post-split
        // [a,k) and the remainder [k,z) is scanned afterwards. Because the
        // scan is reverse, the remainder's (higher) keys must come FIRST.
        $preSplit = $this->defaultRegion('a', 'z', regionId: 1);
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

        $this->regionCache->method('getRegionBelow')->willReturnCallback(
            static fn(string $key): ?RegionInfo => $key === 'z' ? $preSplit : null,
        );
        $this->regionCache->method('getByKey')->willReturnOnConsecutiveCalls($preSplit, $preSplit, null, null);
        $this->regionCache->method('put');
        $this->regionCache->expects($this->atLeastOnce())->method('invalidate');

        $this->pdClient->method('scanRegions')->willReturn([$preSplit]);
        $this->pdClient->method('getRegion')->willReturnCallback(
            fn(string $key): RegionInfo => $key === 'k' ? $postSplitUpper : $postSplitLower,
        );
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('epoch not match');

        $k1 = new KvPair();
        $k1->setKey('k1');
        $k1->setValue('v1');
        $k2 = new KvPair();
        $k2->setKey('k2');
        $k2->setValue('v2');
        $k3 = new KvPair();
        $k3->setKey('k3');
        $k3->setValue('v3');

        /** @var list<Message> $capturedRequests */
        $capturedRequests = [];
        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                Message $request
            ) use (
                &$callCount,
                &$capturedRequests,
                $error,
                $k1,
                $k2,
                $k3,
            ): Message {
                $callCount++;
                $capturedRequests[] = $request;

                if ($callCount === 1) {
                    return $this->responseWithRegionError($error);
                }

                $response = new RawScanResponse();
                /** @var RawScanRequest $request */
                if ($request->getStartKey() === 'z') {
                    // Higher remainder [k,z), scanned by the continuation.
                    $response->setKvs([$k3]);
                } else {
                    // Clipped lower part [a,k).
                    $response->setKvs([$k1, $k2]);
                }

                return $response;
            },
        );

        $result = $this->scanner->reverseScan('z', 'a', 100, false);

        // Reverse order: the higher remainder keys come first.
        $this->assertSame(['k3', 'k1', 'k2'], array_column($result, 'key'));
        $this->assertCount(3, $capturedRequests);

        $this->assertInstanceOf(RawScanRequest::class, $capturedRequests[2]);
        $continuation = $capturedRequests[2];
        $context = $continuation->getContext();
        $regionId = $context?->getRegionId() ?? -1;
        $this->assertSame(3, $regionId);
        $this->assertSame('z', $continuation->getStartKey());
        $this->assertSame('k', $continuation->getEndKey());
        $this->assertTrue($continuation->getReverse());
    }

    public function testScanWithPermanentRegionErrorStopsAtAttemptCap(): void
    {
        $region = $this->defaultRegion('a', 'z');

        // Disable the wall-clock deadline and backoff sleeps so the test
        // measures only the attempt cap (issues #1200, #1209).
        $this->scanner = $this->makeScanner(
            retryDeadlineMs: 0,
            retryClassifier: static fn(TiKvException $e): RetryVerdict => RetryVerdict::retry(BackoffType::None),
        );

        // The cache keeps serving the same stale region: invalidation
        // cannot help, so the retry loop must terminate at the attempt cap
        // instead of looping forever.
        $this->regionCache->method('getByKey')->willReturn($region);
        $this->regionCache->method('put');
        $this->regionCache->method('invalidate');
        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $error = new Error();
        $error->setMessage('epoch not match');

        $callCount = 0;
        $this->grpc->method('call')->willReturnCallback(
            function () use (&$callCount, $error): Message {
                $callCount++;

                return $this->responseWithRegionError($error);
            },
        );

        $this->expectException(RetryBudgetExhaustedException::class);
        $this->expectExceptionMessage('Retry attempt cap');

        try {
            $this->scanner->scan('a', 'z', 100, false);
        } finally {
            $this->assertSame(RetryExecutor::DEFAULT_MAX_ATTEMPTS, $callCount);
        }
    }

    // ========================================================================
    // scanIterator() – region routing (issue #293)
    //
    // Paginated scans call scan() once per page. Before this fix every page
    // began with an unconditional PD scanRegions(); on a warm region cache
    // the chain can be walked locally, so PD is only consulted when the
    // cached chain is incomplete.
    // ========================================================================

    public function testScanIteratorServesPagesFromWarmCacheWithoutPerPageScanRegions(): void
    {
        $cache = new RegionCache();
        $cache->put($this->defaultRegion('a', ''));

        $scanner = new RawKvScanner(
            $this->pdClient,
            $this->grpc,
            new RegionResolver($this->pdClient, $cache),
            new TimeoutConfig(),
            maxBackoffMs: 20000,
            serverBusyBudgetMs: 600000,
            regionCache: $cache,
            logger: new NullLogger(),
        );

        // A fully warm cache must never call PD.
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pageSize = 256;
        $pageCount = 8;
        $pagesServed = 0;
        $this->grpc->method('call')->willReturnCallback(
            function () use (&$pagesServed, $pageSize, $pageCount): Message {
                $response = new RawScanResponse();
                if ($pagesServed >= $pageCount) {
                    return $response;
                }

                $pairs = [];
                for ($i = 0; $i < $pageSize; $i++) {
                    $pair = new KvPair();
                    $pair->setKey(sprintf('key-%05d', $pagesServed * $pageSize + $i));
                    $pair->setValue('value');
                    $pairs[] = $pair;
                }
                $pagesServed++;

                $response->setKvs($pairs);

                return $response;
            },
        );

        $iterator = $scanner->scanIterator('a', 'z', $pageSize, false);

        $seen = 0;
        foreach ($iterator as $_) {
            $seen++;
        }

        $this->assertSame($pageCount * $pageSize, $seen);
        $this->assertSame($pageCount, $pagesServed);
    }

    public function testReverseScanServesFromWarmCacheWithoutScanRegions(): void
    {
        $cache = new RegionCache();
        $cache->put($this->defaultRegion('a', 'm', regionId: 1));
        $cache->put($this->defaultRegion('m', '', regionId: 2));

        $scanner = new RawKvScanner(
            $this->pdClient,
            $this->grpc,
            new RegionResolver($this->pdClient, $cache),
            new TimeoutConfig(),
            maxBackoffMs: 20000,
            serverBusyBudgetMs: 600000,
            regionCache: $cache,
            logger: new NullLogger(),
        );

        // reverseScan() routes through the region cache too (issue #293):
        // a warm chain means no PD ScanRegions call.
        $this->pdClient->expects($this->never())->method('scanRegions');
        $this->pdClient->method('getStore')->willReturn($this->defaultStore());

        $pairY = new KvPair();
        $pairY->setKey('key_y');
        $pairY->setValue('val_y');

        $pairL = new KvPair();
        $pairL->setKey('key_l');
        $pairL->setValue('val_l');

        // The upper region [m, +inf) is scanned first in reverse order.
        $upper = new RawScanResponse();
        $upper->setKvs([$pairY]);
        $lower = new RawScanResponse();
        $lower->setKvs([$pairL]);

        $this->grpc->method('call')
            ->willReturnOnConsecutiveCalls($upper, $lower);

        $result = $scanner->reverseScan('z', 'a', 100, false);

        $this->assertSame(['key_y', 'key_l'], array_column($result, 'key'));
    }

    private function responseWithRegionError(Error $error): RawScanResponse
    {
        $response = new RawScanResponse();
        $response->setRegionError($error);

        return $response;
    }
}
