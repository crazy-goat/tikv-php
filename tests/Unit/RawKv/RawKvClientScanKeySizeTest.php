<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\RawKv;

use CrazyGoat\Proto\Kvrpcpb\RawBatchScanResponse;
use CrazyGoat\Proto\Kvrpcpb\RawChecksumResponse;
use CrazyGoat\Proto\Kvrpcpb\RawDeleteRangeResponse;
use CrazyGoat\Proto\Kvrpcpb\RawScanResponse;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Cache\RegionCache;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use Google\Protobuf\Internal\Message;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;

/**
 * Issue #813: every scan-shaped entry point validates key sizes before
 * any RPC (PD enumeration included), like scan()/reverseScan() do.
 * Extension-free: hand-built client from mocks.
 */
final class RawKvClientScanKeySizeTest extends TestCase
{
    private PdClientInterface&MockObject $pdClient;

    private GrpcClientInterface&MockObject $grpc;

    private RawKvClient $client;

    protected function setUp(): void
    {
        $this->pdClient = $this->createMock(PdClientInterface::class);
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->client = new RawKvClient(
            $this->pdClient,
            $this->grpc,
            new RegionCache(),
        );
    }

    /**
     * A rejected argument must reach neither PD nor TiKV (issue #813 review).
     */
    private function expectNoRpc(): void
    {
        $this->pdClient->expects(self::never())->method('scanRegions');
        $this->pdClient->expects(self::never())->method('getRegion');
        $this->pdClient->expects(self::never())->method('getStore');
        $this->grpc->expects(self::never())->method('call');
        $this->grpc->expects(self::never())->method('callAsync');
    }

    public function testScanIteratorRejectsOversizedStartKeyBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanIterator/');

        $this->client->scanIterator(str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1), '');
    }

    public function testScanIteratorRejectsOversizedEndKeyBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanIterator/');

        $this->client->scanIterator('a', str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testScanIteratorAcceptsKeysAtExactlyMaxSize(): void
    {
        $this->expectNoRpc();

        $iterator = $this->client->scanIterator(
            str_repeat('k', RawKvClient::MAX_KEY_SIZE),
            str_repeat('k', RawKvClient::MAX_KEY_SIZE),
        );

        self::assertInstanceOf(\CrazyGoat\TiKV\Client\RawKv\ScanIterator::class, $iterator);
    }

    public function testScanIteratorAcceptsEmptyEndKey(): void
    {
        $this->expectNoRpc();

        $iterator = $this->client->scanIterator('a', '');

        self::assertInstanceOf(\CrazyGoat\TiKV\Client\RawKv\ScanIterator::class, $iterator);
    }

    public function testScanPrefixIteratorRejectsOversizedPrefixBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanPrefixIterator/');

        $this->client->scanPrefixIterator(str_repeat('p', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testScanPrefixIteratorAcceptsPrefixAtExactlyMaxSize(): void
    {
        $this->expectNoRpc();

        $iterator = $this->client->scanPrefixIterator(str_repeat('p', RawKvClient::MAX_KEY_SIZE));

        self::assertInstanceOf(\CrazyGoat\TiKV\Client\RawKv\ScanIterator::class, $iterator);
    }

    public function testScanPrefixRejectsOversizedPrefixBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanPrefix/');

        $this->client->scanPrefix(str_repeat('p', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testScanPrefixAcceptsPrefixAtExactlyMaxSize(): void
    {
        $this->stubRegionPath();

        self::assertSame([], $this->client->scanPrefix(str_repeat('p', RawKvClient::MAX_KEY_SIZE)));
    }

    public function testBatchScanRejectsOversizedRangeKeysBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in batchScan/');

        $this->client->batchScan([[str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1), '']], 10);
    }

    public function testBatchScanRejectsOversizedEndKeyBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in batchScan/');

        $this->client->batchScan([['a', str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1)]], 10);
    }

    public function testBatchScanAcceptsRangeAtExactlyMaxSize(): void
    {
        $this->stubRegionPath(async: true);

        $result = $this->client->batchScan(
            [[str_repeat('a', RawKvClient::MAX_KEY_SIZE), str_repeat('b', RawKvClient::MAX_KEY_SIZE)]],
            10,
        );

        self::assertSame([[]], $result);
    }

    public function testDeletePrefixRejectsOversizedPrefixBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in deletePrefix/');

        $this->client->deletePrefix(str_repeat('p', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testDeletePrefixAcceptsPrefixAtExactlyMaxSize(): void
    {
        $this->stubRegionPath(async: true);

        $this->client->deletePrefix(str_repeat('p', RawKvClient::MAX_KEY_SIZE));

        self::addToAssertionCount(1);
    }

    public function testDeleteRangeRejectsOversizedKeysBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in deleteRange/');

        $this->client->deleteRange('a', str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testDeleteRangeRejectsOversizedStartKeyBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in deleteRange/');

        $this->client->deleteRange(str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1), '');
    }

    public function testDeleteRangeAcceptsKeysAtExactlyMaxSize(): void
    {
        $this->stubRegionPath(async: true);

        $this->client->deleteRange(
            str_repeat('a', RawKvClient::MAX_KEY_SIZE),
            str_repeat('b', RawKvClient::MAX_KEY_SIZE),
        );

        self::addToAssertionCount(1);
    }

    public function testChecksumRejectsOversizedKeysBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in checksum/');

        $this->client->checksum(str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1), '');
    }

    public function testChecksumRejectsOversizedEndKeyBeforeAnyRpc(): void
    {
        $this->expectNoRpc();
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in checksum/');

        $this->client->checksum('a', str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testChecksumAcceptsKeysAtExactlyMaxSize(): void
    {
        $this->stubRegionPath(async: true);

        $result = $this->client->checksum(
            str_repeat('a', RawKvClient::MAX_KEY_SIZE),
            str_repeat('b', RawKvClient::MAX_KEY_SIZE),
        );

        self::assertSame(0, $result->checksum);
    }

    /**
     * Happy-path wiring for one unbounded region: PD enumeration returns
     * it and every TiKV RPC answers with an empty response. The async
     * fan-out paths (batchScan/deleteRange/checksum) dispatch through
     * callAsync(); the sequential scan path through call().
     */
    private function stubRegionPath(bool $async = false): void
    {
        $region = new RegionInfo(
            regionId: 1,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
        );
        $store = new Store();
        $store->setId(1);
        $store->setAddress('127.0.0.1:20160');

        $this->pdClient->method('scanRegions')->willReturn([$region]);
        $this->pdClient->method('getRegion')->willReturn($region);
        $this->pdClient->method('getStore')->willReturn($store);
        $responder = static fn(string $method): Message => match ($method) {
            'RawScan' => new RawScanResponse(),
            'RawBatchScan' => new RawBatchScanResponse(),
            'RawDeleteRange' => new RawDeleteRangeResponse(),
            'RawChecksum' => new RawChecksumResponse(),
            default => throw new \RuntimeException("Unexpected method: $method"),
        };
        if ($async) {
            $this->grpc->expects(self::atLeastOnce())->method('callAsync')->willReturnCallback(
                static fn(string $address, string $service, string $method, Message $request, string $responseClass): GrpcFuture => GrpcFuture::fromWaiter(
                    static fn(): Message => $responder($method),
                ),
            );
        } else {
            $this->grpc->method('call')->willReturnCallback(
                static fn(string $address, string $service, string $method, Message $request): Message => $responder($method),
            );
        }
    }
}
