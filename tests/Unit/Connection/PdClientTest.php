<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Connection;

use CrazyGoat\Proto\Metapb\Peer;
use CrazyGoat\Proto\Metapb\Region;
use CrazyGoat\Proto\Metapb\RegionEpoch;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\Proto\Metapb\StoreState;
use CrazyGoat\Proto\Pdpb\Error;
use CrazyGoat\Proto\Pdpb\ErrorType;
use CrazyGoat\Proto\Pdpb\GetAllStoresRequest;
use CrazyGoat\Proto\Pdpb\GetAllStoresResponse;
use CrazyGoat\Proto\Pdpb\GetRegionRequest;
use CrazyGoat\Proto\Pdpb\GetRegionResponse;
use CrazyGoat\Proto\Pdpb\GetStoreResponse;
use CrazyGoat\Proto\Pdpb\RequestHeader;
use CrazyGoat\Proto\Pdpb\ResponseHeader;
use CrazyGoat\TiKV\Client\Codec\CodecInterface;
use CrazyGoat\TiKV\Client\Codec\CodecV1;
use CrazyGoat\TiKV\Client\Codec\Mode;
use CrazyGoat\TiKV\Client\Connection\PdClient;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\PdException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use CrazyGoat\TiKV\Client\Region\Dto\PeerInfo;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\TxnKv\TxnKvClient;
use Google\Protobuf\Internal\Message;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

class PdClientTest extends TestCase
{
    public function testImplementsInterface(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new PdClient($grpc, 'pd:2379');

        $this->assertInstanceOf(PdClientInterface::class, $client);
    }

    public function testGetRegionReturnsRegionInfo(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(10);

        $region = new Region();
        $region->setId(42);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(7);
        $leader->setStoreId(3);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getRegion('my-key');

        $this->assertInstanceOf(RegionInfo::class, $result);
        $this->assertSame(42, $result->regionId);
        $this->assertSame(7, $result->leaderPeerId);
        $this->assertSame(3, $result->leaderStoreId);
        $this->assertSame(1, $result->epochConfVer);
        $this->assertSame(10, $result->epochVersion);
    }

    public function testGetPrevRegionReturnsRegionInfo(): void
    {
        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                'GetPrevRegion',
                $this->callback(function (GetRegionRequest $req): bool {
                    $this->assertSame('my-key', $req->getRegionKey());
                    return true;
                }),
                $this->anything(),
            )
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getPrevRegion('my-key');

        $this->assertInstanceOf(RegionInfo::class, $result);
        $this->assertSame(1, $result->regionId);
    }

    public function testGetPrevRegionReturnsNullWhenPdHasNoPreviousRegion(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetRegionResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetPrevRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');

        $this->assertNull($client->getPrevRegion('my-key'));
    }

    public function testGetPrevRegionSendsMceEncodedKeyInTxnMode(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                'GetPrevRegion',
                $this->callback(function (GetRegionRequest $req): bool {
                    // EncodeBytes("my-key") = 6d 79 2d 6b 65 79 00 00 fd.
                    $this->assertSame('6d792d6b65790000fd', bin2hex($req->getRegionKey()));
                    return true;
                }),
                $this->anything(),
            )
            ->willReturn($this->makeGetRegionResponse());

        $client = new PdClient($grpc, 'pd:2379', codec: new CodecV1(Mode::Txn));
        $client->getPrevRegion('my-key');
    }

    public function testClusterIdMismatchRetries(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(999);

        $region = new Region();
        $region->setId(1);
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(function () use ($response): Message {
                static $callCount = 0;
                $callCount++;
                if ($callCount === 1) {
                    throw new GrpcException('mismatch cluster id, need 999 but got 0', 2);
                }
                return $response;
            });

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getRegion('key');

        $this->assertSame(1, $result->regionId);
    }

    public function testCloseDoesNotCloseGrpc(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('close');

        $client = new PdClient($grpc, 'pd:2379');
        $client->close();
    }

    public function testCloseClearsStoreCache(): void
    {
        $cache = $this->createMock(\CrazyGoat\TiKV\Client\Cache\StoreCacheInterface::class);
        $cache->expects($this->once())->method('clear');

        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new PdClient($grpc, 'pd:2379', new NullLogger(), $cache);
        $client->close();
    }

    public function testGetStoreUsesDefaultCacheWithThreeArguments(): void
    {
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetStoreResponse();
        $response->setHeader($header);
        $response->setStore($store);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetStore' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', new NullLogger());
        for ($i = 0; $i < 100; $i++) {
            $this->assertSame('tikv1:20160', $client->getStore(1)?->getAddress());
        }
    }

    public function testCloseClearsDefaultStoreCache(): void
    {
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetStoreResponse();
        $response->setHeader($header);
        $response->setStore($store);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetStore' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $client->getStore(1);
        $client->close();
        $client->getStore(1);
    }

    public function testCloseResetsClusterId(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new PdClient($grpc, 'pd:2379');
        $client->setClusterId(42);
        $this->assertSame(42, $client->getClusterId());

        $client->close();
        $this->assertNull($client->getClusterId());
    }

    public function testCloseResetsTso(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new PdClient($grpc, 'pd:2379');

        // Trigger TSO creation by calling getTimestamp (it will fail since we
        // didn't set up a response, but the TSO object will be created).
        try {
            $client->getTimestamp();
        } catch (\Throwable) {
            // Expected to fail — we just need TSO to be initialized
        }

        $client->close();

        // After close, TSO should be reset and a new getTimestamp call should
        // create a fresh TSO rather than using the old one
        $this->assertNull(
            (new \ReflectionProperty(PdClient::class, 'tso'))->getValue($client)
        );
    }

    public function testGetRegionLogsGrpcCall(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())
            ->method('debug')
            ->with('PD gRPC call', ['method' => 'GetRegion', 'address' => 'pd1:2379']);

        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd1:2379', $logger);
        $client->getRegion('key');
    }

    public function testGetRegionLogsClusterIdLearned(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())
            ->method('info')
            ->with('Learned cluster ID', ['clusterId' => 12345]);

        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', $logger);
        $client->getRegion('key');
    }

    public function testClusterIdMismatchLogsWarning(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())
            ->method('warning')
            ->with('Cluster ID mismatch, retrying', ['method' => 'GetRegion', 'clusterId' => 99]);

        $response = $this->makeGetRegionResponse();
        $responseHeader = new ResponseHeader();
        $responseHeader->setClusterId(99);
        $response->setHeader($responseHeader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(function () use ($response): Message {
                static $callCount = 0;
                $callCount++;
                if ($callCount === 1) {
                    throw new GrpcException('mismatch cluster id, need 99 but got 0', 2);
                }
                return $response;
            });

        $client = new PdClient($grpc, 'pd:2379', $logger);
        $client->getRegion('key');
    }

    public function testGetRegionPopulatesPeers(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $peer1 = new Peer();
        $peer1->setId(10);
        $peer1->setStoreId(1);

        $peer2 = new Peer();
        $peer2->setId(20);
        $peer2->setStoreId(2);

        $peer3 = new Peer();
        $peer3->setId(30);
        $peer3->setStoreId(3);

        $region = new Region();
        $region->setId(42);
        $region->setRegionEpoch($epoch);
        $region->setPeers([$peer1, $peer2, $peer3]);

        $leader = new Peer();
        $leader->setId(10);
        $leader->setStoreId(1);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getRegion('key');

        $this->assertCount(3, $result->peers);
        $this->assertInstanceOf(PeerInfo::class, $result->peers[0]);
        $this->assertSame(10, $result->peers[0]->peerId);
        $this->assertSame(1, $result->peers[0]->storeId);
        $this->assertSame(20, $result->peers[1]->peerId);
        $this->assertSame(2, $result->peers[1]->storeId);
        $this->assertSame(30, $result->peers[2]->peerId);
        $this->assertSame(3, $result->peers[2]->storeId);
    }

    public function testGetRegionReturnsEmptyPeersWhenNoPeersInResponse(): void
    {
        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getRegion('key');

        $this->assertSame([], $result->peers);
    }

    // ========================================================================
    //  fail-closed behavior for missing leader/region (#104)
    // ========================================================================

    public function testGetRegionFailsClosedWhenPdReturnsNoRegion(): void
    {
        // PD returned a response with no Region — previously fabricated as
        // regionId=0/leaderStoreId=1 and cached, silently misrouting future
        // requests. Must throw a TiKvException instead.
        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetRegionResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('PD GetRegion returned no region for key');

        $client->getRegion('key');
    }

    public function testGetRegionReportsUnknownStoreIdZeroWhenLeaderMissing(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(42);
        $region->setRegionEpoch($epoch);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        // No leader set.

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getRegion('key');

        // Fail closed: leaderStoreId 0 ("unknown") matches no real store, so
        // resolveStoreAddress() raises StoreNotFoundException rather than
        // silently routing to a guessed store id 1.
        $this->assertSame(42, $result->regionId);
        $this->assertSame(0, $result->leaderPeerId);
        $this->assertSame(0, $result->leaderStoreId);
    }

    private function makeGetRegionResponseWithRawClusterId(string $varint): GetRegionResponse
    {
        $response = $this->makeGetRegionResponse();
        $header = new ResponseHeader();
        // Field 1, varint; the bytes are the raw uint64 value so the test
        // exercises the decoder rather than the clamping setter.
        $header->mergeFromString("\x08" . $varint);
        $response->setHeader($header);

        return $response;
    }

    private function makeGetRegionResponse(): GetRegionResponse
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(1);
        $region->setStartKey('');
        $region->setEndKey('');
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $header = new ResponseHeader();
        $header->setClusterId(12345);

        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($leader);

        return $response;
    }

    private function makeRegion(string $startKey, string $endKey): Region
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(42);
        $region->setStartKey($startKey);
        $region->setEndKey($endKey);
        $region->setRegionEpoch($epoch);

        return $region;
    }

    private function makePeer(int $id, int $storeId): Peer
    {
        $peer = new Peer();
        $peer->setId($id);
        $peer->setStoreId($storeId);

        return $peer;
    }

    // ========================================================================
    //  scanRegions tests
    // ========================================================================

    public function testScanRegionsReturnsEmptyArrayWhenNoRegions(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->scanRegions('', '');

        $this->assertSame([], $result);
    }

    public function testScanRegionsReturnsSingleRegion(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(2);
        $epoch->setVersion(20);

        $region = new Region();
        $region->setId(99);
        $region->setStartKey('a');
        $region->setEndKey('b');
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(5);
        $leader->setStoreId(2);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$region]);
        $response->setLeaders([$leader]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->scanRegions('a', 'b');

        $this->assertCount(1, $result);
        $this->assertSame(99, $result[0]->regionId);
        $this->assertSame(5, $result[0]->leaderPeerId);
        $this->assertSame(2, $result[0]->leaderStoreId);
        $this->assertSame(2, $result[0]->epochConfVer);
        $this->assertSame(20, $result[0]->epochVersion);
        $this->assertSame('a', $result[0]->startKey);
        $this->assertSame('b', $result[0]->endKey);
    }
    /**
     * Issue #901: a ScanRegions page whose start keys are not monotonic is
     * a PD contract violation; PdClient refuses it instead of handing
     * consumers a list their binary searches would misread.
     */
    public function testScanRegionsThrowsOnOutOfOrderPage(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $secondRange = new Region();
        $secondRange->setId(2);
        $secondRange->setStartKey('m');
        $secondRange->setEndKey('');
        $secondRange->setRegionEpoch($epoch);

        $firstRange = new Region();
        $firstRange->setId(1);
        $firstRange->setStartKey('');
        $firstRange->setEndKey('m');
        $firstRange->setRegionEpoch($epoch);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$secondRange, $firstRange]);
        $response->setLeaders([]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('out of order');

        $client->scanRegions('', '');
    }

    public function testScanRegionsReturnsMultipleRegions(): void
    {
        $region1 = new Region();
        $region1->setId(1);
        $region1->setStartKey('');
        $region1->setEndKey('m');
        $epoch1 = new RegionEpoch();
        $epoch1->setConfVer(1);
        $epoch1->setVersion(1);
        $region1->setRegionEpoch($epoch1);

        $region2 = new Region();
        $region2->setId(2);
        $region2->setStartKey('m');
        $region2->setEndKey('');
        $epoch2 = new RegionEpoch();
        $epoch2->setConfVer(1);
        $epoch2->setVersion(2);
        $region2->setRegionEpoch($epoch2);

        $leader1 = new Peer();
        $leader1->setId(10);
        $leader1->setStoreId(1);

        $leader2 = new Peer();
        $leader2->setId(20);
        $leader2->setStoreId(2);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$region1, $region2]);
        $response->setLeaders([$leader1, $leader2]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->scanRegions('', '');

        $this->assertCount(2, $result);
        $this->assertSame(1, $result[0]->regionId);
        $this->assertSame(10, $result[0]->leaderPeerId);
        $this->assertSame(2, $result[1]->regionId);
        $this->assertSame(20, $result[1]->leaderPeerId);
    }

    public function testScanRegionsPopulatesPeers(): void
    {
        $peer1 = new Peer();
        $peer1->setId(100);
        $peer1->setStoreId(10);

        $peer2 = new Peer();
        $peer2->setId(200);
        $peer2->setStoreId(20);

        $region = new Region();
        $region->setId(5);
        $region->setStartKey('');
        $region->setEndKey('');
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);
        $region->setRegionEpoch($epoch);
        $region->setPeers([$peer1, $peer2]);

        $leader = new Peer();
        $leader->setId(100);
        $leader->setStoreId(10);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$region]);
        $response->setLeaders([$leader]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->scanRegions('', '');

        $this->assertCount(1, $result);
        $this->assertCount(2, $result[0]->peers);
        $this->assertSame(100, $result[0]->peers[0]->peerId);
        $this->assertSame(10, $result[0]->peers[0]->storeId);
        $this->assertSame(200, $result[0]->peers[1]->peerId);
        $this->assertSame(20, $result[0]->peers[1]->storeId);
    }

    public function testScanRegionsWithNoLeaderReportsUnknownStoreIdZero(): void
    {
        $region = new Region();
        $region->setId(7);
        $region->setStartKey('');
        $region->setEndKey('');
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);
        $region->setRegionEpoch($epoch);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$region]);
        $response->setLeaders([]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->scanRegions('', '');

        // Fail closed: a missing leader reports store id 0 ("unknown"), which
        // matches no real store, so resolveStoreAddress() raises an explicit
        // StoreNotFoundException instead of silently routing to store id 1.
        $this->assertCount(1, $result);
        $this->assertSame(7, $result[0]->regionId);
        $this->assertSame(0, $result[0]->leaderPeerId);
        $this->assertSame(0, $result[0]->leaderStoreId);
    }

    public function testScanRegionsWithMixedLeaderedAndLeaderlessRegions(): void
    {
        // Two regions: the first has a leader, the second does not. Verifies
        // the per-index $leaders[$index] ?? null alignment maps the right
        // leader to the right region, and the leaderless one reports store
        // id 0 rather than inheriting the neighboring region's leader.
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region1 = new Region();
        $region1->setId(1);
        $region1->setStartKey('');
        $region1->setEndKey('m');
        $region1->setRegionEpoch($epoch);

        $region2 = new Region();
        $region2->setId(2);
        $region2->setStartKey('m');
        $region2->setEndKey('');
        $region2->setRegionEpoch($epoch);

        $leader1 = new Peer();
        $leader1->setId(10);
        $leader1->setStoreId(5);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$region1, $region2]);
        // Only the first region has a leader; the second is leaderless.
        $response->setLeaders([$leader1]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->scanRegions('', '');

        $this->assertCount(2, $result);
        // First region: leader present.
        $this->assertSame(1, $result[0]->regionId);
        $this->assertSame(10, $result[0]->leaderPeerId);
        $this->assertSame(5, $result[0]->leaderStoreId);
        // Second region: leaderless -> unknown (store id 0), not store id 5.
        $this->assertSame(2, $result[1]->regionId);
        $this->assertSame(0, $result[1]->leaderPeerId);
        $this->assertSame(0, $result[1]->leaderStoreId);
    }

    public function testScanRegionsPassesStartKeyEndKeyAndLimit(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                'ScanRegions',
                $this->callback(function (\CrazyGoat\Proto\Pdpb\ScanRegionsRequest $req): bool {
                    $this->assertSame('end-key', $req->getStartKey());
                    $this->assertSame('start-key', $req->getEndKey());
                    $this->assertSame(10, $req->getLimit());
                    return true;
                }),
                $this->anything(),
            )
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379');
        $client->scanRegions('end-key', 'start-key', 10);
    }

    /**
     * Issue #850: scanRegions itself rejects a reversed range before any
     * RPC, so no caller can read PD's undefined answer as "empty".
     */
    public function testScanRegionsRejectsReversedRangeWithoutRpc(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('call');

        $client = new PdClient($grpc, 'pd:2379');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('start key must not sort after end key');
        $client->scanRegions('z', 'a');
    }
    // ========================================================================
    //  codec (memory-comparable encoding for TxnKV region lookups, GAP-01)
    // ========================================================================

    public function testGetRegionSendsMceEncodedKeyInTxnMode(): void
    {
        $codec = new CodecV1(Mode::Txn);
        $region = $this->makeRegion('', '');
        $header = new ResponseHeader();
        $header->setClusterId(100);
        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($this->makePeer(1, 1));

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                'GetRegion',
                $this->callback(function (GetRegionRequest $req): bool {
                    // TxnKV region lookups must query PD in the MCE-encoded
                    // key space (issue #415) — the raw user key would compare
                    // against encoded boundaries inconsistently after a split.
                    // EncodeBytes("my-key") = 6d 79 2d 6b 65 79 00 00 fd.
                    $this->assertSame('6d792d6b65790000fd', bin2hex($req->getRegionKey()));
                    return true;
                }),
                $this->anything(),
            )
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379', codec: $codec);
        $client->getRegion('my-key');
    }

    public function testGetRegionDecodesBoundariesInTxnMode(): void
    {
        // PD reports region boundaries in the MCE-encoded space; the mapped
        // RegionInfo must carry the decoded user keys so RegionCache compares
        // in user-key space (issue #415). EncodeBytes("m")/EncodeBytes("z")
        // are 6d00000000000000f8 / 7a00000000000000f8.
        $region = $this->makeRegion(
            (string) hex2bin('6d00000000000000f8'),
            (string) hex2bin('7a00000000000000f8'),
        );
        $header = new ResponseHeader();
        $header->setClusterId(100);
        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($this->makePeer(1, 1));

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', codec: new CodecV1(Mode::Txn));
        $result = $client->getRegion('my-key');

        $this->assertSame('m', $result->startKey);
        $this->assertSame('z', $result->endKey);
    }

    public function testGetRegionKeepsUnboundedBoundariesInTxnMode(): void
    {
        // Empty boundary keys mean "unbounded" and are never MCE-encoded —
        // they must survive the round trip unchanged (decoding '' would throw).
        $region = $this->makeRegion('', '');
        $header = new ResponseHeader();
        $header->setClusterId(100);
        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($this->makePeer(1, 1));

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', codec: new CodecV1(Mode::Txn));
        $result = $client->getRegion('my-key');

        $this->assertSame('', $result->startKey);
        $this->assertSame('', $result->endKey);
    }

    public function testGetRegionSendsRawKeyInRawMode(): void
    {
        // RawKV must stay byte-for-byte passthrough (issue #415 AC): raw mode
        // never encodes region-lookup keys.
        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                'GetRegion',
                $this->callback(function (GetRegionRequest $req): bool {
                    $this->assertSame('my-key', $req->getRegionKey());
                    return true;
                }),
                $this->anything(),
            )
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('my-key');
    }

    public function testScanRegionsEncodesRangeInTxnMode(): void
    {
        $codec = new CodecV1(Mode::Txn);
        $header = new ResponseHeader();
        $header->setClusterId(100);
        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                'ScanRegions',
                $this->callback(function (\CrazyGoat\Proto\Pdpb\ScanRegionsRequest $req): bool {
                    // EncodeBytes("end")   = 656e640000000000fa,
                    // EncodeBytes("start") = 7374617274000000fc.
                    $this->assertSame('656e640000000000fa', bin2hex($req->getStartKey()));
                    $this->assertSame('7374617274000000fc', bin2hex($req->getEndKey()));
                    return true;
                }),
                $this->anything(),
            )
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379', codec: $codec);
        $client->scanRegions('end', 'start');
    }

    public function testScanRegionsDecodesBoundariesInTxnMode(): void
    {
        // EncodeBytes("m") = 6d00000000000000f8.
        $region = $this->makeRegion((string) hex2bin('6d00000000000000f8'), '');
        $header = new ResponseHeader();
        $header->setClusterId(100);
        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$region]);
        $response->setLeaders([$this->makePeer(1, 1)]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', codec: new CodecV1(Mode::Txn));
        $result = $client->scanRegions('', '');

        $this->assertCount(1, $result);
        $this->assertSame('m', $result[0]->startKey);
        // Unbounded end survives unchanged.
        $this->assertSame('', $result[0]->endKey);
    }

    public function testScanRegionsDecodesEveryBoundaryAcrossMultipleRegionsInTxnMode(): void
    {
        // Three regions covering the whole keyspace: an unbounded start, two
        // internal split boundaries (m, z) and an unbounded end. PD reports
        // boundaries MCE-encoded; every internal boundary must come back as
        // the hard-coded user key while unbounded boundaries stay empty.
        // EncodeBytes("m") = 6d00000000000000f8,
        // EncodeBytes("z") = 7a00000000000000f8.
        $encodedM = (string) hex2bin('6d00000000000000f8');
        $encodedZ = (string) hex2bin('7a00000000000000f8');

        $region1 = $this->makeRegion('', $encodedM);
        $region1->setId(1);
        $region2 = $this->makeRegion($encodedM, $encodedZ);
        $region2->setId(2);
        $region3 = $this->makeRegion($encodedZ, '');
        $region3->setId(3);

        $header = new ResponseHeader();
        $header->setClusterId(100);
        $response = new \CrazyGoat\Proto\Pdpb\ScanRegionsResponse();
        $response->setHeader($header);
        $response->setRegionMetas([$region1, $region2, $region3]);
        $response->setLeaders([
            $this->makePeer(1, 1),
            $this->makePeer(2, 2),
            $this->makePeer(3, 3),
        ]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'ScanRegions' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', codec: new CodecV1(Mode::Txn));
        $result = $client->scanRegions('', '');

        $this->assertCount(3, $result);
        $this->assertSame('', $result[0]->startKey);
        $this->assertSame('m', $result[0]->endKey);
        $this->assertSame('m', $result[1]->startKey);
        $this->assertSame('z', $result[1]->endKey);
        $this->assertSame('z', $result[2]->startKey);
        $this->assertSame('', $result[2]->endKey);
    }

    public function testCreateWiresCodecModeIntoPdClient(): void
    {
        // Both public factories must build their codec with the right mode:
        // TxnKvClient -> Mode::Txn (MCE-encoded PD region lookups),
        // RawKvClient -> Mode::Raw (byte-for-byte passthrough). Probe the
        // codec the PdClient actually received rather than asserting on the
        // private field value in isolation: EncodeBytes("m") =
        // 6d00000000000000f8 must come out of the TxnKv wiring and the raw
        // key out of the RawKv wiring (issue #415, GAP-01).
        $txnCodec = $this->codecOf(TxnKvClient::create(['pd:2379']));
        $rawCodec = $this->codecOf(RawKvClient::create(['pd:2379']));

        $this->assertSame('6d00000000000000f8', bin2hex($txnCodec->encodeRegionKey('m')));
        $this->assertSame('m', $rawCodec->encodeRegionKey('m'));
    }

    private function codecOf(object $client): CodecInterface
    {
        $pdClient = (new \ReflectionProperty($client, 'pdClient'))->getValue($client);
        if (!$pdClient instanceof PdClient) {
            throw new \LogicException('Expected create() to wire a PdClient');
        }

        $codec = (new \ReflectionProperty(PdClient::class, 'codec'))->getValue($pdClient);
        if (!$codec instanceof CodecInterface) {
            throw new \LogicException('Expected PdClient to carry a CodecInterface');
        }

        return $codec;
    }

    // ========================================================================
    //  getStore tests
    // ========================================================================

    public function testGetStoreReturnsStoreFromCache(): void
    {
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');

        $cache = $this->createMock(\CrazyGoat\TiKV\Client\Cache\StoreCacheInterface::class);
        $cache->expects($this->once())->method('get')->with(1)->willReturn($store);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('call');

        $client = new PdClient($grpc, 'pd:2379', new NullLogger(), $cache);
        $result = $client->getStore(1);

        $this->assertSame($store, $result);
    }

    public function testGetStoreFetchesFromGrpcOnCacheMiss(): void
    {
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');

        $cache = $this->createMock(\CrazyGoat\TiKV\Client\Cache\StoreCacheInterface::class);
        $cache->expects($this->once())->method('get')->with(1)->willReturn(null);
        $cache->expects($this->once())->method('put')->with($store);

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetStoreResponse();
        $response->setHeader($header);
        $response->setStore($store);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetStore' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', new NullLogger(), $cache);
        $result = $client->getStore(1);

        $this->assertSame($store, $result);
    }

    public function testGetStoreWithoutCacheStillFetches(): void
    {
        $store = new Store();
        $store->setId(1);
        $store->setAddress('tikv1:20160');

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetStoreResponse();
        $response->setHeader($header);
        $response->setStore($store);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetStore' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getStore(1);

        $this->assertSame($store, $result);
    }

    public function testGetStoreReturnsNullWhenStoreNotInResponse(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetStoreResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetStore' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getStore(99);

        $this->assertNull($result);
    }

    public function testGetStoreDoesNotCacheWhenStoreIsNull(): void
    {
        $cache = $this->createMock(\CrazyGoat\TiKV\Client\Cache\StoreCacheInterface::class);
        $cache->expects($this->once())->method('get')->with(1)->willReturn(null);
        $cache->expects($this->never())->method('put');

        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetStoreResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetStore' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', new NullLogger(), $cache);
        $result = $client->getStore(1);

        $this->assertNull($result);
    }

    // ========================================================================
    //  getAllStores tests
    // ========================================================================

    public function testGetAllStoresReturnsEveryStoreFromPd(): void
    {
        $stores = [
            $this->makeStore(1, 'tikv1:20160'),
            $this->makeStore(2, 'tikv2:20160'),
            $this->makeStore(3, 'tikv3:20160'),
        ];

        $response = new GetAllStoresResponse();
        $response->setHeader($this->makeResponseHeader());
        $response->setStores($stores);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                'pd:2379',
                'pdpb.PD',
                'GetAllStores',
                $this->callback(function (GetAllStoresRequest $request): bool {
                    // Tombstones are excluded by PD, not by the client, so the
                    // request must ask for that exclusion (issue #347).
                    $this->assertTrue($request->getExcludeTombstoneStores());
                    return true;
                }),
                GetAllStoresResponse::class,
            )
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getAllStores();

        $this->assertCount(3, $result);
        $this->assertSame([1, 2, 3], array_map(
            static fn(Store $store): int => (int) $store->getId(),
            $result,
        ));
        $this->assertSame(
            ['tikv1:20160', 'tikv2:20160', 'tikv3:20160'],
            array_map(static fn(Store $store): string => $store->getAddress(), $result),
        );
    }

    public function testGetAllStoresReturnsEmptyArrayWhenPdHasNoStores(): void
    {
        $response = new GetAllStoresResponse();
        $response->setHeader($this->makeResponseHeader());

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetAllStores' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');

        $this->assertSame([], $client->getAllStores());
    }

    public function testGetAllStoresIncludesTombstoneStores(): void
    {
        // The client asks PD to exclude tombstone stores and returns whatever
        // PD sends. A tombstone that still arrives is passed through rather
        // than filtered here, so the exclusion is PD-side only and a caller
        // that acts on the list (SstIngestor switches every returned store
        // into import mode) must not assume a second client-side filter.
        $tombstone = $this->makeStore(3, 'tikv3:20160', StoreState::Tombstone);

        $response = new GetAllStoresResponse();
        $response->setHeader($this->makeResponseHeader());
        $response->setStores([$this->makeStore(1, 'tikv1:20160'), $tombstone]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetAllStores' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getAllStores();

        $this->assertCount(2, $result);
        $this->assertSame($tombstone, $result[1]);
        $this->assertSame(StoreState::Tombstone, $result[1]->getState());
    }

    public function testGetAllStoresIncludesOfflineStores(): void
    {
        // exclude_tombstone_stores covers tombstone stores only: an offline
        // store is still returned, and pinning it keeps the request flag from
        // being widened into "only Up stores" unnoticed.
        $offline = $this->makeStore(2, 'tikv2:20160', StoreState::Offline);

        $response = new GetAllStoresResponse();
        $response->setHeader($this->makeResponseHeader());
        $response->setStores([$this->makeStore(1, 'tikv1:20160'), $offline]);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetAllStores' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getAllStores();

        $this->assertCount(2, $result);
        $this->assertSame($offline, $result[1]);
        $this->assertSame(StoreState::Offline, $result[1]->getState());
    }

    public function testGetAllStoresPropagatesPdHeaderError(): void
    {
        // A header error arrives with a gRPC OK status and an empty payload.
        // Returning that payload as an empty list would let SstIngestor report
        // a successful ingest that touched no store, so the error must surface
        // instead of being read as "no stores" (issue #347).
        $error = new Error();
        $error->setType(ErrorType::NOT_BOOTSTRAPPED);
        $error->setMessage('cluster is not bootstrapped');

        $header = $this->makeResponseHeader();
        $header->setError($error);

        $response = new GetAllStoresResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetAllStores' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');

        try {
            $client->getAllStores();
            self::fail('expected a PdException instead of an empty store list');
        } catch (PdException $e) {
            $this->assertSame('GetAllStores', $e->method);
            $this->assertSame(ErrorType::NOT_BOOTSTRAPPED, $e->errorType);
            $this->assertStringContainsString('cluster is not bootstrapped', $e->getMessage());
        }
    }

    private function makeStore(int $id, string $address, int $state = StoreState::Up): Store
    {
        $store = new Store();
        $store->setId($id);
        $store->setAddress($address);
        $store->setState($state);

        return $store;
    }

    private function makeResponseHeader(): ResponseHeader
    {
        $header = new ResponseHeader();
        $header->setClusterId(100);

        return $header;
    }

    // ========================================================================
    //  cluster-id mismatch parsing (indirect via callWithClusterIdRetry)
    // ========================================================================

    public function testNonMismatchErrorDoesNotRetry(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => throw new GrpcException('Some other PD error', 2), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $client = new PdClient($grpc, 'pd:2379');

        $this->expectException(GrpcException::class);
        $this->expectExceptionMessage('Some other PD error');

        $client->getRegion('key');
    }

    public function testClusterIdMismatchWithDifferentValuesParsed(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(555);

        $region = new Region();
        $region->setId(10);
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(function () use ($response): Message {
                static $callCount = 0;
                $callCount++;
                if ($callCount === 1) {
                    throw new GrpcException('mismatch cluster id, need 555 but got 0', 2);
                }
                return $response;
            });

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getRegion('key');

        $this->assertSame(10, $result->regionId);
        $this->assertSame(555, $client->getClusterId());
    }

    // ========================================================================
    //  expectedClusterId (issue #308, SEC-05)
    // ========================================================================

    public function testExpectedClusterIdAcceptsMatchingHeaderId(): void
    {
        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);
        $result = $client->getRegion('key');

        $this->assertSame(1, $result->regionId);
        $this->assertSame(12345, $client->getClusterId());
    }

    public function testExpectedClusterIdRejectsMismatchingHeaderId(): void
    {
        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 999);

        try {
            $client->getRegion('key');
            $this->fail('Expected TiKvException for a mismatching header cluster ID');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 999, server reported 12345',
                $e->getMessage(),
            );
        }

        // The server-reported ID must not be adopted.
        $this->assertNull($client->getClusterId());
    }

    public function testExpectedClusterIdRejectsMismatchingErrorStringId(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => throw new GrpcException('mismatch cluster id, need 999 but got 0', 2), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);

        try {
            $client->getRegion('key');
            $this->fail('Expected TiKvException for a mismatching error-string cluster ID');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 12345, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertNull($client->getClusterId());
    }

    public function testExpectedClusterIdRejectsHeaderlessResponse(): void
    {
        $response = new GetRegionResponse();
        $response->setRegion($this->makeRegion('', ''));
        $response->setLeader($this->makePeer(1, 1));

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);

        try {
            $client->getRegion('key');
            $this->fail('Expected TiKvException for a response without a cluster-ID header');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID missing: expected 12345, response carried none',
                $e->getMessage(),
            );
        }

        $this->assertNull($client->getClusterId());
    }

    public function testEstablishedClusterIdCannotBeOverwrittenByErrorString(): void
    {
        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(function () use ($response): Message {
                static $callCount = 0;
                $callCount++;
                if ($callCount === 1) {
                    return $response;
                }

                throw new GrpcException('mismatch cluster id, need 999 but got 0', 2);
            });

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key1');
        $this->assertSame(12345, $client->getClusterId());

        try {
            $client->getRegion('key2');
            $this->fail('Expected TiKvException for an error-string overwrite');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: established 12345, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertSame(12345, $client->getClusterId());
    }

    public function testExpectedClusterIdIsCheckedOnLaterResponseHeaders(): void
    {
        $matching = $this->makeGetRegionResponse();

        $mismatchingHeader = new ResponseHeader();
        $mismatchingHeader->setClusterId(999);
        $mismatching = new GetRegionResponse();
        $mismatching->setHeader($mismatchingHeader);
        $mismatching->setRegion($matching->getRegion());
        $mismatching->setLeader($matching->getLeader());

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($matching, $mismatching);

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);
        $client->getRegion('key1');
        $this->assertSame(12345, $client->getClusterId());

        try {
            $client->getRegion('key2');
            $this->fail('Expected TiKvException for a later mismatching header');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 12345, server reported 999',
                $e->getMessage(),
            );
        }
    }

    public function testSetClusterIdRejectsValueThatDiffersFromExpected(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('Cluster ID mismatch: expected 12345, server reported 999');

        $client->setClusterId(999);
    }

    public function testExpectedClusterIdRejectsZero(): void
    {
        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('expectedClusterId must be greater than 0, got 0');

        new PdClient($this->createMock(GrpcClientInterface::class), 'pd:2379', expectedClusterId: 0);
    }

    public function testExpectedClusterIdRejectsNegative(): void
    {
        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('expectedClusterId must be greater than 0, got -1');

        new PdClient($this->createMock(GrpcClientInterface::class), 'pd:2379', expectedClusterId: -1);
    }

    // ------------------------------------------------------------------------
    //  uint64 IDs above PHP_INT_MAX (issue #818)
    // ------------------------------------------------------------------------

    public function testExpectedClusterIdAcceptsUint64AbovePhpIntMax(): void
    {
        // The pure-PHP decoder returns 2^63 as PHP_INT_MIN; the guard must
        // normalise it to the unsigned decimal form before comparing.
        $response = $this->makeGetRegionResponseWithRawClusterId(str_repeat("\x80", 9) . "\x01");

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'GetRegion' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $client = new PdClient(
            $grpc,
            'pd:2379',
            expectedClusterId: '9223372036854775808',
        );
        $result = $client->getRegion('key');

        $this->assertSame(1, $result->regionId);
        $this->assertSame('9223372036854775808', $client->getClusterId());
    }

    public function testExpectedClusterIdAcceptsMaxUint64(): void
    {
        // 2^64-1 decodes to -1 in the pure-PHP runtime.
        $response = $this->makeGetRegionResponseWithRawClusterId(str_repeat("\xff", 9) . "\x01");

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'GetRegion' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $client = new PdClient(
            $grpc,
            'pd:2379',
            expectedClusterId: '18446744073709551615',
        );
        $client->getRegion('key');

        $this->assertSame('18446744073709551615', $client->getClusterId());
    }

    public function testMismatchingUint64AbovePhpIntMaxFailsClosed(): void
    {
        // The response carries 2^64-1; the configured ID names 2^63, so the
        // client must refuse and report both values unsigned rather than as
        // negative ints.
        $response = $this->makeGetRegionResponseWithRawClusterId(str_repeat("\xff", 9) . "\x01");

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'GetRegion' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $client = new PdClient(
            $grpc,
            'pd:2379',
            expectedClusterId: '9223372036854775808',
        );

        try {
            $client->getRegion('key');
            $this->fail('Expected TiKvException for a mismatching out-of-range cluster ID');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 9223372036854775808, '
                . 'server reported 18446744073709551615',
                $e->getMessage(),
            );
        }

        $this->assertNull($client->getClusterId());
    }

    public function testOutOfRangeClusterIdIsSentBackAsUint64RequestHeader(): void
    {
        // GPBUtil::checkUint64() clamps a numeric string above PHP_INT_MAX via
        // intval(); the client must instead send the two's-complement int so
        // the encoder emits the correct uint64 varint (issue #818).
        $response = $this->makeGetRegionResponseWithRawClusterId(str_repeat("\xff", 9) . "\x01");

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'GetRegion' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: '18446744073709551615');
        $client->getRegion('key');

        $header = (new \ReflectionMethod(PdClient::class, 'createHeader'))->invoke($client);
        $this->assertInstanceOf(RequestHeader::class, $header);
        $this->assertSame(
            '08' . str_repeat('ff', 9) . '01',
            bin2hex($header->serializeToString()),
        );
    }

    public function testSetClusterIdAcceptsCanonicalStringAbovePhpIntMax(): void
    {
        $client = new PdClient($this->createMock(GrpcClientInterface::class), 'pd:2379');

        $client->setClusterId('18446744073709551615');

        $this->assertSame('18446744073709551615', $client->getClusterId());
    }

    // ========================================================================
    //  learnClusterId tests (indirect via getRegion)
    // ========================================================================

    public function testLaterResponseHeaderWithDifferentClusterIdThrows(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(1);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $header1 = new ResponseHeader();
        $header1->setClusterId(100);

        $response1 = new GetRegionResponse();
        $response1->setHeader($header1);
        $response1->setRegion($region);
        $response1->setLeader($leader);

        $header2 = new ResponseHeader();
        $header2->setClusterId(999);

        $response2 = new GetRegionResponse();
        $response2->setHeader($header2);
        $response2->setRegion($region);
        $response2->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($response1, $response2);

        $client = new PdClient($grpc, 'pd:2379');

        $client->getRegion('key1');
        $this->assertSame(100, $client->getClusterId());

        try {
            $client->getRegion('key2');
            $this->fail('Expected TiKvException for a later response from another cluster');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: established 100, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertSame(100, $client->getClusterId());
    }

    public function testLaterResponseHeaderWithSameClusterIdIsAccepted(): void
    {
        $response = $this->makeGetRegionResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key1');
        $client->getRegion('key2');

        $this->assertSame(12345, $client->getClusterId());
    }

    public function testHeaderClusterIdZeroIsNotLearned(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(0);

        $response = $this->makeGetRegionResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key');

        $this->assertNull($client->getClusterId());
    }

    public function testHeaderClusterIdZeroAfterLearningKeepsEstablishedId(): void
    {
        $learned = $this->makeGetRegionResponse();

        $zeroHeader = new ResponseHeader();
        $zeroHeader->setClusterId(0);
        $zero = $this->makeGetRegionResponse();
        $zero->setHeader($zeroHeader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($learned, $zero);

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key1');
        $this->assertSame(12345, $client->getClusterId());

        // A header reporting 0 means "not reported", not a different cluster:
        // it must neither clear nor replace the established ID.
        $client->getRegion('key2');
        $this->assertSame(12345, $client->getClusterId());
    }

    public function testSetClusterIdRejectsZero(): void
    {
        $client = new PdClient($this->createMock(GrpcClientInterface::class), 'pd:2379');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('clusterId must be greater than 0, got 0');

        $client->setClusterId(0);
    }

    public function testSetClusterIdRejectsNegative(): void
    {
        $client = new PdClient($this->createMock(GrpcClientInterface::class), 'pd:2379');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('clusterId must be greater than 0, got -1');

        $client->setClusterId(-1);
    }

    public function testSetClusterIdRejectsDifferentEstablishedId(): void
    {
        $client = new PdClient($this->createMock(GrpcClientInterface::class), 'pd:2379');
        $client->setClusterId(100);

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('Cluster ID mismatch: established 100, server reported 999');

        $client->setClusterId(999);
    }

    public function testLearnClusterIdWithResponseWithoutHeader(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(1);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $response = new GetRegionResponse();
        $response->setRegion($region);
        $response->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key');

        $this->assertNull($client->getClusterId());
    }

    // ========================================================================
    //  createHeader tests (indirect via getRegion — cluster ID in header)
    // ========================================================================

    public function testCreateHeaderSendsClusterIdZeroBeforeLearning(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(1);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $header = new ResponseHeader();
        $header->setClusterId(42);

        $response = new GetRegionResponse();
        $response->setHeader($header);
        $response->setRegion($region);
        $response->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                'GetRegion',
                $this->callback(function (\CrazyGoat\Proto\Pdpb\GetRegionRequest $req): bool {
                    $hdr = $req->getHeader();
                    $this->assertNotNull($hdr);
                    /** @var \CrazyGoat\Proto\Pdpb\RequestHeader $hdr */
                    $this->assertSame(0, $hdr->getClusterId());
                    return true;
                }),
                $this->anything(),
            )
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key');
    }

    public function testCreateHeaderSendsLearnedClusterIdAfterFirstCall(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(1);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $header1 = new ResponseHeader();
        $header1->setClusterId(77);

        $response1 = new GetRegionResponse();
        $response1->setHeader($header1);
        $response1->setRegion($region);
        $response1->setLeader($leader);

        $response2 = new GetRegionResponse();
        $response2->setHeader($header1);
        $response2->setRegion($region);
        $response2->setLeader($leader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->with(
                $this->anything(),
                $this->anything(),
                $this->anything(),
                $this->callback(function (\CrazyGoat\Proto\Pdpb\GetRegionRequest $req): bool {
                    static $callNum = 0;
                    $callNum++;
                    $hdr = $req->getHeader();
                    $this->assertNotNull($hdr);
                    /** @var \CrazyGoat\Proto\Pdpb\RequestHeader $hdr */
                    if ($callNum === 1) {
                        $this->assertSame(0, $hdr->getClusterId());
                    } else {
                        $this->assertSame(77, $hdr->getClusterId());
                    }
                    return true;
                }),
            )
            ->willReturnOnConsecutiveCalls($response1, $response2);

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key1');
        $client->getRegion('key2');
    }

    public function testGetTimestampReturnsMonotonicTimestamp(): void
    {
        $ts = new \CrazyGoat\Proto\Pdpb\Timestamp();
        $ts->setPhysical(1715000000000);
        $ts->setLogical(10);

        $tsoResponse = new \CrazyGoat\Proto\Pdpb\TsoResponse();
        $tsoResponse->setTimestamp($ts);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => $tsoResponse,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $result = $client->getTimestamp();

        $expected = (1715000000000 << 18) | 10;
        $this->assertSame($expected, $result);
    }

    public function testGetTimestampAfterClusterIdLearned(): void
    {
        $epoch = new RegionEpoch();
        $epoch->setConfVer(1);
        $epoch->setVersion(1);

        $region = new Region();
        $region->setId(1);
        $region->setRegionEpoch($epoch);

        $leader = new Peer();
        $leader->setId(1);
        $leader->setStoreId(1);

        $getRegionHeader = new ResponseHeader();
        $getRegionHeader->setClusterId(200);

        $getRegionResponse = new GetRegionResponse();
        $getRegionResponse->setHeader($getRegionHeader);
        $getRegionResponse->setRegion($region);
        $getRegionResponse->setLeader($leader);

        $ts = new \CrazyGoat\Proto\Pdpb\Timestamp();
        $ts->setPhysical(1715000000000);
        $ts->setLogical(1);

        $tsoResponse = new \CrazyGoat\Proto\Pdpb\TsoResponse();
        $tsoResponse->setTimestamp($ts);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetRegion' => $getRegionResponse,
                'Tso' => $tsoResponse,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $client = new PdClient($grpc, 'pd:2379');
        $client->getRegion('key');
        $result = $client->getTimestamp();

        $expected = (1715000000000 << 18) | 1;
        $this->assertSame($expected, $result);
    }

    /**
     * Issue #902: dropping the client must free it by refcount alone.
     * The stored ClusterIdGuard used to close a
     * PdClient -&gt; guard -&gt; $this-bound-closure cycle, and the lazily
     * built TimestampOracle closed a second one through its callbacks;
     * both needed gc_collect_cycles(). The oracle is forced into
     * existence here so its leg of the cycle is pinned too.
     */
    public function testClientIsReclaimedWithoutCycleGc(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new PdClient($grpc, 'pd:2379');
        $reference = \WeakReference::create($client);

        $oracleMethod = new \ReflectionMethod($client, 'oracle');
        $oracle = $oracleMethod->invoke($client);

        unset($client);

        self::assertNull(
            $reference->get(),
            'dropping the client must free it without gc_collect_cycles()',
        );

        unset($oracle);
    }
}
