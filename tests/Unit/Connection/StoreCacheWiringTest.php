<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Connection;

use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\Proto\Pdpb\GetStoreResponse;
use CrazyGoat\Proto\Pdpb\ResponseHeader;
use CrazyGoat\TiKV\Client\Cache\RegionCache;
use CrazyGoat\TiKV\Client\Cache\StoreCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClient;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use CrazyGoat\TiKV\Client\RawKv\RawKvCrud;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\TxnKv\TxnKvClient;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use ReflectionProperty;

/**
 * Issue #854: the PD client owns the store-address cache and invalidation
 * delegates to PdClientInterface::invalidateStore(). The factory paths and
 * hand-built paths must both drop the PD client's cached entry; a
 * resolver-local cache instance (the pre-#854 wiring) could silently miss
 * the cache the PD client actually reads.
 */
class StoreCacheWiringTest extends TestCase
{
    private function property(object $object, string $name): mixed
    {
        return (new ReflectionProperty($object, $name))->getValue($object);
    }

    private function store(int $id = 1): Store
    {
        $store = new Store();
        $store->setId($id);
        $store->setAddress('tikv1:20160');

        return $store;
    }

    /**
     * @param array<string, mixed> $options
     */
    private function assertResolverDropsPdClientEntry(object $client, ?object $resolverOwner, string $resolverProperty): void
    {
        $pdClient = $this->property($client, 'pdClient');
        self::assertInstanceOf(PdClient::class, $pdClient);

        $storeCache = $this->property($pdClient, 'storeCache');
        self::assertInstanceOf(StoreCacheInterface::class, $storeCache);
        $storeCache->put($this->store());

        $resolver = $this->property($resolverOwner ?? $client, $resolverProperty);
        self::assertInstanceOf(RegionResolver::class, $resolver);

        $resolver->invalidateStore(1, 'store_not_match');

        self::assertNull($storeCache->get(1), 'invalidation must reach the cache PdClient reads');
    }

    public function testRawKvFactoryResolverInvalidatesThePdClientCache(): void
    {
        $client = RawKvClient::create(
            ['pd:2379'],
            options: ['grpcClient' => $this->createMock(GrpcClientInterface::class)],
        );

        // RawKvClient does not retain the resolver itself: its CRUD component
        // is built with the resolver the constructor created.
        $crud = $this->property($client, 'crud');
        self::assertInstanceOf(RawKvCrud::class, $crud);
        $this->assertResolverDropsPdClientEntry($client, $crud, 'regionResolver');
    }

    public function testTxnKvFactoryResolverInvalidatesThePdClientCache(): void
    {
        $client = TxnKvClient::create(
            ['pd:2379'],
            options: [
                'grpcClient' => $this->createMock(GrpcClientInterface::class),
                'gcSafePointValidation' => false,
            ],
        );

        $this->assertResolverDropsPdClientEntry($client, null, 'regionResolver');
    }

    /**
     * Issue #854 DoD: a hand-built resolver (no cache wiring at all) must
     * not silently skip invalidation — the next getStore() asks PD again.
     */
    public function testHandBuiltResolverInvalidationMakesNextGetStoreAskPdAgain(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(100);

        $response = new GetStoreResponse();
        $response->setHeader($header);
        $response->setStore($this->store());

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))->method('call')->willReturnCallback(
            fn(string $addr, string $service, string $method): object => match ($method) {
                'GetStore' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            },
        );

        $pdClient = new PdClient($grpc, 'pd:2379', new NullLogger());
        $resolver = new RegionResolver($pdClient, new RegionCache());

        // Cached after the first lookup: no second RPC.
        $pdClient->getStore(1);
        $pdClient->getStore(1);

        $resolver->invalidateStore(1, 'store_not_match');

        // The entry is gone, so this lookup goes back to PD.
        self::assertSame('tikv1:20160', $pdClient->getStore(1)?->getAddress());
        self::assertFalse($pdClient->invalidateStore(99));
    }
}
