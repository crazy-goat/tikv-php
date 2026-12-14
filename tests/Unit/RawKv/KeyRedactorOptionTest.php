<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\RawKv;

use CrazyGoat\TiKV\Client\Cache\RegionCache;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\TxnKv\TxnKvClient;
use CrazyGoat\TiKV\Tests\Unit\Support\SpyKeyRedactor;
use PHPUnit\Framework\TestCase;

/**
 * Issue #811: both clients accept a per-client redactor — through the
 * constructor and through options['keyRedactor'] of create() — and the
 * components they build redact through that instance, not through the
 * process-global one.
 */
class KeyRedactorOptionTest extends TestCase
{
    public function testRawKvClientRedactsRegionErrorsThroughTheInjectedInstance(): void
    {
        $spy = new SpyKeyRedactor();
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getRegion')->willReturn(new RegionInfo(
            regionId: 42,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: 'k1',
            endKey: 'k2',
        ));

        $client = new RawKvClient(
            $pdClient,
            $this->createMock(GrpcClientInterface::class),
            new RegionCache(keyRedactor: $spy),
            keyRedactor: $spy,
        );

        try {
            $client->get('zzz');
            self::fail('Expected a TiKvException for a key outside the returned region');
        } catch (TiKvException $e) {
            // The resolver's message carries the spy's rendering, never
            // the raw key after "key ".
            self::assertStringContainsString('redacted(zzz)', $e->getMessage());
            self::assertStringNotContainsString('key zzz', $e->getMessage());
        }
        self::assertContains('zzz', $spy->keys);
    }

    public function testRawKvCreateRejectsANonRedactorOption(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/keyRedactor/');

        RawKvClient::create(['127.0.0.1:2379'], options: ['keyRedactor' => 'nope']);
    }

    public function testTxnKvCreateRejectsANonRedactorOption(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/keyRedactor/');

        TxnKvClient::create(['127.0.0.1:2379'], options: ['keyRedactor' => 'nope']);
    }
}
