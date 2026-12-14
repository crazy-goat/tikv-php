<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Region;

use CrazyGoat\TiKV\Client\Cache\RegionCache;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Region\RegionGrouper;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Tests\Unit\Support\SpyKeyRedactor;
use PHPUnit\Framework\TestCase;

/**
 * Issue #811: the grouping helpers redact the unresolvable key through
 * the caller's redactor, not the process-global one.
 */
final class RegionGrouperTest extends TestCase
{
    public function testResolvedRegionRedactsThroughTheCallersInstance(): void
    {
        $spy = new SpyKeyRedactor();

        try {
            RegionGrouper::resolvedRegion([], 'k1', $spy);
            self::fail('Expected a TiKvException for a key without a region');
        } catch (TiKvException $e) {
            self::assertStringContainsString('redacted(k1)', $e->getMessage());
        }
        self::assertSame(['k1'], $spy->keys);
    }

    public function testGroupKeysByRegionBatchRedactsThroughTheClientInstance(): void
    {
        // Production shape: one instance serves resolver and grouper; an
        // unresolvable key surfaces redacted by that instance.
        $spy = new SpyKeyRedactor();
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('scanRegions')->willReturn([]);
        $resolver = new RegionResolver($pdClient, new RegionCache(keyRedactor: $spy), keyRedactor: $spy);

        try {
            RegionGrouper::groupKeysByRegionBatch(['k1'], $resolver, keyRedactor: $spy);
            self::fail('Expected a TiKvException for an unresolvable key');
        } catch (TiKvException $e) {
            self::assertStringContainsString('redacted(k1)', $e->getMessage());
            self::assertStringNotContainsString('key k1;', $e->getMessage());
        }
        self::assertContains('k1', $spy->keys);
    }
}
