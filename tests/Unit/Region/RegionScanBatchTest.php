<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Region;

use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionScanBatch;
use PHPUnit\Framework\TestCase;

/**
 * The batch helpers of {@see RegionScanBatch}.
 *
 * A scan loads its regions in bounded batches, so a split or merge
 * between two batches can make a later region overlap the part of the
 * range the previous batch already read. The forward and reverse paths
 * clip segments at their cursors (issue #673) instead of receiving
 * doctored RegionInfo copies; this class only drops regions that lie
 * entirely below the cursor.
 */
final class RegionScanBatchTest extends TestCase
{
    private function region(string $startKey, string $endKey): RegionInfo
    {
        return new RegionInfo(
            regionId: 7,
            leaderPeerId: 1,
            leaderStoreId: 1,
            epochConfVer: 1,
            epochVersion: 1,
            startKey: $startKey,
            endKey: $endKey,
        );
    }

    public function testForRowBudgetNeverRequestsFewerThanTheFloor(): void
    {
        // Issue #674: the floor is four regions, so even a degenerate
        // budget asks for a small batch instead of one region per call.
        $this->assertSame(4, RegionScanBatch::forRowBudget(0));
        $this->assertSame(4, RegionScanBatch::forRowBudget(-5));
        $this->assertSame(4, RegionScanBatch::forRowBudget(1));
        $this->assertSame(4, RegionScanBatch::forRowBudget(3));
        $this->assertSame(5, RegionScanBatch::forRowBudget(5));
    }

    public function testForRowBudgetIsCappedAtTheBatchCeiling(): void
    {
        $this->assertSame(5, RegionScanBatch::forRowBudget(5));
        $this->assertSame(RegionScanBatch::MAX_REGIONS, RegionScanBatch::forRowBudget(RegionScanBatch::MAX_REGIONS));
        $this->assertSame(RegionScanBatch::MAX_REGIONS, RegionScanBatch::forRowBudget(10_000));
    }

    public function testDropFullyBelowCursorDropsARegionThatEndsAtTheCursor(): void
    {
        $below = $this->region('a', 'm');
        $above = $this->region('m', 'z');

        $kept = RegionScanBatch::dropFullyBelowCursor([$below, $above], 'm');

        $this->assertSame([$above], $kept);
    }

    public function testDropFullyBelowCursorKeepsAMergedRegionWithItsRealBounds(): void
    {
        // Issue #673: the region a merge produced starts below the cursor
        // and ends above it. It is kept as the very same instance — the
        // call site clips its segment instead of reading a doctored copy.
        $merged = $this->region('a', 'z');

        $kept = RegionScanBatch::dropFullyBelowCursor([$merged], 'm');

        $this->assertSame([$merged], $kept);
        $this->assertSame('a', $kept[0]->startKey);
    }

    public function testDropFullyBelowCursorKeepsAnUnboundedRegion(): void
    {
        $region = $this->region('a', '');

        $this->assertSame([$region], RegionScanBatch::dropFullyBelowCursor([$region], 'm'));
    }
}
