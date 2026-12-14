<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Region;

use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Util\KeyOrder;

/**
 * How many regions a scan asks PD for in one `ScanRegions` call (issue #282).
 *
 * A scan used to ask PD for **every** region covering the requested range
 * (`limit = 0`), even though the scan itself is capped at a few thousand
 * rows and normally stops after the first region or two. On a large cluster
 * that answer is tens of megabytes of `metapb.Region` — more than a gRPC
 * receive limit admits — and it is paid for a query that reads a single
 * region.
 *
 * The client therefore asks for a bounded number of regions and loads the
 * next batch only when the scan actually consumes the current one. The
 * bound is shared by the RawKV and the TxnKV scanners so the two paths
 * cannot drift apart.
 */
final class RegionScanBatch
{
    /**
     * Maximum number of regions requested per PD `ScanRegions` call.
     *
     * Batch resolution (`RegionResolver`) pages the same RPC at 128
     * because it consumes the whole envelope it asks for; a scan stops
     * at its row budget and would never read most of a 128-region page,
     * so the scan paths keep the smaller bound (issue #675, see
     * docs/helpers/decisions.md).
     *
     * A region that contributes to a scan holds at least one row, so a scan
     * never needs more regions than it has rows left to return. The value
     * is a ceiling for the wide scans that do span many regions: it keeps a
     * PD response in the tens of kilobytes instead of the tens of megabytes
     * an unlimited request answers with.
     */
    public const MAX_REGIONS = 32;

    /**
     * The number of regions to request for a scan that may still return
     * $rowBudget rows.
     *
     * The row budget bounds the request from above (a scan cannot use more
     * regions than it has rows left to return), with one correction: a
     * floor of four regions bounds it from below (issue #674). A
     * `limit = 1` scan over a long run of **empty** regions would
     * otherwise pay one PD round trip per region — the pre-#282 cost
     * shape in miniature. Asking for four regions costs a slightly wider
     * PD response on the narrow-scan fast path and quarters that worst
     * case.
     */
    public static function forRowBudget(int $rowBudget): int
    {
        return max(4, min($rowBudget, self::MAX_REGIONS));
    }

    /**
     * Drop the regions of a batch that lie entirely below the cursor the
     * batch was fetched at (issue #673).
     *
     * A region that ends at or below the cursor overlaps only range the
     * previous batch already covered, so it contributes nothing. A region
     * that starts below the cursor but ends above it — the region a
     * **merge** produced after the previous batch was enumerated — is kept
     * with its real bounds; the call site clips its segment to the cursor,
     * so the part below the cursor is not read a second time. No method in
     * this class doctores a RegionInfo copy any more: every RegionInfo
     * that leaves a batch describes a range the cluster has.
     *
     * @param list<RegionInfo> $regions
     * @return list<RegionInfo>
     */
    public static function dropFullyBelowCursor(array $regions, string $cursor): array
    {
        $kept = [];
        foreach ($regions as $region) {
            if ($region->endKey !== '' && KeyOrder::lte($region->endKey, $cursor)) {
                continue;
            }
            $kept[] = $region;
        }

        return $kept;
    }
}
