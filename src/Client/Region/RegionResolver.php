<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Region;

use Closure;
use CrazyGoat\Proto\Errorpb\EpochNotMatch;
use CrazyGoat\Proto\Metapb\Peer;
use CrazyGoat\Proto\Metapb\Region;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Cache\StoreHealthTracker;
use CrazyGoat\TiKV\Client\Codec\CodecInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\InvalidStoreAddressException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Exception\StoreNotFoundException;
use CrazyGoat\TiKV\Client\Exception\StoreUnavailableException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Observability\MetricsInterface;
use CrazyGoat\TiKV\Client\Observability\NoOpMetrics;
use CrazyGoat\TiKV\Client\RawKv\Dto\RegionInfoMapper;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Retry\ErrorKind;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

final readonly class RegionResolver
{
    /**
     * Per-store circuit-breaker state shared by every retry executor that
     * routes through this resolver (issue #424, GAP-10).
     */
    private StoreHealthTracker $storeHealth;

    /**
     * Address-to-store index used to attribute a transport failure to the
     * store the failing RPC actually targeted (issue #424).
     */
    private StoreAddressIndex $storeAddresses;

    /**
     * Host names that grpc-core interprets as URI schemes when they appear
     * as the host part of a channel target (unix:20160 is a socket target,
     * not a host "unix" on port 20160). Rejected case-insensitively for
     * every PD-supplied address, independent of the host policy.
     *
     * @var array<string, true>
     */
    private const RESERVED_SCHEME_HOSTS = [
        'unix' => true,
        'unix-abstract' => true,
        'unix-gram' => true,
        'unix-dgram' => true,
        'dns' => true,
        'ipv4' => true,
        'ipv6' => true,
        'vsock' => true,
        'http' => true,
        'https' => true,
        'tcp' => true,
        'tls' => true,
        'xds' => true,
        'google-c2p' => true,
        'google-c2p-experimental' => true,
    ];

    /**
     * Regions requested per PD `ScanRegions` call by
     * {@see batchResolveRegions()} (issue #288).
     *
     * `ScanRegions` paginates on this limit, so it trades round trips
     * against response size. A cache gap is normally a handful of regions
     * and fits in one page at any value, while the case that motivated the
     * limit — a cold cache, or a scattered batch, on a 10 000-region cluster
     * — answered with every region in the keyspace (1–2 MB of protobuf) when
     * the limit was left at 0. 128 keeps a page in the tens of kilobytes and
     * still re-resolves such a cluster in 79 round trips.
     *
     * The scan paths page the same RPC at 32
     * ({@see RegionScanBatch::MAX_REGIONS}): batch resolution consumes
     * every region of the envelope it asks for, while a scan stops at its
     * row budget and would never read most of a 128-region page. See
     * docs/helpers/decisions.md (issue #675).
     */
    private const SCAN_PAGE_SIZE = 128;

    /**
     * Hard ceiling on the pages {@see batchResolveRegions()} fetches for one
     * contiguous run of cache misses: 128 × 1024 = 131 072 regions, more than
     * any cluster this client talks to. It exists so the continuation loop
     * terminates on *every* input, including a PD that keeps answering with
     * a full page of regions that advance the cursor one byte at a time.
     * Exceeding it leaves the remaining keys unresolved, which fails the
     * batch through the usual unresolvable-key error rather than looping.
     */
    private const MAX_SCAN_PAGES = 1024;

    /**
     * How many invalidated region IDs a store-unhealthy transition logs.
     * The count is always logged; the ID list is only a bounded sample so a
     * store leading thousands of regions does not emit a huge log record.
     */
    private const LOG_REGION_SAMPLE_SIZE = 5;

    private KeyRedactorInterface $keyRedactor;

    /**
     * @param string[] $allowedStoreHosts Exact hostnames, DNS suffixes
     *     (leading dot: matches the domain itself and any subdomain) or
     *     CIDR ranges the store host must match.
     * @param (Closure(string): bool)|null $storeHostPolicy Custom policy that
     *     receives the full address; when set it overrides $allowedStoreHosts
     *     and the default PD-derived policy.
     * @param list<string> $pdEndpoints Configured PD endpoints the default
     *     host policy is derived from. Only used when neither
     *     $allowedStoreHosts nor $storeHostPolicy is set. Empty only for
     *     direct construction (permissive: no default policy applies).
     * @param list<int>|null $allowedStorePorts Ports a store address may
     *     use. null (default) leaves the port unrestricted on the explicit
     *     allowlist path and applies the privilege-port guard (>= 1024) on
     *     the default PD-derived policy path; when set, the port must be
     *     listed in both paths. Ignored when $storeHostPolicy is set.
     * @param CodecInterface|null $codec Codec for the region boundaries
     *     carried by TiKV's EpochNotMatch payload (issue #246). PD answers
     *     are decoded by the PdClient; this one is needed for regions that
     *     never pass through PD. V1 TxnKV passes the memory-comparable
     *     codec; V1 RawKV passes the passthrough `CodecV1(Mode::Raw)`. null
     *     means the boundaries are already in user-key space: API V2's
     *     ApiV2GrpcClient decodes every response region boundary before the
     *     error reaches this class.
     * Store-address invalidation needs no cache here: it delegates to
     * {@see PdClientInterface::invalidateStore()}, so the PD client's own
     * cache is always the one dropped (issue #854).
     */
    public function __construct(
        private PdClientInterface $pdClient,
        private RegionCacheInterface $regionCache,
        private MetricsInterface $metrics = new NoOpMetrics(),
        private array $allowedStoreHosts = [],
        private ?Closure $storeHostPolicy = null,
        private LoggerInterface $logger = new NullLogger(),
        private array $pdEndpoints = [],
        private ?array $allowedStorePorts = null,
        private ?CodecInterface $codec = null,
        /**
         * Per-store health state. Null builds a tracker that reports to this
         * resolver's metrics backend; callers that share a resolver across a
         * client's components get one tracker per resolver, which is exactly
         * the scope of one client's routing decisions (issue #424, GAP-10).
         */
        ?StoreHealthTracker $storeHealth = null,
        ?StoreAddressIndex $storeAddresses = null,
        ?KeyRedactorInterface $keyRedactor = null,
    ) {
        $this->storeHealth = $storeHealth ?? new StoreHealthTracker(metrics: $this->metrics);
        $this->keyRedactor = $keyRedactor ?? KeyRedactor::shared();
        $this->storeAddresses = $storeAddresses ?? new StoreAddressIndex();
    }

    /**
     * Resolve the region that contains the given key.
     *
     * @param int|null $timeoutMs Deadline in milliseconds for the PD
     *        `GetRegion` miss path; null uses the configured
     *        TimeoutConfig::$pdTimeoutMs (issue #257)
     *
     * @throws GrpcException On transport error
     * @throws TiKvException On PD error
     */
    public function getRegionInfo(string $key, ?int $timeoutMs = null): RegionInfo
    {
        $region = $this->regionCache->getByKey($key);
        if ($region instanceof RegionInfo) {
            $this->metrics->regionCacheHit('region_resolution');

            return $region;
        }

        $this->metrics->regionCacheMiss('region_resolution');
        $region = $this->pdClient->getRegion($key, $timeoutMs);

        // Issue #253 (REG-22): PD serves GetRegion from a possibly stale
        // region tree, so during a split it can answer with a region that no
        // longer covers the key. Caching it would poison the cache: the
        // request then fails with a fatal KeyNotInRegion for the whole TTL.
        // The answer is rejected as a retryable region miss instead, and
        // nothing is cached.
        if (!KeyOrder::inRange($key, $region->startKey, $region->endKey)) {
            throw new RegionException(
                'RegionResolver',
                sprintf(
                    'PD returned region %d that does not contain key %s',
                    $region->regionId,
                    $this->keyRedactor->redactKey($key),
                ),
                errorKind: ErrorKind::RegionNotFound,
            );
        }

        $this->regionCache->put($region);

        return $region;
    }

    /**
     * Resolve the region that holds the greatest key strictly less than
     * $key (issue #198).
     *
     * The descending counterpart of {@see self::getRegionInfo()}, used by a
     * reverse scan to walk a range from its upper bound downwards. The cache
     * answers the common case. On a miss, `GetRegion` returns the region
     * containing $key; when $key sits on a region boundary that region starts
     * at $key and lies *above* the reverse range, so `GetPrevRegion` steps to
     * the adjacent region below it instead.
     *
     * Returns null only when there is no region below $key: the key is in the
     * first region of the keyspace, or PD reports no adjacent region.
     *
     * @param int|null $timeoutMs Deadline in milliseconds for the PD lookups;
     *        null uses the configured TimeoutConfig::$pdTimeoutMs (issue #257)
     *
     * @throws GrpcException On transport error
     * @throws TiKvException On PD error
     */
    public function getRegionBelow(string $key, ?int $timeoutMs = null): ?RegionInfo
    {
        $cached = $this->regionCache->getRegionBelow($key);
        if ($cached instanceof RegionInfo) {
            $this->metrics->regionCacheHit('region_resolution');

            return $cached;
        }

        $region = $this->getRegionInfo($key, $timeoutMs);
        if (KeyOrder::lt($region->startKey, $key)) {
            // $key is inside the region, so this region holds keys below it.
            return $region;
        }

        $previous = $this->pdClient->getPrevRegion($key, $timeoutMs);
        if ($previous instanceof RegionInfo) {
            $this->regionCache->put($previous);
        }

        return $previous;
    }

    /**
     * Map the regions carried by an EpochNotMatch error onto RegionInfo DTOs
     * so a retry can refresh the cache without a PD round trip (issue #246).
     *
     * `metapb.Region` has no leader field, so each new region inherits the
     * stale cached entry's leader store when that store is still one of its
     * peers. The cached entry's leader is the store the request was routed
     * to for a leader read (a replica read may have gone to a follower, but
     * the cached leader is still the right seed), which is the same
     * assumption client-go makes in `onRegionEpochNotMatch`; if the leader
     * moved to a store that is not among the new region's peers, the payload
     * is not usable and the caller falls back to PD. A same-ID region whose
     * epoch is not strictly newer than the cached one is also rejected:
     * `RegionCache::put()` would ignore it, and retrying with the same stale
     * routing information can only loop.
     *
     * An empty array means "the payload cannot be used safely"; the caller
     * keeps the existing invalidate-and-resolve-through-PD fallback. The
     * mapping is all-or-nothing: a single undecodable or leaderless region
     * rejects the payload rather than caching a partial layout.
     *
     * @return list<RegionInfo>
     */
    public function regionsFromEpochNotMatch(EpochNotMatch $payload, ?RegionInfo $staleRegion): array
    {
        if (!$staleRegion instanceof RegionInfo || $staleRegion->leaderStoreId === 0) {
            return [];
        }

        $currentRegions = $payload->getCurrentRegions();
        if (count($currentRegions) === 0) {
            return [];
        }

        $regions = [];
        try {
            foreach ($currentRegions as $protoRegion) {
                $leader = $this->leaderPeerOnStore($protoRegion, $staleRegion->leaderStoreId);
                if (!$leader instanceof Peer) {
                    return [];
                }

                $region = RegionInfoMapper::fromProto($protoRegion, $leader, $this->codec);
                if ($region->leaderStoreId === 0) {
                    return [];
                }

                if ($region->regionId === $staleRegion->regionId && !$this->isNewerEpoch($region, $staleRegion)) {
                    return [];
                }

                $regions[] = $region;
            }
        } catch (\Throwable $e) {
            // An undecodable boundary (malformed MCE group, key from another
            // keyspace, …) must not replace the original region error. The
            // caller invalidates and asks PD, which is the safe fallback.
            $this->logger->warning('Ignoring EpochNotMatch current_regions: cannot map region payload', [
                'error' => $e->getMessage(),
            ]);

            return [];
        }

        return $regions;
    }

    private function leaderPeerOnStore(Region $region, int $storeId): ?Peer
    {
        foreach ($region->getPeers() as $peer) {
            if ((int) $peer->getStoreId() === $storeId) {
                return $peer;
            }
        }

        return null;
    }

    private function isNewerEpoch(RegionInfo $region, RegionInfo $staleRegion): bool
    {
        if ($region->epochVersion !== $staleRegion->epochVersion) {
            return $region->epochVersion > $staleRegion->epochVersion;
        }

        return $region->epochConfVer > $staleRegion->epochConfVer;
    }

    /**
     * Resolve regions for a batch of keys, reading the region cache first
     * and asking PD only for the keys it cannot answer (issue #288).
     * Populates the cache as a side effect.
     *
     * A warm cache answers the whole batch without a single PD round trip,
     * which is what every `batchGet()`/`batchPut()`/`batchDelete()` and
     * every `TwoPhaseCommitter::commit()` (three resolutions per
     * transaction) previously paid unconditionally. Keys the cache does not
     * hold are grouped into contiguous runs of misses and each run gets one
     * bounded, paginated `ScanRegions` call.
     *
     * ## What "contiguous run of misses" means here
     *
     * Two consecutive misses `a < b` are split into separate runs when a
     * cache-served key of the *same batch* sorts strictly between them. That
     * is a proof, not a heuristic: the hit key's region is cached and
     * contains the key, so it starts at or before it; `a` is a miss, so `a`
     * cannot be inside it; and `b`, sorting after the key, is a miss too, so
     * `b` is at or after the region's end. The cached region therefore lies
     * strictly inside `(a, b)`, which means `a` and `b` sit in two different
     * cache gaps and cannot be covered by one scan window.
     *
     * The rule is one-sided on purpose. A split only ever happens across a
     * proven boundary, so it never splits a run that shares a gap, and each
     * split saves a round trip. The other direction is deliberately
     * unsplit: two gaps the batch happens to have no key between are merged
     * into one wider window, which costs a page, not correctness — every run
     * is scanned with the `[firstKey, successor(lastKey))` envelope and every
     * returned region is assigned by binary search, so a window that spans
     * more regions than the run needs only answers more of them. A cold cache
     * therefore still issues exactly one scan for the whole key set, which is
     * what the pre-#288 window `[min(keys), successor(max(keys)))` did.
     *
     * `RegionCacheInterface::getRegionsInRange()` cannot describe a run's
     * interior and is deliberately not used for the grouping: it starts at
     * `getByKey($startKey)`, which is `null` for every key of a run by
     * definition, so it can only ever report a *cached* chain — and a run
     * lies entirely in cache gaps.
     *
     * Every key must be assigned to a region: an unresolvable key is a bug
     * or a transient PD inconsistency, never an expected condition, and
     * silently dropping it would lose the key from the batch (batchPut()
     * would report success without writing it). This method therefore
     * fails closed and throws naming the first unresolvable key — callers
     * that group keys via {@see RegionGrouper} get the same guarantee.
     *
     * The miss path keeps the #244 window unchanged: `scanRegions(start, end)`
     * is half-open and stops before the first region whose startKey >= end, so
     * the upper bound must be `successor(maxKey)` — the smallest key strictly
     * greater than the run's maximum — or the region that begins exactly at
     * that key is excluded and its key is dropped from the batch. client-go
     * resolves the last key inclusively for the same reason. Reading through
     * the cache must not make that window optional, and issue #188's E2E
     * vector fails loudly without it.
     *
     * The returned map inherits PHP's array-key semantics: a canonical
     * decimal-integer key is returned under its `int` form, every other key
     * form stays a `string` key — including a canonical decimal that overflows
     * a PHP int (`'9223372036854775808'`). `$resolved['1000']` still finds the
     * entry stored as int 1000, because PHP casts a lookup the same way. Hence
     * `array-key`, not `string` (issue #261; see
     * {@see \CrazyGoat\TiKV\Client\RawKv\RawKvClient::batchGet()} for the full
     * rule).
     *
     * @param string[] $keys
     * @param int|null $timeoutMs Deadline in milliseconds for the PD
     *        `ScanRegions` lookups; null uses the configured
     *        TimeoutConfig::$pdTimeoutMs (issue #257)
     * @return array<array-key, RegionInfo> key => region mapping
     * @throws TiKvException when any key cannot be mapped to a region
     */
    public function batchResolveRegions(array $keys, ?int $timeoutMs = null): array
    {
        if ($keys === []) {
            return [];
        }

        $sorted = $keys;
        sort($sorted, SORT_STRING);

        $resolved = [];
        $runs = [];
        $run = [];
        // True when a cache-served key sits between the previous miss and the
        // next one, i.e. a cached region provably lies strictly between them
        // and the two misses cannot share a cache gap.
        $hitBetween = false;

        foreach ($sorted as $key) {
            $region = $this->regionCache->getByKey((string) $key);
            if ($region instanceof RegionInfo) {
                $resolved[$key] = $region;
                $hitBetween = true;
                continue;
            }

            if ($run !== [] && $hitBetween) {
                $runs[] = $run;
                $run = [];
            }
            $run[] = (string) $key;
            $hitBetween = false;
        }

        if ($run !== []) {
            $runs[] = $run;
        }

        foreach ($runs as $run) {
            $maxKey = $run[count($run) - 1];
            $regions = $this->scanRun($run[0], KeyOrder::successor($maxKey), $timeoutMs);

            foreach ($regions as $region) {
                $this->cacheScannedRegion($region);
            }

            foreach ($this->assignKeysToRegions($run, $regions) as $key => $region) {
                $resolved[$key] = $region;
            }
        }

        foreach ($keys as $key) {
            if (!isset($resolved[$key])) {
                throw new TiKvException(sprintf(
                    'PD could not resolve the region for key %s; refusing to silently drop it from the batch',
                    $this->keyRedactor->redactKey((string) $key),
                ));
            }
        }

        return $resolved;
    }

    /**
     * Fetch the regions covering the half-open range [$startKey, $endKey) with
     * an explicit page limit, continuing from the last returned end key until
     * the range is covered (issue #288).
     *
     * `ScanRegions` returns whole regions that intersect the range, so the
     * answer is only complete once the last region's end key reaches $endKey.
     * The loop stops on whichever of these comes first, and every one of them
     * makes termination unconditional:
     *
     * - an empty page: PD has nothing more to say;
     * - an unbounded last region (`''` is +infinity) or one that already
     *   reaches $endKey: the range is covered;
     * - a last end key that does not advance past the cursor: a PD that keeps
     *   re-answering the same page would otherwise loop forever;
     * - a page shorter than the limit: PD exhausted the range, and the
     *   remaining keys fail closed instead of costing another round trip;
     * - {@see self::MAX_SCAN_PAGES} pages, the absolute ceiling.
     *
     * @return list<RegionInfo> regions in ascending startKey order
     */
    private function scanRun(string $startKey, string $endKey, ?int $timeoutMs = null): array
    {
        $regions = [];
        $cursor = $startKey;

        for ($page = 0; $page < self::MAX_SCAN_PAGES; $page++) {
            $batch = $this->pdClient->scanRegions($cursor, $endKey, self::SCAN_PAGE_SIZE, $timeoutMs);
            if ($batch === []) {
                break;
            }

            foreach ($batch as $region) {
                $regions[] = $region;
            }

            $lastEndKey = $batch[count($batch) - 1]->endKey;
            if ($lastEndKey === '' || KeyOrder::gte($lastEndKey, $endKey)) {
                break;
            }
            if (KeyOrder::lte($lastEndKey, $cursor) || count($batch) < self::SCAN_PAGE_SIZE) {
                break;
            }

            $cursor = $lastEndKey;
        }

        // The merged pages must stay start-key ordered for the binary
        // search in findRegionForKey() (issue #901); PdClient guards each
        // page, this guards the concatenation across pages.
        RegionRangeClipper::assertRegionStartsOrdered($regions, 'scanRegions paging');

        return $regions;
    }

    /**
     * Store a region a PD scan returned, skipping the write when the cache
     * already holds exactly that region (issue #288).
     *
     * `put()` is not free — even its same-id/same-range fast path rebuilds the
     * entry, refreshes its TTL, bumps the expiry heap and the LRU recency —
     * and a scan's answer routinely contains regions the cache already holds
     * (a window's envelope spans regions that own no key of the batch, and a
     * re-scan of a partially warm range returns its neighbours).
     *
     * The identity is epoch + range + leader; the ID is the lookup key and so
     * needs no comparison. The epoch is what makes a hit authoritative: a
     * split or a merge bumps `epochVersion`, a peer change bumps
     * `epochConfVer`, so an unchanged epoch with an unchanged range is the
     * same region. The leader is part of the test because a leader transfer
     * does *not* bump the epoch, and skipping the write would then keep
     * serving the deposed leader out of the cache. The peer list is
     * deliberately not compared — `epochConfVer` covers it.
     *
     * A miss here is not an error: a region the cache does not hold, one whose
     * TTL ran out, or one whose overlapping stale entry must be superseded (a
     * `put()` is what triggers that removal), is written as before.
     *
     * The probe is `RegionCacheInterface::getById()`, and it has to be that:
     * a scan hands us the region ID, and the ID map answers for it in O(1).
     * Asking `getByKey($region->startKey)` instead costs a treap descent plus
     * a redacted debug string per region (~10 µs against a 10 000-entry cache
     * on this tree) — *more* than the ~6.5 µs `put()` it avoids, which made
     * this criterion a measured ~1.6× regression when it was first shipped. See
     * `php benchmarks/BatchResolveRegionsBenchmark.php` for the columns.
     */
    private function cacheScannedRegion(RegionInfo $region): void
    {
        $cached = $this->regionCache->getById($region->regionId);
        if (
            $cached instanceof RegionInfo
            && $cached->epochVersion === $region->epochVersion
            && $cached->epochConfVer === $region->epochConfVer
            && $cached->startKey === $region->startKey
            && $cached->endKey === $region->endKey
            && $cached->leaderStoreId === $region->leaderStoreId
            && $cached->leaderPeerId === $region->leaderPeerId
        ) {
            return;
        }

        $this->regionCache->put($region);
    }

    /**
     * Assign keys to regions using binary search on sorted region boundaries.
     *
     * `$result[$key] = $region` is keyed by the raw TiKV key, so the map
     * inherits PHP's array-key coercion (issue #261; see
     * {@see batchResolveRegions()}).
     *
     * @param string[] $keys
     * @param RegionInfo[] $regions regions sorted by startKey
     * @return array<array-key, RegionInfo>
     */
    private function assignKeysToRegions(array $keys, array $regions): array
    {
        if ($regions === []) {
            return [];
        }

        $result = [];
        foreach ($keys as $key) {
            $region = $this->findRegionForKey($key, $regions);
            if ($region instanceof RegionInfo) {
                $result[$key] = $region;
            }
        }

        return $result;
    }

    /**
     * Find the region containing the given key using binary search.
     *
     * @param RegionInfo[] $regions regions sorted by startKey
     */
    private function findRegionForKey(string $key, array $regions): ?RegionInfo
    {
        $left = 0;
        $right = count($regions) - 1;
        $result = null;

        while ($left <= $right) {
            $mid = (int) (($left + $right) / 2);
            $region = $regions[$mid];

            if (KeyOrder::lte($region->startKey, $key)) {
                $result = $region;
                $left = $mid + 1;
            } else {
                $right = $mid - 1;
            }
        }

        if ($result !== null && $result->endKey !== '' && KeyOrder::gte($key, $result->endKey)) {
            return null;
        }

        return $result;
    }

    /**
     * Look up a store's metadata (address, labels) by id. Results come from
     * PdClient's StoreCache, which caches the full metapb.Store message —
     * including its labels — so replica label matching (issue #421) does not
     * add PD round trips beyond the existing store-address resolution.
     */
    public function getStore(int $storeId): ?Store
    {
        $store = $this->pdClient->getStore($storeId);

        return $store instanceof Store ? $store : null;
    }

    public function resolveStoreAddress(int $storeId): string
    {
        if (!$this->storeHealth->isAvailable($storeId)) {
            $this->logger->warning('Store is unhealthy, refusing to route', [
                'storeId' => $storeId,
                'unhealthyUntilMs' => $this->storeHealth->getUnhealthyUntilMs($storeId),
            ]);

            throw new StoreUnavailableException($storeId);
        }

        $store = $this->pdClient->getStore($storeId);
        if (!$store instanceof Store) {
            throw new StoreNotFoundException($storeId);
        }

        $address = $store->getAddress();
        if ($address === '') {
            throw new StoreNotFoundException($storeId);
        }

        $this->validateStoreAddress($address, $storeId);

        return $address;
    }

    /**
     * Record a successful RPC against a store (issue #424, GAP-10).
     *
     * A success clears the store's consecutive-failure counter. When the
     * store was unhealthy — the normal half-open probe after its cooldown —
     * it also emits the recovery transition and makes the store routable
     * again.
     */
    public function recordStoreSuccess(int $storeId): void
    {
        if ($storeId <= 0) {
            return;
        }

        $this->storeHealth->recordSuccess($storeId);
    }

    /**
     * Record a failed RPC against a store (issue #424, GAP-10).
     *
     * The first failure that crosses the threshold marks the store unhealthy
     * and drops every cached region whose leader is on that store, so the
     * next resolution asks PD for a region with a different leader instead of
     * retrying the dead one. Later failures during the cooldown only extend
     * it; the invalidation runs once per healthy-to-unhealthy transition.
     */
    public function recordStoreFailure(int $storeId): void
    {
        if ($storeId <= 0) {
            return;
        }

        if (!$this->storeHealth->recordFailure($storeId)) {
            return;
        }

        $this->invalidateLeaderRegionsAfterDemotion($storeId);
    }

    /**
     * The slow-response threshold of the health tracker (issue #915), in
     * milliseconds; `0` means slow-but-successful responses never demote.
     */
    public function slowResponseThresholdMs(): int
    {
        return $this->storeHealth->slowResponseThresholdMs();
    }

    /**
     * Record one completed response that took $durationMs against a store
     * (issue #915). Slower than the configured threshold demotes exactly
     * like {@see recordStoreFailure()}; anything else recovers the store
     * like {@see recordStoreSuccess()}.
     */
    public function recordStoreResponse(int $storeId, int $durationMs): void
    {
        if ($storeId <= 0) {
            return;
        }

        if ($this->storeHealth->recordResponse($storeId, $durationMs)) {
            $this->invalidateLeaderRegionsAfterDemotion($storeId);
        }
    }

    private function invalidateLeaderRegionsAfterDemotion(int $storeId): void
    {
        // Issue #913: the cache drops its own leader regions behind a
        // narrow seam instead of materialising every cached region here.
        $invalidatedRegionIds = $this->regionCache->invalidateLeaderRegions($storeId, 'store_unhealthy');
        $invalidatedRegionCount = count($invalidatedRegionIds);
        $invalidatedRegionIdSample = array_slice($invalidatedRegionIds, 0, self::LOG_REGION_SAMPLE_SIZE);

        $this->logger->warning('Store marked unhealthy, invalidated its leader regions', [
            'storeId' => $storeId,
            'invalidatedRegionCount' => $invalidatedRegionCount,
            'invalidatedRegionIdSample' => $invalidatedRegionIdSample,
        ]);
    }

    /**
     * Whether a request may be routed to the store now (issue #424, GAP-10).
     */
    public function isStoreAvailable(int $storeId): bool
    {
        return $storeId <= 0 || $this->storeHealth->isAvailable($storeId);
    }

    /**
     * The store a previously validated address belongs to, or null when the
     * address was never resolved through this resolver (issue #424).
     *
     * The retry executor uses this to attribute a transport failure to the
     * store the failing RPC actually targeted instead of the outer
     * operation's target. An unknown address is not guessed: a PD endpoint,
     * a synthetic test address, or a direct `GrpcClient` call must not demote
     * a store.
     */
    public function storeIdForAddress(string $address): ?int
    {
        return $this->storeAddresses->storeIdForAddress($address);
    }

    /**
     * Whether an address is one of the configured PD endpoints.
     *
     * A PD transport failure must never be recorded as a TiKV store failure
     * (issue #424), even in the unlikely case where a store address collides
     * with a PD endpoint.
     */
    public function isPdEndpointAddress(string $address): bool
    {
        return in_array($address, $this->pdEndpoints, true);
    }

    /**
     * Whether any store has a failure recorded since its last success.
     *
     * The retry executor uses this to avoid resolving a store ID on the
     * common success path when there is no failure state to reset.
     */
    public function hasTrackedStoreFailures(): bool
    {
        return $this->storeHealth->hasTrackedFailures();
    }

    /**
     * Drop a store from the address cache so the next
     * {@see resolveStoreAddress()} asks PD for a fresh `GetStore` instead of
     * reusing a stale address (issue #247, REG-16).
     *
     * A `StoreNotMatch` region error or a transport failure against a store
     * proves the cached address may be wrong: a rescheduled TiKV pod keeps
     * the same store ID but can come back at a different address. Without
     * this drop the entry survives for its whole TTL (660 s with the
     * defaults) and every retry closes the channel to the dead endpoint and
     * immediately reopens one to the same endpoint.
     *
     * A store ID <= 0 is ignored: an unset protobuf field must not evict an
     * unrelated entry. `$reason` is logged only after a real drop (the PD
     * client reports whether an entry was cached), so an uncached ID does
     * not log an invalidation that did not happen. `$reason` matches the
     * cause next to the region invalidation reason. The drop itself runs
     * on the PD client's cache (issue #854).
     */
    public function invalidateStore(int $storeId, string $reason): void
    {
        if ($storeId <= 0) {
            return;
        }

        // Delegate to the PD client, which owns the authoritative store
        // cache (issue #854): a resolver-local cache instance could differ
        // from the PD client's and would silently drop nothing there.
        if (!$this->pdClient->invalidateStore($storeId)) {
            return;
        }

        $this->logger->info('Invalidated store address cache', [
            'storeId' => $storeId,
            'reason' => $reason,
        ]);
    }

    /**
     * Validate a PD-supplied store address before it is used as a gRPC
     * channel target (used by resolveStoreAddress() and by callers that
     * handle store addresses directly, e.g. SstIngestor). Enforces the
     * unconditional host:port format check (bracketed IPv6 allowed, host
     * names that are reserved gRPC/URI scheme names rejected) and the
     * configured host policy.
     *
     * @throws InvalidStoreAddressException when the address is malformed or
     *     outside the allowed set
     */
    public function validateStoreAddress(string $address, int $storeId): void
    {
        $parsed = $this->parseHostPort($address);
        if ($parsed === null) {
            $this->logger->error('PD returned a store address that is not a bare host:port', [
                'storeId' => $storeId,
                'address' => $address,
            ]);
            throw new InvalidStoreAddressException(sprintf(
                'PD returned malformed store address "%s" for store %d (expected host:port, port 1-65535)',
                $address,
                $storeId,
            ));
        }

        if (isset(self::RESERVED_SCHEME_HOSTS[strtolower($parsed['host'])])) {
            $this->logger->error('PD returned a store address whose host is a reserved gRPC scheme name', [
                'storeId' => $storeId,
                'address' => $address,
                'host' => $parsed['host'],
            ]);
            throw new InvalidStoreAddressException(sprintf(
                'PD returned store address "%s" for store %d: host "%s" is a reserved gRPC/URI scheme name',
                $address,
                $storeId,
                $parsed['host'],
            ));
        }

        if (!$this->isStoreAddressAllowed($address, $parsed['host'], $parsed['port'])) {
            $this->logger->error('PD returned a store address outside the allowed set', [
                'storeId' => $storeId,
                'address' => $address,
                'allowedStoreHosts' => $this->allowedStoreHosts,
                'allowedStorePorts' => $this->allowedStorePorts,
            ]);
            throw new InvalidStoreAddressException(sprintf(
                'PD returned store address "%s" for store %d outside the allowed set',
                $address,
                $storeId,
            ));
        }

        // Remember the address for failure attribution (issue #424): a
        // GrpcException carries the address, not the store ID, and the retry
        // executor must not guess the store from the outer operation.
        $this->storeAddresses->record($address, $storeId);
    }

    /**
     * Parse a bare host:port or bracketed IPv6 [addr]:port string. The
     * format check is unconditional and independent of the host policy.
     *
     * @return array{host: string, port: int}|null null when the address is
     *     not a valid bare host:port (schemes such as unix:, dns:/// and
     *     trailing-newline / out-of-range-port variants are rejected)
     */
    private function parseHostPort(string $address): ?array
    {
        if ($address === '') {
            return null;
        }

        if ($address[0] === '[') {
            $close = strpos($address, ']');
            if ($close === false || $close < 2 || !isset($address[$close + 1]) || $address[$close + 1] !== ':') {
                return null;
            }

            $host = substr($address, 1, $close - 1);
            $portPart = substr($address, $close + 2);
            $packed = @inet_pton($host);
            if ($packed === false || strlen($packed) !== 16) {
                return null;
            }
        } else {
            $colon = strrpos($address, ':');
            if (in_array($colon, [false, 0, strlen($address) - 1], true)) {
                return null;
            }

            $host = substr($address, 0, $colon);
            $portPart = substr($address, $colon + 1);
            if (preg_match('/\A[A-Za-z0-9._-]+\z/', $host) !== 1) {
                return null;
            }
        }

        if (preg_match('/\A\d+\z/', $portPart) !== 1) {
            return null;
        }

        $port = (int) $portPart;
        if ($port < 1 || $port > 65535) {
            return null;
        }

        return ['host' => $host, 'port' => $port];
    }

    /**
     * Decide whether a validated host:port address may be connected to.
     */
    private function isStoreAddressAllowed(string $address, string $host, int $port): bool
    {
        if ($this->storeHostPolicy instanceof Closure) {
            return (bool) ($this->storeHostPolicy)($address);
        }

        if ($this->allowedStoreHosts !== []) {
            foreach ($this->allowedStoreHosts as $entry) {
                if ($this->matchesHostEntry($host, $entry)) {
                    return $this->isPortAllowed($port);
                }
            }

            return false;
        }

        if ($this->pdEndpoints !== []) {
            return $this->matchesDefaultPolicy($host, $address) && $this->isDefaultPortAllowed($port);
        }

        // Direct construction without pdEndpoints stays permissive: only
        // the unconditional format check applies.
        return true;
    }

    /**
     * Port check for the explicit host-allowlist path: unrestricted when
     * allowedStorePorts is not configured, otherwise the port must be
     * listed (backward compatible: host-only behavior when unset).
     */
    private function isPortAllowed(int $port): bool
    {
        if ($this->allowedStorePorts === null) {
            return true;
        }

        return in_array($port, $this->allowedStorePorts, true);
    }

    /**
     * Port check for the default PD-derived policy: privileged ports
     * (below 1024) are rejected unless explicitly listed in
     * allowedStorePorts; when allowedStorePorts is set, the port must be
     * listed in it.
     */
    private function isDefaultPortAllowed(int $port): bool
    {
        if ($this->allowedStorePorts !== null) {
            return in_array($port, $this->allowedStorePorts, true);
        }

        return $port >= 1024;
    }

    /**
     * Match a store host against a single allowlist entry. An entry with a
     * leading dot is a DNS suffix (matches the domain itself and any
     * subdomain); any other entry matches the hostname exactly.
     */
    private function matchesHostEntry(string $host, string $entry): bool
    {
        if (str_contains($entry, '/')) {
            return $this->matchesCidr($host, $entry);
        }

        if ($entry !== '' && $entry[0] === '.') {
            return $host === substr($entry, 1) || str_ends_with($host, $entry);
        }

        return $host === $entry;
    }

    /**
     * The default host policy, derived from the configured PD endpoints
     * (applied only when neither allowedStoreHosts nor storeHostPolicy is
     * configured). The host is classified BEFORE any rule is applied:
     *
     * - bracketed IPv6 literals are allowed only when byte-identical
     *   (inet_pton) to a configured PD IPv6 endpoint; zone-id forms
     *   (e.g. fe80::1%eth0) and IPv4-mapped IPv6 literals are rejected;
     * - IPv4 literals are allowed only when equal to a configured PD IPv4
     *   literal or in the same /16 subnet (first two octets) — IPs are
     *   compared by address bytes and never suffix-matched;
     * - digit-leading hosts (2130706433, 017700000001, 0x7f000001, …) are
     *   numeric-IP aliases resolved by the system resolver and are rejected;
     * - everything else follows the DNS rules: exact match to a configured
     *   PD host, single-label names (same network namespace, e.g. compose/
     *   K8s short names), or shared last two DNS labels with a configured
     *   PD host that is itself a real dotted DNS name (PD entries that are
     *   IP literals, digit-leading or single-label never contribute a
     *   suffix — e.g. PD 10.0.0.1 must not accept attacker.0.1).
     */
    private function matchesDefaultPolicy(string $host, string $address): bool
    {
        if (str_starts_with($address, '[')) {
            return $this->matchesDefaultIpv6Policy($host);
        }

        $packed = @inet_pton($host);
        if ($packed !== false && strlen($packed) === 4) {
            return $this->matchesDefaultIpv4Policy($packed);
        }

        if ($host !== '' && ctype_digit($host[0])) {
            return false;
        }

        if (!str_contains($host, '.')) {
            return true;
        }

        foreach ($this->pdEndpoints as $endpoint) {
            $parsed = $this->parseHostPort($endpoint);
            if ($parsed === null) {
                continue;
            }

            $pdHost = $parsed['host'];

            if (strcasecmp($host, $pdHost) === 0) {
                return true;
            }

            // The shared-suffix rule only applies when the PD host is a
            // real dotted DNS name. PD entries that are IP literals
            // (inet_pton), digit-leading numeric aliases or single-label
            // names must never contribute a suffix — e.g. PD 10.0.0.1 must
            // not make "attacker.0.1" trusted via the textual '.0.1'.
            if (!$this->isDottedDnsName($pdHost)) {
                continue;
            }

            $pdLabels = explode('.', $pdHost);
            if (count($pdLabels) >= 3) {
                $sharedSuffix = '.' . implode('.', array_slice($pdLabels, -2));
                if (str_ends_with($host, $sharedSuffix)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * True when the host is a dotted DNS name rather than an IP literal or
     * a numeric-IP alias: not empty, not digit-leading, contains at least
     * one dot, and does not parse as an IPv4/IPv6 literal via inet_pton.
     */
    private function isDottedDnsName(string $host): bool
    {
        if ($host === '' || ctype_digit($host[0]) || !str_contains($host, '.')) {
            return false;
        }

        return @inet_pton($host) === false;
    }

    /**
     * IPv6 branch of the default policy: the store host must be a plain
     * IPv6 literal byte-identical to a configured PD IPv6 endpoint. Zone-id
     * (fe80::1%eth0) and IPv4-mapped (::ffff:x.x.x.x) literals never match.
     */
    private function matchesDefaultIpv6Policy(string $host): bool
    {
        if (str_contains($host, '%')) {
            return false;
        }

        $packed = @inet_pton($host);
        if ($packed === false || strlen($packed) !== 16) {
            return false;
        }

        if (stripos($host, '::ffff:') !== false) {
            return false;
        }

        if (str_starts_with($packed, "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff")) {
            return false;
        }

        foreach ($this->pdEndpoints as $endpoint) {
            $parsed = $this->parseHostPort($endpoint);
            if ($parsed === null) {
                continue;
            }

            $pdPacked = @inet_pton($parsed['host']);
            if ($pdPacked === false) {
                continue;
            }
            if (strlen($pdPacked) !== 16) {
                continue;
            }

            if ($pdPacked === $packed) {
                return true;
            }
        }

        return false;
    }

    /**
     * IPv4 branch of the default policy: the store host must equal a
     * configured PD IPv4 literal or share its /16 subnet (first two octets).
     */
    private function matchesDefaultIpv4Policy(string $packed): bool
    {
        foreach ($this->pdEndpoints as $endpoint) {
            $parsed = $this->parseHostPort($endpoint);
            if ($parsed === null) {
                continue;
            }

            $pdPacked = @inet_pton($parsed['host']);
            if ($pdPacked === false) {
                continue;
            }
            if (strlen($pdPacked) !== 4) {
                continue;
            }

            if ($pdPacked === $packed || substr($pdPacked, 0, 2) === substr($packed, 0, 2)) {
                return true;
            }
        }

        return false;
    }

    private function matchesCidr(string $host, string $cidr): bool
    {
        $parts = explode('/', $cidr, 2);
        if (count($parts) !== 2 || $parts[1] === '' || !ctype_digit($parts[1])) {
            return false;
        }

        $prefixLength = (int) $parts[1];
        $packedHost = @inet_pton($host);
        $packedNetwork = @inet_pton($parts[0]);
        if ($packedHost === false || $packedNetwork === false || strlen($packedHost) !== strlen($packedNetwork)) {
            return false;
        }

        $totalBits = strlen($packedHost) * 8;
        if ($prefixLength > $totalBits) {
            return false;
        }

        $fullBytes = intdiv($prefixLength, 8);
        if (substr($packedHost, 0, $fullBytes) !== substr($packedNetwork, 0, $fullBytes)) {
            return false;
        }

        $remainderBits = $prefixLength % 8;
        if ($remainderBits > 0) {
            $mask = chr((0xFF << (8 - $remainderBits)) & 0xFF);
            $hostByte = substr($packedHost, $fullBytes, 1);
            $networkByte = substr($packedNetwork, $fullBytes, 1);
            if (($hostByte & $mask) !== ($networkByte & $mask)) {
                return false;
            }
        }

        return true;
    }
}
