# Advanced Features

Production-ready patterns and advanced usage of the TiKV PHP Client.

## Table of Contents

1. [Production Patterns](#production-patterns)
2. [Performance Optimization](#performance-optimization)
3. [Error Handling Strategies](#error-handling-strategies)
4. [Monitoring and Observability](#monitoring-and-observability)
5. [Security](#security)
6. [Multi-Region Considerations](#multi-region-considerations)

## Production Patterns

### Connection Management

#### Long-Running Processes

For daemons, workers, and long-running scripts, create one client at startup
and reuse it for the life of the process. Closing and recreating it throws
away the region cache and the channel handles — and it does not necessarily
give you fresh connections: ext-grpc keeps the underlying channel in its
process-global persistent table (one per target), so only a channel created
beyond that per-target bound is private to its handle and released with it.
See
[Connection lifecycle and process model](operations.md#connection-lifecycle-and-process-model).

```php
class TiKvWorker
{
    private RawKvClient $client;

    public function __construct(array $pdEndpoints)
    {
        $this->client = RawKvClient::create($pdEndpoints);
    }

    public function processJob($job): void
    {
        // The client retries retryable errors internally and reopens a
        // channel by itself; do not close it on every TiKvException.
        $this->client->put($job['key'], $job['value']);
    }

    public function tick(): void
    {
        // Drop channel handles that have been idle longer than idleTtlMs.
        $this->client->reapIdleChannels();
    }

    public function shutdown(): void
    {
        $this->client->close();
    }
}
```

#### Connection Pooling

The client has an explicit gRPC channel pool: it caches one channel per
address, uses `maxChannels` (default 64) as a soft cap, and evicts a channel
that has been idle for `idleTtlMs` (default 600000 ms). A long-lived client
reuses those channels across operations; you do not need to pool clients
yourself. See
[Channel Pool](configuration.md#channel-pool-maxchannels-idlettlms) and
[Connection lifecycle and process model](operations.md#connection-lifecycle-and-process-model).

### Caching Strategies

#### Application-Level Caching

Combine TiKV with local cache for hot data:

```php
class CachedTiKvClient
{
    private RawKvClient $client;
    private array $localCache = [];
    private int $cacheTtl;
    
    public function __construct(RawKvClient $client, int $cacheTtl = 60)
    {
        $this->client = $client;
        $this->cacheTtl = $cacheTtl;
    }
    
    public function get(string $key): ?string
    {
        // Check local cache
        if (isset($this->localCache[$key])) {
            $entry = $this->localCache[$key];
            if ($entry['expires'] > time()) {
                return $entry['value'];
            }
            unset($this->localCache[$key]);
        }
        
        // Fetch from TiKV
        $value = $this->client->get($key);
        
        // Cache if found
        if ($value !== null) {
            $this->localCache[$key] = [
                'value' => $value,
                'expires' => time() + $this->cacheTtl,
            ];
        }
        
        return $value;
    }
    
    public function put(string $key, string $value, int $ttl = 0): void
    {
        $this->client->put($key, $value, $ttl);
        
        // Invalidate local cache
        unset($this->localCache[$key]);
    }
    
    public function invalidate(string $pattern): void
    {
        foreach ($this->localCache as $key => $entry) {
            if (str_starts_with($key, $pattern)) {
                unset($this->localCache[$key]);
            }
        }
    }
}
```

#### Cache Warming

Pre-populate cache before high-traffic periods:

```php
function warmCache(RawKvClient $client, array $hotKeys): void
{
    // Batch fetch all hot keys
    $values = $client->batchGet($hotKeys);
    
    // Store in application cache (Redis, Memcached, etc.)
    foreach ($values as $key => $value) {
        if ($value !== null) {
            redis()->setex("tikv:$key", 300, $value);
        }
    }
}

// Usage
$hotKeys = ['config:app', 'user:1', 'product:top:10'];
warmCache($client, $hotKeys);
```

### Distributed Patterns

#### Leader Election

> **Prerequisite:** `compareAndSwap()` and `putIfAbsent()` require atomic mode — see [Atomic Mode](operations.md#atomic-mode-setatomicforcas--isatomicforcas).

```php
class LeaderElection
{
    private RawKvClient $client;
    private string $nodeId;
    private string $lockKey;
    private int $ttl;
    
    public function __construct(
        RawKvClient $client,
        string $nodeId,
        string $resource,
        int $ttl = 30
    ) {
        $this->client = $client;
        $this->nodeId = $nodeId;
        $this->lockKey = "leader:$resource";
        $this->ttl = $ttl;
    }
    
    public function tryBecomeLeader(): bool
    {
        $existing = $this->client->putIfAbsent($this->lockKey, $this->nodeId, $this->ttl);
        return $existing === null;
    }
    
    public function renewLeadership(): bool
    {
        $current = $this->client->get($this->lockKey);
        
        if ($current === $this->nodeId) {
            // Still leader, renew
            $this->client->put($this->lockKey, $this->nodeId, $this->ttl);
            return true;
        }
        
        return false;
    }
    
    public function stepDown(): void
    {
        $current = $this->client->get($this->lockKey);
        if ($current === $this->nodeId) {
            $this->client->delete($this->lockKey);
        }
    }
    
    public function isLeader(): bool
    {
        return $this->client->get($this->lockKey) === $this->nodeId;
    }
}

// Usage
$client->setAtomicForCAS(true);  // required: tryBecomeLeader() uses putIfAbsent()
$election = new LeaderElection($client, 'node-1', 'scheduler');

if ($election->tryBecomeLeader()) {
    echo "Became leader\n";
    
    // Start heartbeat
    while (true) {
        sleep(10);
        if (!$election->renewLeadership()) {
            echo "Lost leadership\n";
            break;
        }
        // Do leader work
    }
}
```

#### Distributed Counter

```php
class DistributedCounter
{
    private RawKvClient $client;
    private string $key;
    
    public function __construct(RawKvClient $client, string $name)
    {
        $this->client = $client;
        $this->key = "counter:$name";
    }
    
    public function increment(int $delta = 1): int
    {
        $maxRetries = 10;
        
        for ($i = 0; $i < $maxRetries; $i++) {
            $current = $this->client->get($this->key) ?? '0';
            $next = (int)$current + $delta;
            
            $result = $this->client->compareAndSwap(
                $this->key,
                $current,
                (string)$next
            );
            
            if ($result->swapped) {
                return $next;
            }
            
            // Exponential backoff
            usleep(1000 * (2 ** $i));  // 1ms, 2ms, 4ms, 8ms...
        }
        
        throw new RuntimeException("Failed to increment counter after $maxRetries retries");
    }
    
    public function get(): int
    {
        return (int)($this->client->get($this->key) ?? '0');
    }
    
    public function reset(): void
    {
        $this->client->put($this->key, '0');
    }
}

// Usage
$client->setAtomicForCAS(true);  // required: increment() uses compareAndSwap()
$counter = new DistributedCounter($client, 'page_views');
$newCount = $counter->increment();
echo "Page views: $newCount\n";
```

## Performance Optimization

### Batch Optimization

#### Batch Sizes

Do not write your own batch splitter. `batchGet`, `batchPut` and `batchDelete` already group keys by region.
They split each group into sub-batches of at most 512 keys and 16 KiB, and send the sub-batches in parallel.
See [Limits](operations.md#limits) for all constants.

#### Write Batching

```php
class WriteBuffer
{
    private RawKvClient $client;
    private array $buffer = [];
    private int $maxSize;
    private float $maxWaitMs;
    private float $lastFlush;
    
    public function __construct(
        RawKvClient $client,
        int $maxSize = 100,
        float $maxWaitMs = 1000
    ) {
        $this->client = $client;
        $this->maxSize = $maxSize;
        $this->maxWaitMs = $maxWaitMs;
        $this->lastFlush = microtime(true) * 1000;
    }
    
    public function put(string $key, string $value, int $ttl = 0): void
    {
        $this->buffer[$key] = ['value' => $value, 'ttl' => $ttl];
        
        if (count($this->buffer) >= $this->maxSize) {
            $this->flush();
        }
    }
    
    public function shouldFlush(): bool
    {
        $elapsed = (microtime(true) * 1000) - $this->lastFlush;
        return $elapsed >= $this->maxWaitMs || count($this->buffer) >= $this->maxSize;
    }
    
    public function flush(): void
    {
        if (empty($this->buffer)) {
            return;
        }
        
        // Group by TTL for efficient batching
        $byTtl = [];
        foreach ($this->buffer as $key => $data) {
            $ttl = $data['ttl'];
            $byTtl[$ttl][$key] = $data['value'];
        }
        
        // Batch put each TTL group
        foreach ($byTtl as $ttl => $pairs) {
            $this->client->batchPut($pairs, $ttl);
        }
        
        $this->buffer = [];
        $this->lastFlush = microtime(true) * 1000;
    }
    
    public function __destruct()
    {
        $this->flush();
    }
}

// Usage
$buffer = new WriteBuffer($client, maxSize: 500, maxWaitMs: 500);

foreach ($data as $key => $value) {
    $buffer->put($key, $value);
}

$buffer->flush();  // Ensure all writes are persisted
```

### Scan Optimization

#### Pagination

For reading ranges larger than one scan page, **do not hand-roll a paginator** —
the client ships a lazy, auto-paginating scan iterator that does the paging for
you with constant memory (one page of `$batchSize` rows at a time):

```php
// Range iterator: [startKey, endKey)
foreach ($client->scanIterator('user:', 'user;', batchSize: 500) as $key => $value) {
    processUser($key, $value);
}

// Prefix iterator (end key calculated automatically)
foreach ($client->scanPrefixIterator('log:2024-01-', batchSize: 1000, keyOnly: true) as $key => $_) {
    countLogEntry($key); // $value is null when keyOnly is true
}
```

The iterator fetches a page of up to `batchSize` rows (default `1024`, bounds
`1 <= batchSize <= 10240`) per underlying `scan()` call and continues from
after the page's last key until the range is exhausted. `batchSize` and the
range order are validated immediately; scan RPCs (and their `RegionException` /
`GrpcException` failures) happen lazily during iteration. The iterator is rewindable —
`rewind()` re-scans from the original start key — and there is no reverse
variant. Full semantics: [Iterating Large Ranges](operations.md#iterating-large-ranges).

An unbounded `scan($start, $end, limit: 0)` (or `scanPrefix($prefix, limit: 0)`)
returns the **whole range** by paging internally (up to `MAX_SCAN_LIMIT` = 10240
rows per RPC) and buffering every row (issue #191). Within a page that spans
several regions, the per-region reads fan out concurrently in windows of at
most `options['maxConcurrency']` regions (default 16): each window is dispatched
with the remaining page budget, awaited, trimmed in key order, and the next
window is only sent while budget remains. A region/transport error (or a region
that split after enumeration) transparently falls back to the sequential
retrying path. The same fan-out applies to an unbounded `reverseScan()`:
its per-region sends run concurrently in windows of at most
`options['maxConcurrency']` regions, and the rows are concatenated in
descending key order. Because the complete result is still held in memory, an
unbounded scan is guarded by `options['maxScanRows']` (default 100000) and
throws `ScanLimitExceededException` once the accumulated rows exceed that —
never a silent truncation. The guard is checked per fetched page (after the
page is buffered), so a guard smaller than the page size still reads a whole
page before throwing. For very large ranges, or to keep memory flat, prefer
`scanIterator()`, which keeps memory to a single page.

A **transactional** scan (`Transaction::scan()`) does not page: it reads the
range at the transaction's snapshot in one go, bounded by
`Transaction::MAX_SCAN_LIMIT` (10240) rows. A range with more rows than that
throws `ScanLimitExceededException` — the result is never truncated silently —
so page the range explicitly (an explicit `limit` plus the last key you
received) when it is larger. The RawKV iterator is the unbounded
alternative, at the price of being a raw read that does not observe the
transaction's own buffered writes.

If you need whole pages rather than row-by-row iteration (e.g. for a worker
queue), iterate and buffer rows yourself instead of computing "next key"
arithmetic by hand:

```php
$page = [];
$flush = function (array $page): void {
    handlePage($page);
};

foreach ($client->scanPrefixIterator('user:', batchSize: 1000) as $row) {
    $page[] = $row;
    if (count($page) >= 1000) {
        $flush($page);
        $page = [];
    }
}
if ($page !== []) {
    $flush($page);
}
```

> **Note:** an end key for a prefix is **not** obtained by incrementing the
> prefix's last byte when it is `0xFF` — the correct rule
> (`RawKvSplitter::calculatePrefixEndKey()`, used by `scanPrefix()` and
> `scanPrefixIterator()`) trims trailing `0xFF` bytes and increments the
> preceding byte. Hand-rolled `chr($lastByte + 1)` paginators silently produce
> a *smaller* end key for `0xFF`-terminated prefixes and yield empty scans.
> Another reason to prefer the built-in iterators.

#### Parallel Scanning

```php
// Bounded parallel sample: batchScan() returns at most $limitPerRange rows
// from each range, so this is not a complete export. For a complete read,
// iterate each range with scanIterator() (or raise the limit and page on the
// last key you received).
function parallelScan(
    RawKvClient $client,
    string $prefix,
    int $limitPerRange = 10000,
    int $workers = 4
): array {
    $chars = '0123456789abcdef';
    $buckets = strlen($chars);

    // Reject counts that would divide by zero or create empty ranges.
    if ($workers < 1 || $workers > $buckets) {
        throw new \InvalidArgumentException('workers must be between 1 and ' . $buckets);
    }

    // Divide the hex keyspace into $workers contiguous, half-open ranges
    // [start, end): worker $i owns the bucket indices
    // [intdiv($i * $buckets, $workers), intdiv(($i + 1) * $buckets, $workers)).
    // Integer arithmetic only, so a worker count that does not divide 16 gets
    // uneven but complete ranges instead of a float offset.
    $ranges = [];
    for ($i = 0; $i < $workers; $i++) {
        $start = $prefix . $chars[intdiv($i * $buckets, $workers)];
        $end = $i === $workers - 1
            ? $prefix . 'g' // sorts after the last bucket, 'f'
            : $prefix . $chars[intdiv(($i + 1) * $buckets, $workers)];
        $ranges[] = [$start, $end];
    }

    // Scan ranges in parallel (using batchScan). The ranges are grouped by
    // region and sent as one RawBatchScan per region; requests to distinct
    // regions are dispatched concurrently, capped by
    // options['maxConcurrency'] (default 16, must be >= 1).
    //
    // Known limitation (issue #672): batchScan() bounds every PD
    // response (RegionScanBatch::MAX_REGIONS per ScanRegions call), but
    // it still materialises the whole region list of each sub-range
    // before dispatching, because it sends one scan per region. The
    // retained list is proportional to the number of regions in the
    // sub-range. Split very wide ranges into several batchScan()
    // sub-ranges when the region count is large.
    $results = $client->batchScan($ranges, eachLimit: $limitPerRange);
    
    // Merge results
    return array_merge(...$results);
}
```

## Error Handling Strategies

### Retry Strategies

> **You do not need your own retry loop.** The client already retries all
> transient TiKV errors internally (`NotLeader`, `EpochNotMatch`,
> `ServerIsBusy`, `StaleCommand`, `RegionNotFound`, gRPC transport errors)
> through a bounded `RetryExecutor`. Wrapping client calls in another
> user-level loop **multiplies** the total wait — the inner executor can
> already spend up to 30 attempts / 30 s wall-clock on one operation — the
> deadline is checked before each attempt and before each backoff sleep (the
> sleep is clamped to the remaining budget), so occupancy exceeds it only by
> the duration of the last in-flight RPC (bounded by the gRPC timeout
> option, not by the retry deadline) — and can pin PHP-FPM workers far
> longer than either layer intends.
>
> When any retry bound is reached — the attempt cap, the wall-clock deadline,
> the cumulative backoff budget or the ServerBusy budget — the operation
> throws `CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException`
> (extends `TiKvException`). Treat it as a **hard failure**, not as a signal
> to retry again; it exposes `attempts()` and `elapsedOrBackoffMs()` for
> diagnostics, `getPrevious()` for the original TiKV error, and `getRawKey()`
> for the un-redacted key (the message itself is redacted — issue #269).

Built-in retry budgets (full reference incl. per-error backoff strategies:
[docs/configuration.md — Retry and Backoff](configuration.md#retry-and-backoff)):

| Budget | Default | Exhaustion surfaces as | Tunable via |
|--------|---------|------------------------|-------------|
| Max attempts | 30 (`RetryExecutor::DEFAULT_MAX_ATTEMPTS`) | `RetryBudgetExhaustedException` | `RetryExecutor` constructor (no client option) |
| Cumulative backoff budget (`maxBackoffMs`) | 20 000 ms | `RetryBudgetExhaustedException` | client constructor argument |
| ServerBusy sleep budget (`serverBusyBudgetMs`) | 60 000 ms (`RawKvClient::DEFAULT_SERVER_BUSY_BUDGET_MS`) | `RetryBudgetExhaustedException` | `RawKvClient` constructor argument (fixed at 60 s on the transactional API) |
| Wall-clock deadline (`retryDeadlineMs`) | 30 000 ms, `0` disables (`RetryExecutor::DEFAULT_RETRY_DEADLINE_MS`) | `RetryBudgetExhaustedException` | `options['retryDeadlineMs']` on `RawKvClient::create()` / `TxnKvClient::create()` |

The three time/backoff budgets are scoped to **one logical operation**
(issue #223): all regions and pages of one `scan()`, `batchGet()` or
`commit()` share them, and a later operation starts from zero. The attempt
cap is per retry loop (one region/page).

With the default 60 s ServerBusy budget and 30 s deadline, the deadline is
the binding bound: the budget is charged from the scheduled backoff before
the sleep is clamped, so the accumulated charge is bounded by roughly
`deadline + 10 s` ≈ 40 s, still below 60 s. The deadline is guaranteed to
bind first only while the budget is at least one maximum ServerBusy backoff
(~10 s) above it; when the budget is within ~10 s of the deadline or below
it, either can bind. Under the defaults a sustained `ServerIsBusy` storm
therefore surfaces as
`RetryBudgetExhaustedException` with the region error in `getPrevious()`; a
budget that binds first throws the same class, with the `ServerIsBusy` error
as `getPrevious()`. See
[ServerBusy Budget vs Retry Deadline](configuration.md#serverbusy-budget-vs-retry-deadline).

What you should handle at the application level instead:

```php
use CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException;

try {
    $value = $client->get($key);
} catch (RetryBudgetExhaustedException $e) {
    // The client gave up after exhausting one of its retry budgets (attempt
    // cap, wall-clock deadline, cumulative backoff or ServerBusy budget).
    // Log/alert with $e->attempts() and $e->elapsedOrBackoffMs(); inspect
    // $e->getPrevious() for the original TiKV error. Surface the
    // failure to your caller or queue the work for later — do NOT
    // immediately retry in a tight loop.
    throw $e;
}
```

For cross-request availability patterns (failing fast after repeated
consecutive failures, serving stale data while TiKV recovers), see the
circuit-breaker and graceful-degradation examples below.

#### Circuit Breaker

```php
class CircuitBreaker
{
    private int $failureThreshold;
    private int $recoveryTimeout;
    private int $failures = 0;
    private ?int $lastFailureTime = null;
    private string $state = 'CLOSED';  // CLOSED, OPEN, HALF_OPEN
    
    public function __construct(
        int $failureThreshold = 5,
        int $recoveryTimeout = 60
    ) {
        $this->failureThreshold = $failureThreshold;
        $this->recoveryTimeout = $recoveryTimeout;
    }
    
    public function call(callable $operation): mixed
    {
        if ($this->state === 'OPEN') {
            if ($this->shouldAttemptReset()) {
                $this->state = 'HALF_OPEN';
            } else {
                throw new RuntimeException("Circuit breaker is OPEN");
            }
        }
        
        try {
            $result = $operation();
            $this->onSuccess();
            return $result;
        } catch (Exception $e) {
            $this->onFailure();
            throw $e;
        }
    }
    
    private function onSuccess(): void
    {
        $this->failures = 0;
        $this->state = 'CLOSED';
    }
    
    private function onFailure(): void
    {
        $this->failures++;
        $this->lastFailureTime = time();
        
        if ($this->failures >= $this->failureThreshold) {
            $this->state = 'OPEN';
        }
    }
    
    private function shouldAttemptReset(): bool
    {
        return (time() - $this->lastFailureTime) >= $this->recoveryTimeout;
    }
}

// Usage
$breaker = new CircuitBreaker(failureThreshold: 3);

$value = $breaker->call(function() use ($client, $key) {
    return $client->get($key);
});
```

### Graceful Degradation

```php
class ResilientCache
{
    private RawKvClient $client;
    private array $fallbackCache = [];
    private bool $tiKvAvailable = true;
    
    public function get(string $key): ?string
    {
        if (!$this->tiKvAvailable) {
            return $this->fallbackCache[$key] ?? null;
        }
        
        try {
            $value = $this->client->get($key);
            
            // Update fallback cache
            if ($value !== null) {
                $this->fallbackCache[$key] = $value;
            }
            
            return $value;
        } catch (TiKvException $e) {
            $this->tiKvAvailable = false;
            
            // Schedule recovery check
            $this->scheduleRecovery();
            
            // Return from fallback
            return $this->fallbackCache[$key] ?? null;
        }
    }
    
    private function scheduleRecovery(): void
    {
        // In real implementation, use a timer or background process
        // For now, just mark for retry on next request
        $this->tiKvAvailable = true;  // Will retry on next call
    }
}
```

## Monitoring and Observability

### Metrics Collection

The client ships a built-in, opt-in metrics hook: implement
[`MetricsInterface`](../src/Client/Observability/MetricsInterface.php) and
pass it via the `metrics` option. There is no need to wrap client methods in
a decorator to time operations — the library already reports RPC counts,
per-RPC latency, retries and region-cache behaviour from inside the client,
which an external wrapper cannot see.

The interface has seven methods (full reference with emitted tag examples:
[Configuration → Metrics and Observability](configuration.md#metrics-and-observability)):

| Method                 | Reported when                                            |
|------------------------|----------------------------------------------------------|
| `rpcStarted()`         | An outbound gRPC call is dispatched                       |
| `rpcCompleted()`       | The call returns — carries duration in ms + success flag  |
| `retryAttempted()`     | A retryable error triggers another attempt                |
| `regionCacheHit()`     | A region was served from the client's region cache — or, tagged `epoch_not_match_refresh`, refreshed from an `EpochNotMatch` payload (#858) |
| `regionCacheMiss()`    | The cache missed and PD had to be queried                 |
| `regionInvalidated()`  | A region was dropped from the cache (e.g. `region_error:epoch_not_match`, `retry_region_error:epoch_not_match`, `fatal_region_error`); non-routing errors keep the entry, and a successful executor-side `EpochNotMatch` `current_regions` refresh is a superseding `put()` that emits no `regionInvalidated()` of its own (issue #246) — it is counted by `regionCacheHit('epoch_not_match_refresh')` instead (issue #858) |
| `storeHealthChanged()` | A store entered its failure cooldown or recovered from one (issue #424) |

For calls sent through `callAsync()`, `rpcCompleted()` fires when the future settles (`wait()`, failure, `cancel()`, also from `__destruct`). The duration covers dispatch to settle, including time before `wait()` is called (queueing in windowed fan-outs).

Implementations must never throw; if one does, `GrpcClient` logs a warning and swallows the error from both `rpcStarted()` and `rpcCompleted()`, so the transport exception of a gRPC call is never replaced. The retry and region-cache counters are emitted directly and are not protected yet. The default is a no-op backend (`NoOpMetrics`): a call pays one empty-method
dispatch, and the 2PC and lock-resolution paths take one timestamp for the
optional detailed timings. It accepts every call — empty, binary or
oversized tags, negative durations and store IDs included — and records
nothing, so no call site can fail on the default backend. A ready-made
in-memory recorder for tests and benchmarks
ships as [`InMemoryMetrics`](../src/Client/Observability/InMemoryMetrics.php)
with `getRpcStarted(string $operation)`, `getRpcSucceeded(string $operation)`,
`getRetries(string $operation)`, `getCacheHits(string $operation)`,
`getMeanLatencyMs(string $operation)`, `getInvalidations(string $reason)`
(this one keys on the invalidation *reason*, not an operation tag) and
`reset()`.

Production-shaped example — the library ships a dependency-free Prometheus
adapter, so no extra Composer package is needed:

```php
use CrazyGoat\TiKV\Client\Observability\PrometheusMetrics;

$metrics = new PrometheusMetrics();
$client = RawKvClient::create(
    pdEndpoints: ['127.0.0.1:2379'],
    options: ['metrics' => $metrics],
);

// In your HTTP metrics endpoint (any PSR-7/PSR-15 framework):
header('Content-Type: ' . PrometheusMetrics::CONTENT_TYPE);
echo $metrics->render();
```

`render()` emits counters and histograms in the Prometheus text exposition
format (`tikv_client_rpc_duration_seconds`, `tikv_client_retries_total`,
`tikv_client_region_cache_hits_total`, …). Durations are in seconds, as
Prometheus expects. The default histogram buckets span 1 ms to 10 s; pass
your own ascending list of second bounds to the constructor when your SLOs
need a different resolution:

```php
$metrics = new PrometheusMetrics([0.005, 0.01, 0.05, 0.1, 0.5, 1.0]);
```

The adapter is single-process state, like `InMemoryMetrics`: every PHP-FPM
worker exposes its own counters and Prometheus sums the `_total` series
across instances. For cross-process aggregation, implement
`MetricsInterface` on top of a shared store.

#### Extended metrics

`MetricsInterface` is frozen, so the richer signals live in the optional
[`DetailedMetricsInterface`](../src/Client/Observability/DetailedMetricsInterface.php).
Implement it **in addition to** `MetricsInterface` (use
`PrometheusMetrics` or `InMemoryMetrics`, or copy either as a starting
point) to receive:

| Method | Reported when |
|---|---|
| `backoffCompleted()` | A retry loop waited a backoff interval; carries the backoff type, attempt and the duration actually slept (ms) |
| `storeAttemptCompleted()` | One RPC attempt finished against a store; carries the store ID, success flag and the error kind (`server_is_busy`, `transport`, …) |
| `lockResolved()` | One lock-resolution attempt finished; result is `resolved`, `live` or `error`, with its duration |
| `twoPhasePhaseCompleted()` | One 2PC phase (`prewrite` or `commit`) finished, with its duration and success flag; 1PC and async commit emit only `prewrite` |

A backend that implements only `MetricsInterface` keeps working unchanged:
the client probes with `instanceof DetailedMetricsInterface` and simply
skips the extra calls.

For tests and quick diagnostics, skip the adapter entirely:

```php
use CrazyGoat\TiKV\Client\Observability\InMemoryMetrics;

$metrics = new InMemoryMetrics();
$client = RawKvClient::create(pdEndpoints: ['127.0.0.1:2379'], options: ['metrics' => $metrics]);
// ... run operations ...

echo $metrics->getMeanLatencyMs('tikvpb.Tikv/RawGet'); // mean latency of completed RawGet RPCs
echo $metrics->getRetries('NotLeader');                 // retries tagged with the backoff type
echo $metrics->getStoreFailures(1);                     // failed attempts against store 1
echo $metrics->getTwoPhaseCount('prewrite');            // 2PC prewrite phases observed
```

### Tracing

Tracing is a separate opt-in callback, not part of the metrics interface.
Pass a [`TraceEventInterface`](../src/Client/Observability/TraceEventInterface.php)
as `options['tracer']` and the client emits structured events; mapping them
to spans is up to you, so the library needs no OpenTelemetry dependency.

| Category | Events | Emitted by |
|---|---|---|
| `TraceCategory::KV_REQUEST` | `rpc_started`, `rpc_completed` | The gRPC transport, once per call |
| `TraceCategory::TXN_2PC` | `prewrite_started`, `prewrite_completed`, `commit_started`, `commit_completed`, `one_pc_completed`, `async_commit_completed` | `TxnKv` commit |
| `TraceCategory::TXN_LOCK_RESOLVE` | `lock_resolve_started`, `lock_resolve_completed` | Lock resolution |

Fields are scalar attributes (`operation`, `eventId`, `durationMs`,
`success`, `commitTs`, `result`, …). A paired `*_started` / `*_completed`
event carries the same opaque `eventId`, so a bridge can correlate them
even while several calls or transactions are in flight. A tracer that throws
is logged and swallowed, exactly like a metrics backend, so tracing never
breaks the data path.

An OpenTelemetry bridge is a few lines:

```php
use CrazyGoat\TiKV\Client\Observability\TraceCategory;
use CrazyGoat\TiKV\Client\Observability\TraceEventInterface;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\TracerInterface;

final class OpenTelemetryTracer implements TraceEventInterface
{
    /** @var array<string, \OpenTelemetry\API\Trace\SpanInterface> */
    private array $spans = [];

    public function __construct(private readonly TracerInterface $tracer)
    {
    }

    public function traceEvent(string $category, string $event, array $fields = []): void
    {
        $key = $category . ':' . ($fields['eventId'] ?? 'default');

        if (str_ends_with($event, '_started')) {
            $this->spans[$key] = $this->tracer
                ->spanBuilder($event)
                ->setSpanKind(SpanKind::KIND_CLIENT)
                ->setAttributes(array_map('strval', $fields))
                ->startSpan();

            return;
        }

        $span = $this->spans[$key] ?? null;
        if ($span === null) {
            return;
        }

        $span->setAttributes(array_map('strval', $fields));
        $span->end();
        unset($this->spans[$key]);
    }
}

$client = RawKvClient::create(
    pdEndpoints: ['127.0.0.1:2379'],
    options: ['tracer' => new OpenTelemetryTracer($otelTracer)],
);
```

`InMemoryTracer` records events in order for tests; inspect them with
`getEvents()` or `eventNames(TraceCategory::TXN_2PC)`.

### Health Checks

Use the purpose-built `healthCheck()` instead of probing with a write and a
delete. It issues a PD `GetMembers` RPC, touches no user data, and does not
depend on any region being available:

```php
use CrazyGoat\TiKV\Client\Exception\ClientClosedException;
use CrazyGoat\TiKV\Client\Exception\HealthCheckException;

try {
    $clusterId = $client->healthCheck();   // int|string|null; null = PD answered without a cluster ID
} catch (ClientClosedException $e) {
    // close() was called; the probe did not run
} catch (HealthCheckException $e) {
    // PD unreachable or rejected GetMembers; $e->getPrevious() is the cause
}
```

`healthCheck()` proves that the client is open and that PD answers. It does
**not** exercise the TiKV write path: it never resolves a region, reads or
writes a key, so a cluster whose stores are down or whose write path is degraded
can still pass. If a readiness probe has to cover reads too, pair the PD probe
with one shallow read of a key your deployment maintains:

```php
use CrazyGoat\TiKV\Client\Exception\TiKvException;

try {
    $client->healthCheck();                            // PD is reachable
    $healthy = $client->get('health:canary') !== null; // region + store are reachable
} catch (TiKvException $e) {
    $healthy = false;
}
```

The read exercises region resolution and the read path; it still does not prove
that writes work. Do not use a synthetic write/delete as a probe: at probe
frequency it adds continuous write traffic to the cluster, and it fails whenever
the write path is degraded even though the cluster is reachable. Monitor the
write path through your application's own traffic and the counters exposed by
`getMetrics()`.

The data path also tracks per-store health internally (issue #424): after three
consecutive `UNAVAILABLE` or `DEADLINE_EXCEEDED` failures within a 60-second
window a store is skipped for a one-second cooldown and then probed again.
Failures are attributed to the store the failing RPC actually targeted, so a PD
outage or a nested RPC against another store does not demote the outer store,
and replica reads skip a store in cooldown. `healthCheck()` does not report that
state — it is visible through `MetricsInterface::storeHealthChanged()` when a
metrics backend is configured.

See [Operations → Cluster and lifecycle](operations.md#cluster-and-lifecycle)
for the signatures, return values and exceptions.

## Security

### TLS Best Practices

Use the explicit TLS option keys: `caCertFile`, `clientCertFile` and
`clientKeyFile` for files, `caCertPem`, `clientCertPem` and `clientKeyPem` for
inline PEM content. The legacy `caCert`, `clientCert` and `clientKey` keys are
**deprecated** — they guess between a file path and inline PEM, and they cannot
be restricted to a base directory.

The optional `caCertBaseDir` and `clientCertBaseDir` options restrict **where
the certificate files may live**: the path is canonicalized with `realpath()`
before the comparison, so a `..` segment or a symlink cannot pull in a file
from outside the base directory, and the check compares directory boundaries
rather than a string prefix, so a sibling directory such as `/etc/tikv-attacker`
does not pass a base of `/etc/tikv`. `caCertBaseDir` guards `caCertFile`;
`clientCertBaseDir` guards both `clientCertFile` and `clientKeyFile`.

```php
// Production TLS configuration
$options = [
    'tls' => [
        // Always verify server certificate
        'caCertFile' => '/etc/ssl/certs/tikv-ca.crt',
        // Optional: keep the certificate inside one directory
        'caCertBaseDir' => '/etc/ssl/certs',

        // Use client certificates for mutual TLS
        'clientCertFile' => '/etc/ssl/certs/tikv-client.crt',
        'clientKeyFile' => '/etc/ssl/private/tikv-client.key',
        // Optional: both client files must resolve inside this directory
        'clientCertBaseDir' => '/etc/ssl',
    ],
];

// Certificate rotation (reload without restart)
class RotatingTlsClient
{
    private RawKvClient $client;
    private array $config;
    private int $lastReload;

    public function __construct(array $config)
    {
        $this->config = $config;
        $this->reload();
    }

    public function reload(): void
    {
        if (isset($this->client)) {
            $this->client->close();
        }

        // Reload certificates from disk (inline PEM content)
        $options = [
            'tls' => [
                'caCertPem' => file_get_contents($this->config['caCertFile']),
                'clientCertPem' => file_get_contents($this->config['clientCertFile']),
                'clientKeyPem' => file_get_contents($this->config['clientKeyFile']),
            ],
        ];
        
        $this->client = RawKvClient::create(
            $this->config['endpoints'],
            options: $options
        );
        
        $this->lastReload = time();
    }
    
    public function getClient(): RawKvClient
    {
        // Reload every hour
        if (time() - $this->lastReload > 3600) {
            $this->reload();
        }
        
        return $this->client;
    }
}
```

### Data Encryption

For sensitive data, encrypt before storing:

```php
class EncryptedTiKvClient
{
    private RawKvClient $client;
    private string $encryptionKey;
    
    public function put(string $key, string $value): void
    {
        $encrypted = $this->encrypt($value);
        $this->client->put($key, $encrypted);
    }
    
    public function get(string $key): ?string
    {
        $encrypted = $this->client->get($key);
        return $encrypted !== null ? $this->decrypt($encrypted) : null;
    }
    
    private function encrypt(string $data): string
    {
        $iv = random_bytes(16);
        $encrypted = openssl_encrypt(
            $data,
            'AES-256-GCM',
            $this->encryptionKey,
            OPENSSL_RAW_DATA,
            $iv,
            $tag
        );
        return base64_encode($iv . $tag . $encrypted);
    }
    
    private function decrypt(string $data): string
    {
        $decoded = base64_decode($data);
        $iv = substr($decoded, 0, 16);
        $tag = substr($decoded, 16, 16);
        $ciphertext = substr($decoded, 32);
        
        return openssl_decrypt(
            $ciphertext,
            'AES-256-GCM',
            $this->encryptionKey,
            OPENSSL_RAW_DATA,
            $iv,
            $tag
        );
    }
}
```

## Multi-Region Considerations

### Cross-Region Latency

When TiKV spans multiple regions:

```php
class MultiRegionClient
{
    private array $regionClients = [];
    
    public function __construct(array $regionConfigs)
    {
        foreach ($regionConfigs as $region => $config) {
            $this->regionClients[$region] = RawKvClient::create($config['endpoints']);
        }
    }
    
    public function get(string $key, string $preferredRegion = 'local'): ?string
    {
        // Try preferred region first
        $client = $this->regionClients[$preferredRegion];
        $value = $client->get($key);
        
        if ($value !== null) {
            return $value;
        }
        
        // Fallback to other regions
        foreach ($this->regionClients as $region => $client) {
            if ($region === $preferredRegion) {
                continue;
            }
            
            $value = $client->get($key);
            if ($value !== null) {
                return $value;
            }
        }
        
        return null;
    }
}
```

### Data Locality

Route requests to nearest TiKV:

```php
class LocalityAwareRouter
{
    private string $localRegion;
    private array $regionClients;
    
    public function getClientForKey(string $key): RawKvClient
    {
        // Determine which region owns this key
        $region = $this->determineRegion($key);
        
        // If local region has replica, use it
        if ($this->hasLocalReplica($region)) {
            return $this->regionClients[$this->localRegion];
        }
        
        // Otherwise use the owning region
        return $this->regionClients[$region];
    }
    
    private function determineRegion(string $key): string
    {
        // Use key prefix or hash to determine region
        if (str_starts_with($key, 'us:')) return 'us';
        if (str_starts_with($key, 'eu:')) return 'eu';
        if (str_starts_with($key, 'ap:')) return 'ap';
        return 'default';
    }
}
```

## See Also

- [Configuration](configuration.md) - Basic configuration options
- [Operations](operations.md) - All available operations
- [Troubleshooting](troubleshooting.md) - Solving common issues
- [Architecture](architecture.md) - Understanding the internals
