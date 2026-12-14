<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Connection;

use CrazyGoat\Proto\Pdpb\RequestHeader;
use CrazyGoat\Proto\Pdpb\TsoRequest;
use CrazyGoat\Proto\Pdpb\TsoResponse;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\InvalidStateException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Observability\DebugLogging;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

/**
 * PD TSO oracle: pooling, batching and low-resolution caching of PD
 * timestamps.
 *
 * `getTimestamp()` serves consecutive values from a small per-client pool
 * (issue #292); `getTimestampBatch()` issues one explicitly-sized grant
 * (issue #420) and `getLowResolutionTimestamp()` adds a staleness-bounded
 * cache for staleness-tolerant consumers.
 *
 * TSO timestamps carry an 18-bit logical counter inside one physical
 * millisecond; a single TSO grant of $count timestamps covers the
 * consecutive values base - $count + 1 … base (PD's response timestamp
 * is the highest of the grant — see client-rust's `allocate_timestamps`).
 * Plain integer addition/subtraction composes/wraps the logical part
 * correctly.
 */
final class TimestampOracle
{
    /** Number of logical bits inside one physical millisecond (issue #420). */
    private const LOGICAL_SHIFT = 18;

    /**
     * Default number of timestamps requested per pooled TSO grant
     * (issue #292). Kept inside the 32–128 range suggested by the audit:
     * large enough to amortise the RPC over many `getTimestamp()` calls,
     * small enough that the pooled physical window stays short.
     */
    public const DEFAULT_TIMESTAMP_POOL_SIZE = 64;

    /**
     * Upper bound on `tsoPoolSize` (issue #292) and on the public
     * `getTimestampBatch()` count: both reach `TsoRequest.count` (a
     * uint32), and the pool path also sizes the in-memory pool, so one cap
     * bounds the wire grant and the derived timestamp array alike. A
     * larger grant lengthens the pooled physical window — and with it the
     * real-time-ordering risk of serving an old timestamp — while the
     * RPC-amortisation benefit flattens out.
     */
    public const MAX_TIMESTAMP_POOL_SIZE = 1000;

    /**
     * Default maximum age (ms) of a pooled timestamp before the pool is
     * discarded and refilled (issue #292). This bounds the
     * real-time-ordering window: a pooled timestamp fetched up to this
     * many ms ago may be served after a concurrent commit, handing out a
     * `start_ts` below that `commit_ts` (stale read / spurious
     * `TxnAbortedByGcException`). A 64-timestamp grant spans well under
     * 1 ms of physical time, so 5 ms keeps reuse a small, documented
     * multiple of the grant's own window while still amortising the TSO
     * RPC over many `getTimestamp()` calls — the safety/performance
     * tradeoff.
     */
    public const DEFAULT_TIMESTAMP_POOL_MAX_AGE_MS = 5;

    public const DEFAULT_TSO_TIMEOUT_MS = 3000;

    /** Cached low-resolution timestamp, or null when not populated. */
    private ?int $lowResCachedTs = null;
    /** Wall-clock milliseconds (per {@see $clock}) at which the cache was filled. */
    private ?int $lowResCachedAtMs = null;
    /** Wall-clock milliseconds source for the low-resolution cache. */
    private readonly \Closure $clock;

    /** Address source for the TSO RPC — shared with PdClient so TSO follows the PD leader. */
    private readonly \Closure $pdAddress;

    /** Number of timestamps requested per pooled TSO grant (issue #292). */
    private readonly int $poolSize;
    /** Maximum age (ms) of a pooled timestamp before refilling (issue #292). */
    private readonly int $poolMaxAgeMs;
    /** Process-id source for the fork guard (issue #292). */
    private readonly \Closure $pid;

    /** @var list<int> remaining timestamps from the last pooled grant (ascending) */
    private array $timestampPool = [];
    /** Index of the next unserved timestamp in {@see $timestampPool}. */
    private int $poolOffset = 0;
    /** Wall-clock milliseconds at which the current pool was fetched. */
    private ?int $poolFetchedAtMs = null;
    /** Cluster ID observed when the pool was fetched (null = not yet learned). */
    private ?string $poolClusterId = null;
    /** PID that fetched the pool; a fork invalidates the pool. */
    private ?int $poolPid = null;

    /** Canonical unsigned decimal expected cluster ID (issue #818). */
    private readonly ?string $expectedClusterId;
    /**
     * Whether this oracle emits its debug records at all.
     *
     * A pooled-timestamp read checks the pool on every call, and every
     * discard builds a context array a level-filtered logger throws away.
     * {@see DebugLogging} asks the logger once, at construction (issue
     * #715); reconfigure the logger before the client is built — see
     * `docs/configuration.md`.
     */
    private readonly bool $debugEnabled;

    /**
     * @param \Closure(): (int|string|null) $getClusterId
     * @param \Closure(int|string): void $setClusterId
     * @param int|null $lowResMaxStalenessMs maximum allowed staleness (ms) of the
     *                                       low-resolution timestamp cache;
     *                                       null = no caching (default), 0 = a
     *                                       cached value may be reused only
     *                                       within the same wall-clock
     *                                       millisecond (never stale data)
     * @param \Closure(): int $clock wall-clock milliseconds; injectable for tests
     * @param int|null $poolSize number of timestamps requested per pooled TSO
     *                           grant (issue #292). null = the default
     *                           ({@see self::DEFAULT_TIMESTAMP_POOL_SIZE});
     *                           1 disables pooling; must be >= 1 and
     *                           <= {@see self::MAX_TIMESTAMP_POOL_SIZE}
     * @param int|null $poolMaxAgeMs maximum age (ms) a pooled timestamp may
     *                               reach before the pool is discarded and
     *                               refilled; null = the default
     *                               ({@see self::DEFAULT_TIMESTAMP_POOL_MAX_AGE_MS});
     *                               must be >= 0
     * @param (\Closure(): int)|null $pid process-id source for the fork guard;
     *                                 null = getmypid(); injectable for tests
     * @param string|(\Closure(): string) $pdAddress PD endpoint for the TSO
     *        RPC. PdClient passes a closure over its current (leader-aware)
     *        address so TSO follows the same leader (issue #416, GAP-02);
     *         a plain string is accepted for standalone/test use.
     * @param (\Closure(): void)|null $onTransportFailure invoked when a TSO
     *        RPC fails at transport level or when its cluster ID does not
     *        match this client's cluster (issue #819), after cluster-id
     *        handling and before the failure propagates, so the owning
     *        PdClient can fail over
     * @param int $tsoTimeoutMs deadline for every `Tso` RPC this oracle
     *        issues when the caller does not pass one explicitly (issue
     *        #260). Added last so the #292 positional signature stays
     *        stable; {@see TimeoutConfig} supplies the value, whose default
     *        is {@see self::DEFAULT_TSO_TIMEOUT_MS}
     * @param int|string|null $expectedClusterId cluster ID every TSO response
     *        must report (issue #308, SEC-05). null = learn and adopt the ID PD
     *        reports (the historical behaviour). A non-null value must be a
     *        positive int or its canonical unsigned decimal string, so a
     *        uint64 above `PHP_INT_MAX` can be pinned (issue #818); a response
     *        header or a cluster-id mismatch error naming another ID throws
     *        before a timestamp is served.
     */
    public function __construct(
        private readonly GrpcClientInterface $grpc,
        string|\Closure $pdAddress,
        private readonly \Closure $getClusterId,
        private readonly \Closure $setClusterId,
        private readonly LoggerInterface $logger = new NullLogger(),
        private readonly ?int $lowResMaxStalenessMs = null,
        ?\Closure $clock = null,
        ?int $poolSize = null,
        ?int $poolMaxAgeMs = null,
        ?\Closure $pid = null,
        private readonly ?\Closure $onTransportFailure = null,
        private readonly int $tsoTimeoutMs = self::DEFAULT_TSO_TIMEOUT_MS,
        int|string|null $expectedClusterId = null,
    ) {
        $this->pdAddress = $pdAddress instanceof \Closure
            ? $pdAddress
            : static fn(): string => $pdAddress;
        $this->clock = $clock ?? static fn(): int => (int) (microtime(true) * 1000);

        if ($tsoTimeoutMs <= 0) {
            // A non-positive TSO deadline is a configuration error
            // (issue #276, GRPC-17); rejecting it here reports it where the
            // mistake was made instead of deep inside the transport.
            throw new InvalidArgumentException(sprintf(
                'tsoTimeoutMs must be greater than 0, got %d',
                $tsoTimeoutMs,
            ));
        }

        $resolvedPoolSize = $poolSize ?? self::DEFAULT_TIMESTAMP_POOL_SIZE;
        if ($resolvedPoolSize < 1) {
            throw new InvalidArgumentException('Timestamp pool size must be >= 1');
        }
        if ($resolvedPoolSize > self::MAX_TIMESTAMP_POOL_SIZE) {
            throw new InvalidArgumentException(sprintf(
                'Timestamp pool size must be <= %d',
                self::MAX_TIMESTAMP_POOL_SIZE,
            ));
        }
        $this->poolSize = $resolvedPoolSize;

        $resolvedPoolMaxAgeMs = $poolMaxAgeMs ?? self::DEFAULT_TIMESTAMP_POOL_MAX_AGE_MS;
        if ($resolvedPoolMaxAgeMs < 0) {
            throw new InvalidArgumentException('Timestamp pool max age must be >= 0');
        }
        $this->poolMaxAgeMs = $resolvedPoolMaxAgeMs;

        $this->pid = $pid ?? static fn(): int => (int) getmypid();
        $this->debugEnabled = DebugLogging::handlesDebug($logger);

        $this->expectedClusterId = ClusterId::normalizeExpected($expectedClusterId);
    }

    /**
     * Build the cluster-ID guard for one check (issue #902).
     *
     * Not stored: the guard takes closures that may bind their owner,
     * and a stored guard would keep a reference cycle alive past the
     * owner's refcount drop. The guard is stateless given the closures
     * and the expected ID, so rebuilding per check changes nothing.
     */
    private function clusterIdGuard(): ClusterIdGuard
    {
        return new ClusterIdGuard(
            $this->getClusterId,
            $this->setClusterId,
            $this->expectedClusterId,
            $this->logger,
        );
    }

    /**
     * Request a monotonically increasing timestamp from PD's TSO service.
     *
     * Since issue #292 the oracle keeps a small pool of consecutive
     * timestamps obtained from a single `Tso` RPC (`count = poolSize`,
     * default {@see self::DEFAULT_TIMESTAMP_POOL_SIZE}). Each call hands
     * out the next pooled value, so N calls cost roughly N / poolSize
     * round trips. The pool is discarded — and a fresh grant requested —
     * whenever it is exhausted, outlives its real-time-ordering window
     * (`poolMaxAgeMs`, default
     * {@see self::DEFAULT_TIMESTAMP_POOL_MAX_AGE_MS}), the process forks,
     * or the cluster ID changes.
     *
     * Fails closed on TSO unavailability: a locally fabricated timestamp
     * would violate TiKV MVCC ordering (snapshot isolation / global ordering),
     * so callers must observe the failure and decide whether to retry or
     * abort the transaction.
     *
     * @param int|null $timeoutMs Deadline in milliseconds for the `Tso` RPC; null
     *                            means the configured TimeoutConfig::$tsoTimeoutMs (#260)
     *
     * @throws TiKvException when the TSO RPC fails or returns an invalid response
     * @throws InvalidArgumentException when $timeoutMs is not positive
     */
    public function getTimestamp(?int $timeoutMs = null): int
    {
        $this->assertPositiveTimeout($timeoutMs);

        if ($this->poolSize <= 1) {
            return $this->getTimestampBatch(1, $timeoutMs)[0];
        }

        $this->discardPoolIfInvalid();

        if ($this->poolOffset < count($this->timestampPool)) {
            /** @var int $pooled */
            $pooled = $this->timestampPool[$this->poolOffset];
            $this->poolOffset++;

            return $pooled;
        }

        return $this->refillPool($timeoutMs);
    }

    /**
     * Request a batch of monotonically increasing timestamps from PD's
     * TSO service in a single RPC (issue #420, GAP-06).
     *
     * A single `Tso` request with `count = $count` costs one round trip
     * and yields a consecutive range of timestamps; PD's response
     * timestamp is the highest of the granted range, so the range is
     * handed out in ascending order as
     * `base - (n - 1) … base` (plain integer arithmetic composes and
     * wraps the 18-bit logical counter inside the physical millisecond
     * correctly).
     *
     * An explicit batch advances PD beyond any pooled range, so the
     * internal pool is discarded first: serving a pooled timestamp
     * afterwards could return a value below one this batch already
     * returned. Use {@see getTimestamp()} for the pooled path.
     *
     * @param int $count number of timestamps to request (>= 1 and
     *                   <= {@see self::MAX_TIMESTAMP_POOL_SIZE})
     * @param int|null $timeoutMs Deadline in milliseconds for the `Tso` RPC; null
     *                            means the configured TimeoutConfig::$tsoTimeoutMs (#260)
     *
     * @return list<int> at most $count monotonically increasing timestamps
     *                   (PD may grant fewer than requested; never fewer than 1)
     *
     * @throws InvalidArgumentException when $count is < 1 or
     *                                  > {@see self::MAX_TIMESTAMP_POOL_SIZE}
     * @throws TiKvException when the TSO RPC fails or returns an invalid response
     * @throws InvalidArgumentException when $timeoutMs is not positive
     */
    public function getTimestampBatch(int $count, ?int $timeoutMs = null): array
    {
        $this->assertPositiveTimeout($timeoutMs);

        if ($count < 1) {
            throw new InvalidArgumentException('Timestamp batch count must be >= 1');
        }
        if ($count > self::MAX_TIMESTAMP_POOL_SIZE) {
            throw new InvalidArgumentException(sprintf(
                'Timestamp batch count must be <= %d',
                self::MAX_TIMESTAMP_POOL_SIZE,
            ));
        }

        $this->resetPool();

        return $this->requestTimestampRange($count, $timeoutMs);
    }

    /**
     * Reject a non-positive timeout at the call site (issue #276, GRPC-17),
     * where the mistake was made — not deep inside the transport.
     */
    private function assertPositiveTimeout(?int $timeoutMs): void
    {
        if ($timeoutMs !== null && $timeoutMs <= 0) {
            throw new InvalidArgumentException(sprintf(
                'timeoutMs must be greater than 0, got %d',
                $timeoutMs,
            ));
        }
    }

    /**
     * Issue one `Tso` RPC and return up to $count consecutive timestamps.
     *
     * Deliberately pool-unaware: callers that must not disturb the pooled
     * stream (the pool refill itself, and the low-resolution cache) use
     * this method; {@see getTimestampBatch()} wraps it and discards the
     * pool first.
     *
     * `null` is resolved here rather than at each public entry point: a
     * caller with no opinion inherits the configured {@see $tsoTimeoutMs}
     * instead of the unbounded deadline `null` used to mean (issue #260).
     *
     * @return list<int>
     *
     * @throws TiKvException when the TSO RPC fails or returns an invalid response
     */
    private function requestTimestampRange(int $count, ?int $timeoutMs): array
    {
        $request = new TsoRequest();
        $request->setHeader($this->createHeader());
        $request->setCount($count);

        try {
            $response = $this->callTso($request, $timeoutMs ?? $this->tsoTimeoutMs);
        } catch (GrpcException $e) {
            // Let the owning PdClient fail over to another endpoint before
            // this failure propagates: the endpoint is unusable whether the
            // gRPC call failed at transport level or the failure is a
            // cluster-ID mismatch error string that survived callTso()'s one
            // retry (issue #819). The closure is bound to its owning PdClient
            // already — do NOT rebind it to $this (a TimestampOracle) via
            // ->call($this): that is a PHP warning now and a fatal error in
            // PHP 9.
            $this->notifyEndpointUnusable();

            $this->logger->error('TSO request failed; refusing to fabricate a local timestamp', [
                'error' => $e->getMessage(),
                'grpcStatusCode' => $e->grpcStatusCode,
            ]);

            throw new TiKvException(
                sprintf('TSO request failed: %s', $e->getMessage()),
                $e->grpcStatusCode,
                $e,
            );
        } catch (InvalidStateException $e) {
            // A closed transport is not an endpoint failure worth rotating
            // away from: every endpoint would fail the same way (#819).
            throw $e;
        } catch (TiKvException $e) {
            // A TSO response header naming another cluster (or carrying none
            // while an expected ID is configured) is a cluster-ID failure,
            // not a transport one, so it reaches this branch. The endpoint
            // cannot serve this oracle; rotate before failing the request
            // closed (issue #819). Deliberately only around the RPC: an
            // invalid payload detected by extractTimestampRange() below is a
            // server bug, not a reason to mark the endpoint bad.
            $this->notifyEndpointUnusable();

            throw $e;
        }

        return $this->extractTimestampRange($response, $count);
    }

    /**
     * Tell the owning PdClient that the endpoint used by this oracle is
     * unusable, so the next PD or TSO call targets another configured
     * endpoint.
     */
    private function notifyEndpointUnusable(): void
    {
        if ($this->onTransportFailure instanceof \Closure) {
            ($this->onTransportFailure)();
        }
    }

    /**
     * Refill the pool from a fresh TSO grant and return its first
     * timestamp.
     *
     * Any previous pool is discarded first so a PD error leaves nothing
     * behind for a later call to serve.
     *
     * @throws TiKvException when the TSO RPC fails or returns an invalid response
     */
    private function refillPool(?int $timeoutMs): int
    {
        $this->resetPool();

        $fetchedAtMs = ($this->clock)();
        $range = $this->requestTimestampRange($this->poolSize, $timeoutMs);

        /** @var int $first */
        $first = array_shift($range);

        if ($range !== []) {
            $this->timestampPool = $range;
            $this->poolFetchedAtMs = $fetchedAtMs;
            $this->poolClusterId = $this->establishedClusterId();
            $this->poolPid = ($this->pid)();
        }

        return $first;
    }

    /**
     * Discard the pool when it can no longer be served safely.
     *
     * The pool is invalidated when:
     *  - it outlived its physical window (`age > poolMaxAgeMs`, or the
     *    clock jumped backwards — uncertain, so refill rather than risk a
     *    stale timestamp);
     *  - the process changed (fork guard: parent and child would otherwise
     *    hand out the same timestamps);
     *  - the cluster ID changed (a pool granted by another cluster must
     *    never be served).
     */
    private function discardPoolIfInvalid(): void
    {
        if ($this->poolOffset >= count($this->timestampPool)) {
            return;
        }

        $fetchedAtMs = $this->poolFetchedAtMs;
        if ($fetchedAtMs === null) {
            $this->resetPool();
            return;
        }

        $ageMs = ($this->clock)() - $fetchedAtMs;
        if ($ageMs < 0 || $ageMs > $this->poolMaxAgeMs) {
            if ($this->debugEnabled) {
                $this->logger->debug('Discarding TSO pool outside its physical window', ['ageMs' => $ageMs]);
            }
            $this->resetPool();
            return;
        }

        if ($this->poolPid !== ($this->pid)()) {
            if ($this->debugEnabled) {
                $this->logger->debug('Discarding TSO pool after process change');
            }
            $this->resetPool();
            return;
        }

        if ($this->poolClusterId !== $this->establishedClusterId()) {
            if ($this->debugEnabled) {
                $this->logger->debug('Discarding TSO pool after cluster ID change');
            }
            $this->resetPool();
        }
    }

    private function resetPool(): void
    {
        $this->timestampPool = [];
        $this->poolOffset = 0;
        $this->poolFetchedAtMs = null;
        $this->poolClusterId = null;
        $this->poolPid = null;
    }

    /**
     * Return a timestamp that is at most $lowResMaxStalenessMs old
     * (issue #420, GAP-06 low-resolution cache).
     *
     * With no staleness bound configured (default) this is equivalent to
     * a single fresh TSO RPC (`requestTimestampRange(1)`): every call
     * performs a fresh TSO RPC. With a bound set, repeated calls within
     * the bound reuse the cached timestamp and save the PD round trip —
     * suitable for staleness-tolerant consumers such as lock resolution
     * (`CheckTxnStatus.current_ts`), never for start/commit timestamps.
     *
     * This path deliberately bypasses the pooled `getTimestamp()` (it uses
     * the raw `requestTimestampRange()`): the low-resolution contract is a
     * fresh fetch, and serving from — or discarding — the pool here would
     * perturb the start/commit timestamp stream.
     *
     * @param int|null $timeoutMs Deadline in milliseconds for the `Tso` RPC; null
     *                            means the configured TimeoutConfig::$tsoTimeoutMs (#260)
     *
     * @throws TiKvException when the TSO RPC fails or returns an invalid response
     * @throws InvalidArgumentException when $timeoutMs is not positive
     */
    public function getLowResolutionTimestamp(?int $timeoutMs = null): int
    {
        $this->assertPositiveTimeout($timeoutMs);

        if ($this->lowResMaxStalenessMs === null) {
            return $this->requestTimestampRange(1, $timeoutMs)[0];
        }

        $cachedTs = $this->lowResCachedTs;
        $cachedAtMs = $this->lowResCachedAtMs;
        if ($cachedTs !== null && $cachedAtMs !== null) {
            $ageMs = ($this->clock)() - $cachedAtMs;
            if ($ageMs >= 0 && $ageMs <= $this->lowResMaxStalenessMs) {
                return $cachedTs;
            }
        }

        $ts = $this->requestTimestampRange(1, $timeoutMs)[0];
        $this->lowResCachedTs = $ts;
        $this->lowResCachedAtMs = ($this->clock)();

        return $ts;
    }

    private function createHeader(): RequestHeader
    {
        $header = new RequestHeader();
        $clusterId = $this->establishedClusterId();
        if ($clusterId !== null) {
            // The generated setter clamps a numeric string above PHP_INT_MAX
            // through intval(); the two's-complement int keeps the encoder's
            // uint64 varint correct (issue #818).
            $header->setClusterId(ClusterId::toSignedInt($clusterId));
        }

        return $header;
    }

    /**
     * Canonical unsigned decimal form of the established cluster ID, or null
     * when none is known yet. Reported zeros mean "not reported".
     */
    private function establishedClusterId(): ?string
    {
        $value = ($this->getClusterId)();
        if (!is_int($value) && !is_string($value)) {
            return null;
        }

        $canonical = ClusterId::normalizeReported($value);

        return $canonical === '0' ? null : $canonical;
    }

    /**
     * Issue the TSO RPC, retrying once on cluster-id mismatch.
     *
     * Mirrors `PdClient::callWithClusterIdRetry()` so the oracle benefits
     * from the same first-connect cluster-id discovery as the other PD
     * RPCs. The retry only fires for the "mismatch cluster id" error;
     * any other gRPC failure propagates immediately so the caller can
     * fail closed.
     *
     * @param int $timeoutMs deadline in milliseconds, already resolved from
     *        the caller's argument or the configured `tsoTimeoutMs`
     *        (issue #260)
     */
    private function callTso(TsoRequest $request, int $timeoutMs): TsoResponse
    {
        try {
            $response = $this->grpc->call(
                ($this->pdAddress)(),
                'pdpb.PD',
                'Tso',
                $request,
                TsoResponse::class,
                $timeoutMs,
            );

            $this->learnClusterId($response);

            return $response;
        } catch (GrpcException $e) {
            $extractedId = ClusterIdGuard::extractFromError($e->getMessage());
            if ($extractedId === null) {
                throw $e;
            }

            // The error text is server-controlled: validate the ID before it
            // is adopted, so it cannot override an expected or an
            // already-established cluster ID (issue #308, SEC-05).
            $this->clusterIdGuard()->checkReportedInError($extractedId);

            $this->logger->warning(
                'Cluster ID mismatch on TSO, retrying',
                ['clusterId' => $extractedId],
            );
            ($this->setClusterId)($extractedId);
            $request->setHeader($this->createHeader());

            $response = $this->grpc->call(
                ($this->pdAddress)(),
                'pdpb.PD',
                'Tso',
                $request,
                TsoResponse::class,
                $timeoutMs,
            );

            $this->learnClusterId($response);

            return $response;
        }
    }

    /**
     * Verify the cluster ID from a TSO response header.
     *
     * The rules live in {@see ClusterIdGuard} and are shared with
     * {@see PdClient} (issue #250, REG-19): every response is checked, not
     * only the first one, and a reported ID of zero means "not reported".
     * With an expected cluster ID configured (issue #308, SEC-05) a response
     * without a cluster-ID header is a protocol violation.
     */
    private function learnClusterId(TsoResponse $response): void
    {
        $header = $response->getHeader();
        $this->clusterIdGuard()->check($header?->getClusterId());
    }

    /**
     * Turn a TSO grant into exactly $count consecutive timestamps.
     *
     * PD's response timestamp is the highest of the granted range
     * (client-rust `allocate_timestamps`); the handout is therefore
     * `base - (n - 1) … base` in ascending order, where
     * $n = min(granted, requested). The handout never exceeds the
     * granted count so we never fabricate timestamps outside the grant.
     *
     * A present but zero-valued timestamp is rejected too (issue #230,
     * TXN-25): TiKV reads timestamp 0 as "no version", so serving it would
     * make a transaction read nothing and write locks no resolver can
     * reason about. Failing closed keeps the documented contract that no
     * unusable timestamp is ever handed out.
     *
     * @return list<int>
     *
     * @throws TiKvException when the response carries no timestamp or a
     *                       non-positive physical component
     */
    private function extractTimestampRange(TsoResponse $response, int $requested): array
    {
        $ts = $response->getTimestamp();
        if ($ts === null) {
            throw new TiKvException('TSO response missing timestamp');
        }

        $physical = (int) $ts->getPhysical();
        if ($physical <= 0) {
            throw new TiKvException('TSO response contained an invalid physical timestamp');
        }

        $logical = (int) $ts->getLogical();
        $base = ($physical << self::LOGICAL_SHIFT) + $logical;

        $granted = (int) $response->getCount();
        if ($granted < 1) {
            $this->logger->warning('TSO response missing count, assuming single timestamp', [
                'count' => $granted,
            ]);
            $granted = 1;
        }
        if ($granted < $requested) {
            $this->logger->warning('TSO grant smaller than requested', [
                'requested' => $requested,
                'granted' => $granted,
            ]);
        }

        $n = min($granted, $requested);
        $start = $base - ($n - 1);

        $range = [];
        for ($i = 0; $i < $n; $i++) {
            $range[] = $start + $i;
        }

        return $range;
    }
}
