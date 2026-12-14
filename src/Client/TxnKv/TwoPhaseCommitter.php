<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\TxnKv;

use CrazyGoat\Proto\Kvrpcpb\BatchRollbackRequest;
use CrazyGoat\Proto\Kvrpcpb\BatchRollbackResponse;
use CrazyGoat\Proto\Kvrpcpb\CommitRequest;
use CrazyGoat\Proto\Kvrpcpb\CommitResponse;
use CrazyGoat\Proto\Kvrpcpb\Context;
use CrazyGoat\Proto\Kvrpcpb\Deadlock;
use CrazyGoat\Proto\Kvrpcpb\KeyError;
use CrazyGoat\Proto\Kvrpcpb\Mutation;
use CrazyGoat\Proto\Kvrpcpb\Op;
use CrazyGoat\Proto\Kvrpcpb\PessimisticLockKeyResult;
use CrazyGoat\Proto\Kvrpcpb\PessimisticLockRequest;
use CrazyGoat\Proto\Kvrpcpb\PessimisticLockResponse;
use CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackRequest;
use CrazyGoat\Proto\Kvrpcpb\PessimisticRollbackResponse;
use CrazyGoat\Proto\Kvrpcpb\PrewriteRequest;
use CrazyGoat\Proto\Kvrpcpb\PrewriteRequest\PessimisticAction;
use CrazyGoat\Proto\Kvrpcpb\PrewriteResponse;
use CrazyGoat\Proto\Kvrpcpb\TxnHeartBeatRequest;
use CrazyGoat\Proto\Kvrpcpb\TxnHeartBeatResponse;
use CrazyGoat\TiKV\Client\Batch\BatchAsyncExecutor;
use CrazyGoat\TiKV\Client\Batch\BatchCallId;
use CrazyGoat\TiKV\Client\Batch\CheckedGrpcFuture;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\BatchDeadlineExceededException;
use CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\InvalidStateException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\Observability\DebugLogging;
use CrazyGoat\TiKV\Client\Observability\DetailedMetricsInterface;
use CrazyGoat\TiKV\Client\Observability\MetricsInterface;
use CrazyGoat\TiKV\Client\Observability\NoOpMetrics;
use CrazyGoat\TiKV\Client\Observability\NoOpTracer;
use CrazyGoat\TiKV\Client\Observability\TraceCategory;
use CrazyGoat\TiKV\Client\Observability\TraceEventInterface;
use CrazyGoat\TiKV\Client\RawKv\RawKvSplitter;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionContextFactory;
use CrazyGoat\TiKV\Client\Region\RegionErrorHandler;
use CrazyGoat\TiKV\Client\Region\RegionGrouper;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\RequestContextOptions;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\Retry\BackoffType;
use CrazyGoat\TiKV\Client\Retry\RetryBudget;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\TxnKv\Exception\DeadlockException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\LockWaitTimeoutException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\TransactionConflictException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\TxnRetryableException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\UndeterminedCommitException;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

/**
 * Two-phase commit protocol operations for a single transaction.
 *
 * Extracted from the Transaction god object (issue #83) following the
 * same decomposition pattern as the RawKv module (RawKvCrud → RawKvBatch etc.).
 *
 * Handles prewrite, commit, rollback, pessimistic locking and transaction
 * heartbeat.  Operates on a shared TransactionState and delegates retry
 * decisions to a caller-provided RetryExecutor.
 *
 * ## Lock TTL policy (issue #218, TXN-13)
 *
 * The optimistic prewrite lock TTL scales with the transaction's write-set
 * size: `10000 ms + 10 ms per mutation`, capped at `120000 ms`. The baseline
 * alone was too short for a multi-region prewrite loop, so a concurrent
 * reader could roll the still-being-prewritten locks back and the commit
 * failed with `TxnLockNotFound` (a torn transaction). The cap mirrors
 * client-go's `maxLockTTL`.
 *
 * ## Heartbeat contract
 *
 * During the prewrite loop the committer sends a {@see heartbeat()} for the
 * primary lock once the elapsed time reaches half of the computed TTL (the
 * window resets after each heartbeat). One-phase commits are exempt: 1PC
 * leaves no lock, so a heartbeat would fail an already-committed transaction.
 * A lock can only be heartbeated at the points where control returns to PHP:
 * after the primary region's prewrite and after the parallel secondary
 * fan-out completes, before the commit timestamp is allocated (issue #852;
 * same half-TTL criterion, so it mainly covers the declined-1PC fallback),
 * plus the pessimistic pre-commit heartbeat; in a
 * multi-region async commit the primary is prewritten last, so those two
 * prewrite checks coincide. A single
 * prewrite or commit RPC that by itself outlives the TTL cannot be kept alive
 * (PHP has no timer), and neither can a slow commit phase after the last
 * heartbeat; the scaled TTL only narrows that window. Keep
 * {@see TimeoutConfig::$writeTimeoutMs} below the base lock TTL (or raise the
 * TTL), see the "Lock TTLs and the Primary Lock Keepalive" section of
 * docs/configuration.md. Application-level long
 * transactions — anything that keeps a transaction open between operations
 * — must call {@see \CrazyGoat\TiKV\Client\TxnKv\Transaction::heartbeat()}
 * themselves before the granted TTL elapses. Every lock TTL and every
 * heartbeat advise is `min(uptime + TTL, MAX_TXN_TTL_MS)`, because TiKV counts
 * a TTL from the start timestamp (issue #429).
 *
 * ## Opportunistic heartbeat (issue #429)
 *
 * A pessimistic transaction holds its primary lock from the first
 * set()/delete(). {@see heartbeatIfDue()} lets every Transaction operation that
 * touches TiKV extend that lock once half of its TTL has elapsed. An
 * optimistic transaction writes no lock before the prewrite, so it has
 * nothing to extend until commit() runs.
 *
 * The optimistic baseline and the pessimistic TTL are configurable per
 * transaction. A transaction that blocks outside TiKV for longer than half the
 * TTL must still call Transaction::heartbeat() itself (PHP has no timer).
 */
final readonly class TwoPhaseCommitter
{
    /**
     * Default optimistic lock TTL baseline (before the per-mutation scaling).
     * Configurable per transaction (issue #429); see
     * {@see \CrazyGoat\TiKV\Client\TxnKv\TxnKvClient::OPT_OPTIMISTIC_LOCK_TTL_MS}.
     *
     * Raised from 3000 ms to 10000 ms (issue #851): the baseline must stay
     * above the default write timeout (5000 ms), otherwise a single slow
     * prewrite/commit RPC can outlive the lock it just wrote. `TxnKvClient`
     * logs a warning at begin() when a configured write timeout reaches the
     * resolved TTL.
     */
    public const DEFAULT_OPTIMISTIC_LOCK_TTL_MS = 10000;

    /**
     * Additional optimistic lock TTL granted per write-set mutation (issue
     * #218, TXN-13). client-go scales the optimistic lock TTL by byte size;
     * the mutation count is the equivalent, deterministic signal available
     * on the client side.
     */
    private const LOCK_TTL_PER_MUTATION_MS = 10;

    /**
     * Upper bound for the optimistic lock TTL (issue #218, TXN-13) — mirrors
     * client-go's `maxLockTTL`. Caps the prewrite liveness window for a
     * pathologically large write set.
     */
    public const MAX_LOCK_TTL_MS = 120000;

    /**
     * Default pessimistic lock TTL. Used for the pessimistic-lock requests
     * and for the prewrite of a pessimistic transaction. Configurable per
     * transaction (issue #429); see
     * {@see \CrazyGoat\TiKV\Client\TxnKv\TxnKvClient::OPT_PESSIMISTIC_LOCK_TTL_MS}.
     */
    public const DEFAULT_PESSIMISTIC_LOCK_TTL_MS = 30000;

    /**
     * Upper bound for the lock TTL that a heartbeat asks for (issue #429).
     * Mirrors client-go's `MaxTxnTTL` (one hour). TiKV counts a lock TTL from
     * the start timestamp, so a heartbeat asks for `uptime + TTL`; once that
     * reaches this bound the client stops extending the lock.
     */
    public const MAX_TXN_TTL_MS = 3600000;
    private const PESSIMISTIC_LOCK_RETRY_DELAY_MS = 100;
    private const PESSIMISTIC_LOCK_MAX_REGROUPS = 10;
    private const ROLLBACK_MAX_REGROUPS = 10;

    /**
     * Minimum remaining local pessimistic-lock budget (ms) for attempting a
     * lock resolution. Below it the resolution is skipped and the loop's
     * existing `LockWaitTimeoutException` path runs instead: a 1–10 ms gRPC
     * deadline is almost certain to fail with `DEADLINE_EXCEEDED`, which
     * would escape as `GrpcException` rather than the #219 lock timeout
     * (issue #569, N4). The comparison is inclusive, so exactly 10 ms is
     * already too short; 11 is the first budget that may attempt resolution.
     */
    private const MIN_LOCK_RESOLUTION_BUDGET_MS = 11;

    /**
     * Headroom kept between the server-side `wait_timeout` and the gRPC
     * deadline of the same pessimistic-lock request (issue #229, TXN-24).
     *
     * TiKV must be able to answer with `KeyIsLocked` before the client
     * cancels the call. Without the headroom a `lockWaitTimeMs` at or above
     * the write timeout would let the server wait until after the deadline,
     * so the caller would see a `GrpcException` (`DEADLINE_EXCEEDED`)
     * instead of the lock error it asked for. 100 ms covers the
     * request/response transit on a normal network.
     */
    private const LOCK_WAIT_DEADLINE_HEADROOM_MS = 100;

    /**
     * Default pessimistic-lock wait timeout handed to TiKV
     * (issue #443, DIV-07). It matches TiKV's own
     * `pessimistic-txn.wait-for-lock-timeout` default (1 s), so the default
     * behaviour is unchanged — but the value belongs to the client now, and
     * it is configurable per transaction.
     */
    public const DEFAULT_LOCK_WAIT_TIME_MS = 1000;

    /**
     * `PessimisticLockRequest.wait_timeout` value that asks TiKV not to wait
     * at all (the protobuf's "negative means no wait").
     */
    private const LOCK_WAIT_NO_WAIT_MS = -1;

    /**
     * Maximum number of keys for a transaction to stay eligible for one-phase
     * commit (mirrors client-go's onePCKeysLimit). 1PC is additionally
     * restricted to a single region.
     */
    private const ONE_PC_MAX_KEYS = 128;

    /**
     * Maximum number of keys for a transaction to stay eligible for async
     * commit (mirrors client-go's asyncCommitCfg.KeysLimit default).
     */
    private const ASYNC_COMMIT_MAX_KEYS = 256;

    /**
     * TSO-tick gap used to derive max_commit_ts for async commit (mirrors
     * client-rust's max_commit_ts_gap default of 15000). TiKV declines the
     * async commit when the derived commit_ts would exceed this bound, so a
     * too-large gap only weakens the guarantee that readers can always
     * resolve the lock without waiting for the TTL.
     */
    private const ASYNC_COMMIT_MAX_COMMIT_TS_GAP = 15000;

    /**
     * Default maximum bytes of one prewrite/commit request per region (issue
     * #430). Mirrors client-go's `DefTxnCommitBatchSize` and client-java's
     * `txnCommitBatchSize` (16 KiB).
     */
    public const DEFAULT_TXN_BATCH_SIZE = 16384;

    /**
     * Default maximum number of mutations/keys of one prewrite/commit request
     * per region (issue #430). Mirrors RawKV's `MAX_BATCH_LIMIT` (512).
     */
    public const DEFAULT_TXN_BATCH_COUNT = 512;

    /**
     * Whether this committer emits its debug records at all.
     *
     * The comment, prewrite and lock records of the transaction carry a
     * redacted key (`$this->keyRedactor->redactKey()` is a `hash_hmac` + `substr` +
     * `sprintf`, plus the lazy salt on first use), and the retry paths log
     * on every attempt. A logger that discards the record makes that work
     * pointless, so {@see DebugLogging} asks the logger once, at
     * construction (issue #715). The answer is frozen with the flag:
     * reconfigure the logger before the client is built — see
     * `docs/configuration.md`.
     */
    private bool $debugEnabled;

    private KeyRedactorInterface $keyRedactor;

    public function __construct(
        private int $startTs,
        private bool $pessimistic,
        private int $priority,
        private PdClientInterface $pdClient,
        private GrpcClientInterface $grpc,
        private RegionCacheInterface $regionCache,
        private RegionResolver $regionResolver,
        private LockResolver $lockResolver,
        private TimeoutConfig $timeoutConfig,
        private int $maxBackoffMs,
        private bool $enable1Pc = false,
        private bool $enableAsyncCommit = false,
        private LoggerInterface $logger = new NullLogger(),
        /**
         * Optional monotonic clock (milliseconds since an arbitrary epoch)
         * used by the prewrite heartbeat check. Injectable for deterministic
         * tests (issue #218); defaults to the wall clock. Typed `\Closure`,
         * not `callable`: PHP properties cannot be typed callable.
         */
        private ?\Closure $clock = null,
        /**
         * How long TiKV may wait for a contended pessimistic lock, in
         * milliseconds (issue #443, DIV-07). 0 means "use TiKV's own
         * default timeout"; the effective per-attempt value is derived
         * from the remaining lock-wait budget.
         */
        private int $lockWaitTimeMs = self::DEFAULT_LOCK_WAIT_TIME_MS,
        /** Optimistic lock TTL baseline in milliseconds (issue #429). */
        private int $optimisticLockTtlMs = self::DEFAULT_OPTIMISTIC_LOCK_TTL_MS,
        /** Pessimistic lock TTL in milliseconds (issue #429). */
        private int $pessimisticLockTtlMs = self::DEFAULT_PESSIMISTIC_LOCK_TTL_MS,
        /** Maximum bytes of one prewrite/commit request per region (issue #430). */
        private int $maxTxnBatchSize = self::DEFAULT_TXN_BATCH_SIZE,
        /** Maximum mutations/keys of one prewrite/commit request per region (issue #430). */
        private int $maxTxnBatchCount = self::DEFAULT_TXN_BATCH_COUNT,
        /**
         * Maximum number of prewrite/commit requests in flight at once
         * (issue #789). Batching turns one request per region into N, so the
         * secondary prewrite and commit fans out are windowed instead of
         * dispatching every sub-batch before awaiting any of them.
         */
        private int $maxConcurrency = BatchAsyncExecutor::DEFAULT_MAX_CONCURRENCY,
        /** Optional Context control fields applied to every request (issue #426). */
        private ?RequestContextOptions $requestContext = null,
        /** Resource-control metadata carried on every request (issue #427). */
        private ResourceControl $resourceControl = new ResourceControl(),
        /**
         * Metrics backend for the optional 2PC phase timings (issue #434,
         * GAP-20). The base interface is frozen; the phase signals are
         * emitted only when this backend also implements
         * {@see DetailedMetricsInterface}.
         */
        private MetricsInterface $metrics = new NoOpMetrics(),
        /** Optional structured tracing callback (issue #434, GAP-20). */
        private TraceEventInterface $tracer = new NoOpTracer(),
        ?KeyRedactorInterface $keyRedactor = null,
    ) {
        $this->debugEnabled = DebugLogging::handlesDebug($logger);
        $this->keyRedactor = $keyRedactor ?? KeyRedactor::shared();
        if ($this->maxConcurrency < 1) {
            throw new InvalidArgumentException('maxConcurrency must be >= 1');
        }
    }

    public function isPessimistic(): bool
    {
        return $this->pessimistic;
    }

    /**
     * Build the RPC context for a transaction request, carrying the
     * transaction's priority (issue #441). Mirrors client-go's SetPriority:
     * the value maps directly onto the Kvrpcpb CommandPri enum
     * (Normal = 0, Low = 1, High = 2) and is applied to all transactional
     * RPCs: prewrite, pessimistic-lock, commit, heartbeat (TxnHeartBeat)
     * and rollback (BatchRollback, PessimisticRollback). The value is
     * passed through without validation.
     */
    private function buildContext(RegionInfo $region): Context
    {
        $context = RegionContextFactory::fromRegionInfo(
            $region,
            priority: $this->priority,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        );
        // Locks resolved before this request (for example during a prewrite
        // conflict retry) are safe for TiKV to ignore (issue #432, GAP-18).
        $this->lockResolver->applyResolvedLocks($context);

        return $context;
    }

    private function nowMs(): int
    {
        if ($this->clock instanceof \Closure) {
            return ($this->clock)();
        }

        return (int) (microtime(true) * 1000);
    }

    private function elapsedMs(int $startNs): float
    {
        return (hrtime(true) - $startNs) / 1_000_000;
    }

    /**
     * Emit a 2PC phase timing when the metrics backend opted into the
     * extended interface (issue #434, GAP-20).
     */
    private function recordTwoPhasePhase(string $phase, int $startNs, bool $success): void
    {
        if (!$this->metrics instanceof DetailedMetricsInterface) {
            return;
        }

        $this->metrics->twoPhasePhaseCompleted($phase, $this->elapsedMs($startNs), $success);
    }

    /**
     * Emit a structured trace event. A tracer that throws is logged and
     * swallowed: tracing is observability, never part of the data path.
     *
     * @param array<string, string|int|float|bool|null> $fields
     */
    private function trace(string $category, string $event, array $fields = []): void
    {
        try {
            $this->tracer->traceEvent($category, $event, $fields);
        } catch (\Throwable $e) {
            $this->logger->warning('Trace backend threw', [
                'event' => $event,
                'exception' => $e,
            ]);
        }
    }

    /**
     * A lock TTL that includes the time the transaction has already run
     * (issues #429): `min(uptime + baseTtlMs, MAX_TXN_TTL_MS)`.
     *
     * TiKV counts a lock TTL from the start timestamp (a lock is expired when
     * `lock.ts.physical + ttl < now`), so a lock written `uptime` ms after the
     * start with a plain `baseTtlMs` would be born with only `baseTtlMs -
     * uptime` left, or already expired. client-go adds the elapsed time the
     * same way (`txnLockTTL`, `keepAlive`, pessimistic lock requests). The
     * uptime is measured on the injectable client clock.
     */
    public function ttlWithUptimeMs(TransactionState $state, int $baseTtlMs): int
    {
        $uptimeMs = max(0, $this->nowMs() - $state->getStartedAtMs());

        return min($uptimeMs + $baseTtlMs, self::MAX_TXN_TTL_MS);
    }

    /**
     * Lock TTL for the optimistic prewrite, scaled with the write-set size.
     * Baseline 10000 ms + LOCK_TTL_PER_MUTATION_MS per mutation, capped at
     * MAX_LOCK_TTL_MS. (client-go scales by byte size; mutation count is the
     * equivalent, deterministic signal here.)
     *
     * @param Mutation[] $mutations
     */
    private function scaledOptimisticLockTtlMs(array $mutations): int
    {
        $ttl = $this->optimisticLockTtlMs + count($mutations) * self::LOCK_TTL_PER_MUTATION_MS;

        return min($ttl, self::MAX_LOCK_TTL_MS);
    }

    // ---------------------------------------------------------------
    //  Commit
    // ---------------------------------------------------------------

    /**
     * Execute the two-phase commit protocol.
     *
     * 1. Pessimistic lock (if pessimistic mode)
     * 2. Prewrite all mutations
     * 3. Acquire commit timestamp
     * 4. Commit primary key first, then secondary keys
     *
     * @throws TiKvException
     */
    public function commit(
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): void {
        // One commit() call is one logical operation: the prewrite and commit
        // phases, and every region, share one retry budget. Reads that ran
        // earlier in the transaction must not shorten it (issue #223).
        $retryExecutor = $retryExecutor->beginOperation();

        $primary = $state->getPessimisticPrimaryKey() ?? $state->getPrimaryKey();

        if ($this->pessimistic) {
            $this->pessimisticLockBatch($primary, $state, $retryExecutor);
        }

        $mutations = $this->buildMutations($state);
        // The base lock TTL: pessimistic transactions use the fixed
        // pessimistic TTL, optimistic transactions scale with the write-set
        // size (issue #218, TXN-13). The prewrite-heartbeat trigger measures
        // against this base, so the pessimistic path heartbeats against its
        // own 30 s TTL rather than the smaller optimistic one; the TTL the
        // prewrite actually carries is this base scaled by the capped
        // fan-out window count below (issue #789).
        $baseLockTtlMs = $this->pessimistic
            ? $this->pessimisticLockTtlMs
            : $this->scaledOptimisticLockTtlMs($mutations);
        // The TTL carried by the prewrite requests is computed below, once
        // the region groups exist: it includes the transaction uptime
        // (issue #429) scaled by the capped fan-out window count
        // (issue #789). The heartbeat trigger keeps using the base TTL,
        // because it measures time since the prewrite started.
        $prewriteStartedAtMs = $this->nowMs();
        $primaryLockWritten = false;
        // Whether the between-window heartbeat may fire during the secondary
        // fan-out: only once the primary lock exists (never on the async
        // path, where the primary is prewritten last) (issue #789).
        $heartbeatPrimary = false;
        // Split every region's mutations into request-sized batches (issue
        // #430). Each batch becomes its own group, so the existing per-region
        // retry, fan-out and KeyError handling apply unchanged; the batch
        // count also keeps 1PC single-batch only (a partially applied 1PC
        // transaction must never be produced).
        $keysByRegion = $this->splitMutationGroups($this->groupMutationsByRegion($mutations));
        $groupedMutationCount = 0;
        foreach ($keysByRegion as $regionData) {
            $groupedMutationCount += count($regionData['mutations']);
        }
        if ($groupedMutationCount !== count($mutations)) {
            throw new InvalidStateException(
                'Not all transaction mutations were assigned to a region; refusing to report commit success',
            );
        }
        // A capped fan-out (issue #789) awaits one window latency per
        // window, in both the prewrite and the secondary-commit phases, so
        // a lock written by an early window must live through the remaining
        // windows of both phases. Scale the carried TTL by the window
        // count (prewrite windows + commit windows - 1, sharing the first
        // window's latency budget); ttlWithUptimeMs() caps the result at
        // MAX_TXN_TTL_MS. A single window keeps the plain base TTL.
        $totalBatches = 0;
        foreach ($keysByRegion as $regionData) {
            $totalBatches += count($regionData['mutations']);
        }
        $windowCount = max(1, intdiv($totalBatches + $this->maxConcurrency - 1, $this->maxConcurrency));
        $lockTtlMs = $this->ttlWithUptimeMs($state, $baseLockTtlMs * max(1, 2 * $windowCount - 1));
        $allKeys = array_map(
            static fn(Mutation $mutation): string => $mutation->getKey(),
            $mutations,
        );

        // One-phase commit (issue #419): a single-region, small transaction
        // can commit in one round trip — TiKV derives the commit timestamp
        // itself and reports it in PrewriteResponse::one_pc_commit_ts.
        $onePc = $this->enable1Pc
            && count($keysByRegion) === 1
            && count($allKeys) <= self::ONE_PC_MAX_KEYS;

        // Async commit (issue #419): small transactions commit without the
        // commit phase — the primary lock carries the decision, readers
        // resolve it via CheckSecondaryLocks/CheckTxnStatus.
        $async = !$onePc
            && $this->enableAsyncCommit
            && count($allKeys) <= self::ASYNC_COMMIT_MAX_KEYS;

        $primaryMinCommitTs = 0;
        $maxMinCommitTs = 0;
        $onePcCommitTs = 0;
        $asyncAccepted = true;
        $secondaries = array_values(array_diff($allKeys, [$primary]));

        // Async commit (client-go parity): the primary region must be
        // prewritten LAST — the primary's prewrite is the commit-decision
        // barrier, and prewriting it first would let a concurrent reader
        // observe a decided-looking primary while a secondary region's
        // prewrite is still in flight.
        if ($async && count($keysByRegion) > 1) {
            $primaryRegionIndex = null;
            foreach ($keysByRegion as $index => $regionData) {
                foreach ($regionData['mutations'] as $mutation) {
                    if ($mutation->getKey() === $primary) {
                        $primaryRegionIndex = $index;
                        break 2;
                    }
                }
            }
            if ($primaryRegionIndex !== null) {
                $primaryRegionData = $keysByRegion[$primaryRegionIndex];
                unset($keysByRegion[$primaryRegionIndex]);
                $keysByRegion[] = $primaryRegionData;
            }
        }

        /**
         * Split the request groups into the primary key's group and the
         * secondary groups, preserving $keysByRegion order (grouping
         * follows mutation order, so in the optimistic path the primary's
         * region comes first — see the TXN-13 FAQ note). A group is a
         * size-bounded batch within one region (issue #430), so the primary
         * group is the batch that carries the primary key.
         *
         * @var array{region: RegionInfo, mutations: Mutation[], isPrimary: bool, firstKey: string}|null $primaryGroup
         */
        $primaryGroup = null;
        /** @var list<array{region: RegionInfo, mutations: Mutation[], isPrimary: bool, firstKey: string}> $secondaryGroups */
        $secondaryGroups = [];
        foreach ($keysByRegion as $regionData) {
            $regionMutations = $regionData['mutations'];
            // The group is never empty (groupMutationsByRegion() only emits
            // groups that own at least one mutation); the null-coalesce keeps
            // PHPStan happy about the list offset.
            $firstMutation = $regionMutations[0] ?? null;
            $firstKey = $firstMutation instanceof Mutation ? $firstMutation->getKey() : '';
            $isPrimaryRegion = false;
            foreach ($regionMutations as $mutation) {
                if ($mutation->getKey() === $primary) {
                    $isPrimaryRegion = true;
                    break;
                }
            }

            $group = [
                'region' => $regionData['region'],
                'mutations' => $regionMutations,
                'isPrimary' => $isPrimaryRegion,
                'firstKey' => $firstKey,
            ];
            if ($isPrimaryRegion && $primaryGroup === null) {
                $primaryGroup = $group;
            } else {
                $secondaryGroups[] = $group;
            }
        }

        /**
         * Prewrite the primary region's group: the first attempt is
         * dispatched eagerly and awaited immediately, so the primary lock is
         * durably written before any secondary prewrite is issued (the
         * durability constraint client-go's twoPhaseCommitter implements).
         *
         * @return array{minCommitTs: int, onePcCommitTs: int}
         */
        $prewritePrimary = function () use (
            $primaryGroup,
            $lockTtlMs,
            $primary,
            $state,
            $onePc,
            $async,
            $secondaries,
            $retryExecutor,
            $classifier,
        ): array {
            $group = $primaryGroup;
            if ($group === null) {
                throw new InvalidStateException(
                    'No region resolved for the primary mutation; refusing to report commit success',
                );
            }

            $useOnePc = $group['isPrimary'] && $onePc;
            $useAsyncCommit = $group['isPrimary'] && $async;
            $regionSecondaries = $useAsyncCommit ? $secondaries : [];

            $future = $this->prewriteWithRetry(
                $group,
                $lockTtlMs,
                $primary,
                $state,
                $useOnePc,
                $useAsyncCommit,
                $regionSecondaries,
                $retryExecutor,
                $classifier,
            );

            /** @var array{minCommitTs: int, onePcCommitTs: int} $result */
            $result = $future->waitForExecutor();

            return $result;
        };

        /**
         * Prewrite the secondary region groups in parallel (issue #291):
         * each window's first attempts are dispatched before any wait
         * begins, so their server-side latencies overlap. The fan-out is
         * windowed by {@see TwoPhaseCommitter::$maxConcurrency} (issue
         * #789): request batching (issue #430) turned one request per
         * region into N per region, and an uncapped fan-out would open a
         * gRPC call, a serialized request and a future per sub-batch.
         *
         * The first failing region is rethrown in dispatch order,
         * preserving the sequential "abort at the first failing region"
         * exception semantics. A partial failure inside a window is
         * aggregated, not truncated (issue #431, GAP-17): the executor
         * waits for every in-flight region and collects each region's
         * failure, so one region's error neither cancels its peers in the
         * window nor hides them. The aggregate is logged with a descriptor
         * for every failed call — the real region ID and sub-batch index —
         * and the error of the first failing group in dispatch order — the
         * one the sequential loop would have thrown — is rethrown. The
         * capped executor runs with continueOnFailure (issue #789), so every
         * window is dispatched and the aggregate names every failing
         * secondary group in the transaction.
         */
        // Keep the primary lock alive when a long prewrite phase would let
        // its TTL expire before commit (issue #218, TXN-13). Only after the
        // primary region has been prewritten (heartbeating a not-yet-written
        // primary would surface TxnLockNotFound), and never for a one-phase
        // commit: 1PC writes the commit record inside the prewrite and
        // leaves no lock, so a heartbeat would come back TxnNotFound and
        // fail an already-committed transaction. Reset the window after each
        // heartbeat. With multi-region async commit the primary region is
        // deliberately prewritten LAST, so no heartbeat fires before the
        // primary exists — acceptable because async commit is capped at
        // ASYNC_COMMIT_MAX_KEYS and the commit decision is already carried
        // by the primary lock. A single prewrite RPC that by itself
        // outlives the TTL cannot be heartbeated mid-RPC (PHP has no
        // timer); the scaled TTL only reduces that window.
        $maybeHeartbeat = function (
            bool $primaryLockWritten,
        ) use (
            $primary,
            $state,
            $retryExecutor,
            $classifier,
            $baseLockTtlMs,
            &$prewriteStartedAtMs,
            $onePc,
        ): void {
            if (
                $primaryLockWritten
                && !$onePc
                && $this->nowMs() - $prewriteStartedAtMs >= intdiv($baseLockTtlMs, 2)
            ) {
                $this->heartbeat(
                    $primary,
                    $state,
                    $retryExecutor,
                    $classifier,
                    $this->ttlWithUptimeMs($state, $baseLockTtlMs),
                );
                $prewriteStartedAtMs = $this->nowMs();
            }
        };

        $prewriteSecondaries = function () use (
            $secondaryGroups,
            $lockTtlMs,
            $primary,
            $state,
            $retryExecutor,
            $classifier,
            &$maxMinCommitTs,
            $maybeHeartbeat,
            &$heartbeatPrimary,
        ): void {
            if ($secondaryGroups === []) {
                return;
            }

            $regionCalls = [];
            /** @var array<int, BatchCallId> $labels */
            $labels = [];
            /** @var array<int, int> $subBatchIndexes */
            $subBatchIndexes = [];
            foreach ($secondaryGroups as $group) {
                $regionId = $group['region']->regionId;
                $subBatchIndex = $subBatchIndexes[$regionId] ?? 0;
                $subBatchIndexes[$regionId] = $subBatchIndex + 1;
                $slot = count($regionCalls);
                $regionCalls[] = fn(): CheckedGrpcFuture => $this->prewriteWithRetry(
                    $group,
                    $lockTtlMs,
                    $primary,
                    $state,
                    false,
                    false,
                    [],
                    $retryExecutor,
                    $classifier,
                );
                $labels[$slot] = new BatchCallId($regionId, $subBatchIndex);
            }

            $batchExecutor = new BatchAsyncExecutor($this->logger);
            try {
                $results = $batchExecutor->executeParallelCapped(
                    $regionCalls,
                    $this->maxConcurrency,
                    $this->timeoutConfig->batchDeadlineMs,
                    $labels,
                    // Heartbeat the primary between windows: a capped fan-out
                    // stretches the phase to one latency per window, and the
                    // primary lock must not expire mid-prewrite (issue #789).
                    function () use ($maybeHeartbeat, &$heartbeatPrimary): void {
                        $maybeHeartbeat($heartbeatPrimary);
                    },
                    // Whole-fan-out aggregation (issue #431): a failing window
                    // must not hide later regions' failures from the log.
                    continueOnFailure: true,
                );
            } catch (BatchPartialFailureException $e) {
                $this->logFanOutPartialFailure($e, 'Prewrite');

                throw $e->getFirstRegionError();
            }

            foreach ($results as $result) {
                if (
                    is_array($result)
                    && isset($result['minCommitTs'])
                    && is_int($result['minCommitTs'])
                ) {
                    $maxMinCommitTs = max($maxMinCommitTs, $result['minCommitTs']);
                }
            }
        };

        $prewritePhaseStartNs = hrtime(true);
        $this->trace(TraceCategory::TXN_2PC, 'prewrite_started', [
            'eventId' => (string) $prewritePhaseStartNs,
            'startTs' => $this->startTs,
            'mutationCount' => count($allKeys),
            'regionCount' => count($keysByRegion),
            'pessimistic' => $this->pessimistic,
        ]);

        try {
            // Async commit (client-go parity): the primary region must be
            // prewritten LAST — the primary's prewrite is the commit-decision
            // barrier, and prewriting it first would let a concurrent reader
            // observe a decided-looking primary while a secondary region's
            // prewrite is still in flight. The secondary regions are fanned out
            // in parallel (issue #291) and awaited before the primary's prewrite
            // is even dispatched, preserving that barrier.
            if ($async && count($keysByRegion) > 1) {
                $prewriteSecondaries();

                $result = $prewritePrimary();
                $maxMinCommitTs = max($maxMinCommitTs, $result['minCommitTs']);
                $primaryMinCommitTs = $result['minCommitTs'];
                $onePcCommitTs = $result['onePcCommitTs'];
                // TiKV declines async commit by answering the primary
                // prewrite with min_commit_ts = 0.
                $asyncAccepted = $result['minCommitTs'] > 0;
                $primaryLockWritten = true;
                $maybeHeartbeat($primaryLockWritten);
            } else {
                // Optimistic / single-region / non-async path: the primary
                // region is prewritten (and awaited) FIRST — its lock must be
                // durably written before secondary locks exist (a secondary
                // lock without the primary is unrecoverable) — then the
                // secondary regions fan out in parallel (issue #291).
                $result = $prewritePrimary();
                $maxMinCommitTs = max($maxMinCommitTs, $result['minCommitTs']);
                if ($primaryGroup !== null) {
                    $primaryMinCommitTs = $result['minCommitTs'];
                    $onePcCommitTs = $result['onePcCommitTs'];
                    // TiKV declines async commit by answering the primary
                    // prewrite with min_commit_ts = 0.
                    $asyncAccepted = $result['minCommitTs'] > 0;
                    $primaryLockWritten = true;
                }
                $maybeHeartbeat($primaryLockWritten);

                $heartbeatPrimary = $primaryLockWritten;
                $prewriteSecondaries();
                $maybeHeartbeat($primaryLockWritten);
            }
        } catch (\Throwable $e) {
            $this->recordTwoPhasePhase('prewrite', $prewritePhaseStartNs, false);
            $this->trace(TraceCategory::TXN_2PC, 'prewrite_completed', [
                'eventId' => (string) $prewritePhaseStartNs,
                'success' => false,
                'durationMs' => $this->elapsedMs($prewritePhaseStartNs),
            ]);
            throw $e;
        }

        $this->recordTwoPhasePhase('prewrite', $prewritePhaseStartNs, true);
        $this->trace(TraceCategory::TXN_2PC, 'prewrite_completed', [
            'eventId' => (string) $prewritePhaseStartNs,
            'success' => true,
            'durationMs' => $this->elapsedMs($prewritePhaseStartNs),
        ]);

        if ($onePc && $onePcCommitTs > 0) {
            $state->setCommitTs($onePcCommitTs);
            $state->setStatus(TransactionStatus::Committed);
            if ($this->debugEnabled) {
                $this->logger->debug('One-phase commit done', ['commitTs' => $onePcCommitTs]);
            }
            $this->trace(TraceCategory::TXN_2PC, 'one_pc_completed', [
                'eventId' => (string) $prewritePhaseStartNs,
                'commitTs' => $onePcCommitTs,
            ]);
            return;
        }
        if ($onePc) {
            $this->logger->info('TiKV declined one-phase commit, falling back to two-phase');
        }

        if ($async && $asyncAccepted) {
            // Derive the commit timestamp from the returned min_commit_ts
            // values: TiKV writes async-commit data at the chosen
            // min_commit_ts, so the commit ts is the maximum over the
            // primary's and every secondary's min_commit_ts — with NO
            // extra +1. A reader whose start ts equals the data's commit
            // ts must see the write: PD can hand out exactly the
            // min_commit_ts value to the next reader, so deriving
            // max(min_commit_ts) + 1 makes the write invisible to that
            // reader (the minCommitTSPrevail "+1" in client-go applies to
            // other transactions' locks, not to this transaction's own
            // prewrite responses).
            $commitTs = max($primaryMinCommitTs, $maxMinCommitTs);
            $state->setCommitTs($commitTs);
            $state->setStatus(TransactionStatus::Committed);
            if ($this->debugEnabled) {
                $this->logger->debug('Async commit done', ['commitTs' => $commitTs]);
            }
            $this->trace(TraceCategory::TXN_2PC, 'async_commit_completed', [
                'eventId' => (string) $prewritePhaseStartNs,
                'commitTs' => $commitTs,
            ]);
            return;
        }
        if ($async) {
            $this->logger->info('TiKV declined async commit, falling back to two-phase');
        }

        $commitPhaseStartNs = hrtime(true);
        try {
            // Heartbeat the primary lock before allocating the commit
            // timestamp (issue #852): the timestamp fetch and the primary
            // commit below run with no heartbeat in between, so a slow TSO
            // round trip plus a slow KvCommit could pass the lock expiry and
            // let a reader roll the transaction back. Control is back in
            // PHP here. The check mirrors $maybeHeartbeat (half of the base
            // TTL elapsed since the last heartbeat, tracked by
            // $prewriteStartedAtMs): on the normal path the post-fan-out
            // check just ran with the same clock and either fired (resetting
            // the timer) or measured under half, so this normally stands
            // down — but a declined 1PC fallback suppressed every prewrite
            // heartbeat via !$onePc, and this is then the only automatic
            // heartbeat before KvCommit. An accepted 1PC or async commit
            // already returned above and never reaches this line.
            if (
                $primaryLockWritten
                && $this->nowMs() - $prewriteStartedAtMs >= intdiv($baseLockTtlMs, 2)
            ) {
                $this->heartbeat(
                    $primary,
                    $state,
                    $retryExecutor,
                    $classifier,
                    $this->ttlWithUptimeMs($state, $baseLockTtlMs),
                );
                $prewriteStartedAtMs = $this->nowMs();
            }

            // Reuse an existing commit timestamp on retry: a second commit() after a failed
            // commit phase must never allocate a new ts (issue #217). With TXN-10 the
            // status is Committed at the commit point, so a second commit() is rejected
            // by ensureActive() before reaching this line.
            $commitTs = $state->getCommitTs() ?? $this->pdClient->getTimestamp();
            $state->setCommitTs($commitTs);
            $this->trace(TraceCategory::TXN_2PC, 'commit_started', [
                'eventId' => (string) $commitPhaseStartNs,
                'commitTs' => $commitTs,
            ]);

            // Primary commit failures are not retried here: transport failures
            // leave the outcome undetermined, and post-commit-point errors must
            // never trigger transaction rollback. Pass the primary derived above
            // so the commit phase selects exactly the batch the prewrite phase
            // treated as primary (issue #430 review, point 4).
            $this->commitKeys($allKeys, $primary, $state, $retryExecutor, $classifier);
        } catch (\Throwable $e) {
            $this->recordTwoPhasePhase('commit', $commitPhaseStartNs, false);
            $this->trace(TraceCategory::TXN_2PC, 'commit_completed', [
                'eventId' => (string) $commitPhaseStartNs,
                'success' => false,
                'durationMs' => $this->elapsedMs($commitPhaseStartNs),
            ]);
            throw $e;
        }

        $this->recordTwoPhasePhase('commit', $commitPhaseStartNs, true);
        $this->trace(TraceCategory::TXN_2PC, 'commit_completed', [
            'eventId' => (string) $commitPhaseStartNs,
            'success' => true,
            'durationMs' => $this->elapsedMs($commitPhaseStartNs),
        ]);
    }

    // ---------------------------------------------------------------
    //  Rollback
    // ---------------------------------------------------------------

    /**
     * Rollback the transaction.
     *
     * If pessimistic mode, first pessimistically rolls back all locked
     * keys, then performs a batch rollback of the write set plus any
     * acknowledged pessimistic lock that was never written (issue #436).
     *
     * The transaction is terminal once the rollback has been attempted, even
     * when an RPC fails: the write and read sets are cleared, the status
     * becomes {@see TransactionStatus::RolledBack} and the state is closed
     * before the exception propagates (issue #231, TXN-26).
     *
     * @throws TiKvException
     */
    public function rollback(
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): void {
        // One rollback() call is one logical operation: pessimistic rollback
        // and the batch rollback, and every region, share one retry budget
        // (issue #223).
        $retryExecutor = $retryExecutor->beginOperation();

        // A transaction that reached the commit phase is committed in TiKV
        // and must never be rolled back (issue #215, TXN-10). The guard is
        // on the status, not on commitTs: commitTs is already set when the
        // primary commit is attempted, and a FAILED primary commit leaves a
        // transaction that is legitimately still rollback-able.
        if ($state->getStatus() === TransactionStatus::Committed) {
            throw new InvalidStateException(
                'Cannot roll back a transaction that reached the commit phase',
            );
        }

        try {
            if ($this->pessimistic) {
                $this->pessimisticRollbackAll($state, $retryExecutor, $classifier);
            }

            // Roll back the same key set commit would prewrite: write keys
            // plus acknowledged pessimistic locks that were never written. A
            // prewritten Op::Lock lock is not a pessimistic lock, so the
            // pessimistic rollback above does not remove it (issue #436).
            $rollbackKeys = array_map(
                static fn(Mutation $mutation): string => $mutation->getKey(),
                $this->buildMutations($state),
            );
            $this->batchRollback($rollbackKeys, $retryExecutor, $classifier);
        } finally {
            // Once a rollback has been attempted the transaction is terminal
            // from the client's point of view (issue #231, TXN-26): a failing
            // RPC must not leave it Active, or `getStatus()` would report a
            // dead transaction as usable and the destructor would repeat the
            // same failing rollback. Any lock the RPC left behind expires
            // with its TTL and is the lock resolvers' responsibility.
            $state->clearWriteSet();
            $state->clearReadSet();
            $state->setCommitTs(null);
            $state->setStatus(TransactionStatus::RolledBack);
            $state->close();
        }
    }

    // ---------------------------------------------------------------
    //  Heartbeat
    // ---------------------------------------------------------------

    /**
     * Send a heartbeat for the transaction's primary lock.
     *
     * @return int The actual lock TTL granted by TiKV
     *
     * @throws TiKvException
     */
    public function heartbeat(
        string $primary,
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
        int $adviseLockTtlMs = 10000,
    ): int {
        $targetStoreId = null;
        // A heartbeat fired from the commit loop shares the commit
        // operation's budget; a standalone caller (Transaction::heartbeat())
        // has none, so start one for this heartbeat. Starting a new budget
        // unconditionally would reset the enclosing operation's deadline and
        // regress the issue #223 rule that one commit() is one budget
        // (issue #257 review).
        // Deliberate currentBudget() read (issue #859): heartbeat is the one
        // caller that starts a budget when absent instead of requiring one.
        $budget = $retryExecutor->currentBudget();
        if (!$budget instanceof RetryBudget) {
            $retryExecutor = $retryExecutor->beginOperation();
            $budget = $retryExecutor->requireCurrentBudget();
        }

        return $retryExecutor->execute(
            $primary,
            function () use ($primary, $adviseLockTtlMs, $budget, &$targetStoreId): int {
                $region = $this->regionResolver->getRegionInfo($primary);
                $targetStoreId = $region->leaderStoreId;
                $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

                $request = new TxnHeartBeatRequest();
                $request->setContext($this->buildContext($region));
                $request->setPrimaryLock($primary);
                $request->setStartVersion($this->startTs);
                $request->setAdviseLockTtl($adviseLockTtlMs);

                if ($this->debugEnabled) {
                    $this->logger->debug('TxnHeartBeat', [
                        'primary' => $this->keyRedactor->redactKey($primary),
                        'adviseLockTtlMs' => $adviseLockTtlMs,
                    ]);
                }

                /** @var TxnHeartBeatResponse $response */
                $response = $this->grpc->call(
                    $address,
                    'tikvpb.Tikv',
                    'KvTxnHeartBeat',
                    $request,
                    TxnHeartBeatResponse::class,
                    $this->timeoutMsWithinBudget($this->timeoutMs('write'), $budget),
                );

                RegionErrorHandler::check(
                    $response,
                    $this->regionCache,
                    $region->regionId,
                    keyErrorsHandledByCaller: true,
                    keyRedactor: $this->keyRedactor
                );

                $error = $response->getError();
                if ($error !== null) {
                    $this->handleHeartbeatError($error, $primary);
                }

                return (int) $response->getLockTtl();
            },
            $classifier,
            targetStoreId: static function () use (&$targetStoreId): ?int {
                return $targetStoreId;
            }
        );
    }

    /**
     * Opportunistic keepalive for the primary pessimistic lock (issue #429).
     *
     * Sends a heartbeat when the primary lock is written and fewer than half
     * of the pessimistic lock TTL remain before it expires. Does nothing when
     * the transaction holds no primary lock yet: an optimistic transaction
     * writes its locks only in the prewrite (inside {@see commit()}), and a
     * heartbeat for a lock that does not exist fails with TxnNotFound.
     *
     * TiKV counts a lock TTL from the start timestamp, so the heartbeat asks
     * for `uptime + TTL`, capped at {@see self::MAX_TXN_TTL_MS}. A heartbeat
     * failure is thrown as the typed exception of {@see heartbeat()}
     * (issue #492) and the expiry stays unchanged, so the next operation
     * tries again.
     *
     * @return bool true when a heartbeat was sent
     *
     * @throws TiKvException
     */
    public function heartbeatIfDue(
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
        int $nowMs,
    ): bool {
        $expiresAtMs = $state->getPrimaryLockExpiresAtMs();
        $primary = $state->getPessimisticPrimaryKey();
        if ($expiresAtMs === null || $primary === null) {
            return false;
        }

        $startedAtMs = $state->getStartedAtMs();
        if (
            $expiresAtMs >= $startedAtMs + self::MAX_TXN_TTL_MS
            || $expiresAtMs - $nowMs >= intdiv($this->pessimisticLockTtlMs, 2)
        ) {
            return false;
        }

        $adviseMs = min(max(0, $nowMs - $startedAtMs) + $this->pessimisticLockTtlMs, self::MAX_TXN_TTL_MS);
        $grantedMs = $this->heartbeat($primary, $state, $retryExecutor, $classifier, $adviseMs);
        $state->setPrimaryLockExpiresAtMs($startedAtMs + ($grantedMs > 0 ? $grantedMs : $adviseMs));

        return true;
    }

    /**
     * Translates the KvTxnHeartBeat KeyError payload into typed exceptions
     * instead of discarding it (issue #492).
     *
     * A heartbeat can only reach the lock path when the server no longer
     * recognises the transaction as alive, so `locked` is deliberately NOT
     * resolved here: the only lock the server can report is (a descendant
     * of) this transaction's own primary lock, and resolving it would roll
     * the calling transaction back underneath itself. Rollback/commit
     * handlers do resolve `locked` — their calls run outside the primary's
     * liveness window.
     */
    private function handleHeartbeatError(KeyError $error, string $primary): never
    {
        // Shared mapping (issue #847); the heartbeat profile keeps the
        // retryable/abort-before-locked precedence and never resolves.
        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Heartbeat, 'heartbeat');

        throw match ($outcome->kind) {
            KeyErrorOutcomeKind::Retryable => new TransactionConflictException(
                'Heartbeat failed: retryable: ' . $outcome->detail,
            ),
            KeyErrorOutcomeKind::Abort => new TransactionConflictException(
                'Heartbeat failed: abort: ' . $outcome->detail,
            ),
            KeyErrorOutcomeKind::Locked => new TxnRetryableException(
                sprintf('Heartbeat failed: locked key %s', $this->keyRedactor->redactKey($primary)),
                BackoffType::TxnLock,
            ),
            default => new TiKvException('Heartbeat failed: ' . $outcome->detail),
        };
    }

    // ---------------------------------------------------------------
    //  Prewrite
    // ---------------------------------------------------------------

    /**
     * Build one region's PrewriteRequest (shared by the dispatch and retry
     * paths).
     *
     * @param Mutation[] $mutations
     * @param string[] $secondaries Secondary keys carried on the primary
     *                              region's prewrite when async commit is
     *                              used (empty otherwise)
     */
    private function buildPrewriteRequest(
        RegionInfo $region,
        array $mutations,
        int $lockTtlMs,
        string $primary,
        TransactionState $state,
        bool $useOnePc = false,
        bool $useAsyncCommit = false,
        array $secondaries = [],
    ): PrewriteRequest {
        $request = new PrewriteRequest();
        $request->setContext($this->buildContext($region));
        $request->setMutations($mutations);
        $request->setPrimaryLock($primary);
        $request->setStartVersion($this->startTs);
        $request->setLockTtl($lockTtlMs);

        if ($useOnePc) {
            $request->setTryOnePc(true);
            $request->setMinCommitTs($this->startTs + 1);
        } elseif ($useAsyncCommit) {
            $request->setUseAsyncCommit(true);
            $request->setSecondaries($secondaries);
            // start_ts + 1, as in client-go/client-rust: the commit ts must
            // be strictly greater than the transaction's start ts.
            $request->setMinCommitTs($this->startTs + 1);
            $request->setMaxCommitTs($this->startTs + self::ASYNC_COMMIT_MAX_COMMIT_TS_GAP);
        }

        if ($this->pessimistic) {
            $forUpdateTs = $state->getMaxForUpdateTs() ?? $this->startTs;
            $request->setForUpdateTs($forUpdateTs);
            // Keep the deferred safety net for both eager and compatibility
            // modes: it detects an intervening commit between a read and the
            // physical lock/prewrite (issue #209).
            $actions = [];
            foreach ($mutations as $mutation) {
                // A lock-only mutation has no value to constrain-check; TiKV
                // only has to confirm this transaction still owns its
                // pessimistic lock (client-go emits DO_PESSIMISTIC_CHECK for
                // locked keys). Written keys keep the #209 safety net.
                $actions[] = $mutation->getOp() === Op::Lock
                    ? PessimisticAction::DO_PESSIMISTIC_CHECK
                    : PessimisticAction::DO_CONSTRAINT_CHECK;
            }
            $request->setPessimisticActions($actions);
        }

        return $request;
    }

    /**
     * Issue (eagerly send) one batch's prewrite without waiting for the
     * response (issue #291): the returned future's wait phase resolves the
     * response, runs the region-error check and the KeyError handling.
     *
     * Prewrite is the last transaction RPC that used to run outside a
     * RetryExecutor (issue #213, TXN-08); it is now wrapped by
     * {@see self::prewriteWithRetry()} via
     * CheckedGrpcFuture::fromRetryableDispatch(), so region errors
     * (NotLeader, EpochNotMatch, RegionNotFound, ServerIsBusy) and resolved
     * lock conflicts retry instead of aborting the whole transaction. The
     * region is re-resolved inside the retry closure so the leader switch /
     * cache invalidation performed by the executor takes effect on the next
     * attempt — the same stale-capture class as #267/#500/#502. Prewrite is
     * idempotent for a given start_ts, so replay is safe. Known limitation:
     * there is no split-regroup path here. If the region split after
     * grouping, re-resolving by the first mutation's key can return a
     * region that no longer covers the whole group, and the executor
     * keeps retrying the over-wide prewrite until its budget runs out
     * (same limitation as pessimisticLockBatch() #500 and batch
     * rollback #502).
     *
     * @param Mutation[] $mutations
     * @param string[] $secondaries
     * @param RetryBudget|null $budget Retry budget of the enclosing prewrite
     *        loop, if any. Its live remaining deadline bounds both the
     *        `KvPrewrite` RPC and the lock resolution triggered by a
     *        `KeyError.locked` response (issue #569).
     */
    private function prewriteForRegionAsync(
        RegionInfo $region,
        array $mutations,
        int $lockTtlMs,
        string $primary,
        TransactionState $state,
        bool $useOnePc = false,
        bool $useAsyncCommit = false,
        array $secondaries = [],
        ?RetryBudget $budget = null,
    ): CheckedGrpcFuture {
        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);
        $request = $this->buildPrewriteRequest(
            $region,
            $mutations,
            $lockTtlMs,
            $primary,
            $state,
            $useOnePc,
            $useAsyncCommit,
            $secondaries,
        );

        if ($this->debugEnabled) {
            $this->logger->debug('Prewrite', [
                'regionId' => $region->regionId,
                'keyCount' => count($mutations),
                'pessimistic' => $this->pessimistic,
            ]);
        }

        $future = $this->grpc->callAsync(
            $address,
            'tikvpb.Tikv',
            'KvPrewrite',
            $request,
            PrewriteResponse::class,
            $this->timeoutMsWithinBudget($this->timeoutMs('write'), $budget),
        );

        return CheckedGrpcFuture::fromCallable(function () use ($future, $region, $budget): array {
            /** @var PrewriteResponse $response */
            $response = $future->wait();
            // The prewrite runs under RetryExecutor via
            // prewriteWithRetry() (issue #213, TXN-08), so the executor's
            // handleNotLeader() is the sole owner of NotLeader drops: it
            // switches to the hinted leader when the peer is still cached
            // and only invalidates otherwise. Self-invalidating here
            // would double-count the metric and defeat valid-hint leader
            // switching (issue #474), so NotLeader oneofs are left for the
            // executor.
            RegionErrorHandler::check(
                $response,
                $this->regionCache,
                $region->regionId,
                keyErrorsHandledByCaller: true,
                keyRedactor: $this->keyRedactor
            );

            $errors = $response->getErrors();
            if (count($errors) > 0) {
                $this->handlePrewriteErrors($errors, $budget);
            }

            return [
                'minCommitTs' => (int) $response->getMinCommitTs(),
                'onePcCommitTs' => (int) $response->getOnePcCommitTs(),
            ];
        }, $future);
    }

    /**
     * Wrap one batch's prewrite in the retry executor, keeping the
     * first attempt eagerly dispatched (client-side fan-out — see
     * CheckedGrpcFuture::fromRetryableDispatch) while retries run in the
     * wait phase with fresh region resolution.
     *
     * @param array{region: RegionInfo, mutations: Mutation[], isPrimary: bool, firstKey: string} $group
     * @param string[] $secondaries
     */
    private function prewriteWithRetry(
        array $group,
        int $lockTtlMs,
        string $primary,
        TransactionState $state,
        bool $useOnePc,
        bool $useAsyncCommit,
        array $secondaries,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): CheckedGrpcFuture {
        $firstKey = $group['firstKey'];
        // The executor returned by beginOperation() owns the operation's
        // budget; the prewrite's lock conflict reads the same object's live
        // remaining deadline (issue #569).
        $budget = $retryExecutor->requireCurrentBudget();
        $targetStoreId = 0;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use (
                $group,
                $firstKey,
                $lockTtlMs,
                $primary,
                $state,
                $useOnePc,
                $useAsyncCommit,
                $secondaries,
                $budget,
                &$targetStoreId,
            ): CheckedGrpcFuture {
                $region = $this->regionResolver->getRegionInfo($firstKey);
                $targetStoreId = $region->leaderStoreId;
                $keys = array_map(
                    static fn(Mutation $mutation): string => $mutation->getKey(),
                    $group['mutations'],
                );

                if (!$this->regionCoversAllKeys($region, $keys)) {
                    // The group was formed against a pre-split layout (the
                    // region changed between grouping and this attempt, or
                    // the cache was refreshed from EpochNotMatch). Sending
                    // the whole group to $region would put keys at/after its
                    // exclusive end into the request, which TiKV rejects with
                    // a KeyError. Re-group against the current layout and
                    // prewrite each region separately instead (issue #246).
                    // Several stores are addressed by that path, so there is
                    // no single target to report.
                    $targetStoreId = 0;

                    return $this->prewriteSplitGroup(
                        $group['mutations'],
                        $group['isPrimary'],
                        $lockTtlMs,
                        $primary,
                        $state,
                        $useOnePc,
                        $useAsyncCommit,
                        $secondaries,
                    );
                }

                return $this->prewriteForRegionAsync(
                    $region,
                    $group['mutations'],
                    $lockTtlMs,
                    $primary,
                    $state,
                    $useOnePc,
                    $useAsyncCommit,
                    $secondaries,
                    $budget,
                );
            },
            $retryExecutor,
            $firstKey,
            $classifier,
            targetStoreId: static function () use (&$targetStoreId): int {
                return $targetStoreId;
            },
        );
    }

    /**
     * Prewrite a group whose keys no longer fit in one region.
     *
     * A group is built from the region cache before the prewrite phase. A
     * split between that grouping and the first (or a retried) prewrite can
     * leave the group spanning two or more regions; sending it to the first
     * key's region puts keys at/after that region's exclusive end into the
     * request, and TiKV answers with a KeyError such as "Key … is out of
     * [region N] [.., end)". Re-resolve every mutation's key and send one
     * prewrite per region instead. This is the prewrite counterpart of the
     * pessimistic-lock and rollback regroup paths (#503/#505), but it is
     * local to the group so the primary/secondary ordering remains intact.
     *
     * The sub-prewrites run sequentially: the primary sub-group is sent first
     * in the normal path (its lock must be durable before any secondary
     * lock), and last in the async-commit path (the primary is the commit
     * decision barrier). A split group cannot use 1PC.
     *
     * @param Mutation[] $mutations
     * @param string[] $secondaries
     */
    private function prewriteSplitGroup(
        array $mutations,
        bool $isPrimaryGroup,
        int $lockTtlMs,
        string $primary,
        TransactionState $state,
        bool $useOnePc,
        bool $useAsyncCommit,
        array $secondaries,
    ): CheckedGrpcFuture {
        $groups = [];
        foreach ($mutations as $mutation) {
            $key = $mutation->getKey();
            // getRegionInfo() validates that the returned region contains
            // the key (issue #253), so a stale entry ending exactly at the
            // key cannot be used for it.
            $region = $this->regionResolver->getRegionInfo($key);
            // Include the range and epoch in the key: two resolutions can
            // observe different versions of the same region ID if the cache
            // is refreshed while this loop runs. Merging them by ID alone
            // could send an old key to the newer, narrower range.
            $groupKey = sprintf(
                '%d:%s:%s:%d:%d',
                $region->regionId,
                bin2hex($region->startKey),
                bin2hex($region->endKey),
                $region->epochVersion,
                $region->epochConfVer,
            );
            $groups[$groupKey] ??= ['region' => $region, 'mutations' => []];
            $groups[$groupKey]['mutations'][] = $mutation;
        }

        if (count($groups) === 1) {
            $only = array_values($groups)[0];

            return $this->prewriteForRegionAsync(
                $only['region'],
                $only['mutations'],
                $lockTtlMs,
                $primary,
                $state,
                $useOnePc,
                $useAsyncCommit,
                $secondaries,
            );
        }

        $primaryGroupKey = null;
        foreach ($groups as $groupKey => $group) {
            foreach ($group['mutations'] as $mutation) {
                if ($mutation->getKey() === $primary) {
                    $primaryGroupKey = $groupKey;
                    break 2;
                }
            }
        }

        $ordered = [];
        if ($isPrimaryGroup && $primaryGroupKey !== null) {
            if ($useAsyncCommit) {
                foreach ($groups as $groupKey => $group) {
                    if ($groupKey !== $primaryGroupKey) {
                        $ordered[] = $group;
                    }
                }
                $ordered[] = $groups[$primaryGroupKey];
            } else {
                $ordered[] = $groups[$primaryGroupKey];
                foreach ($groups as $groupKey => $group) {
                    if ($groupKey !== $primaryGroupKey) {
                        $ordered[] = $group;
                    }
                }
            }
        } else {
            $ordered = array_values($groups);
        }

        return CheckedGrpcFuture::fromCallable(function () use (
            $ordered,
            $primary,
            $lockTtlMs,
            $state,
            $useAsyncCommit,
            $secondaries,
        ): array {
            $minCommitTs = 0;
            $onePcCommitTs = 0;

            foreach ($ordered as $group) {
                $isPrimarySubGroup = false;
                foreach ($group['mutations'] as $mutation) {
                    if ($mutation->getKey() === $primary) {
                        $isPrimarySubGroup = true;
                        break;
                    }
                }

                $subAsyncCommit = $useAsyncCommit && $isPrimarySubGroup;
                /** @var array{minCommitTs: int, onePcCommitTs: int} $result */
                $result = $this->prewriteForRegionAsync(
                    $group['region'],
                    $group['mutations'],
                    $lockTtlMs,
                    $primary,
                    $state,
                    false,
                    $subAsyncCommit,
                    $subAsyncCommit ? $secondaries : [],
                )->waitForExecutor();

                $minCommitTs = max($minCommitTs, $result['minCommitTs']);
                $onePcCommitTs = max($onePcCommitTs, $result['onePcCommitTs']);
            }

            return [
                'minCommitTs' => $minCommitTs,
                'onePcCommitTs' => $onePcCommitTs,
            ];
        });
    }

    /**
     * Report the aggregated failures of a parallel fan-out
     * (issues #431, #691).
     *
     * `BatchPartialFailureException` carries a descriptor for every failed
     * call (issue #285, GRPC-26): the real TiKV region ID and the sub-batch
     * index, so several failures from one region are reported separately
     * instead of being mapped through a bare array index.
     *
     * The message keeps the operation as its prefix (`Prewrite`,
     * `Rollback`, `Pessimistic rollback`) so an operator can tell which
     * phase lost regions; the context is identical for every caller.
     *
     * @param string $operation Human-readable phase name used as the
     *        message prefix
     */
    private function logFanOutPartialFailure(
        BatchPartialFailureException $failure,
        string $operation,
    ): void {
        $regionErrors = $failure->getRegionErrors();
        $failedCalls = [];
        foreach ($failure->getFailedCallIds() as $index => $callId) {
            $error = $regionErrors[$index] ?? null;
            $failedCalls[] = [
                'regionId' => $callId->regionId,
                'subBatchIndex' => $callId->subBatchIndex,
                'error' => $error instanceof TiKvException ? $error->getMessage() : 'Unknown',
            ];
        }

        $this->logger->warning(sprintf('%s fan-out failed for some regions', $operation), [
            'failedRegions' => count($regionErrors),
            'totalRegions' => $failure->getTotalRegions(),
            'errors' => $failedCalls,
        ]);
    }

    /**
     * @param iterable<KeyError> $errors
     * @param RetryBudget|null $budget Retry budget of the enclosing prewrite
     *        loop. Its live remaining deadline bounds the lock resolution
     *        triggered by a `KeyError.locked` response (issue #569).
     */
    private function handlePrewriteErrors(iterable $errors, ?RetryBudget $budget = null): void
    {
        foreach ($errors as $keyError) {
            // Shared mapping (issue #847): deadlock → locked → conflict →
            // named variants → abort → retryable → fail-closed unknown.
            // Every arm throws; an unrecognised variant must never fall
            // through to the commit phase (issue #214).
            $outcome = KeyErrorMapper::map($keyError, KeyErrorProfile::Prewrite, 'prewrite');

            switch ($outcome->kind) {
                case KeyErrorOutcomeKind::Deadlock:
                    // The mapper sets the payload exactly for this kind;
                    // the null arm is unreachable defense in depth.
                    $deadlock = $outcome->deadlock
                        ?? throw new TiKvException('Prewrite failed: internal mapper invariant broken');
                    $this->throwDeadlock($deadlock, 'Deadlock detected during prewrite');
                    // no break
                case KeyErrorOutcomeKind::Locked:
                    $locked = $outcome->locked
                        ?? throw new TiKvException('Prewrite failed: internal mapper invariant broken');
                    $rawPrimary = $locked->getPrimaryLock();
                    $lockPrimary = (string) ($rawPrimary !== '' ? $rawPrimary : $locked->getKey());
                    $this->lockResolver->resolveLock(
                        $lockPrimary,
                        $locked,
                        $budget?->remainingDeadlineMs() ?? 0,
                    );
                    throw new TxnRetryableException(
                        'Lock conflict during prewrite, resolved - retry',
                        BackoffType::TxnLock,
                    );
                case KeyErrorOutcomeKind::Conflict:
                    throw new TransactionConflictException('Write conflict during prewrite');
                case KeyErrorOutcomeKind::Named:
                    // Named variants (issue #214, TXN-09): each maps to a
                    // definite outcome. `commit_ts_too_large` fails closed:
                    // throwing is safer than the old silent success, and a
                    // client-go-style bounded-commit-ts retry is out of scope.
                    throw new TransactionConflictException(match ($outcome->detail) {
                        'already_exist' => 'Prewrite failed: key already exists',
                        'assertion_failed' => 'Prewrite failed: assertion failed',
                        'primary_mismatch' => 'Prewrite failed: primary lock mismatch',
                        'txn_not_found' => 'Prewrite failed: transaction not found',
                        'commit_ts_too_large' => 'Prewrite failed: commit timestamp too large',
                        default => 'Prewrite failed: ' . $outcome->detail,
                    });
                case KeyErrorOutcomeKind::Abort:
                case KeyErrorOutcomeKind::Retryable:
                    throw new TransactionConflictException($outcome->detail);
                default:
                    throw new TiKvException('Prewrite failed: ' . $outcome->detail);
            }
        }
    }

    /**
     * Throw the typed deadlock exception for a `KeyError.deadlock` payload.
     *
     * Shared by the prewrite and pessimistic-lock handlers so the deadlock
     * key/hash/lockTs extraction lives in exactly one place. `$context` is the
     * full exception message and preserves each call site's wording.
     */
    private function throwDeadlock(Deadlock $deadlock, string $context): never
    {
        throw new DeadlockException(
            message: $context,
            deadlockKey: $deadlock->getDeadlockKey() !== ''
                ? $deadlock->getDeadlockKey() : null,
            deadlockKeyHash: (int) $deadlock->getDeadlockKeyHash(),
            lockTs: (int) $deadlock->getLockTs(),
        );
    }

    // ---------------------------------------------------------------
    //  Commit phase (2PC)
    // ---------------------------------------------------------------

    /**
     * Commit all keys using the two-phase commit protocol.
     *
     * TiKV requires the COMMIT of the primary key's region to precede the
     * COMMIT of secondary regions — otherwise the secondary commit may be
     * rejected with a "primary not committed" error.
     *
     * @param string[] $keys
     * @param string $primary The transaction's primary key, derived by
     *        {@see commit()} as the pessimistic primary when one exists and
     *        the first write key otherwise. Passing it keeps the commit
     *        phase's primary batch identical to the prewrite phase's, even
     *        when the two derivations would disagree (issue #430 review,
     *        point 4).
     */
    private function commitKeys(
        array $keys,
        string $primary,
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): void {
        if ($keys === []) {
            return;
        }

        // Split each region's keys into request-sized batches (issue #430).
        $keysByRegion = $this->splitKeyGroups($this->groupStringsByRegion($keys));

        if ($keysByRegion === []) {
            throw new InvalidStateException(
                'No regions resolved for a non-empty commit key set; refusing to report success',
            );
        }

        // Resolve the batch that carries the primary key so we can commit it
        // first. A region may need more than one commit request now, so the
        // primary is identified by its batch, not by its region. $primary is
        // the same value the prewrite phase used (issue #430 review, point 4).
        $primaryBatchIndex = null;
        foreach ($keysByRegion as $index => $batch) {
            if (in_array($primary, $batch['keys'], true)) {
                $primaryBatchIndex = $index;
                break;
            }
        }

        // Fail closed (issue #326): reaching this point without finding the
        // primary key in any resolved key group means the primary was
        // dropped or the caller passed a key list without it. Committing an
        // arbitrary batch first "as if" it were the primary would break the
        // primary-first invariant above; throw instead of silently promoting
        // a random batch to primary.
        if ($primaryBatchIndex === null) {
            throw new InvalidStateException(sprintf(
                'Primary key %s was not found in any resolved region group;'
                . ' refusing to commit an arbitrary region as primary',
                $this->keyRedactor->redactKey($primary),
            ));
        }

        // Commit the primary first. Failures here are fatal: do not retry.
        // No RetryExecutor wraps this call, so commitForRegion must handle
        // NotLeader drops itself (issue #474 review round 3).
        $primaryBatch = $keysByRegion[$primaryBatchIndex];
        try {
            $this->commitForRegionAsync(
                $primaryBatch['region'],
                $primaryBatch['keys'],
                $state,
                notLeaderOwnedByRetryExecutor: false,
                budget: $retryExecutor->requireCurrentBudget(),
            )->waitForExecutor();
        } catch (GrpcException $e) {
            // A transport-level failure on the primary commit leaves the
            // outcome unknown: the write may already be applied with only
            // the response lost. The transaction must never be rolled back
            // in this state (client-go's ErrResultUndetermined, issue #216),
            // so mark it Undetermined and close it — the destructor only
            // rolls back Active, open transactions.
            $state->setStatus(TransactionStatus::Undetermined);
            $state->close();
            $this->logger->error('Primary commit outcome undetermined (transport failure)', [
                'regionId' => $primaryBatch['region']->regionId,
                'error' => $e->getMessage(),
            ]);
            throw new UndeterminedCommitException(
                'Primary commit failed at the transport level; the transaction'
                . ' outcome is undetermined and was not rolled back',
                $e,
            );
        }

        // Commit point: once the primary key is committed the transaction is
        // durably committed in TiKV. Mark it now (issue #215, TXN-10) so a
        // secondary commit failure can never leave the status Active and
        // trigger a rollback of a committed transaction.
        $state->setStatus(TransactionStatus::Committed);

        // Remove the primary batch from outstanding work; commit the
        // remaining batches — including other batches of the primary's
        // region, which are secondary commits — in parallel (issue #291),
        // in windows of at most $maxConcurrency (issue #789): every batch's
        // first attempt in a window is dispatched before any wait begins, so
        // their server-side latencies overlap, while request batching
        // (issue #430) can no longer open one future per committed sub-batch.
        // The primary's commit has already been acknowledged above, which is
        // the protocol's ordering requirement.
        //
        // The per-region sub-batch ordinals are computed over the original
        // list, before the primary batch is removed, so a later batch of the
        // primary's region keeps its real ordinal (issue #285, GRPC-26).
        /** @var array<int, BatchCallId> $callIdsByBatchIndex */
        $callIdsByBatchIndex = [];
        /** @var array<int, int> $subBatchIndexes */
        $subBatchIndexes = [];
        foreach ($keysByRegion as $batchIndex => $batch) {
            $regionId = $batch['region']->regionId;
            $subBatchIndex = $subBatchIndexes[$regionId] ?? 0;
            $subBatchIndexes[$regionId] = $subBatchIndex + 1;
            $callIdsByBatchIndex[$batchIndex] = new BatchCallId($regionId, $subBatchIndex);
        }

        unset($keysByRegion[$primaryBatchIndex]);

        if ($keysByRegion === []) {
            return;
        }

        $regionCalls = [];
        /** @var array<int, BatchCallId> $labels */
        $labels = [];
        /**
         * Failures swallowed by the wait phase, in dispatch order. Shared
         * with every secondary call so the fan-out can report one aggregate
         * summary after awaiting its peers (issue #691).
         *
         * @var list<array{regionId: int, subBatchIndex: int, error: string}> $swallowedFailures
         */
        $swallowedFailures = [];
        foreach ($keysByRegion as $batchIndex => $batch) {
            $regionKeys = $batch['keys'];
            $firstKey = $regionKeys[0] ?? '';

            $slot = count($regionCalls);
            $callId = $callIdsByBatchIndex[$batchIndex];
            $labels[$slot] = $callId;
            // A plain closure (not an arrow function) so the shared failure
            // collector is captured by reference: arrow functions capture by
            // value, which would silently drop every recorded failure.
            $regionCalls[] = function () use (
                $regionKeys,
                $firstKey,
                $state,
                $retryExecutor,
                $classifier,
                $callId,
                &$swallowedFailures,
            ): CheckedGrpcFuture {
                return $this->secondaryCommitSwallowing(
                    $regionKeys,
                    $firstKey,
                    $state,
                    $retryExecutor,
                    $classifier,
                    $callId,
                    $swallowedFailures,
                );
            };
        }

        $batchExecutor = new BatchAsyncExecutor($this->logger);
        // Exception semantics (issues #291, #275 and #789): the batch
        // deadline is finite by default and is shared by every window, so
        // BatchDeadlineExceededException can occur here AFTER the status was
        // set to Committed — the secondary commits were dispatched but not
        // all awaited within the deadline.
        // The primary is durably committed (the commit point), so the
        // transaction IS committed. Throwing would invite a retrying caller
        // to apply it twice. Log it like any other secondary-commit failure
        // and return; leftover secondary locks are resolved by readers.
        try {
            $batchExecutor->executeParallelCapped(
                $regionCalls,
                $this->maxConcurrency,
                $this->timeoutConfig->batchDeadlineMs,
                $labels,
                continueOnFailure: true,
            );
        } catch (BatchDeadlineExceededException $e) {
            $this->logger->warning(
                'Secondary commit fan-out hit the batch deadline; locks will be resolved by readers',
                ['exception' => $e],
            );
        }

        if ($swallowedFailures !== []) {
            // One aggregate for the whole fan-out (issue #691): the
            // per-region warnings keep the individual exceptions, but a
            // commit that failed in several regions must also be visible as
            // a single event naming all of them. The transaction stays
            // Committed either way — the primary is already durable.
            $this->logger->warning(
                'Secondary commit fan-out failed for some regions; locks will be resolved by readers',
                [
                    'failedRegions' => count($swallowedFailures),
                    'totalRegions' => count($regionCalls),
                    'errors' => $swallowedFailures,
                ],
            );
        }
    }

    /**
     * One secondary batch's commit for the #291 fan-out: the dispatch
     * phase runs the (eagerly-sent) retryable future's constructor; the
     * WAIT phase — this method's returned future — swallows and logs the
     * region's failure.
     *
     * Secondary commit failures do NOT fail the transaction: the primary is
     * already committed, so the data is durable. The leftover locks are
     * resolved by other readers through the lock resolver (same policy as
     * client-go, issue #215). Only \Exception is swallowed
     * (retryable/fatal TiKV errors); \Error subclasses (TypeError,
     * AssertionError, ...) still propagate because they indicate genuine
     * defects. Each region's failure is swallowed individually — one
     * region's failure must neither abort the other in-flight secondary
     * commits nor change their outcome (issue #291).
     *
     * @param string[] $regionKeys
     * @param BatchCallId $callId The call's region/sub-batch identity, used
     *        in the per-region warning and the aggregate summary
     * @param list<array{regionId: int, subBatchIndex: int, error: string}> $swallowedFailures
     *        Fan-out-wide collector: every swallowed failure is appended so
     *        {@see self::commitKeys()} can log one aggregate summary once
     *        all peers have been awaited (issue #691)
     */
    private function secondaryCommitSwallowing(
        array $regionKeys,
        string $firstKey,
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
        BatchCallId $callId,
        array &$swallowedFailures,
    ): CheckedGrpcFuture {
        $future = $this->commitWithRetry(
            $regionKeys,
            $firstKey,
            $state,
            $retryExecutor,
            $classifier,
        );

        return CheckedGrpcFuture::fromCallable(function () use ($future, $callId, &$swallowedFailures) {
            try {
                return $future->waitForExecutor();
            } catch (\Exception $e) {
                $this->logger->warning('Secondary commit failed; locks will be resolved by readers', [
                    'regionId' => $callId->regionId,
                    'exception' => $e,
                ]);
                $swallowedFailures[] = [
                    'regionId' => $callId->regionId,
                    'subBatchIndex' => $callId->subBatchIndex,
                    'error' => $e->getMessage(),
                ];

                return null;
            }
        }, static fn(): array => $future->inners());
    }

    /**
     * Wrap one batch's commit in the retry executor for the secondary
     * fan-out (issue #291), keeping the first attempt eagerly dispatched
     * (client-side fan-out — see CheckedGrpcFuture::fromRetryableDispatch)
     * while retries run in the wait phase.
     *
     * @param string[] $keys
     */
    private function commitWithRetry(
        array $keys,
        string $firstKey,
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): CheckedGrpcFuture {
        $targetStoreId = 0;
        // The executor returned by beginOperation() owns the operation's
        // budget; the commit's RPC deadline reads the same object's live
        // remaining time (issue #257, REG-26).
        $budget = $retryExecutor->requireCurrentBudget();

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use ($keys, $firstKey, $state, $budget, &$targetStoreId): CheckedGrpcFuture {
                // Resolve the region on every attempt so cache
                // invalidation and leader switching performed by the
                // retry executor take effect (issue #849): a captured
                // region would replay the stale epoch/leader after
                // NotLeader/EpochNotMatch and the #246 current_regions
                // refresh could never take effect — the same
                // stale-capture class as batchRollbackWithRetry().
                $region = $this->regionResolver->getRegionInfo($firstKey);

                if (!$this->regionCoversAllKeys($region, $keys)) {
                    // A split since grouping left the batch spanning two
                    // regions. Sending every key to the first key's region
                    // puts keys at/after its exclusive end into the
                    // request, which TiKV rejects. Re-group against the
                    // current layout and commit each subgroup instead
                    // (issue #849; mirrors prewriteSplitGroup()).
                    $targetStoreId = 0;

                    return $this->commitSplitGroup($keys, $state, $budget);
                }

                $targetStoreId = $region->leaderStoreId;

                return $this->commitForRegionAsync($region, $keys, $state, budget: $budget);
            },
            $retryExecutor,
            $firstKey,
            $classifier,
            targetStoreId: static function () use (&$targetStoreId): int {
                return $targetStoreId;
            },
        );
    }

    /**
     * Commit a batch whose keys no longer fit in one region (issue #849):
     * re-group against the current layout and commit each subgroup
     * sequentially — the commit counterpart of prewriteSplitGroup().
     * Secondary commits are swallowed by the caller on failure either way,
     * so a sequential subgroup walk only needs to keep every key inside
     * its own region's range.
     *
     * @param string[] $keys
     */
    private function commitSplitGroup(array $keys, TransactionState $state, ?RetryBudget $budget): CheckedGrpcFuture
    {
        $batches = $this->splitKeyGroups($this->groupStringsByRegion($keys));

        if (count($batches) === 1) {
            $only = $batches[0];

            return $this->commitForRegionAsync($only['region'], $only['keys'], $state, budget: $budget);
        }

        return CheckedGrpcFuture::fromCallable(function () use ($batches, $state, $budget): CommitResponse {
            $lastResponse = new CommitResponse();
            foreach ($batches as $batch) {
                /** @var CommitResponse $lastResponse */
                $lastResponse = $this->commitForRegionAsync(
                    $batch['region'],
                    $batch['keys'],
                    $state,
                    budget: $budget,
                )->waitForExecutor();
            }

            return $lastResponse;
        });
    }

    /**
     * Issue (eagerly send) one batch's commit without waiting for the
     * response; the returned future's wait phase runs the region-error
     * check and the KeyError handling.
     *
     * @param string[] $keys
     * @param bool $notLeaderOwnedByRetryExecutor Whether a RetryExecutor owns
     *                                            NotLeader handling for this call
     *                                            (see RegionErrorHandler::check(, keyRedactor: $this->keyRedactor)).
     *                                            The PRIMARY-region commit site
     *                                            passes false — failures there are
     *                                            fatal and never retried, so no
     *                                            handleNotLeader() would ever drop
     *                                            the stale entry.
     * @param RetryBudget|null $budget Retry budget of the enclosing commit
     *        operation. Its live remaining deadline caps the `KvCommit`
     *        deadline (issue #257, REG-26).
     *
     * @throws InvalidStateException if commitTs is null
     * @throws \CrazyGoat\TiKV\Client\Exception\GrpcException on a transport
     *                                           failure — for the primary-key
     *                                           commit this leaves the outcome
     *                                           undetermined (issue #216)
     */
    private function commitForRegionAsync(
        RegionInfo $region,
        array $keys,
        TransactionState $state,
        bool $notLeaderOwnedByRetryExecutor = true,
        ?RetryBudget $budget = null,
    ): CheckedGrpcFuture {
        $commitTs = $state->getCommitTs();
        if ($commitTs === null) {
            throw new InvalidStateException(
                'commitTs must be set before committing; commit() must run first.',
            );
        }

        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

        $request = new CommitRequest();
        $request->setContext($this->buildContext($region));
        $request->setStartVersion($this->startTs);
        $request->setKeys($keys);
        $request->setCommitVersion($commitTs);

        if ($this->debugEnabled) {
            $this->logger->debug('Commit', [
                'regionId' => $region->regionId,
                'keyCount' => count($keys),
                'commitTs' => $commitTs,
            ]);
        }

        $future = $this->grpc->callAsync(
            $address,
            'tikvpb.Tikv',
            'KvCommit',
            $request,
            CommitResponse::class,
            $this->timeoutMsWithinBudget($this->timeoutMs('write'), $budget),
        );

        return CheckedGrpcFuture::fromCallable(function () use ($future, $region, $notLeaderOwnedByRetryExecutor) {
            /** @var CommitResponse $response */
            $response = $future->wait();
            RegionErrorHandler::check(
                $response,
                $this->regionCache,
                $region->regionId,
                notLeaderOwnedByRetryExecutor: $notLeaderOwnedByRetryExecutor,
                keyErrorsHandledByCaller: true,
                keyRedactor: $this->keyRedactor
            );

            $error = $response->getError();
            if ($error !== null) {
                $this->handleCommitError($error);
            }

            return $response;
        }, $future);
    }

    private function handleCommitError(KeyError $error): void
    {
        // Shared mapping (issue #847): the commit profile distinguishes
        // only the compatibility strings; every structured variant stays
        // Unknown and fails closed below.
        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Commit, 'commit');

        // A commit response carrying any other KeyError is not a successful
        // commit. Until a variant has an explicit, safe recovery path, fail
        // closed rather than marking the transaction committed.
        throw match ($outcome->kind) {
            KeyErrorOutcomeKind::Retryable, KeyErrorOutcomeKind::Abort => new TransactionConflictException($outcome->detail),
            default => new TiKvException('Commit failed: ' . $outcome->detail),
        };
    }

    // ---------------------------------------------------------------
    //  Rollback helpers
    // ---------------------------------------------------------------

    /**
     * @param string[] $keys
     */
    private function batchRollback(
        array $keys,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): void {
        // Array + count() instead of an int counter: PHPStan level 9 proves
        // an int counter incremented only inside the regroup branch is
        // always 0 at the check site (single-pass narrowing) — same trap as
        // PESSIMISTIC_LOCK_MAX_REGROUPS (issue #503 review).
        /** @var list<true> $regroups */
        $regroups = [];
        $pendingKeys = $keys;

        while ($pendingKeys !== []) {
            // Split each region's keys into size- and count-bounded request
            // batches (issue #791): rollback is the recovery path, so a
            // transaction that is legal under the transaction size limits
            // must not fail its rollback with RaftEntryTooLarge and leave the
            // locks to expire.
            $keysByRegion = $this->splitKeyGroups($this->groupStringsByRegion($pendingKeys));
            $pendingKeys = [];

            // Fan out all region batches in parallel (issue #291): every
            // group's first BatchRollback attempt is dispatched before any
            // wait begins, so their server-side latencies overlap. The
            // responses are then awaited in dispatch order, so the first
            // failing group is the one surfaced — the same exception the
            // sequential loop aborted with.
            $regionCalls = [];
            /** @var array<int, BatchCallId> $labels */
            $labels = [];
            /** @var array<int, int> $subBatchIndexes */
            $subBatchIndexes = [];
            foreach ($keysByRegion as $regionData) {
                $regionKeys = $regionData['keys'];
                $firstKey = $regionKeys[0] ?? '';
                $regionId = $regionData['region']->regionId;
                // A region can yield several sub-batches, so the fan-out
                // label needs the sub-batch ordinal to stay unique
                // (issue #285, GRPC-26 — same shape as commitKeys()).
                $subBatchIndex = $subBatchIndexes[$regionId] ?? 0;
                $subBatchIndexes[$regionId] = $subBatchIndex + 1;

                $slot = count($regionCalls);
                $regionCalls[] = fn(): CheckedGrpcFuture => $this->batchRollbackWithRetry(
                    $firstKey,
                    $regionKeys,
                    $retryExecutor,
                    $classifier,
                );
                $labels[$slot] = new BatchCallId($regionId, $subBatchIndex);
            }

            $batchExecutor = new BatchAsyncExecutor($this->logger);
            try {
                $batchExecutor->executeParallel(
                    $regionCalls,
                    $this->timeoutConfig->batchDeadlineMs,
                    $labels,
                );
                continue;
            } catch (BatchPartialFailureException $e) {
                // Report every failed region before surfacing only the first
                // one (issue #691): the rethrow below preserves the
                // sequential first-abort contract, so the aggregate is the
                // sole record of the other regions' errors.
                $this->logFanOutPartialFailure($e, 'Rollback');

                // Preserve the sequential first-abort exception semantics
                // (issue #291): rethrow the first failing group's original
                // exception instead of the aggregate.
                throw $e->getFirstRegionError();
            } catch (\RuntimeException $e) {
                // RollbackRegroupSignal deliberately extends \RuntimeException,
                // not TiKvException, so it escapes the retry closures and the
                // executor's TiKvException handling.
                if (!$e instanceof RollbackRegroupSignal) {
                    throw $e;
                }
                $signal = $e;
                // The re-resolved region does not cover the whole key
                // group (a split happened since grouping, issue #505):
                // re-group the signalling group's keys together with all
                // not-yet-processed groups' keys against the fresh
                // region layout and continue. Rolling back keys of
                // already-processed groups again would be idempotent,
                // but they are not re-sent (mirrors the #503 pattern).
                // With the #291 fan-out the signal arrives from the wait
                // phase of whichever group re-resolved to a shrinking
                // region; groups dispatched after it were cancelled by the
                // executor and their keys are re-sent below.
                $groupIndex = null;
                $regionKeys = [];
                foreach ($keysByRegion as $index => $regionData) {
                    $keys0 = $regionData['keys'][0] ?? '';
                    if ($keys0 !== '' && $keys0 === $signal->groupFirstKey) {
                        $groupIndex = $index;
                        $regionKeys = $regionData['keys'];
                        break;
                    }
                }
                if ($groupIndex === null) {
                    // The signalling group is no longer present (cannot
                    // happen: $keysByRegion was not mutated since dispatch).
                    throw new RegionException(
                        'rollback',
                        'Rollback re-group signal referenced an unknown key group',
                    );
                }
                $signalledRegion = $keysByRegion[$groupIndex]['region'];

                if (count($regroups) >= self::ROLLBACK_MAX_REGROUPS) {
                    throw new RegionException(
                        'rollback',
                        'Region split repeatedly invalidated the rollback group',
                    );
                }
                $regroups[] = true;
                $regroupKeys = $regionKeys;
                foreach ($keysByRegion as $laterIndex => $laterData) {
                    if ($laterIndex > $groupIndex) {
                        $regroupKeys = array_merge($regroupKeys, $laterData['keys']);
                    }
                }
                $pendingKeys = array_values(array_unique($regroupKeys));
                if ($this->debugEnabled) {
                    $this->logger->debug('Rollback re-grouping keys after region split', [
                        'regionId' => $signalledRegion->regionId,
                        'keyCount' => count($pendingKeys),
                    ]);
                }
            }
        }
    }

    /**
     * Wrap one region group's BatchRollback in the retry executor for the
     * #291 fan-out, keeping the first attempt eagerly dispatched
     * (client-side fan-out — see CheckedGrpcFuture::fromRetryableDispatch)
     * while retries run in the wait phase.
     *
     * @param string[] $regionKeys
     */
    private function batchRollbackWithRetry(
        string $firstKey,
        array $regionKeys,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): CheckedGrpcFuture {
        // See prewriteWithRetry(): the rollback's lock-conflict path must
        // respect the same wall-clock deadline as the retry loop (issue #569).
        $budget = $retryExecutor->requireCurrentBudget();
        $targetStoreId = null;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use ($firstKey, $regionKeys, $budget, &$targetStoreId): CheckedGrpcFuture {
                // Resolve the region on every attempt so cache
                // invalidation and leader switching performed by the
                // retry executor take effect (issue #502): a stale
                // captured region would otherwise reproduce the
                // original error on each retry — the same
                // stale-capture class as the scan retry fix (#267,
                // GRPC-08) and the pessimistic lock fix (#500).
                // groupStringsByRegion() populated the cache via
                // batchResolveRegions(), so the first attempt is a
                // cache hit. If the re-resolved region no longer
                // covers the whole key group (a split happened since
                // grouping, issue #505), signal the caller to
                // re-group instead of retrying a request the server
                // will keep rejecting with region errors until the
                // budget runs out — the same recovery idea as the
                // scan re-clipping in #267.
                $region = $this->regionResolver->getRegionInfo($firstKey);
                if (!$this->regionCoversAllKeys($region, $regionKeys)) {
                    throw new RollbackRegroupSignal(
                        'Re-resolved region no longer covers the rollback key group',
                        $firstKey,
                    );
                }
                $targetStoreId = $region->leaderStoreId;
                $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

                $request = new BatchRollbackRequest();
                $request->setContext($this->buildContext($region));
                $request->setStartVersion($this->startTs);
                $request->setKeys($regionKeys);

                if ($this->debugEnabled) {
                    $this->logger->debug('BatchRollback', [
                        'regionId' => $region->regionId,
                        'keyCount' => count($regionKeys),
                    ]);
                }

                $future = $this->grpc->callAsync(
                    $address,
                    'tikvpb.Tikv',
                    'KvBatchRollback',
                    $request,
                    BatchRollbackResponse::class,
                    $this->timeoutMsWithinBudget($this->timeoutMs('write'), $budget),
                );

                return CheckedGrpcFuture::fromCallable(function () use ($future, $region, $budget) {
                    /** @var BatchRollbackResponse $response */
                    $response = $future->wait();
                    RegionErrorHandler::check(
                        $response,
                        $this->regionCache,
                        $region->regionId,
                        keyErrorsHandledByCaller: true,
                        keyRedactor: $this->keyRedactor
                    );

                    $error = $response->getError();
                    if ($error !== null) {
                        $this->handleRollbackError($error, $budget);
                    }

                    return $response;
                }, $future);
            },
            $retryExecutor,
            $firstKey,
            $classifier,
            targetStoreId: static function () use (&$targetStoreId): ?int {
                return $targetStoreId;
            },
        );
    }

    /**
     * Translate a KeyError returned by a rollback RPC into an exception, or
     * an intentional success when the lock is already gone.
     *
     * `txn_not_found` and `txn_lock_not_found` are the only variants that
     * mean there is nothing left to clean up: the transaction (or its lock)
     * was never written, or another resolver already rolled it back. TiKV's
     * own rollback path returns success when the lock is missing (it
     * collapses an existing rollback record and returns `Ok`), so these two
     * variants are defensive; they are normally returned by
     * `CheckTxnStatus`/`Commit`.
     *
     * Every other variant means the server did not confirm the rollback and
     * must fail closed (issue #559): falling through used to let
     * `rollback()` clear the write set and report `RolledBack` while the
     * locks stayed in TiKV until their TTL expired.
     *
     * @param RetryBudget|null $budget Retry budget of the enclosing rollback
     *        loop. Its live remaining deadline bounds the lock resolution
     *        triggered by a `locked` KeyError (issue #569).
     */
    private function handleRollbackError(KeyError $error, ?RetryBudget $budget = null): void
    {
        // Shared mapping (issue #847); the rollback profile owns the
        // precedence documented above: locked → abort → already-gone
        // success → conflict → retryable → fail-closed unknown.
        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Rollback, 'rollback');

        switch ($outcome->kind) {
            case KeyErrorOutcomeKind::Locked:
                $locked = $outcome->locked
                    ?? throw new TiKvException('Rollback failed: internal mapper invariant broken');
                $rawPrimary = $locked->getPrimaryLock();
                $lockPrimary = (string) ($rawPrimary !== '' ? $rawPrimary : $locked->getKey());
                // Active locks propagate a retryable exception; after they expire,
                // retry rollback so the rollback RPC can be attempted again.
                $this->lockResolver->resolveLock(
                    $lockPrimary,
                    $locked,
                    $budget?->remainingDeadlineMs() ?? 0,
                );
                throw new TxnRetryableException(
                    'Lock encountered during rollback, resolved - retry',
                    BackoffType::TxnLock,
                );
            case KeyErrorOutcomeKind::Abort:
                throw new TransactionConflictException(
                    'Abort during rollback: ' . $outcome->detail,
                );
            case KeyErrorOutcomeKind::TxnGone:
                // Intentional success: nothing left to clean up.
                return;
            case KeyErrorOutcomeKind::Conflict:
                throw new TransactionConflictException('Write conflict during rollback');
            case KeyErrorOutcomeKind::Retryable:
                throw new TxnRetryableException(
                    'Retryable error during rollback: ' . $outcome->detail,
                    BackoffType::TxnLock,
                );
            default:
                throw new TiKvException('Rollback failed: ' . $outcome->detail);
        }
    }

    // ---------------------------------------------------------------
    //  Pessimistic lock
    // ---------------------------------------------------------------

    /**
     * Build one region's PessimisticLockRequest (shared by the #291
     * first-attempt fan-out dispatch and the in-loop retry attempts).
     *
     * `wait_timeout` tells TiKV how long it may block on a contended key
     * before it answers with a "locked" error (issue #443, DIV-07); the
     * value is derived from the remaining lock-wait budget, see
     * {@see self::effectiveLockWaitTimeoutMs()}.
     *
     * @param Mutation[] $mutations
     */
    private function buildPessimisticLockRequest(
        RegionInfo $region,
        array $mutations,
        string $primary,
        int $forUpdateTs,
        bool $isFirstLock,
        int $waitTimeoutMs,
        int $lockTtlMs,
        bool $returnValues,
    ): PessimisticLockRequest {
        $request = new PessimisticLockRequest();
        $request->setContext($this->buildContext($region));
        $request->setMutations($mutations);
        $request->setPrimaryLock($primary);
        $request->setStartVersion($this->startTs);
        $request->setLockTtl($lockTtlMs);
        $request->setForUpdateTs($forUpdateTs);
        $request->setIsFirstLock($isFirstLock);
        $request->setWaitTimeout($waitTimeoutMs);
        $request->setReturnValues($returnValues);

        return $request;
    }

    /**
     * Effective `PessimisticLockRequest.wait_timeout` for one attempt
     * (issue #443, DIV-07). Mirrors client-go's `calculateEffectiveWaitTime`:
     * the value handed to TiKV is
     * `min(lockWaitTimeMs, remaining budget, RPC deadline - headroom)`, so it
     * never exceeds the budget and shrinks as the budget is consumed. The
     * budget counts the backoff sleeps, not the RPC time, so the total
     * occupancy of a contended key is the budget plus the server-side waits
     * of the attempts.
     *
     * The RPC-deadline cap (issue #229, TXN-24) keeps the server's wait
     * shorter than the gRPC deadline of the same request: TiKV must answer
     * with `KeyIsLocked` before the client cancels the call, otherwise the
     * configured wait escapes as a `GrpcException` (`DEADLINE_EXCEEDED`)
     * instead of a lock error.
     *
     * @param int $elapsedMs backoff already spent on this key group
     * @param RetryBudget|null $budget live retry budget capping the RPC
     *        deadline of the attempt
     */
    private function effectiveLockWaitTimeoutMs(int $elapsedMs, ?RetryBudget $budget = null): int
    {
        if ($this->lockWaitTimeMs === 0) {
            // 0 is the protobuf's "use TiKV's own default timeout" — there
            // is no client-side value to shrink or cap.
            return 0;
        }

        $remainingMs = $this->maxBackoffMs - $elapsedMs;
        if ($remainingMs <= 0) {
            // The budget is spent: ask TiKV to answer immediately instead of
            // blocking on a lock the client is no longer willing to wait for.
            return self::LOCK_WAIT_NO_WAIT_MS;
        }

        $rpcDeadlineMs = $this->timeoutMsWithinBudget($this->timeoutConfig->writeTimeoutMs, $budget);
        $waitCapMs = $rpcDeadlineMs - self::LOCK_WAIT_DEADLINE_HEADROOM_MS;
        if ($waitCapMs <= 0) {
            // The RPC deadline is shorter than the headroom: any positive
            // wait could only end in DEADLINE_EXCEEDED, so ask TiKV to answer
            // immediately and let the loop decide on the lock error.
            return self::LOCK_WAIT_NO_WAIT_MS;
        }

        return min($this->lockWaitTimeMs, $remainingMs, $waitCapMs);
    }

    /**
     * Dispatch every region batch's FIRST pessimistic-lock attempt in
     * parallel (issue #291): all sends are issued before any response is
     * processed.
     *
     * `is_first_lock` describes the batch that holds the transaction's
     * primary lock (issue #225): TiKV uses the flag to decide whether the
     * transaction can be skipped by the deadlock detector, so it may be set
     * only on the request whose mutations contain the primary key. It is not
     * tied to the first region or the first request: a region's keys can be
     * split into several size-bounded batches (the #430 limits), and the
     * primary can sit in any of them. A bool parameter rather than an inline
     * read of the caller's loop-carried local: PHPStan L9 narrows the local
     * to its literal initializer at the dispatch site (the loop-carried
     * mutation happens in the processing loop below), the same narrowing
     * trap as the regroup counters (issue #503 review).
     *
     * @param array<int, array{region: RegionInfo, keys: string[]}> $keysByRegion
     * @param int $waitTimeoutMs effective wait timeout for the first attempt
     * @param RetryBudget|null $budget retry budget of the enclosing lock
     *        operation; its live remaining deadline caps every
     *        `KvPessimisticLock` deadline (issue #257, REG-26)
     * @return array{0: array<int, GrpcFuture>, 1: array<int, Mutation[]>}
     */
    private function dispatchPessimisticLockFirstAttempts(
        array $keysByRegion,
        string $primary,
        int $forUpdateTs,
        bool $isFirstLock,
        int $waitTimeoutMs,
        int $lockTtlMs,
        bool $returnValues,
        ?RetryBudget $budget = null,
    ): array {
        $firstAttempts = [];
        $mutationsByGroup = [];
        foreach ($keysByRegion as $groupIndex => $regionData) {
            $groupRegion = $regionData['region'];
            $groupKeys = $regionData['keys'];

            $groupMutations = [];
            foreach ($groupKeys as $key) {
                $mutation = new Mutation();
                $mutation->setOp(Op::PessimisticLock);
                $mutation->setKey($key);
                $groupMutations[] = $mutation;
            }
            $mutationsByGroup[$groupIndex] = $groupMutations;

            $address = $this->regionResolver->resolveStoreAddress($groupRegion->leaderStoreId);
            $request = $this->buildPessimisticLockRequest(
                $groupRegion,
                $groupMutations,
                $primary,
                $forUpdateTs,
                $isFirstLock && in_array($primary, $groupKeys, true),
                $waitTimeoutMs,
                $lockTtlMs,
                $returnValues,
            );

            if ($this->debugEnabled) {
                $this->logger->debug('PessimisticLock', [
                    'regionId' => $groupRegion->regionId,
                    'keyCount' => count($groupKeys),
                    'attempt' => 1,
                    'forUpdateTs' => $forUpdateTs,
                ]);
            }

            $firstAttempts[$groupIndex] = $this->grpc->callAsync(
                $address,
                'tikvpb.Tikv',
                'KvPessimisticLock',
                $request,
                PessimisticLockResponse::class,
                $this->timeoutMsWithinBudget($this->timeoutMs('write'), $budget),
            );
        }

        return [$firstAttempts, $mutationsByGroup];
    }

    /**
     * Acquire pessimistic locks for an eager write or an explicit lock
     * request.
     *
     * This is intentionally synchronous: Transaction::set()/delete() call it
     * before staging the value, and Transaction::lockKeys()/getForUpdate()
     * call it directly, so lock conflicts surface at the call. The
     * lower-level region fan-out and wait loop remains shared with the
     * deferred commit path.
     *
     * @param string[] $keys
     * @param RetryExecutor|null $retryExecutor Executor whose operation budget
     *        caps the `KvPessimisticLock` deadlines (issue #257, REG-26). Pass
     *        an executor returned by `beginOperation()`; null keeps the
     *        configured write timeout unchanged.
     * @return array<array-key, ?string> Values TiKV returned for the locked
     *         keys (issue #436); empty when the server returned none. A
     *         missing key is `null`.
     */
    public function lockKeys(
        array $keys,
        TransactionState $state,
        int $forUpdateTs,
        string $primary,
        bool $returnValues = false,
        ?RetryExecutor $retryExecutor = null,
    ): array {
        $keys = array_values(array_unique($keys));
        if ($keys === []) {
            return [];
        }

        $primary = $state->getPessimisticPrimaryKey() ?? $primary;
        $state->setPessimisticPrimaryKey($primary);
        $state->updateMaxForUpdateTs($forUpdateTs);
        try {
            return $this->lockKeysInternal(
                $keys,
                $state,
                $primary,
                $forUpdateTs,
                $returnValues,
                $retryExecutor?->requireCurrentBudget(),
            );
        } catch (\Throwable $failure) {
            $state->markPessimisticWriteFailed();
            throw $failure;
        }
    }

    private function pessimisticLockBatch(
        string $primary,
        TransactionState $state,
        ?RetryExecutor $retryExecutor = null,
    ): void {
        $keys = array_values(array_unique($state->getPendingLockKeys()));
        $state->clearPendingLockKeys();
        $keys = array_values(array_filter(
            $keys,
            static fn(string $key): bool => !$state->hasPessimisticLock($key),
        ));

        if ($keys === []) {
            return;
        }

        foreach ($keys as $key) {
            $state->addPessimisticLockAttempt($key);
        }

        $primary = $state->getPessimisticPrimaryKey() ?? $primary;
        try {
            $forUpdateTs = $state->getMaxForUpdateTs() ?? $this->pdClient->getTimestamp();
            $state->updateMaxForUpdateTs($forUpdateTs);
            $this->lockKeysInternal(
                $keys,
                $state,
                $primary,
                $forUpdateTs,
                false,
                $retryExecutor?->requireCurrentBudget(),
            );
        } catch (\Throwable $failure) {
            $state->markPessimisticWriteFailed();
            throw $failure;
        }
    }

    /**
     * @param string[] $keys
     * @param RetryBudget|null $budget retry budget of the enclosing lock
     *        operation; its live remaining deadline caps every
     *        `KvPessimisticLock` deadline (issue #257, REG-26)
     * @return array<array-key, ?string> Values returned for the locked keys
     */
    private function lockKeysInternal(
        array $keys,
        TransactionState $state,
        string $primary,
        int $forUpdateTs,
        bool $returnValues,
        ?RetryBudget $budget = null,
    ): array {
        $valuesByKey = [];
        foreach ($keys as $key) {
            $state->addPessimisticLockAttempt($key);
        }

        // `is_first_lock` may be carried only by the batch that holds the
        // primary lock, and only while the transaction has not acknowledged
        // a pessimistic lock yet (issue #225). Keep the pass-level bool for
        // the whole pass: a retry of the primary batch must keep the flag
        // even when an earlier batch of the same fan-out was acknowledged
        // first. Eager calls derive it the same way.
        $isFirstLock = !$state->hasAcknowledgedPessimisticLocks();
        $pendingKeys = $keys;
        // Each re-group restores a full retry budget for the re-grouped
        // keys; without a cap a pathological repeated split/region-error
        // loop could retry forever (issue #503 review). Array + count()
        // instead of an int counter: PHPStan level 9 proves an int
        // counter is always 0 at the check site (single-pass narrowing)
        // and flags the comparison as always-false.
        /** @var list<true> $regroups */
        $regroups = [];

        while ($pendingKeys !== []) {
            // Split each region's keys into size- and count-bounded request
            // batches (the same #430 limits prewrite and commit use), so a
            // large pessimistic-lock pass cannot produce one oversized
            // request per region and the primary can sit in a later batch.
            $keysByRegion = $this->splitKeyGroups($this->groupStringsByRegion($pendingKeys));
            $pendingKeys = [];

            // The caller supplies the timestamp for this logical locking
            // pass. Keep it stable across region retries so a read-derived
            // timestamp cannot be silently advanced past an intervening
            // commit; the transaction-wide maximum is still used later for
            // prewrite and rollback.
            $state->updateMaxForUpdateTs($forUpdateTs);

            // Dispatch every region batch's FIRST pessimistic-lock attempt in
            // parallel (issue #291): all sends are issued before any region's
            // response is processed, so the lock-free common case costs one
            // round trip regardless of region count. Responses are then
            // processed in dispatch order below, so the per-group retry
            // state machine, lock-conflict handling and exception behavior
            // are identical to the sequential loop.
            [$firstAttempts, $mutationsByGroup] = $this->dispatchPessimisticLockFirstAttempts(
                $keysByRegion,
                $primary,
                $forUpdateTs,
                $isFirstLock,
                $this->effectiveLockWaitTimeoutMs(0, $budget),
                $this->ttlWithUptimeMs($state, $this->pessimisticLockTtlMs),
                $returnValues,
                $budget,
            );

            try {
                foreach ($keysByRegion as $groupIndex => $regionData) {
                    $region = $regionData['region'];
                    $regionKeys = $regionData['keys'];
                    $mutations = $mutationsByGroup[$groupIndex];

                    $elapsedMs = 0;
                    $attempt = 0;
                    $needRetry = false;
                    $lastRegionError = null;
                    $regroup = false;
                    $response = null;
                    do {
                        $attempt++;
                        // First attempt uses the region already supplied by
                        // groupStringsByRegion() (and the future dispatched in
                        // the fan-out above). On retries (issue #500) the
                        // region must be re-resolved: a region captured before
                        // the loop can be stale by the time it is retried
                        // (EpochNotMatch / NotLeader) — the same stale-capture
                        // class as the scan retry fix (#267, GRPC-08). On a
                        // region error RegionErrorHandler::check(, keyRedactor: $this->keyRedactor) has already
                        // invalidated the cache entry, so this re-resolve
                        // reaches PD and picks up the new epoch / leader
                        // instead of replaying the stale one until the budget
                        // runs out. If the re-resolved region no longer
                        // covers the whole key group (a split happened since
                        // grouping, issue #503), the group is re-grouped
                        // against the fresh region layout instead of
                        // retrying a request the server will keep rejecting
                        // with region errors until the budget runs out — the
                        // same recovery idea as the scan re-clipping in #267.
                        if ($attempt > 1) {
                            $region = $this->regionResolver->getRegionInfo($regionKeys[0]);
                            if (!$this->regionCoversAllKeys($region, $regionKeys)) {
                                if (count($regroups) >= self::PESSIMISTIC_LOCK_MAX_REGROUPS) {
                                    throw $lastRegionError ?? new RegionException(
                                        'pessimistic lock',
                                        'Region split repeatedly invalidated the lock group',
                                    );
                                }
                                $regroups[] = true;
                                $regroup = true;
                                break;
                            }
                        }

                        $regionError = null;
                        try {
                            if ($attempt === 1) {
                                // Response from the future dispatched in the
                                // fan-out above (issue #291).
                                /** @var PessimisticLockResponse $response */
                                $response = $firstAttempts[$groupIndex]->wait();
                            } else {
                                $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

                                $request = $this->buildPessimisticLockRequest(
                                    $region,
                                    $mutations,
                                    $primary,
                                    $forUpdateTs,
                                    $isFirstLock && in_array($primary, $regionKeys, true),
                                    $this->effectiveLockWaitTimeoutMs($elapsedMs, $budget),
                                    $this->ttlWithUptimeMs($state, $this->pessimisticLockTtlMs),
                                    $returnValues,
                                );

                                if ($this->debugEnabled) {
                                    $this->logger->debug('PessimisticLock', [
                                        'regionId' => $region->regionId,
                                        'keyCount' => count($regionKeys),
                                        'attempt' => $attempt,
                                        'forUpdateTs' => $forUpdateTs,
                                    ]);
                                }

                                /** @var PessimisticLockResponse $response */
                                $response = $this->grpc->call(
                                    $address,
                                    'tikvpb.Tikv',
                                    'KvPessimisticLock',
                                    $request,
                                    PessimisticLockResponse::class,
                                    $this->timeoutMsWithinBudget($this->timeoutMs('write'), $budget),
                                );
                            }

                            // No RetryExecutor wraps this loop, so no handleNotLeader()
                            // would drop a NotLeader-carrying region — check() must
                            // self-invalidate (issue #474 review). The thrown
                            // RegionException is caught below and retried (issue #500).
                            RegionErrorHandler::check(
                                $response,
                                $this->regionCache,
                                $region->regionId,
                                notLeaderOwnedByRetryExecutor: false,
                                keyErrorsHandledByCaller: true,
                                keyRedactor: $this->keyRedactor
                            );
                        } catch (RegionException $caught) {
                            $regionError = $caught;
                        }

                        $needRetry = false;
                        $lastRegionError = null;
                        if ($regionError instanceof RegionException) {
                            $lastRegionError = $regionError;
                            $needRetry = true;
                            $this->logger->warning('Region error during pessimistic lock, retrying', [
                                'regionId' => $region->regionId,
                                'attempt' => $attempt,
                                'error' => $regionError->getMessage(),
                            ]);
                        } else {
                            $errors = $response->getErrors();

                            if (count($errors) > 0) {
                                foreach ($errors as $keyError) {
                                    // Shared mapping (issue #847); the pessimistic-lock
                                    // profile owns the precedence. Every non-locked
                                    // arm throws (fail-closed, issue #454).
                                    $outcome = KeyErrorMapper::map($keyError, KeyErrorProfile::PessimisticLock, 'pessimistic lock');

                                    if ($outcome->kind === KeyErrorOutcomeKind::Deadlock && $outcome->deadlock instanceof \CrazyGoat\Proto\Kvrpcpb\Deadlock) {
                                        $this->throwDeadlock($outcome->deadlock, 'Deadlock detected during pessimistic lock');
                                    }

                                    if ($outcome->kind === KeyErrorOutcomeKind::Locked && $outcome->locked instanceof \CrazyGoat\Proto\Kvrpcpb\LockInfo) {
                                        $locked = $outcome->locked;
                                        $rawPrimary = $locked->getPrimaryLock();
                                        $lockPrimary = (string) ($rawPrimary !== '' ? $rawPrimary : $locked->getKey());
                                        // This per-region lock loop performs bounded retries;
                                        // NotLeader handling remains local. A live lock is not
                                        // resolved; retry the request within this loop. The
                                        // remaining lock-wait budget also caps the resolver's
                                        // own RPCs, so lock resolution cannot outlive the loop
                                        // (issue #569). Below the floor, skip resolution
                                        // entirely: a 1–10 ms gRPC deadline would surface as
                                        // `GrpcException` instead of the loop's
                                        // `LockWaitTimeoutException` (N4).
                                        $remainingLockBudgetMs = $this->maxBackoffMs - $elapsedMs;
                                        if ($remainingLockBudgetMs >= self::MIN_LOCK_RESOLUTION_BUDGET_MS) {
                                            try {
                                                $this->lockResolver->resolveLock(
                                                    $lockPrimary,
                                                    $locked,
                                                    $remainingLockBudgetMs,
                                                    notLeaderOwnedByRetryExecutor: false,
                                                );
                                            } catch (TxnRetryableException $e) {
                                                if ($e->backoffType !== BackoffType::TxnLock) {
                                                    throw $e;
                                                }
                                            }
                                        }
                                        $needRetry = true;
                                        break;
                                    }

                                    if ($outcome->kind === KeyErrorOutcomeKind::Conflict) {
                                        throw new TransactionConflictException(
                                            'Write conflict during pessimistic lock',
                                        );
                                    }

                                    if ($outcome->kind === KeyErrorOutcomeKind::Abort) {
                                        throw new TransactionConflictException(
                                            'Pessimistic lock failed: abort: ' . $outcome->detail,
                                        );
                                    }

                                    if ($outcome->kind === KeyErrorOutcomeKind::Retryable) {
                                        throw new TransactionConflictException(
                                            'Pessimistic lock failed: retryable: ' . $outcome->detail,
                                        );
                                    }

                                    // Fail closed (issue #454): a KeyError variant
                                    // other than deadlock/locked/conflict must never
                                    // leave this loop as if every lock was acquired,
                                    // or the transaction would proceed to prewrite
                                    // keys it does not hold a lock on. Mirrors the
                                    // #214 handling of unrecognised prewrite variants.
                                    throw new TiKvException(
                                        'Pessimistic lock failed: ' . $outcome->detail,
                                    );
                                }
                            }
                        }

                        // $lastRegionError is only ever set to a non-null value
                        // in the branch that catches a RegionException, and
                        // that branch also sets $needRetry = true — so a
                        // region error always implies a retry and the second
                        // conjunct was redundant. PHPStan reports the negated
                        // expression as always true. (#634)
                        if (!$needRetry) {
                            break;
                        }

                        $delayMs = min(
                            self::PESSIMISTIC_LOCK_RETRY_DELAY_MS * (1 << min($attempt, 6)),
                            10000,
                        );

                        $remainingMs = $this->maxBackoffMs - $elapsedMs;
                        if ($remainingMs <= 0) {
                            $this->logger->warning('Pessimistic lock retry budget exhausted', [
                                'elapsedMs' => $elapsedMs,
                            ]);
                            break;
                        }
                        $delayMs = min($delayMs, $remainingMs);

                        if ($this->debugEnabled) {
                            $this->logger->debug('Pessimistic lock conflict, retrying', [
                                'attempt' => $attempt,
                                'delayMs' => $delayMs,
                                'elapsedMs' => $elapsedMs,
                            ]);
                        }
                        usleep($delayMs * 1000);
                        $elapsedMs += $delayMs;

                        // Keep the original for_update_ts for this logical
                        // statement. Advancing it after waiting would let a
                        // stale read-modify-write value pass the later
                        // prewrite constraint check; the caller must retry the
                        // statement to obtain a new read timestamp.
                    } while ($elapsedMs < $this->maxBackoffMs);

                    if ($regroup) {
                        // The re-resolved region does not cover the whole key
                        // group (a split happened since grouping, issue #503):
                        // re-group this group's keys together with all
                        // not-yet-processed groups' keys against the fresh
                        // region layout and continue. Keys of groups that
                        // already locked successfully are NOT re-locked — the
                        // pessimistic lock for this startTs is already held on
                        // them, and this group's keys were never confirmed
                        // locked (the attempt ended in a region error), so
                        // re-sending them is safe.
                        $regroupKeys = $regionKeys;
                        foreach ($keysByRegion as $laterIndex => $laterData) {
                            if ($laterIndex > $groupIndex) {
                                $regroupKeys = array_merge($regroupKeys, $laterData['keys']);
                            }
                        }
                        $pendingKeys = array_values(array_unique($regroupKeys));
                        if ($this->debugEnabled) {
                            $this->logger->debug('Pessimistic lock re-grouping keys after region split', [
                                'regionId' => $region->regionId,
                                'keyCount' => count($pendingKeys),
                            ]);
                        }
                        // The regroup abandons the not-yet-awaited
                        // first-attempt futures of the later groups; cancel
                        // them before the re-dispatch below (same rationale
                        // as the catch above).
                        $this->cancelUnawaitedFirstAttempts($firstAttempts);
                        break;
                    }

                    // A lock that could not be acquired within the configured wait
                    // budget must fail the transaction instead of silently continuing
                    // to prewrite without a lock (issue #219, TXN-14).
                    if ($lastRegionError instanceof \CrazyGoat\TiKV\Client\Exception\RegionException) {
                        // The budget ran out while region errors kept coming — the
                        // region failure is the reason the lock was never acquired,
                        // so surface it rather than a lock timeout (issue #500).
                        throw $lastRegionError;
                    }
                    if ($needRetry) {
                        throw new LockWaitTimeoutException(
                            $regionKeys[0] ?? '',
                            $this->maxBackoffMs,
                            $this->lockWaitTimeMs,
                            $this->keyRedactor,
                        );
                    }

                    $state->markPessimisticLocksAcquired($regionKeys);
                    if ($response instanceof PessimisticLockResponse) {
                        $values = $response->getValues();
                        $notFounds = $response->getNotFounds();
                        $results = $response->getResults();
                        foreach ($regionKeys as $index => $key) {
                            if (isset($values[$index])) {
                                $valuesByKey[$key] = isset($notFounds[$index]) && $notFounds[$index]
                                    ? null
                                    : $values[$index];
                            } else {
                                // WakeUpModeForceLock (and future servers) report
                                // per-key results instead of the legacy parallel
                                // `values`/`not_founds` arrays (issue #436).
                                $result = $results[$index] ?? null;
                                if ($result instanceof PessimisticLockKeyResult) {
                                    $valuesByKey[$key] = $result->getExistence()
                                        ? $result->getValue()
                                        : null;
                                }
                            }
                        }
                    }
                }
            } catch (\Throwable $e) {
                // A failed lock pass leaves the transaction without a
                // complete pessimistic lock set. Mark it unwritable even in
                // deferred compatibility mode; otherwise a later commit()
                // could see an empty pending list and proceed to prewrite
                // without retrying the failed keys.
                $state->markPessimisticWriteFailed();
                // A first-attempt throw (deadlock / conflict / retryable /
                // abort / region-error-after-budget / lock timeout) abandons
                // the not-yet-awaited fan-out futures of the remaining
                // groups. Cancel them so the orphan-lock window closes
                // immediately: cancelled-but-applied locks are still covered
                // by pessimisticRollbackAll() / lock TTL, but cancelling
                // shrinks the race (issue #291 review).
                $this->cancelUnawaitedFirstAttempts($firstAttempts);
                throw $e;
            }
        }

        return $valuesByKey;
    }

    /**
     * Best-effort cancellation of the first-attempt fan-out futures that
     * were never awaited (issue #291 review). Completed futures are skipped;
     * cancellation of a pending future prevents the response from surfacing
     * unobserved after the caller has already moved on.
     *
     * @param array<int, GrpcFuture> $firstAttempts
     */
    private function cancelUnawaitedFirstAttempts(array $firstAttempts): void
    {
        foreach ($firstAttempts as $future) {
            if (!$future->isCompleted()) {
                $future->cancel();
            }
        }
    }

    /**
     * Whether the region range covers every key (endKey === '' means the
     * last region, which extends to +inf).
     *
     * Bytewise containment via KeyOrder: a loose `<`/`>=` compares numeric
     * keys numerically, so "199" looked like it was past the region end "20"
     * (199 >= 20) even though it sorts before it, and the group was reported
     * as no longer covered (issue #186).
     *
     * @param string[] $keys
     */
    private function regionCoversAllKeys(RegionInfo $region, array $keys): bool
    {
        foreach ($keys as $key) {
            if (!KeyOrder::inRange($key, $region->startKey, $region->endKey)) {
                return false;
            }
        }

        return true;
    }

    private function pessimisticRollbackAll(
        TransactionState $state,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): void {
        $pessimisticKeys = array_values(array_unique(array_merge(
            $state->getPessimisticLockKeys(),
            $state->getWriteKeys(),
        )));
        if ($pessimisticKeys === []) {
            return;
        }

        $forUpdateTs = $state->getMaxForUpdateTs() ?? $this->startTs;

        // Array + count() instead of an int counter: PHPStan level 9 proves
        // an int counter incremented only inside the regroup branch is
        // always 0 at the check site (single-pass narrowing) — same trap as
        // PESSIMISTIC_LOCK_MAX_REGROUPS (issue #503 review).
        /** @var list<true> $regroups */
        $regroups = [];
        $pendingKeys = $pessimisticKeys;

        while ($pendingKeys !== []) {
            // Split each region's key list into size- and count-bounded
            // request batches (issue #791), the same limits prewrite, commit
            // and pessimistic lock use.
            $keysByRegion = $this->splitKeyGroups($this->groupStringsByRegion($pendingKeys));
            $pendingKeys = [];

            // Fan out all region batches in parallel (issue #291) — same
            // pattern as batchRollback() above.
            $regionCalls = [];
            /** @var array<int, BatchCallId> $labels */
            $labels = [];
            /** @var array<int, int> $subBatchIndexes */
            $subBatchIndexes = [];
            foreach ($keysByRegion as $regionData) {
                $regionKeys = $regionData['keys'];
                $firstKey = $regionKeys[0] ?? '';
                $regionId = $regionData['region']->regionId;
                $subBatchIndex = $subBatchIndexes[$regionId] ?? 0;
                $subBatchIndexes[$regionId] = $subBatchIndex + 1;

                $slot = count($regionCalls);
                $regionCalls[] = fn(): CheckedGrpcFuture => $this->pessimisticRollbackWithRetry(
                    $firstKey,
                    $regionKeys,
                    $forUpdateTs,
                    $retryExecutor,
                    $classifier,
                );
                $labels[$slot] = new BatchCallId($regionId, $subBatchIndex);
            }

            $batchExecutor = new BatchAsyncExecutor($this->logger);
            try {
                $batchExecutor->executeParallel(
                    $regionCalls,
                    $this->timeoutConfig->batchDeadlineMs,
                    $labels,
                );
                continue;
            } catch (BatchPartialFailureException $e) {
                // Report every failed region before surfacing only the first
                // one (issue #691) — same contract as batchRollback().
                $this->logFanOutPartialFailure($e, 'Pessimistic rollback');

                // Preserve the sequential first-abort exception semantics.
                throw $e->getFirstRegionError();
            } catch (\RuntimeException $e) {
                // RollbackRegroupSignal deliberately extends \RuntimeException,
                // not TiKvException, so it escapes the retry closures and the
                // executor's TiKvException handling.
                if (!$e instanceof RollbackRegroupSignal) {
                    throw $e;
                }
                $signal = $e;
                // Same regroup-on-split recovery as batchRollback()
                // above (issue #505).
                $groupIndex = null;
                $regionKeys = [];
                foreach ($keysByRegion as $index => $regionData) {
                    $keys0 = $regionData['keys'][0] ?? '';
                    if ($keys0 !== '' && $keys0 === $signal->groupFirstKey) {
                        $groupIndex = $index;
                        $regionKeys = $regionData['keys'];
                        break;
                    }
                }
                if ($groupIndex === null) {
                    throw new RegionException(
                        'pessimistic rollback',
                        'Rollback re-group signal referenced an unknown key group',
                    );
                }
                $signalledRegion = $keysByRegion[$groupIndex]['region'];

                if (count($regroups) >= self::ROLLBACK_MAX_REGROUPS) {
                    throw new RegionException(
                        'pessimistic rollback',
                        'Region split repeatedly invalidated the rollback group',
                    );
                }
                $regroups[] = true;
                $regroupKeys = $regionKeys;
                foreach ($keysByRegion as $laterIndex => $laterData) {
                    if ($laterIndex > $groupIndex) {
                        $regroupKeys = array_merge($regroupKeys, $laterData['keys']);
                    }
                }
                $pendingKeys = array_values(array_unique($regroupKeys));
                if ($this->debugEnabled) {
                    $this->logger->debug('Pessimistic rollback re-grouping keys after region split', [
                        'regionId' => $signalledRegion->regionId,
                        'keyCount' => count($pendingKeys),
                    ]);
                }
            }
        }
    }

    /**
     * Wrap one region group's PessimisticRollback in the retry executor for
     * the #291 fan-out — same shape as batchRollbackWithRetry().
     *
     * @param string[] $regionKeys
     */
    private function pessimisticRollbackWithRetry(
        string $firstKey,
        array $regionKeys,
        int $forUpdateTs,
        RetryExecutor $retryExecutor,
        callable $classifier,
    ): CheckedGrpcFuture {
        // See prewriteWithRetry(): the rollback's lock-conflict path must
        // respect the same wall-clock deadline as the retry loop (issue #569).
        $budget = $retryExecutor->requireCurrentBudget();
        $targetStoreId = null;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use ($firstKey, $regionKeys, $forUpdateTs, $budget, &$targetStoreId): CheckedGrpcFuture {
                // Resolve the region on every attempt so cache
                // invalidation and leader switching performed by the
                // retry executor take effect (issue #502) — see
                // batchRollbackWithRetry() for the full stale-capture
                // rationale (#267/#500 pattern) and the #505
                // regroup-on-split rationale.
                $region = $this->regionResolver->getRegionInfo($firstKey);
                if (!$this->regionCoversAllKeys($region, $regionKeys)) {
                    throw new RollbackRegroupSignal(
                        'Re-resolved region no longer covers the rollback key group',
                        $firstKey,
                    );
                }
                $targetStoreId = $region->leaderStoreId;
                $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

                $request = new PessimisticRollbackRequest();
                $request->setContext($this->buildContext($region));
                $request->setStartVersion($this->startTs);
                $request->setForUpdateTs($forUpdateTs);
                $request->setKeys($regionKeys);

                if ($this->debugEnabled) {
                    $this->logger->debug('PessimisticRollback', [
                        'regionId' => $region->regionId,
                    ]);
                }

                $future = $this->grpc->callAsync(
                    $address,
                    'tikvpb.Tikv',
                    'KVPessimisticRollback',
                    $request,
                    PessimisticRollbackResponse::class,
                    $this->timeoutMsWithinBudget($this->timeoutMs('write'), $budget),
                );

                return CheckedGrpcFuture::fromCallable(function () use ($future, $region, $budget) {
                    /** @var PessimisticRollbackResponse $response */
                    $response = $future->wait();
                    RegionErrorHandler::check(
                        $response,
                        $this->regionCache,
                        $region->regionId,
                        keyErrorsHandledByCaller: true,
                        keyRedactor: $this->keyRedactor
                    );

                    $errors = $response->getErrors();
                    foreach ($errors as $keyError) {
                        $this->handleRollbackError($keyError, $budget);
                    }

                    return $response;
                }, $future);
            },
            $retryExecutor,
            $firstKey,
            $classifier,
            targetStoreId: static function () use (&$targetStoreId): ?int {
                return $targetStoreId;
            },
        );
    }

    // ---------------------------------------------------------------
    //  Mutation building & region grouping
    // ---------------------------------------------------------------

    /**
     * @return Mutation[]
     */
    private function buildMutations(TransactionState $state): array
    {
        $mutations = [];
        $writeSet = $state->getWriteSet();
        foreach ($writeSet as $key => $value) {
            $mutation = new Mutation();
            // PHP coerces integer-like string keys to int array keys, so
            // string-cast before passing to the proto setter (issue #322).
            $mutation->setKey((string) $key);

            if ($value === null) {
                $mutation->setOp(Op::Del);
                $mutation->setValue('');
            } else {
                $mutation->setOp(Op::Put);
                $mutation->setValue($value);
            }

            $mutations[] = $mutation;
        }

        // A pessimistic lock that was acquired but never written must still be
        // prewritten and committed: TiKV represents it as an `Op::Lock`
        // mutation, which writes a lock (and a `WriteType::Lock` record on
        // commit) without a value (issue #436, client-go parity). Without it
        // the primary key may not appear in the mutation set at all, so
        // prewrite cannot find it and commit would leave the lock behind.
        foreach ($state->getAcknowledgedPessimisticLockKeys() as $key) {
            if (!array_key_exists($key, $writeSet)) {
                $mutation = new Mutation();
                $mutation->setKey($key);
                $mutation->setOp(Op::Lock);
                $mutation->setValue('');
                $mutations[] = $mutation;
            }
        }

        return $mutations;
    }

    /**
     * @param Mutation[] $mutations
     * @return array<int, array{region: RegionInfo, mutations: Mutation[]}>
     */
    private function groupMutationsByRegion(array $mutations): array
    {
        $grouped = RegionGrouper::groupItemsByRegion(
            $mutations,
            fn(Mutation $m) => $m->getKey(),
            $this->regionResolver,
            keyRedactor: $this->keyRedactor
        );

        $result = [];
        foreach ($grouped as $regionId => $data) {
            $result[$regionId] = [
                'region' => $data['region'],
                'mutations' => $data['items'],
            ];
        }

        return $result;
    }

    /**
     * Split each region's mutations into size- and count-bounded request
     * batches (issue #430).
     *
     * The size of a mutation is its key length plus its value length — the
     * payload the server carries — so the split tracks the wire cost that can
     * trigger `RaftEntryTooLarge` without adding request-framing noise. A
     * single mutation larger than the limit still forms a batch of its own
     * (the splitter never drops items), which lets the server's own limit
     * reject it rather than silently truncating the transaction.
     *
     * @param array<int, array{region: RegionInfo, mutations: Mutation[]}> $keysByRegion
     * @return list<array{region: RegionInfo, mutations: Mutation[]}>
     */
    private function splitMutationGroups(array $keysByRegion): array
    {
        $batches = [];
        foreach ($keysByRegion as $regionData) {
            $regionBatches = RawKvSplitter::splitIntoBatches(
                $regionData['mutations'],
                $this->maxTxnBatchCount,
                $this->maxTxnBatchSize,
                static fn(Mutation $mutation): int => strlen($mutation->getKey()) + strlen($mutation->getValue()),
            );
            foreach ($regionBatches as $mutations) {
                $batches[] = [
                    'region' => $regionData['region'],
                    'mutations' => $mutations,
                ];
            }
        }

        return $batches;
    }

    /**
     * @param string[] $keys
     * @return array<int, array{region: RegionInfo, keys: string[]}>
     */
    private function groupStringsByRegion(array $keys): array
    {
        return RegionGrouper::groupKeysByRegionBatch($keys, $this->regionResolver, keyRedactor: $this->keyRedactor);
    }

    /**
     * Split each region's key list into size- and count-bounded request
     * batches (issue #430). Used by the commit phase, by the pessimistic-lock
     * phase, whose mutations carry keys with an empty value (issue #225), and
     * by both rollback paths (issue #791), whose requests also carry keys
     * only; in every case the payload size of an item is its key length.
     *
     * @param array<int, array{region: RegionInfo, keys: string[]}> $keysByRegion
     * @return list<array{region: RegionInfo, keys: string[]}>
     */
    private function splitKeyGroups(array $keysByRegion): array
    {
        $batches = [];
        foreach ($keysByRegion as $regionData) {
            $regionBatches = RawKvSplitter::splitIntoBatches(
                $regionData['keys'],
                $this->maxTxnBatchCount,
                $this->maxTxnBatchSize,
                static fn(string $key): int => strlen($key),
            );
            foreach ($regionBatches as $keys) {
                $batches[] = [
                    'region' => $regionData['region'],
                    'keys' => $keys,
                ];
            }
        }

        return $batches;
    }

    // ---------------------------------------------------------------
    //  Timeout helper
    // ---------------------------------------------------------------

    private function timeoutMs(string $operationType): ?int
    {
        return match ($operationType) {
            'write' => $this->timeoutConfig->writeTimeoutMs,
            'batch_write' => $this->timeoutConfig->batchWriteTimeoutMs,
            default => null,
        };
    }

    /**
     * Per-RPC deadline capped by the operation's live remaining retry budget
     * (issue #569).
     *
     * The configured timeout is the upper bound: an in-flight prewrite or
     * rollback must not outlive the retry deadline the executor is enforcing
     * around it. A null configured timeout keeps the gRPC-layer default; a
     * disabled or absent budget leaves the configured value unchanged. The
     * result is at least 1 ms because 0 means "no deadline" to the gRPC
     * layer, which is the unbounded behaviour this guard exists to prevent.
     */
    private function timeoutMsWithinBudget(?int $configuredMs, ?RetryBudget $budget): ?int
    {
        if ($configuredMs === null) {
            return null;
        }

        $remainingMs = $budget?->remainingDeadlineMs() ?? 0;
        if ($remainingMs <= 0) {
            return $configuredMs;
        }

        return max(1, min($configuredMs, $remainingMs));
    }
}
