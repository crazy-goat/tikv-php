<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\TxnKv;

use CrazyGoat\Proto\Kvrpcpb\Action;
use CrazyGoat\Proto\Kvrpcpb\CheckSecondaryLocksRequest;
use CrazyGoat\Proto\Kvrpcpb\CheckSecondaryLocksResponse;
use CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusRequest;
use CrazyGoat\Proto\Kvrpcpb\CheckTxnStatusResponse;
use CrazyGoat\Proto\Kvrpcpb\CommandPri;
use CrazyGoat\Proto\Kvrpcpb\Context;
use CrazyGoat\Proto\Kvrpcpb\LockInfo;
use CrazyGoat\Proto\Kvrpcpb\ResolveLockRequest;
use CrazyGoat\Proto\Kvrpcpb\ResolveLockResponse;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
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
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\KeyErrorDescriber;
use CrazyGoat\TiKV\Client\Region\RegionContextFactory;
use CrazyGoat\TiKV\Client\Region\RegionErrorHandler;
use CrazyGoat\TiKV\Client\Region\RegionGrouper;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\RequestContextOptions;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\Retry\BackoffType;
use CrazyGoat\TiKV\Client\TxnKv\Exception\TxnRetryableException;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

final readonly class LockResolver
{
    /**
     * Whether this resolver emits its debug records at all.
     *
     * Every lock-resolution attempt logs the locked key, and the record
     * redacts it (`$this->keyRedactor->redactKey()` is a `hash_hmac` + `substr` +
     * `sprintf`, plus the lazy salt on first use). A logger that discards
     * the record makes that work pointless, so {@see DebugLogging} asks the
     * logger once, at construction (issue #715). The answer is frozen with
     * the flag: reconfigure the logger before the client is built — see
     * `docs/configuration.md`.
     */
    private bool $debugEnabled;

    private KeyRedactorInterface $keyRedactor;

    /**
     * @param TimeoutConfig $timeoutConfig deadlines for the lock-resolution
     *        RPCs (`lockResolveTimeoutMs`) and for the TSO fetch
     *        `checkTxnStatus()` performs on its way to a store
     *        (`tsoTimeoutMs`). Both are metadata-plane deadlines, sized
     *        separately from the store read/write ones because a hung PD
     *        and a slow store are different failures (issue #260).
     */
    public function __construct(
        private GrpcClientInterface $grpc,
        private RegionResolver $regionResolver,
        private RegionCacheInterface $regionCache,
        private PdClientInterface $pdClient,
        private int $callerStartTs,
        private TimeoutConfig $timeoutConfig = new TimeoutConfig(),
        private LoggerInterface $logger = new NullLogger(),
        private ResolvedTxnStatusCache $statusCache = new ResolvedTxnStatusCache(),
        /** Optional Context control fields applied to lock-resolution RPCs (issue #426). */
        private ?RequestContextOptions $requestContext = null,
        /** Resource-control metadata carried on every request (issue #427). */
        private ResourceControl $resourceControl = new ResourceControl(),
        /**
         * Metrics backend for lock-resolution counts and durations (issue
         * #434, GAP-20). The base interface is frozen; the signals are
         * emitted only when this backend also implements
         * {@see DetailedMetricsInterface}.
         */
        private MetricsInterface $metrics = new NoOpMetrics(),
        /** Optional structured tracing callback (issue #434, GAP-20). */
        private TraceEventInterface $tracer = new NoOpTracer(),
        /**
         * Locks this resolver has already resolved (issue #432, GAP-18).
         * One resolver instance belongs to one transaction (created in
         * `TxnKvClient::begin()`), so the tracker is per transaction; the
         * reader and the committer copy it onto every subsequent request's
         * Context.
         */
        private ResolvedLockTracker $resolvedLocks = new ResolvedLockTracker(),
        /**
         * CommandPri carried on every lock-resolution Context (issue #668).
         * Defaults to Normal so lock resolution triggered outside a
         * transaction keeps the historical behaviour.
         */
        private int $priority = CommandPri::Normal,
        ?KeyRedactorInterface $keyRedactor = null,
    ) {
        $this->debugEnabled = DebugLogging::handlesDebug($logger);
        $this->keyRedactor = $keyRedactor ?? KeyRedactor::shared();
    }

    /**
     * Resolve a lock by checking the transaction's status and either
     * committing it (if committed elsewhere), rolling it back after expiry,
     * or throwing a retryable exception while the lock is still alive or the
     * status check itself failed (a failed check is not a status, issue #224).
     *
     * @param string $primaryLock The primary key of the transaction (from LockInfo::getPrimaryLock()).
     *                            If the lock has no primary info (e.g. pessimistic), pass the locked key itself.
     * @param LockInfo $lock The lock information from the error response.
     * @param int $remainingDeadlineMs Remaining wall-clock budget (ms) of the calling
     *                                 operation's retry deadline. When > 0, it is
     *                                 converted once into an absolute deadline and
     *                                 every nested lock-resolution RPC (and the TSO
     *                                 fetch) is capped by the time left until it, so
     *                                 the nested RPCs share one live budget and none is
     *                                 given a deadline beyond the caller's deadline
     *                                 (issue #569). A live lock still raises
     *                                 {@see TxnRetryableException} and the caller's
     *                                 RetryExecutor owns the bounded backoff
     *                                 (issue #206); 0 means "no deadline" and applies
     *                                 the configured `lockResolveTimeoutMs`/`tsoTimeoutMs`
     *                                 unchanged.
     * @param bool $notLeaderOwnedByRetryExecutor Whether a RetryExecutor owns NotLeader
     *                                            handling around this resolveLock() call
     *                                            (see RegionErrorHandler::check(, keyRedactor: $this->keyRedactor)). Call
     *                                            sites with no enclosing execute() — e.g.
     *                                            pessimisticLockBatch()'s do-while — must
     *                                            pass false so a NotLeader-carrying region
     *                                            error still invalidates instead of
     *                                            stranding a stale cache entry up to TTL.
     *                                            Kept last so the #470 positional
     *                                            signature stays stable.
     */
    public function resolveLock(
        string $primaryLock,
        LockInfo $lock,
        int $remainingDeadlineMs = 0,
        bool $notLeaderOwnedByRetryExecutor = true,
    ): void {
        $startNs = hrtime(true);
        $lockTs = (int) $lock->getLockVersion();
        $this->trace('lock_resolve_started', [
            'eventId' => (string) $startNs,
            'lockTs' => $lockTs,
            'lockCount' => 1,
        ]);

        try {
            $deadlineAtMs = $this->absoluteDeadlineMs($remainingDeadlineMs);
            if ($this->debugEnabled) {
                $this->logger->debug('Resolving lock', [
                    'key' => $this->keyRedactor->redactKey((string) $lock->getKey()),
                    'lockTs' => $lockTs,
                ]);
            }

            $status = $this->resolveStatus(
                $primaryLock,
                $lockTs,
                $notLeaderOwnedByRetryExecutor,
                $deadlineAtMs,
            );

            $this->resolveLockWithStatus($lock, $lockTs, $status, $deadlineAtMs, $notLeaderOwnedByRetryExecutor);
        } catch (TxnRetryableException $e) {
            $this->recordLockResolution('live', $startNs);
            throw $e;
        } catch (\Throwable $e) {
            $this->recordLockResolution('error', $startNs);
            throw $e;
        }

        $this->recordLockResolution('resolved', $startNs);
    }

    /**
     * Resolve several locks at once (issue #428): one status check per
     * transaction (none when the outcome is cached), then one KvResolveLock
     * per (region, transaction) carrying every key of that transaction in
     * the region.
     *
     * Transactions that finished are resolved first. When some transaction
     * is still alive, a single {@see TxnRetryableException} is thrown after
     * the others were resolved, so the caller's RetryExecutor owns the
     * backoff exactly as for {@see resolveLock()}. Async-commit
     * transactions keep the single-lock recovery path.
     *
     * @param list<LockInfo> $locks
     * @param int $remainingDeadlineMs Remaining wall-clock budget of the
     *        calling operation, converted once into an absolute deadline for
     *        the whole batch; every transaction and region charges the same
     *        live budget (see {@see resolveLock()}).
     * @param bool $notLeaderOwnedByRetryExecutor see {@see resolveLock()}
     */
    public function resolveLocks(
        array $locks,
        int $remainingDeadlineMs = 0,
        bool $notLeaderOwnedByRetryExecutor = true,
    ): void {
        $startNs = hrtime(true);
        $this->trace('lock_resolve_started', [
            'eventId' => (string) $startNs,
            'lockCount' => count($locks),
        ]);

        try {
            // One absolute deadline for the whole batch: every transaction and
            // every region charges the same live budget instead of each getting
            // the full remaining time (issue #569, N3).
            $deadlineAtMs = $this->absoluteDeadlineMs($remainingDeadlineMs);

            /** @var array<int, list<LockInfo>> $byTxn */
            $byTxn = [];
            foreach ($locks as $lock) {
                $byTxn[(int) $lock->getLockVersion()][] = $lock;
            }

            /** @var array<int, list<string>> $keysByTxn keys resolvable with a plain ResolveLock */
            $keysByTxn = [];
            /** @var array<int, int> $commitTsByTxn */
            $commitTsByTxn = [];
            $retryable = null;

            foreach ($byTxn as $lockTs => $txnLocks) {
                $first = $txnLocks[0];
                if ($this->debugEnabled) {
                    $this->logger->debug('Resolving locks of one transaction', [
                        'lockTs' => $lockTs,
                        'lockCount' => count($txnLocks),
                    ]);
                }

                $status = $this->resolveStatus(
                    $this->primaryOf($first),
                    $lockTs,
                    $notLeaderOwnedByRetryExecutor,
                    $deadlineAtMs,
                );
                $commitTs = $status['commitTs'] ?? 0;

                if ($commitTs > 0 || $status['final']) {
                    $commitTsByTxn[$lockTs] = $commitTs;
                    $keysByTxn[$lockTs] = array_map(
                        static fn(LockInfo $txnLock): string => (string) $txnLock->getKey(),
                        $txnLocks,
                    );
                    continue;
                }

                // Async-commit, live or undetermined: the single-lock path decides.
                try {
                    $this->resolveLockWithStatus(
                        $first,
                        $lockTs,
                        $status,
                        $deadlineAtMs,
                        $notLeaderOwnedByRetryExecutor,
                    );
                } catch (TxnRetryableException $e) {
                    $retryable ??= $e;
                }
            }

            foreach ($keysByTxn as $lockTs => $keys) {
                $this->resolveKeys(
                    $lockTs,
                    $commitTsByTxn[$lockTs],
                    array_values(array_unique($keys)),
                    $notLeaderOwnedByRetryExecutor,
                    $deadlineAtMs,
                );
            }

            if ($retryable instanceof TxnRetryableException) {
                throw $retryable;
            }
        } catch (TxnRetryableException $e) {
            $this->recordLockResolution('live', $startNs);
            throw $e;
        } catch (\Throwable $e) {
            $this->recordLockResolution('error', $startNs);
            throw $e;
        }

        $this->recordLockResolution('resolved', $startNs);
    }

    /**
     * @param array{commitTs: ?int, action: int, lockTtl: ?int, final: bool, lockInfo: ?LockInfo} $status
     */
    private function resolveLockWithStatus(
        LockInfo $lock,
        int $lockTs,
        array $status,
        int $deadlineAtMs,
        bool $notLeaderOwnedByRetryExecutor,
    ): void {
        $commitTs = $status['commitTs'] ?? null;

        if ($commitTs !== null && $commitTs > 0) {
            $this->resolveLockCommitted($lock, $lockTs, $commitTs, $deadlineAtMs, $notLeaderOwnedByRetryExecutor);
        } elseif ($commitTs === 0 && !$status['final']) {
            // Async-commit lock (issue #419): the primary lock carries the
            // commit decision, so before spending the TTL wait ask the
            // secondary regions for their state via KvCheckSecondaryLocks.
            // A conforming writer puts the async flag and secondaries list
            // only on the primary lock, so read them from the primary's
            // lock_info returned by CheckTxnStatus, not from the encountered
            // lock (issue #1103).
            $decisionLock = $status['lockInfo'] ?? $lock;
            /** @var list<string> $asyncSecondaries */
            $asyncSecondaries = iterator_to_array($decisionLock->getSecondaries());
            $secondary = $decisionLock->getUseAsyncCommit() && $asyncSecondaries !== []
                ? $this->checkSecondaryLocks($decisionLock, $notLeaderOwnedByRetryExecutor, $deadlineAtMs)
                : null;

            if ($secondary !== null) {
                // Determined (committed/rolled back) or undecided-but-
                // help-committable: finalize every lock of the transaction.
                $this->resolveAsyncCommitLocks(
                    $decisionLock,
                    $lockTs,
                    $secondary['commitTs'],
                    $asyncSecondaries,
                    $notLeaderOwnedByRetryExecutor,
                    $deadlineAtMs,
                );
                return;
            }

            $ttl = $status['lockTtl'] ?? 0;
            if ($ttl > 0) {
                // Do not sleep here or resolve a still-live transaction's lock.
                // The caller's RetryExecutor owns bounded backoff and will
                // retry the original operation (issue #206). The absolute
                // deadline passed above only caps the resolution RPCs; the
                // executor's own deadline check stops the retry loop with
                // RetryBudgetExhaustedException when the budget is spent
                // (issue #569).
                if ($this->debugEnabled) {
                    $this->logger->debug('Lock still active, retrying operation', [
                        'key' => $this->keyRedactor->redactKey((string) $lock->getKey()),
                        'ttl' => $ttl,
                        'remainingDeadlineMs' => $this->remainingDeadlineMs($deadlineAtMs),
                    ]);
                }
                throw new TxnRetryableException(
                    'Lock is still active; retrying operation',
                    BackoffType::TxnLock,
                );
            }

            // Issue #846: a zeroed NoAction/MinCommitTSPushed status (no commit,
            // no live-lock TTL) is NOT a rollback proof — with
            // rollback_if_not_exist TiKV answers an explicit rollback action
            // for a transaction it rolled back, so an undetermined status
            // must retry through the caller's executor instead of resolving
            // the lock as rolled back.
            $action = $status['action'];
            if ($action === Action::NoAction || $action === Action::MinCommitTSPushed) {
                if ($this->debugEnabled) {
                    $this->logger->debug('Transaction status undetermined, retrying operation', [
                        'key' => $this->keyRedactor->redactKey((string) $lock->getKey()),
                    ]);
                }
                throw new TxnRetryableException(
                    'Transaction status is undetermined; retrying operation',
                    BackoffType::TxnLock,
                );
            }

            // The status check reported an explicit rollback action and no
            // live lock, so TiKV has expired or rolled back the transaction
            // and resolution is safe.
            $this->resolveLockRolledBack($lock, $lockTs, $deadlineAtMs, $notLeaderOwnedByRetryExecutor);
        } else {
            $this->resolveLockRolledBack($lock, $lockTs, $deadlineAtMs, $notLeaderOwnedByRetryExecutor);
        }

        $this->invalidateRegionFor((string) $lock->getKey());
    }

    public function getGrpc(): GrpcClientInterface
    {
        return $this->grpc;
    }

    /**
     * Locks this transaction has already resolved (issue #432).
     */
    public function getResolvedLockTracker(): ResolvedLockTracker
    {
        return $this->resolvedLocks;
    }

    /**
     * Copy the resolved/committed lock timestamps onto a request Context.
     *
     * Called by the reader and the committer before every request that may
     * meet a lock, so a retried read or a prewrite after a resolution tells
     * TiKV which locks it can ignore (issue #432, GAP-18).
     */
    public function applyResolvedLocks(Context $context): void
    {
        $this->resolvedLocks->applyTo($context);
    }

    /**
     * Emit a lock-resolution outcome when the metrics backend opted into the
     * extended interface (issue #434, GAP-20).
     */
    private function recordLockResolution(string $result, int $startNs): void
    {
        $durationMs = (hrtime(true) - $startNs) / 1_000_000;
        if ($this->metrics instanceof DetailedMetricsInterface) {
            $this->metrics->lockResolved($result, $durationMs);
        }

        $this->trace('lock_resolve_completed', [
            'eventId' => (string) $startNs,
            'result' => $result,
            'durationMs' => $durationMs,
        ]);
    }

    /**
     * Emit a structured trace event. A tracer that throws is logged and
     * swallowed: tracing is observability, never part of the data path.
     *
     * @param array<string, string|int|float|bool|null> $fields
     */
    private function trace(string $event, array $fields = []): void
    {
        try {
            $this->tracer->traceEvent(TraceCategory::TXN_LOCK_RESOLVE, $event, $fields);
        } catch (\Throwable $e) {
            $this->logger->warning('Trace backend threw', [
                'event' => $event,
                'exception' => $e,
            ]);
        }
    }

    /**
     * Primary key of the lock's transaction; a lock without primary info
     * (e.g. pessimistic) names itself.
     */
    private function primaryOf(LockInfo $lock): string
    {
        $primary = (string) $lock->getPrimaryLock();

        return $primary !== '' ? $primary : (string) $lock->getKey();
    }

    /**
     * Status of the transaction that owns a lock: the cached final outcome
     * when known, otherwise a KvCheckTxnStatus round trip whose result is
     * cached when it is final (issue #428).
     *
     * @return array{commitTs: ?int, action: int, lockTtl: ?int, final: bool, lockInfo: ?LockInfo}
     */
    private function resolveStatus(
        string $primaryKey,
        int $lockTs,
        bool $notLeaderOwnedByRetryExecutor,
        int $deadlineAtMs = 0,
    ): array {
        $cached = $this->statusCache->get($lockTs);
        if ($cached !== null) {
            if ($this->debugEnabled) {
                $this->logger->debug('Transaction status cache hit', [
                    'lockTs' => $lockTs,
                    'commitTs' => $cached,
                ]);
            }
            return [
                'commitTs' => $cached,
                'action' => Action::NoAction,
                'lockTtl' => 0,
                'final' => true,
                'lockInfo' => null,
            ];
        }

        $status = $this->checkTxnStatus(
            $primaryKey,
            $lockTs,
            $notLeaderOwnedByRetryExecutor,
            $deadlineAtMs,
        );
        if ($status['final']) {
            $this->statusCache->put($lockTs, $status['commitTs'] ?? 0);
        }

        return $status;
    }

    /**
     * @return array{commitTs: ?int, action: int, lockTtl: ?int, final: bool, lockInfo: ?LockInfo}
     */
    private function checkTxnStatus(
        string $primaryKey,
        int $lockTs,
        bool $notLeaderOwnedByRetryExecutor = true,
        int $deadlineAtMs = 0,
    ): array {
        $region = $this->regionResolver->getRegionInfo(
            $primaryKey,
            $this->pdTimeoutWithinBudget($deadlineAtMs),
        );
        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

        $request = new CheckTxnStatusRequest();
        $request->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            priority: $this->priority,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $request->setPrimaryKey($primaryKey);
        $request->setLockTs($lockTs);
        // Both fields must be PD TSO MVCC timestamps: a monotonic-clock value
        // breaks TiKV's TTL expiry and min-commit-ts logic (see issue #270).
        $request->setCallerStartTs($this->callerStartTs);
        // Low-resolution timestamp (issue #420, GAP-06 / DIV-02): lock
        // resolution is staleness-tolerant — with a configured staleness
        // bound it reuses the cached TSO timestamp and saves a PD round
        // trip. Without a bound this is a fresh TSO fetch, unchanged.
        // The TSO fetch is part of the lock resolution, so it is bounded by
        // the caller's remaining retry deadline too (issue #569). The
        // absolute deadline is shared with the KvCheckTxnStatus call below,
        // so the second cap is smaller by the time the TSO fetch took.
        $request->setCurrentTs($this->pdClient->getLowResolutionTimestamp(
            $this->capTimeoutMs($this->timeoutConfig->tsoTimeoutMs, $deadlineAtMs),
        ));
        $request->setRollbackIfNotExist(true);

        if ($this->debugEnabled) {
            $this->logger->debug('CheckTxnStatus', [
                'primaryKey' => $this->keyRedactor->redactKey($primaryKey),
                'lockTs' => $lockTs,
            ]);
        }

        /** @var CheckTxnStatusResponse $response */
        $response = $this->grpc->call(
            $address,
            'tikvpb.Tikv',
            'KvCheckTxnStatus',
            $request,
            CheckTxnStatusResponse::class,
            $this->capTimeoutMs($this->timeoutConfig->lockResolveTimeoutMs, $deadlineAtMs),
        );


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
            // A failed status check is not a status: the remaining fields are
            // zero, and reading commit_version = 0 as "not committed" would
            // drive a rollback of a transaction whose outcome is unknown
            // (issue #224, TXN-19). Retry through the caller's executor; only
            // a successful response may decide commit vs rollback.
            $detail = KeyErrorDescriber::describe($error);
            $this->logger->warning('CheckTxnStatus returned error, retrying', [
                'primaryKey' => $this->keyRedactor->redactKey($primaryKey),
                'lockTs' => $lockTs,
                'error' => $detail,
            ]);
            throw new TxnRetryableException(
                'CheckTxnStatus failed: ' . $detail,
                BackoffType::TxnLock,
            );
        }

        $action = $response->getAction();
        $lockTtl = 0;

        // Use Action enum constants instead of string comparison.
        // When action is NoAction or MinCommitTSPushed, the lock is still
        // active (caller should wait/retry).
        if ($action === Action::NoAction || $action === Action::MinCommitTSPushed) {
            $lockTtl = (int) $response->getLockTtl();
        }

        $commitTs = (int) $response->getCommitVersion();

        return [
            'commitTs' => $commitTs,
            'action' => $action,
            'lockTtl' => $lockTtl,
            // Only a commit or an explicit rollback is final. NoAction,
            // MinCommitTSPushed, pessimistic rollback and "lock not exist,
            // do nothing" can still change, so they are never cached.
            'final' => $commitTs > 0
                || $action === Action::TTLExpireRollback
                || $action === Action::LockNotExistRollback,
            'lockInfo' => $response->getLockInfo(),
        ];
    }

    /**
     * Check the secondary locks of an async-commit transaction
     * (KvCheckSecondaryLocks, issue #419).
     *
     * Mirrors client-go's checkAllSecondaries()/addKeys() recovery protocol:
     * - Some secondary already determined (its lock is gone) → the response's
     *   commit_ts is the transaction's final commit_ts (0 = rolled back).
     * - Every secondary is still locked → the transaction is undecided but
     *   the reader may help-commit it: the commit ts is max() over the
     *   primary lock's and all secondary locks' min_commit_ts, and ALL keys
     *   (secondaries + primary) are resolved with ResolveLock at that ts.
     *
     * @return array{state: 'committed'|'rolledback'|'undecided', commitTs: int}|null
     *         null when the lock carries no secondaries. A region error while
     *         grouping the secondaries and an errored response both propagate
     *         to the caller's retry executor (issue #224).
     */
    private function checkSecondaryLocks(
        LockInfo $lock,
        bool $notLeaderOwnedByRetryExecutor,
        int $deadlineAtMs = 0,
    ): ?array {
        /** @var list<string> $secondaries */
        $secondaries = array_map(
            static fn(string $key): string => $key,
            iterator_to_array($lock->getSecondaries()),
        );
        if ($secondaries === []) {
            return null;
        }

        // A routing failure here must reach the caller's retry executor. It is
        // not "the transaction is undetermined": falling through to the TTL
        // path could roll back a transaction whose secondaries were never
        // checked (issue #224).
        $keysByRegion = RegionGrouper::groupKeysByRegionBatch(
            $secondaries,
            $this->regionResolver,
            $this->pdTimeoutWithinBudget($deadlineAtMs),
            keyRedactor: $this->keyRedactor
        );

        $lockTs = (int) $lock->getLockVersion();
        // client-go initializes the derived commit ts with the primary
        // lock's min_commit_ts.
        $maxMinCommitTs = (int) $lock->getMinCommitTs();
        $maxCommitTs = 0;
        $undecided = true;
        foreach ($keysByRegion as $regionData) {
            $region = $regionData['region'];
            $regionKeys = $regionData['keys'];
            $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

            $request = new CheckSecondaryLocksRequest();
            $request->setContext(RegionContextFactory::fromRegionInfo(
                $region,
                priority: $this->priority,
                requestContext: $this->requestContext,
                resourceControl: $this->resourceControl,
            ));
            $request->setKeys($regionKeys);
            $request->setStartVersion((int) $lock->getLockVersion());

            if ($this->debugEnabled) {
                $this->logger->debug('CheckSecondaryLocks', [
                    'regionId' => $region->regionId,
                    'keyCount' => count($regionKeys),
                ]);
            }

            /** @var CheckSecondaryLocksResponse $response */
            $response = $this->grpc->call(
                $address,
                'tikvpb.Tikv',
                'KvCheckSecondaryLocks',
                $request,
                CheckSecondaryLocksResponse::class,
                $this->capTimeoutMs($this->timeoutConfig->lockResolveTimeoutMs, $deadlineAtMs),
            );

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
                // A failed secondary check is not a state: an errored response
                // leaves `locks` empty, which the count check below would read
                // as "the transaction was rolled back" and resolve at commit
                // ts 0 (issue #224, TXN-19). Retry through the caller's
                // executor instead; only a successful response may decide.
                $detail = KeyErrorDescriber::describe($error);
                $this->logger->warning('CheckSecondaryLocks returned error, retrying', [
                    'regionId' => $region->regionId,
                    'lockTs' => $lockTs,
                    'error' => $detail,
                ]);
                throw new TxnRetryableException(
                    'CheckSecondaryLocks failed: ' . $detail,
                    BackoffType::TxnLock,
                );
            }

            $responseLocks = $response->getLocks();
            if (count($responseLocks) < count($regionKeys)) {
                // A secondary lock is missing: the transaction has been
                // determined (committed or rolled back) — the response's
                // commit_ts is the final decision.
                $undecided = false;
                $maxCommitTs = max($maxCommitTs, (int) $response->getCommitTs());
            } else {
                // All secondaries of this region still locked: collect
                // their min_commit_ts for the help-commit derivation.
                foreach ($responseLocks as $secondaryLock) {
                    if ((int) $secondaryLock->getLockVersion() !== $lockTs) {
                        continue;
                    }
                    $maxMinCommitTs = max($maxMinCommitTs, (int) $secondaryLock->getMinCommitTs());
                }
            }
        }

        if ($undecided) {
            // The transaction is still undecided, but the reader may
            // help-commit it at max(min_commit_ts) — exactly what client-go
            // does in resolveAsyncResolveData() after checkAllSecondaries().
            return ['state' => 'undecided', 'commitTs' => $maxMinCommitTs];
        }
        return [
            'state' => $maxCommitTs > 0 ? 'committed' : 'rolledback',
            'commitTs' => $maxCommitTs,
        ];
    }

    /**
     * Finalize an async-commit transaction's locks: resolve every key
     * (all secondaries + the primary) with ResolveLock at the derived
     * commit ts (0 rolls the transaction back).
     *
     * @param list<string> $secondaries
     * @param bool $notLeaderOwnedByRetryExecutor see {@see resolveLock()}
     */
    private function resolveAsyncCommitLocks(
        LockInfo $lock,
        int $lockTs,
        int $commitTs,
        array $secondaries,
        bool $notLeaderOwnedByRetryExecutor,
        int $deadlineAtMs = 0,
    ): void {
        // The primary, not the encountered lock's key: when the reader hit
        // a secondary lock, $lock->getKey() is that secondary and the
        // primary lives in another region — grouping by the lock key would
        // never contact the primary's region (issue #845).
        $keys = [...$secondaries, $this->primaryOf($lock)];

        // A routing failure must reach the caller's retry executor. Swallowing
        // it here reported the lock as resolved although no ResolveLock RPC
        // was sent, leaving the lock in place (issue #844, mirrors #224).
        $keysByRegion = RegionGrouper::groupKeysByRegionBatch(
            $keys,
            $this->regionResolver,
            $this->pdTimeoutWithinBudget($deadlineAtMs),
            keyRedactor: $this->keyRedactor
        );

        foreach ($keysByRegion as $regionData) {
            $region = $regionData['region'];
            $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

            $request = new ResolveLockRequest();
            $request->setContext(RegionContextFactory::fromRegionInfo(
                $region,
                priority: $this->priority,
                requestContext: $this->requestContext,
                resourceControl: $this->resourceControl,
            ));
            $request->setStartVersion($lockTs);
            $request->setCommitVersion($commitTs);

            if ($this->debugEnabled) {
                $this->logger->debug('Async-commit resolve locks', [
                    'regionId' => $region->regionId,
                    'keyCount' => count($regionData['keys']),
                    'lockTs' => $lockTs,
                    'commitTs' => $commitTs,
                ]);
            }

            /** @var ResolveLockResponse $response */
            $response = $this->grpc->call(
                $address,
                'tikvpb.Tikv',
                'KvResolveLock',
                $request,
                ResolveLockResponse::class,
                $this->capTimeoutMs($this->timeoutConfig->lockResolveTimeoutMs, $deadlineAtMs),
            );

            RegionErrorHandler::check(
                $response,
                $this->regionCache,
                $region->regionId,
                notLeaderOwnedByRetryExecutor: $notLeaderOwnedByRetryExecutor,
                keyErrorsHandledByCaller: true,
                keyRedactor: $this->keyRedactor
            );

            $this->assertResolveLockSucceeded($response, $lockTs);

            // Invalidate the region that received the RPC (issue #1152).
            $this->regionCache->invalidate($region->regionId, 'lock_resolve');
        }

        $this->recordResolvedLock($lockTs, $commitTs);
    }

    /**
     * One KvResolveLock per region for the given keys of one transaction.
     *
     * @param list<string> $keys
     */
    private function resolveKeys(
        int $lockTs,
        int $commitTs,
        array $keys,
        bool $notLeaderOwnedByRetryExecutor,
        int $deadlineAtMs = 0,
    ): void {
        $keysByRegion = RegionGrouper::groupKeysByRegionBatch(
            $keys,
            $this->regionResolver,
            $this->pdTimeoutWithinBudget($deadlineAtMs),
            keyRedactor: $this->keyRedactor
        );

        foreach ($keysByRegion as $regionData) {
            $region = $regionData['region'];
            $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

            $request = new ResolveLockRequest();
            $request->setContext(RegionContextFactory::fromRegionInfo(
                $region,
                priority: $this->priority,
                requestContext: $this->requestContext,
                resourceControl: $this->resourceControl,
            ));
            $request->setStartVersion($lockTs);
            $request->setCommitVersion($commitTs);
            $request->setKeys($regionData['keys']);

            if ($this->debugEnabled) {
                $this->logger->debug('Batch resolve locks', [
                    'regionId' => $region->regionId,
                    'keyCount' => count($regionData['keys']),
                    'lockTs' => $lockTs,
                    'commitTs' => $commitTs,
                ]);
            }

            /** @var ResolveLockResponse $response */
            $response = $this->grpc->call(
                $address,
                'tikvpb.Tikv',
                'KvResolveLock',
                $request,
                ResolveLockResponse::class,
                $this->capTimeoutMs($this->timeoutConfig->lockResolveTimeoutMs, $deadlineAtMs),
            );

            RegionErrorHandler::check(
                $response,
                $this->regionCache,
                $region->regionId,
                notLeaderOwnedByRetryExecutor: $notLeaderOwnedByRetryExecutor,
                keyErrorsHandledByCaller: true,
                keyRedactor: $this->keyRedactor
            );

            $this->assertResolveLockSucceeded($response, $lockTs);

            // Invalidate the region that received the RPC (issue #1152).
            $this->regionCache->invalidate($region->regionId, 'lock_resolve');
        }

        $this->recordResolvedLock($lockTs, $commitTs);
    }

    private function resolveLockCommitted(
        LockInfo $lock,
        int $lockTs,
        int $commitTs,
        int $deadlineAtMs = 0,
        bool $notLeaderOwnedByRetryExecutor = true,
    ): void {
        $key = (string) $lock->getKey();
        if ($this->debugEnabled) {
            $this->logger->debug('Resolving lock as committed', [
                'key' => $this->keyRedactor->redactKey($key),
                'lockTs' => $lockTs,
                'commitTs' => $commitTs,
            ]);
        }

        $region = $this->regionResolver->getRegionInfo(
            $key,
            $this->pdTimeoutWithinBudget($deadlineAtMs),
        );
        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

        $request = new ResolveLockRequest();
        $request->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            priority: $this->priority,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $request->setStartVersion($lockTs);
        $request->setCommitVersion($commitTs);

        /** @var ResolveLockResponse $response */
        $response = $this->grpc->call(
            $address,
            'tikvpb.Tikv',
            'KvResolveLock',
            $request,
            ResolveLockResponse::class,
            $this->capTimeoutMs($this->timeoutConfig->lockResolveTimeoutMs, $deadlineAtMs),
        );

        RegionErrorHandler::check(
            $response,
            $this->regionCache,
            $region->regionId,
            notLeaderOwnedByRetryExecutor: $notLeaderOwnedByRetryExecutor,
            keyErrorsHandledByCaller: true,
            keyRedactor: $this->keyRedactor
        );

        $this->assertResolveLockSucceeded($response, $lockTs);

        $this->recordResolvedLock($lockTs, $commitTs);
    }

    private function resolveLockRolledBack(
        LockInfo $lock,
        int $lockTs,
        int $deadlineAtMs = 0,
        bool $notLeaderOwnedByRetryExecutor = true,
    ): void {
        $key = (string) $lock->getKey();
        if ($this->debugEnabled) {
            $this->logger->debug('Resolving lock as rolled back', [
                'key' => $this->keyRedactor->redactKey($key),
                'lockTs' => $lockTs,
            ]);
        }

        $region = $this->regionResolver->getRegionInfo(
            $key,
            $this->pdTimeoutWithinBudget($deadlineAtMs),
        );
        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

        $request = new ResolveLockRequest();
        $request->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            priority: $this->priority,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $request->setStartVersion($lockTs);
        $request->setCommitVersion(0);

        /** @var ResolveLockResponse $response */
        $response = $this->grpc->call(
            $address,
            'tikvpb.Tikv',
            'KvResolveLock',
            $request,
            ResolveLockResponse::class,
            $this->capTimeoutMs($this->timeoutConfig->lockResolveTimeoutMs, $deadlineAtMs),
        );

        RegionErrorHandler::check(
            $response,
            $this->regionCache,
            $region->regionId,
            notLeaderOwnedByRetryExecutor: $notLeaderOwnedByRetryExecutor,
            keyErrorsHandledByCaller: true,
            keyRedactor: $this->keyRedactor
        );

        $this->assertResolveLockSucceeded($response, $lockTs);

        $this->recordResolvedLock($lockTs, 0);
    }

    /**
     * Reject an errored KvResolveLock response (issue #844).
     *
     * `ResolveLockResponse` carries no status: the absence of `error` is the
     * only success signal. Treating a `KeyError` as "resolved" left the lock
     * in place, kept the region cache stale and spent the caller's retry
     * budget anyway. A retryable variant is transient, so the caller's
     * executor retries it with the lock backoff; every other variant that
     * does not co-set the compatibility `retryable` string (`abort` and
     * `txn_not_found` are checked first) fails closed with the
     * shared description. `abort` is checked first so a fatal abort is never
     * swallowed by a co-set compatibility `retryable` string (same precedence
     * as the rollback handler, #559). `KeyErrorDescriber` sanitises the
     * server text, so no raw key reaches the exception message.
     */
    private function assertResolveLockSucceeded(ResolveLockResponse $response, int $lockTs): void
    {
        $error = $response->getError();
        if ($error === null) {
            return;
        }

        $detail = KeyErrorDescriber::describe($error, 'resolve lock');
        $this->logger->warning('ResolveLock returned error', [
            'lockTs' => $lockTs,
            'error' => $detail,
        ]);

        // Shared mapping (issue #847): the resolve-lock profile decides
        // `abort` and the already-gone variants (Named — fatal here, unlike
        // rollback, because a resolve response carries no per-key outcome)
        // before the compatibility `retryable` string, which newer TiKV
        // co-sets with `txn_lock_not_found` (#559). Only a bare retryable
        // retries; every other variant fails closed.
        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::ResolveLock, 'resolve lock');

        if ($outcome->kind === KeyErrorOutcomeKind::Retryable) {
            throw new TxnRetryableException(
                'ResolveLock failed: ' . $detail,
                BackoffType::TxnLock,
            );
        }

        throw new TiKvException('ResolveLock failed: ' . $detail);
    }

    /**
     * Classify a successful resolution against the reader's start timestamp
     * and remember it for later requests (issue #432, GAP-18).
     *
     * `Context.resolved_locks` and `Context.committed_locks` are disjoint:
     * TiKV checks the bypass set first, so a timestamp in both would be
     * ignored and could hide a commit the snapshot must see. A rolled-back
     * transaction, or one committed after the reader's start ts, is invisible
     * to the snapshot and belongs in `resolved_locks`; a transaction
     * committed at or before the start ts must be read through and belongs in
     * `committed_locks`.
     */
    private function recordResolvedLock(int $lockTs, int $commitTs): void
    {
        if ($commitTs > 0 && $commitTs <= $this->callerStartTs) {
            $this->resolvedLocks->recordCommitted($lockTs);
            return;
        }

        $this->resolvedLocks->recordResolved($lockTs);
    }

    /**
     * Convert the caller's remaining budget into an absolute deadline.
     *
     * `0` (and, defensively, a negative value) means "no deadline"; a
     * positive value is converted once at the public entry, so every nested
     * RPC charges the same live budget instead of each getting the full
     * remaining time (issue #569, N3).
     */
    private function absoluteDeadlineMs(int $remainingDeadlineMs): int
    {
        if ($remainingDeadlineMs <= 0) {
            return 0;
        }

        $nowMs = (int) (microtime(true) * 1000);

        // Saturate instead of overflowing: retryDeadlineMs is user-facing and
        // only validated as >= 0, so PHP_INT_MAX must not turn the addition
        // into a float and throw a TypeError from the int return type
        // (issue #569, N7).
        return $remainingDeadlineMs > \PHP_INT_MAX - $nowMs
            ? \PHP_INT_MAX
            : $nowMs + $remainingDeadlineMs;
    }

    /**
     * Live remaining time until an absolute deadline, or 0 when disabled.
     * At exhaustion it returns 1, never 0, so a spent budget cannot be
     * mistaken for "no deadline".
     */
    private function remainingDeadlineMs(int $deadlineAtMs): int
    {
        if ($deadlineAtMs <= 0) {
            return 0;
        }

        return max(1, $deadlineAtMs - (int) (microtime(true) * 1000));
    }

    /**
     * Per-RPC deadline for one lock-resolution call.
     *
     * The second argument is the absolute deadline shared by every RPC of
     * this resolution. Each call recomputes the live remaining time, so a
     * slow earlier RPC (for example the TSO fetch) shrinks the deadline of
     * the next one; no RPC is given more time than is left. When the
     * deadline is disabled the configured `TimeoutConfig` value applies
     * unchanged. The result is at least 1 ms because the gRPC layer treats 0
     * as "no deadline" — which is exactly the unbounded behaviour this guard
     * exists to prevent (issue #569).
     */
    private function capTimeoutMs(int $configuredMs, int $deadlineAtMs): int
    {
        $remainingMs = $this->remainingDeadlineMs($deadlineAtMs);
        if ($remainingMs <= 0) {
            return $configuredMs;
        }

        return max(1, min($configuredMs, $remainingMs));
    }

    /**
     * Deadline for a PD region lookup performed during lock resolution
     * (issue #257, REG-26), or null when the resolution has no budget.
     *
     * A `GetRegion` / `ScanRegions` lookup is part of the resolution, so it
     * must not outlive the caller's retry deadline either. The configured
     * `pdTimeoutMs` stays the upper bound; a disabled deadline returns null
     * so PdClient applies that configured value unchanged.
     */
    private function pdTimeoutWithinBudget(int $deadlineAtMs): ?int
    {
        $remainingMs = $this->remainingDeadlineMs($deadlineAtMs);
        if ($remainingMs <= 0) {
            return null;
        }

        return max(1, min($this->timeoutConfig->pdTimeoutMs, $remainingMs));
    }

    /**
     * Drop the cached region holding a single-lock resolve key. The batch
     * loops invalidate the RegionInfo used for the RPC directly (#1152).
     */
    private function invalidateRegionFor(string $key): void
    {
        $region = $this->regionCache->getByKey($key);
        if ($region instanceof RegionInfo) {
            // The cache emits regionInvalidated('lock_resolve') itself.
            $this->regionCache->invalidate($region->regionId, 'lock_resolve');
        }
    }
}
