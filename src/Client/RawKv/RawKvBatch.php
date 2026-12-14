<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\RawKv;

use Closure;
use CrazyGoat\Proto\Kvrpcpb\KvPair;
use CrazyGoat\Proto\Kvrpcpb\RawBatchDeleteRequest;
use CrazyGoat\Proto\Kvrpcpb\RawBatchDeleteResponse;
use CrazyGoat\Proto\Kvrpcpb\RawBatchGetRequest;
use CrazyGoat\Proto\Kvrpcpb\RawBatchGetResponse;
use CrazyGoat\Proto\Kvrpcpb\RawBatchPutRequest;
use CrazyGoat\Proto\Kvrpcpb\RawBatchPutResponse;
use CrazyGoat\TiKV\Client\Batch\BatchAsyncExecutor;
use CrazyGoat\TiKV\Client\Batch\BatchCallId;
use CrazyGoat\TiKV\Client\Batch\BatchCommands\BatchCommandsEntry;
use CrazyGoat\TiKV\Client\Batch\BatchCommands\BatchCommandsMultiplexer;
use CrazyGoat\TiKV\Client\Batch\CheckedGrpcFuture;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Exception\BatchDeadlineExceededException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\SlowLog;
use CrazyGoat\TiKV\Client\Grpc\SlowLogConfig;
use CrazyGoat\TiKV\Client\Grpc\SlowLogOperation;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionContextFactory;
use CrazyGoat\TiKV\Client\Region\RegionErrorHandler;
use CrazyGoat\TiKV\Client\Region\RegionGrouper;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\ReplicaReadPolicy;
use CrazyGoat\TiKV\Client\Region\RequestContextOptions;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use Google\Protobuf\Internal\Message;
use Psr\Log\LoggerInterface;

final readonly class RawKvBatch
{
    private const MAX_BATCH_LIMIT = 512;
    private const MAX_BATCH_PUT_SIZE = 16384;
    private const MAX_BATCH_GET_SIZE = 16384;
    private const MAX_BATCH_DELETE_SIZE = 16384;

    private KeyRedactorInterface $keyRedactor;

    public function __construct(
        private GrpcClientInterface $grpc,
        private RegionResolver $regionResolver,
        private TimeoutConfig $timeoutConfig,
        private LoggerInterface $logger,
        private ?SlowLogConfig $slowLogConfig = null,
        /** Read preference for reads (issue #421); writes always target the leader. */
        private ReplicaReadPolicy $replicaReadPolicy = new ReplicaReadPolicy(),
        /**
         * Upper bound on simultaneously in-flight batch sub-requests (issue
         * #264): batchGet/batchPut/batchDelete fan out one RPC per sub-batch
         * and the fan-out is dispatched in windows of at most this size.
         */
        private int $maxConcurrency = BatchAsyncExecutor::DEFAULT_MAX_CONCURRENCY,
        /**
         * Optional BatchCommands multiplexer (issue #418, experimental): when
         * non-null, batch fan-out sub-requests representable in the
         * BatchCommands oneof are multiplexed over one Bidirectional
         * BatchCommands stream per store address instead of issuing one
         * unary RPC per sub-batch. Non-representable operations, region
         * errors and transport failures automatically fall back to the
         * unary path. Null (the default) keeps the pure unary fan-out.
         */
        private ?BatchCommandsMultiplexer $batchCommands = null,
        /** Optional Context control fields applied to every request (issue #426). */
        private ?RequestContextOptions $requestContext = null,
        /** Resource-control metadata carried on every request (issue #427). */
        private ResourceControl $resourceControl = new ResourceControl(),
        /**
         * Owner lifecycle check invoked before each fan-out window is
         * dispatched (issue #783); null disables the re-check. RawKvClient
         * passes its ensureOpen() so a close() during an in-flight window
         * stops the next one with ClientClosedException instead of opening
         * RPCs on a closed transport.
         *
         * @var (Closure(): void)|null
         */
        private ?Closure $ensureOpen = null,
        ?KeyRedactorInterface $keyRedactor = null,
    ) {
        $this->keyRedactor = $keyRedactor ?? KeyRedactor::shared();
    }

    /**
     * The returned map inherits PHP's array-key semantics: a canonical
     * decimal-integer key is returned under its `int` form, every other key
     * form stays a `string` key — including a canonical decimal that overflows
     * a PHP int (`'9223372036854775808'`), which no int key can denote.
     * `$results['1000']` still finds the entry stored as int 1000, because PHP
     * casts a lookup the same way. Hence `array-key`, not `string` (issue #261;
     * see {@see \CrazyGoat\TiKV\Client\RawKv\RawKvClient::batchGet()} for
     * the full rule).
     *
     * @param string[] $keys
     * @return array<array-key, ?string>
     */
    public function batchGet(array $keys, RetryExecutor $retryExecutor, string $columnFamily = ''): array
    {
        if ($keys === []) {
            return [];
        }

        // One batchGet() call is one logical operation: every region and
        // sub-batch shares one retry budget (issue #223).
        $retryExecutor = $retryExecutor->beginOperation();
        $deadlineStartMs = $this->batchDeadlineStartMs();

        $keysByRegion = RegionGrouper::groupKeysByRegionBatch($keys, $this->regionResolver, keyRedactor: $this->keyRedactor);

        $batchExecutor = new BatchAsyncExecutor($this->logger);

        $regionCalls = [];
        /** @var array<int, BatchCallId> $labels */
        $labels = [];
        /** @var array<int, BatchCommandsEntry> $entries */
        $entries = [];
        foreach ($keysByRegion as $regionData) {
            $regionId = $regionData['region']->regionId;
            $subBatches = RawKvSplitter::splitIntoBatches(
                $regionData['keys'],
                self::MAX_BATCH_LIMIT,
                self::MAX_BATCH_GET_SIZE,
                strlen(...),
            );
            foreach ($subBatches as $subBatchIndex => $subBatch) {
                $slot = count($regionCalls);
                $regionCalls[] = fn(): CheckedGrpcFuture => $this->batchGetWithRetry(
                    $subBatch,
                    $retryExecutor,
                    $columnFamily,
                );
                $labels[$slot] = new BatchCallId($regionId, $subBatchIndex);
                if ($this->batchCommands instanceof BatchCommandsMultiplexer) {
                    $entries[] = $this->batchGetEntry($regionData['region'], $subBatch, $columnFamily);
                }
            }
        }

        $multiplexed = [];
        $fallbackCalls = $this->tryMultiplex($entries, $regionCalls, $multiplexed, 'batch_read', $deadlineStartMs);

        // The per-pair error check and the key => value collection share one
        // traversal of each response (issue #303). The unary path already
        // collected inside the per-region waiter; the multiplexed path defers
        // the pair check to collectBatchGetPairs() below.
        $results = [];
        foreach ($multiplexed as $response) {
            assert($response instanceof RawBatchGetResponse);
            foreach (RegionErrorHandler::collectBatchGetPairs($response, keyRedactor: $this->keyRedactor) as $collectedKey => $collectedValue) {
                $results[$collectedKey] = $collectedValue;
            }
        }

        if ($fallbackCalls !== []) {
            /** @var array<int, array<array-key, ?string>> $regionResults */
            $regionResults = $this->executeFallbackCapped(
                $batchExecutor,
                $fallbackCalls,
                array_intersect_key($labels, $fallbackCalls),
                'batch_read',
                $deadlineStartMs,
            );

            foreach ($regionResults as $collected) {
                foreach ($collected as $collectedKey => $collectedValue) {
                    $results[$collectedKey] = $collectedValue;
                }
            }
        }

        $ordered = [];
        foreach ($keys as $key) {
            $ordered[$key] = $results[$key] ?? null;
        }

        return $ordered;
    }

    /**
     * @param array<string, string> $keyValuePairs
     * @param int|array<array-key, int> $ttl
     */
    public function batchPut(
        array $keyValuePairs,
        int|array $ttl,
        RetryExecutor $retryExecutor,
        bool $forCas = false,
        string $columnFamily = '',
    ): void {
        if ($keyValuePairs === []) {
            return;
        }

        // One batchPut() call is one logical operation: every region and
        // sub-batch shares one retry budget (issue #223).
        $retryExecutor = $retryExecutor->beginOperation();
        $deadlineStartMs = $this->batchDeadlineStartMs();

        if (is_array($ttl)) {
            $count = count($keyValuePairs);
            if (count($ttl) !== $count) {
                throw new InvalidArgumentException(sprintf(
                    'TTL array count (%d) must match pair count (%d)',
                    count($ttl),
                    $count,
                ));
            }
            if (array_is_list($ttl)) {
                $ttl = array_combine(array_keys($keyValuePairs), $ttl);
            } else {
                // An associative TTL map must name every pair. PHP canonicalises
                // array keys identically on both sides, so a mismatched key
                // shows up as a pair key absent from $ttl (issue #200). Reject
                // it here instead of letting the lookup below emit a warning
                // and a null TTL that fails later inside setTtls().
                $missing = array_diff_key($keyValuePairs, $ttl);
                if ($missing !== []) {
                    throw new InvalidArgumentException(sprintf(
                        'TTL array is missing entries for %d key(s), first: %s',
                        count($missing),
                        $this->keyRedactor->redactKey(strval(array_key_first($missing))),
                    ));
                }
            }
        }

        $keys = array_map(strval(...), array_keys($keyValuePairs));
        $resolved = $this->regionResolver->batchResolveRegions($keys);

        $pairsByRegion = [];
        foreach ($keyValuePairs as $key => $value) {
            // Fails closed rather than skipping: a key that never reaches
            // the wire must not be reported as a successful write (issue
            // #187).
            $region = RegionGrouper::resolvedRegion($resolved, $key, keyRedactor: $this->keyRedactor);
            $regionId = $region->regionId;
            if (!isset($pairsByRegion[$regionId])) {
                $pairsByRegion[$regionId] = ['region' => $region, 'pairs' => []];
                if (is_array($ttl)) {
                    $pairsByRegion[$regionId]['ttls'] = [];
                }
            }
            $pair = new KvPair();
            // PHP coerces integer-like string keys ("12345", "0") to int
            // array keys; string-cast before passing to the proto setter
            // (issue #322).
            $pair->setKey((string) $key);
            $pair->setValue($value);
            $pairsByRegion[$regionId]['pairs'][] = $pair;
            if (is_array($ttl)) {
                $pairsByRegion[$regionId]['ttls'][] = $ttl[$key];
            }
        }

        $batchExecutor = new BatchAsyncExecutor($this->logger);

        $regionCalls = [];
        /** @var array<int, BatchCallId> $labels */
        $labels = [];
        /** @var array<int, BatchCommandsEntry> $entries */
        $entries = [];
        foreach ($pairsByRegion as $regionData) {
            $regionId = $regionData['region']->regionId;
            $regionPairs = $regionData['pairs'];
            $regionTtls = $regionData['ttls'] ?? [];

            $subBatches = RawKvSplitter::splitPairsIntoBatches(
                $regionPairs,
                self::MAX_BATCH_LIMIT,
                self::MAX_BATCH_PUT_SIZE,
                $regionTtls,
            );

            foreach ($subBatches as $subBatchIndex => $subBatch) {
                $batchTtls = $subBatch['ttls'];
                $batchTtl = $batchTtls !== [] ? $batchTtls : (is_int($ttl) ? $ttl : 0);
                $slot = count($regionCalls);
                $regionCalls[] = fn(): CheckedGrpcFuture => $this->batchPutWithRetry(
                    $subBatch['pairs'],
                    $batchTtl,
                    $retryExecutor,
                    $forCas,
                    $columnFamily,
                );
                $labels[$slot] = new BatchCallId($regionId, $subBatchIndex);
                if ($this->batchCommands instanceof BatchCommandsMultiplexer) {
                    $entries[] = $this->batchPutEntry(
                        $regionData['region'],
                        $subBatch['pairs'],
                        $batchTtl,
                        $forCas,
                        $columnFamily,
                    );
                }
            }
        }

        $multiplexed = [];
        $fallbackCalls = $this->tryMultiplex($entries, $regionCalls, $multiplexed, 'batch_write', $deadlineStartMs);

        if ($fallbackCalls !== []) {
            $this->executeFallbackCapped(
                $batchExecutor,
                $fallbackCalls,
                array_intersect_key($labels, $fallbackCalls),
                'batch_write',
                $deadlineStartMs,
            );
        }
    }

    /**
     * @param string[] $keys
     */
    public function batchDelete(
        array $keys,
        RetryExecutor $retryExecutor,
        bool $forCas = false,
        string $columnFamily = '',
    ): void {
        if ($keys === []) {
            return;
        }

        // One batchDelete() call is one logical operation: every region and
        // sub-batch shares one retry budget (issue #223).
        $retryExecutor = $retryExecutor->beginOperation();
        $deadlineStartMs = $this->batchDeadlineStartMs();

        $keysByRegion = RegionGrouper::groupKeysByRegionBatch($keys, $this->regionResolver, keyRedactor: $this->keyRedactor);

        $batchExecutor = new BatchAsyncExecutor($this->logger);

        $regionCalls = [];
        /** @var array<int, BatchCallId> $labels */
        $labels = [];
        /** @var array<int, BatchCommandsEntry> $entries */
        $entries = [];
        foreach ($keysByRegion as $regionData) {
            $regionId = $regionData['region']->regionId;
            $subBatches = RawKvSplitter::splitIntoBatches(
                $regionData['keys'],
                self::MAX_BATCH_LIMIT,
                self::MAX_BATCH_DELETE_SIZE,
                strlen(...),
            );
            foreach ($subBatches as $subBatchIndex => $subBatch) {
                $slot = count($regionCalls);
                $regionCalls[] = fn(): CheckedGrpcFuture => $this->batchDeleteWithRetry(
                    $subBatch,
                    $retryExecutor,
                    $forCas,
                    $columnFamily,
                );
                $labels[$slot] = new BatchCallId($regionId, $subBatchIndex);
                if ($this->batchCommands instanceof BatchCommandsMultiplexer) {
                    $entries[] = $this->batchDeleteEntry($regionData['region'], $subBatch, $forCas, $columnFamily);
                }
            }
        }

        $multiplexed = [];
        $fallbackCalls = $this->tryMultiplex($entries, $regionCalls, $multiplexed, 'batch_write', $deadlineStartMs);

        if ($fallbackCalls !== []) {
            $this->executeFallbackCapped(
                $batchExecutor,
                $fallbackCalls,
                array_intersect_key($labels, $fallbackCalls),
                'batch_write',
                $deadlineStartMs,
            );
        }
    }

    // ========================================================================
    // Async per-region methods (issue send only, return un-waited future)
    // ========================================================================

    /**
     * @param string[] $keys
     */
    private function executeBatchGetForRegionAsync(
        RegionInfo $region,
        array $keys,
        string $columnFamily = '',
        int &$targetStoreId = 0,
    ): GrpcFuture {
        // Replica-read policy applies to batchGet only; batchPut/batchDelete
        // are writes and always target the leader (issue #421).
        $target = RegionContextFactory::resolveTarget(
            $region,
            $this->replicaReadPolicy,
            $this->regionResolver->getStore(...),
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
            storeAvailable: $this->regionResolver->isStoreAvailable(...),
        );
        $targetStoreId = $target->storeId;
        $address = $this->regionResolver->resolveStoreAddress($target->storeId);

        $request = new RawBatchGetRequest();
        $request->setContext($target->context);
        $request->setKeys($keys);
        if ($columnFamily !== '') {
            $request->setCf($columnFamily);
        }

        $batchReadTimeout = $this->timeoutMs('batch_read');

        return $this->grpc->callAsync(
            $address,
            'tikvpb.Tikv',
            'RawBatchGet',
            $request,
            RawBatchGetResponse::class,
            $batchReadTimeout,
        );
    }

    /**
     * @param KvPair[] $pairs
     * @param int|int[] $ttl
     */
    private function executeBatchPutForRegionAsync(
        RegionInfo $region,
        array $pairs,
        int|array $ttl,
        bool $forCas = false,
        string $columnFamily = '',
        int &$targetStoreId = 0,
    ): GrpcFuture {
        $targetStoreId = $region->leaderStoreId;
        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

        $request = new RawBatchPutRequest();
        $request->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $request->setPairs($pairs);
        if (is_array($ttl)) {
            $request->setTtls($ttl);
        } elseif ($ttl > 0) {
            $request->setTtls(array_fill(0, count($pairs), $ttl));
        }
        if ($forCas) {
            $request->setForCas(true);
        }
        if ($columnFamily !== '') {
            $request->setCf($columnFamily);
        }

        $batchWriteTimeout = $this->timeoutMs('batch_write');

        return $this->grpc->callAsync(
            $address,
            'tikvpb.Tikv',
            'RawBatchPut',
            $request,
            RawBatchPutResponse::class,
            $batchWriteTimeout,
        );
    }

    /**
     * @param string[] $keys
     */
    private function executeBatchDeleteForRegionAsync(
        RegionInfo $region,
        array $keys,
        bool $forCas = false,
        string $columnFamily = '',
        int &$targetStoreId = 0,
    ): GrpcFuture {
        $targetStoreId = $region->leaderStoreId;
        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

        $request = new RawBatchDeleteRequest();
        $request->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $request->setKeys($keys);
        if ($forCas) {
            $request->setForCas(true);
        }
        if ($columnFamily !== '') {
            $request->setCf($columnFamily);
        }

        $batchWriteTimeout = $this->timeoutMs('batch_write');

        return $this->grpc->callAsync(
            $address,
            'tikvpb.Tikv',
            'RawBatchDelete',
            $request,
            RawBatchDeleteResponse::class,
            $batchWriteTimeout,
        );
    }

    /**
     * The batch deadline in milliseconds, always strictly positive.
     *
     * `TimeoutConfig` rejects a non-positive value outright (issue #276,
     * GRPC-17), so this method can only ever see a positive one — the
     * configuration is the single source of truth. The fan-out forwards the
     * value to `GrpcClient::callAsync()`, which derives the deadline and
     * rejects a non-positive timeout again (issue #273).
     *
     * The return type is `int`, not `?int`: the previous `?:` over a nullable
     * helper was one `match` arm away from arming an unbounded deadline in
     * this class, and nothing in the type system objected. The `default` arm
     * throws for the same reason — a new operation type has to be classified
     * rather than silently inheriting "no deadline". The sibling helpers
     * in `TxnReader` and `TwoPhaseCommitter` still answer `?int` (`null`
     * resolves to `GrpcClient`'s 30 s default); do not copy either shape to
     * the other.
     */
    private function timeoutMs(string $operationType): int
    {
        return match ($operationType) {
            'batch_read' => $this->timeoutConfig->batchReadTimeoutMs,
            'batch_write' => $this->timeoutConfig->batchWriteTimeoutMs,
            default => throw new InvalidArgumentException(sprintf(
                'Unknown batch operation type "%s"',
                $operationType,
            )),
        };
    }

    /**
     * Anchor of the whole-fan-out batch deadline (issue #855): 0 when the
     * deadline is disabled, so the remaining-budget helper can tell the two
     * apart from a blown budget. Captured at operation entry so region
     * resolution, the multiplexed dispatch and the unary fallback all share
     * one budget — the documented contract.
     */
    private function batchDeadlineStartMs(): int
    {
        return $this->timeoutConfig->batchDeadlineMs > 0
            ? (int) (microtime(true) * 1000)
            : 0;
    }

    /**
     * Remaining batch budget in ms, or null when the deadline is disabled.
     * Negative means the budget is already exhausted.
     */
    private function batchDeadlineRemainingMs(int $startMs): ?int
    {
        if ($startMs <= 0) {
            return null;
        }

        return $this->timeoutConfig->batchDeadlineMs
            - ((int) (microtime(true) * 1000) - $startMs);
    }

    /**
     * @param array<array-key, mixed> $fallbackCalls pending fan-out slots
     * @param array<int, BatchCallId> $labels
     */
    private function batchDeadlineExceeded(
        int $startMs,
        string $operationType,
        array $fallbackCalls,
        array $labels,
    ): BatchDeadlineExceededException {
        $elapsedMs = (int) (microtime(true) * 1000) - $startMs;

        // Same context shape BatchAsyncExecutor uses for its own deadline
        // exception, so consumers see one shape whichever boundary trips.
        $pendingRegionIds = [];
        $pendingCalls = [];
        foreach (array_keys($fallbackCalls) as $slot) {
            $callId = $labels[$slot] ?? null;
            if ($callId instanceof BatchCallId) {
                $pendingRegionIds[$callId->regionId] = true;
                $pendingCalls[] = (string) $callId;
            }
        }

        return new BatchDeadlineExceededException(
            $this->timeoutConfig->batchDeadlineMs,
            $elapsedMs,
            [
                'operation' => $operationType,
                'dispatchedRegions' => [],
                'pendingRegions' => array_values(array_unique(array_keys($fallbackCalls))),
                'dispatchedRegionIds' => [],
                'pendingRegionIds' => array_keys($pendingRegionIds),
                'dispatchedCalls' => [],
                'pendingCalls' => $pendingCalls,
            ],
        );
    }

    /**
     * Deadline budget for the unary fallback fan-out: the still-remaining
     * share of the whole-operation budget (0 = disabled). Throws when the
     * budget is already exhausted and unary calls are still pending.
     *
     * @param array<array-key, mixed> $fallbackCalls
     * @param array<int, BatchCallId> $labels
     */
    private function fallbackDeadlineMs(
        int $deadlineStartMs,
        string $operationType,
        array $fallbackCalls,
        array $labels,
    ): int {
        $remainingMs = $this->batchDeadlineRemainingMs($deadlineStartMs);
        if ($remainingMs === null) {
            return 0;
        }
        if ($remainingMs <= 0) {
            throw $this->batchDeadlineExceeded($deadlineStartMs, $operationType, $fallbackCalls, $labels);
        }

        return $remainingMs;
    }

    /**
     * Run the unary fallback fan-out under the still-remaining share of
     * the whole-operation budget. A deadline exception from the executor
     * reports its remaining-budget window; remap it to the configured
     * deadline and the total elapsed time (the RawKvScanner pattern), so
     * the public exception always names the configured budget.
     *
     * @param array<int, callable(): mixed> $fallbackCalls
     * @param array<int, BatchCallId> $labels fan-out slot => descriptor (already intersected with $fallbackCalls by the caller)
     * @return array<int, mixed>
     */
    private function executeFallbackCapped(
        BatchAsyncExecutor $executor,
        array $fallbackCalls,
        array $labels,
        string $operationType,
        int $deadlineStartMs,
    ): array {
        $deadlineMs = $this->fallbackDeadlineMs($deadlineStartMs, $operationType, $fallbackCalls, $labels);

        try {
            return $executor->executeParallelCapped(
                $fallbackCalls,
                $this->maxConcurrency,
                $deadlineMs,
                $labels,
                $this->ensureOpen,
            );
        } catch (BatchDeadlineExceededException $e) {
            if ($deadlineStartMs <= 0) {
                throw $e;
            }

            throw new BatchDeadlineExceededException(
                $this->timeoutConfig->batchDeadlineMs,
                (int) (microtime(true) * 1000) - $deadlineStartMs,
                $e->getContext(),
            );
        }
    }
    // ========================================================================
    // BatchCommands multiplexing (issue #418, experimental, behind
    // options['batchCommands']). The helpers below build the per-sub-batch
    // unary requests exactly as the async dispatch methods do, and run one
    // multiplexed round trip per store before anything falls back to the
    // unary fan-out above.
    // ========================================================================

    /**
     * Attempt one multiplexed BatchCommands round trip for the given
     * entries. Entries answered on the stream have their inner response
     * message stored into $responses (keyed by entry key); entries that are
     * not representable in the BatchCommands oneof, whose response carried a
     * region error, or whose entire dispatch failed at the transport layer
     * are returned as the subset of $regionCalls to run on the existing
     * unary path (with its RetryExecutor semantics intact).
     *
     * @param array<int, BatchCommandsEntry> $entries fan-out entry key => entry
     * @param array<int, callable(): mixed> $regionCalls matching region calls
     * @param array<int, Message> $responses multiplexed inner responses (output)
     * @param string $opType 'batch_read' or 'batch_write' (timeout selection)
     * @return array<int, callable(): mixed> region calls still to run unary
     */
    private function tryMultiplex(
        array $entries,
        array $regionCalls,
        array &$responses,
        string $opType,
        int $deadlineStartMs,
    ): array {
        if (!$this->batchCommands instanceof BatchCommandsMultiplexer || $entries === []) {
            return $regionCalls;
        }

        // Dispatch per store with the still-remaining share of the
        // whole-operation batch deadline (issue #855): the per-call timeout
        // alone let a multi-store multiplexed batch run past
        // batchDeadlineMs without BatchDeadlineExceededException. The
        // budget is re-checked between stores; entries of a store that is
        // never dispatched fall back to the unary path, whose own budget
        // check then reports the exhausted deadline.
        $byAddress = [];
        foreach ($entries as $key => $entry) {
            $byAddress[$entry->address][$key] = $entry;
        }

        $perCallTimeoutMs = $this->timeoutMs($opType);
        $mergedResponses = [];
        /** @var array<array-key, true> $mergedFallbackKeys */
        $mergedFallbackKeys = [];
        foreach ($byAddress as $group) {
            $remainingMs = $this->batchDeadlineRemainingMs($deadlineStartMs);
            if ($remainingMs !== null && $remainingMs <= 0) {
                foreach (array_keys($group) as $groupKey) {
                    $mergedFallbackKeys[$groupKey] = true;
                }
                continue;
            }

            $timeoutMs = $remainingMs === null
                ? $perCallTimeoutMs
                : ($perCallTimeoutMs > 0 ? min($perCallTimeoutMs, $remainingMs) : $remainingMs);

            try {
                $outcome = $this->batchCommands->dispatch($group, $timeoutMs);
            } catch (\Throwable $e) {
                // Any stream-layer failure falls back to the unary fan-out
                // for this store only; stores already answered keep their
                // responses. Raw batch operations are idempotent, EXCEPT
                // that a re-run batchPut re-extends per-key TTLs
                // (absolute-from-now) for the entries of the failed store,
                // whose outcome is unacknowledged.
                $this->logger->info('BatchCommands dispatch failed, falling back to unary fan-out', [
                    'operation' => $opType,
                    'error' => $e->getMessage(),
                ]);
                foreach (array_keys($group) as $groupKey) {
                    $mergedFallbackKeys[$groupKey] = true;
                }
                continue;
            }

            foreach ($outcome->responses as $groupKey => $groupResponse) {
                $mergedResponses[$groupKey] = $groupResponse;
            }
            foreach (array_keys($outcome->fallbackKeys) as $groupKey) {
                $mergedFallbackKeys[$groupKey] = true;
            }
        }

        $fallback = [];
        foreach ($entries as $key => $entry) {
            if (isset($mergedFallbackKeys[$key])) {
                $fallback[$key] = $regionCalls[$key];
                continue;
            }

            $response = $mergedResponses[$key] ?? null;
            if ($response === null) {
                $fallback[$key] = $regionCalls[$key];
                continue;
            }

            try {
                // Pair errors are left to the caller's collection loop, so a
                // batch-get response is traversed once (issue #303). Write
                // responses carry no pairs, so the flag changes nothing there.
                RegionErrorHandler::check($response, checkPairErrors: false, keyRedactor: $this->keyRedactor);
            } catch (RegionException) {
                // Region error on the multiplexed response: recover on the
                // unary path, whose retry wrapper invalidates the region
                // cache and re-resolves on every attempt (issue #183).
                $fallback[$key] = $regionCalls[$key];
                continue;
            }

            $responses[$key] = $response;
        }

        return $fallback;
    }

    /**
     * @param string[] $keys
     */
    private function batchGetEntry(RegionInfo $region, array $keys, string $columnFamily): BatchCommandsEntry
    {
        // Same replica-read target selection as
        // executeBatchGetForRegionAsync() — batchGet is a read, batchPut/
        // batchDelete are writes and always target the leader (issue #421).
        $target = RegionContextFactory::resolveTarget(
            $region,
            $this->replicaReadPolicy,
            $this->regionResolver->getStore(...),
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
            storeAvailable: $this->regionResolver->isStoreAvailable(...),
        );

        $request = new RawBatchGetRequest();
        $request->setContext($target->context);
        $request->setKeys($keys);
        if ($columnFamily !== '') {
            $request->setCf($columnFamily);
        }

        return new BatchCommandsEntry(
            $this->regionResolver->resolveStoreAddress($target->storeId),
            $request,
        );
    }

    /**
     * @param KvPair[] $pairs
     * @param int|int[] $ttl per-key TTL array or a scalar TTL for every pair
     */
    private function batchPutEntry(
        RegionInfo $region,
        array $pairs,
        int|array $ttl,
        bool $forCas,
        string $columnFamily,
    ): BatchCommandsEntry {
        $request = new RawBatchPutRequest();
        $request->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $request->setPairs($pairs);
        if (is_array($ttl)) {
            $request->setTtls($ttl);
        } elseif ($ttl > 0) {
            $request->setTtls(array_fill(0, count($pairs), $ttl));
        }
        if ($forCas) {
            $request->setForCas(true);
        }
        if ($columnFamily !== '') {
            $request->setCf($columnFamily);
        }

        return new BatchCommandsEntry(
            $this->regionResolver->resolveStoreAddress($region->leaderStoreId),
            $request,
        );
    }

    /**
     * @param string[] $keys
     */
    private function batchDeleteEntry(
        RegionInfo $region,
        array $keys,
        bool $forCas,
        string $columnFamily,
    ): BatchCommandsEntry {
        $request = new RawBatchDeleteRequest();
        $request->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $request->setKeys($keys);
        if ($forCas) {
            $request->setForCas(true);
        }
        if ($columnFamily !== '') {
            $request->setCf($columnFamily);
        }

        return new BatchCommandsEntry(
            $this->regionResolver->resolveStoreAddress($region->leaderStoreId),
            $request,
        );
    }

    // ========================================================================
    // Retry wrappers - return a CheckedGrpcFuture whose first dispatch is
    // issued eagerly (so the executor's dispatch phase still sends every
    // region before any wait begins - true client-side fan-out at the wire
    // layer) while the wait phase runs the dispatch+await cycle under
    // RetryExecutor (issue #183). A region error carried on the response is
    // therefore retried per region with cache invalidation / leader
    // switching and backoff, instead of surfacing as a hard
    // BatchPartialFailureException.
    // ========================================================================

    /**
     * @param string[] $keys
     */
    private function batchGetWithRetry(
        array $keys,
        RetryExecutor $retryExecutor,
        string $columnFamily = '',
    ): CheckedGrpcFuture {
        $key = $keys[0] ?? '';
        $targetStoreId = 0;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use (
                $keys,
                $key,
                $columnFamily,
                &$targetStoreId,
            ): CheckedGrpcFuture {
                $fresh = $this->resolveRegion($key);

                // Fast path: all keys still belong to the same region.
                $allInRegion = true;
                foreach ($keys as $k) {
                    if (!$this->keyInRegion($k, $fresh)) {
                        $allInRegion = false;
                        break;
                    }
                }

                if ($allInRegion) {
                    $inner = $this->executeBatchGetForRegionAsync($fresh, $keys, $columnFamily, $targetStoreId);
                    // Resolves to the collected key => value map: the per-pair
                    // error check and the collection share one traversal
                    // (issue #303).
                    return $this->wrapWithLogging(
                        CheckedGrpcFuture::fromBatchGetFuture($inner, keyRedactor: $this->keyRedactor),
                        SlowLogOperation::BatchRead,
                        $key,
                    );
                }

                // Multi-region recovery has several targets; a single
                // target cannot describe the failed attempt, so leave it
                // unknown and let the executor fall back to the cached
                // leader.
                $targetStoreId = 0;

                // Multi-region path (rare error-recovery case after a split/merge):
                // dispatch every sub-region's send up-front, then merge their
                // responses during the wait phase. Because all sends are issued
                // before any wait, server-side latencies overlap.
                $resolved = $this->regionResolver->batchResolveRegions($keys);

                $groups = [];
                foreach ($keys as $k) {
                    // Fails closed rather than skipping (issue #187).
                    $r = RegionGrouper::resolvedRegion($resolved, $k, keyRedactor: $this->keyRedactor);
                    $gid = $r->regionId;
                    $groups[$gid] ??= ['region' => $r, 'keys' => []];
                    $groups[$gid]['keys'][] = $k;
                }

                $innerFutures = [];
                $innerTargets = [];
                foreach ($groups as $group) {
                    $subTarget = 0;
                    $innerFutures[] = $this->executeBatchGetForRegionAsync(
                        $group['region'],
                        $group['keys'],
                        $columnFamily,
                        $subTarget,
                    );
                    $innerTargets[] = $subTarget;
                }

                // The waiter's per-sub-region GrpcFutures ride along as its
                // inners (issue #655), so cancelAll() reaches every send
                // still in flight when a sibling fails.
                $waiter = function () use ($innerFutures, $innerTargets, &$targetStoreId): array {
                    $collected = [];
                    foreach ($innerFutures as $index => $future) {
                        // Report the sub-future's own store before awaiting it
                        // so a transport failure closes that channel, not the
                        // first key's region leader (issue #248).
                        $targetStoreId = $innerTargets[$index];
                        /** @var RawBatchGetResponse $response */
                        $response = $future->wait();
                        // Error check and value collection in one pass
                        // (issue #303): the merged result is the map itself,
                        // not a rebuilt RawBatchGetResponse the caller would
                        // have to walk again. Merge with a plain assignment
                        // (not array_replace) so the fold stays O(N) instead
                        // of copying the accumulated map per sub-response.
                        $partial = RegionErrorHandler::checkAndCollectBatchGet($response, keyRedactor: $this->keyRedactor);
                        foreach ($partial as $collectedKey => $collectedValue) {
                            $collected[$collectedKey] = $collectedValue;
                        }
                    }
                    $targetStoreId = 0;
                    return $collected;
                };
                return $this->wrapWithLogging(
                    CheckedGrpcFuture::fromCallable($waiter, $innerFutures),
                    SlowLogOperation::BatchRead,
                    $key,
                );
            },
            $retryExecutor,
            $key,
            targetStoreId: static function () use (&$targetStoreId): int {
                return $targetStoreId;
            },
        );
    }

    /**
     * @param KvPair[] $pairs
     * @param int|int[] $ttl
     */
    private function batchPutWithRetry(
        array $pairs,
        int|array $ttl,
        RetryExecutor $retryExecutor,
        bool $forCas = false,
        string $columnFamily = '',
    ): CheckedGrpcFuture {
        $firstKey = $pairs !== [] ? $pairs[0]->getKey() : '';
        $targetStoreId = 0;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use (
                $pairs,
                $ttl,
                $firstKey,
                $forCas,
                $columnFamily,
                &$targetStoreId,
            ): CheckedGrpcFuture {
                $fresh = $this->resolveRegion($firstKey);

                // Fast path: all pairs still belong to the same region.
                $allInRegion = true;
                foreach ($pairs as $pair) {
                    if (!$this->keyInRegion($pair->getKey(), $fresh)) {
                        $allInRegion = false;
                        break;
                    }
                }

                if ($allInRegion) {
                    $inner = $this->executeBatchPutForRegionAsync(
                        $fresh,
                        $pairs,
                        $ttl,
                        $forCas,
                        $columnFamily,
                        $targetStoreId,
                    );
                    return $this->wrapWithLogging(
                        CheckedGrpcFuture::fromGrpcFuture($inner, keyRedactor: $this->keyRedactor),
                        SlowLogOperation::BatchWrite,
                        $firstKey,
                    );
                }

                // Multi-region path: dispatch every sub-region's send up-front.
                // A single target cannot describe the failed attempt; the
                // executor falls back to the cached leader in that case.
                $targetStoreId = 0;
                $keys = array_map(fn(KvPair $p): string => $p->getKey(), $pairs);
                $resolved = $this->regionResolver->batchResolveRegions($keys);

                $hasPerKeyTtl = is_array($ttl);
                $groups = [];
                foreach ($pairs as $i => $pair) {
                    $k = $pair->getKey();
                    // Fails closed rather than skipping (issue #187).
                    $r = RegionGrouper::resolvedRegion($resolved, $k, keyRedactor: $this->keyRedactor);
                    $gid = $r->regionId;
                    $groups[$gid] ??= ['region' => $r, 'pairs' => [], 'ttls' => []];
                    $groups[$gid]['pairs'][] = $pair;
                    if ($hasPerKeyTtl) {
                        $groups[$gid]['ttls'][] = $ttl[$i];
                    }
                }

                $innerFutures = [];
                $innerTargets = [];
                foreach ($groups as $group) {
                    $batchTtls = $group['ttls'];
                    $batchTtl = $batchTtls !== [] ? $batchTtls : (is_int($ttl) ? $ttl : 0);
                    $subTarget = 0;
                    $innerFutures[] = $this->executeBatchPutForRegionAsync(
                        $group['region'],
                        $group['pairs'],
                        $batchTtl,
                        $forCas,
                        $columnFamily,
                        $subTarget,
                    );
                    $innerTargets[] = $subTarget;
                }

                // The waiter's per-sub-region GrpcFutures ride along as its
                // inners (issue #655) — see batchGet.
                $waiter = function () use ($innerFutures, $innerTargets, &$targetStoreId): Message {
                    foreach ($innerFutures as $index => $future) {
                        // See batchGet: report the failing sub-future's store.
                        $targetStoreId = $innerTargets[$index];
                        /** @var RawBatchPutResponse $response */
                        $response = $future->wait();
                        RegionErrorHandler::check($response, keyRedactor: $this->keyRedactor);
                    }
                    $targetStoreId = 0;
                    return new RawBatchPutResponse();
                };
                return $this->wrapWithLogging(
                    CheckedGrpcFuture::fromCallable($waiter, $innerFutures),
                    SlowLogOperation::BatchWrite,
                    $firstKey,
                );
            },
            $retryExecutor,
            $firstKey,
            targetStoreId: static function () use (&$targetStoreId): int {
                return $targetStoreId;
            },
        );
    }

    /**
     * @param string[] $keys
     */
    private function batchDeleteWithRetry(
        array $keys,
        RetryExecutor $retryExecutor,
        bool $forCas = false,
        string $columnFamily = '',
    ): CheckedGrpcFuture {
        $key = $keys[0] ?? '';
        $targetStoreId = 0;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use (
                $keys,
                $key,
                $forCas,
                $columnFamily,
                &$targetStoreId,
            ): CheckedGrpcFuture {
                $fresh = $this->resolveRegion($key);

                // Fast path: all keys still belong to the same region.
                $allInRegion = true;
                foreach ($keys as $k) {
                    if (!$this->keyInRegion($k, $fresh)) {
                        $allInRegion = false;
                        break;
                    }
                }

                if ($allInRegion) {
                    $inner = $this->executeBatchDeleteForRegionAsync(
                        $fresh,
                        $keys,
                        $forCas,
                        $columnFamily,
                        $targetStoreId,
                    );
                    return $this->wrapWithLogging(
                        CheckedGrpcFuture::fromGrpcFuture($inner, keyRedactor: $this->keyRedactor),
                        SlowLogOperation::BatchWrite,
                        $key,
                    );
                }

                // Multi-region path: dispatch every sub-region's send up-front.
                // A single target cannot describe the failed attempt; the
                // executor falls back to the cached leader in that case.
                $targetStoreId = 0;
                $resolved = $this->regionResolver->batchResolveRegions($keys);

                $groups = [];
                foreach ($keys as $k) {
                    // Fails closed rather than skipping (issue #187).
                    $r = RegionGrouper::resolvedRegion($resolved, $k, keyRedactor: $this->keyRedactor);
                    $gid = $r->regionId;
                    $groups[$gid] ??= ['region' => $r, 'keys' => []];
                    $groups[$gid]['keys'][] = $k;
                }

                $innerFutures = [];
                $innerTargets = [];
                foreach ($groups as $group) {
                    $subTarget = 0;
                    $innerFutures[] = $this->executeBatchDeleteForRegionAsync(
                        $group['region'],
                        $group['keys'],
                        $forCas,
                        $columnFamily,
                        $subTarget,
                    );
                    $innerTargets[] = $subTarget;
                }

                // The waiter's per-sub-region GrpcFutures ride along as its
                // inners (issue #655) — see batchGet.
                $waiter = function () use ($innerFutures, $innerTargets, &$targetStoreId): Message {
                    foreach ($innerFutures as $index => $future) {
                        // See batchGet: report the failing sub-future's store.
                        $targetStoreId = $innerTargets[$index];
                        /** @var RawBatchDeleteResponse $response */
                        $response = $future->wait();
                        RegionErrorHandler::check($response, keyRedactor: $this->keyRedactor);
                    }
                    $targetStoreId = 0;
                    return new RawBatchDeleteResponse();
                };
                return $this->wrapWithLogging(
                    CheckedGrpcFuture::fromCallable($waiter, $innerFutures),
                    SlowLogOperation::BatchWrite,
                    $key,
                );
            },
            $retryExecutor,
            $key,
            targetStoreId: static function () use (&$targetStoreId): int {
                return $targetStoreId;
            },
        );
    }

    /**
     * Wrap a {@see CheckedGrpcFuture} so that the wait phase is timed against
     * the {@see SlowLogConfig} threshold and a warning is logged when the
     * elapsed time exceeds it. Slow-log measurement belongs at the wait
     * boundary because the interesting business latency is the round-trip,
     * not the dispatch microseconds.
     */
    private function wrapWithLogging(
        CheckedGrpcFuture $inner,
        SlowLogOperation $operation,
        string $key,
    ): CheckedGrpcFuture {
        $threshold = SlowLog::threshold($this->slowLogConfig, $operation);
        if ($threshold === null) {
            return $inner;
        }
        $logger = $this->logger;
        $logCallback = function (float $durationMs) use ($threshold, $operation, $key, $logger): void {
            SlowLog::warning($logger, $operation, $key, $durationMs, $threshold, keyRedactor: $this->keyRedactor);
        };
        return CheckedGrpcFuture::fromCallable(
            function () use ($inner, $threshold, $logCallback): mixed {
                $start = hrtime(true);
                try {
                    return $inner->waitForExecutor();
                } finally {
                    $durationMs = (hrtime(true) - $start) / 1_000_000;
                    if ($durationMs > $threshold) {
                        $logCallback($durationMs);
                    }
                }
            },
            // Keep the wrapped future's cancellation semantics reachable
            // instead of degrading it to a synthetic future (issue #183
            // review, completed by #655): a timed-out batch sub-future can
            // still be cancelled — all of its inners, not just the first.
            $inner->inners(),
        );
    }

    /**
     * Check whether a key falls within the half-open range [startKey, endKey)
     * of the given region. An empty endKey represents +infinity.
     */
    private function keyInRegion(string $key, RegionInfo $region): bool
    {
        return KeyOrder::inRange($key, $region->startKey, $region->endKey);
    }

    /**
     * Resolve the current region for a single key. Unlike the old code, this
     * never returns the stale original when the region has changed — it always
     * returns the freshly resolved region so the caller can re-group keys.
     */
    private function resolveRegion(string $key): RegionInfo
    {
        return $this->regionResolver->getRegionInfo($key);
    }
}
