<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\RawKv;

use Closure;
use CrazyGoat\Proto\ImportSstpb\IngestRequest;
use CrazyGoat\Proto\ImportSstpb\IngestResponse;
use CrazyGoat\Proto\ImportSstpb\Pair;
use CrazyGoat\Proto\ImportSstpb\Range;
use CrazyGoat\Proto\ImportSstpb\RawWriteBatch;
use CrazyGoat\Proto\ImportSstpb\RawWriteRequest;
use CrazyGoat\Proto\ImportSstpb\RawWriteResponse;
use CrazyGoat\Proto\ImportSstpb\SSTMeta;
use CrazyGoat\Proto\ImportSstpb\SwitchMode;
use CrazyGoat\Proto\ImportSstpb\SwitchModeRequest;
use CrazyGoat\Proto\ImportSstpb\SwitchModeResponse;
use CrazyGoat\TiKV\Client\Batch\BatchAsyncExecutor;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\IngestPartialFailureException;
use CrazyGoat\TiKV\Client\Exception\IngestTooLargeException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\InvalidStoreAddressException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\Observability\DebugLogging;
use CrazyGoat\TiKV\Client\Observability\MetricsInterface;
use CrazyGoat\TiKV\Client\Observability\NoOpMetrics;
use CrazyGoat\TiKV\Client\Region\RegionContextFactory;
use CrazyGoat\TiKV\Client\Region\RegionGrouper;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\RequestContextOptions;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use Psr\Log\LoggerInterface;

/**
 * Handles bulk data import via TiKV SST (Sorted String Table) Import API.
 *
 * This bypasses the normal Raft write path and directly ingests pre-sorted
 * data into TiKV regions, achieving much higher throughput for large data loads.
 */
final readonly class SstIngestor
{
    private const IMPORT_SST_SERVICE = 'import_sstpb.ImportSST';
    private const INGEST_CHUNK_SIZE = 1024;

    /**
     * Maximum key-plus-value bytes of one data chunk. The pair-count cap
     * alone is not a memory bound: 1024 large values could otherwise copy a
     * whole 100 MB payload into one chunk. A single pair larger than this
     * still forms its own chunk (issue #297).
     */
    private const INGEST_CHUNK_BYTES = 4 * 1024 * 1024;

    /**
     * Whether this ingestor emits its debug records at all.
     *
     * Every store that switches to import mode logs a context array, once
     * per store and mode change. A logger that discards the record makes
     * that work pointless, so {@see DebugLogging} asks the logger once, at
     * construction (issue #715); reconfigure the logger before the client
     * is built — see `docs/configuration.md`.
     */
    private bool $debugEnabled;

    private KeyRedactorInterface $keyRedactor;

    public function __construct(
        private GrpcClientInterface $grpc,
        private PdClientInterface $pdClient,
        private RegionResolver $regionResolver,
        private TimeoutConfig $timeoutConfig,
        private LoggerInterface $logger,
        /**
         * Region cache the retry executor invalidates when a retryable region
         * error proves the cached entry stale (issue #197). Required so the
         * executor cannot invalidate a cache the resolver never reads.
         */
        private RegionCacheInterface $regionCache,
        private int $maxConcurrency = BatchAsyncExecutor::DEFAULT_MAX_CONCURRENCY,
        /**
         * Maximum payload bytes (keys plus values) of one ingest() call;
         * 0 = unlimited (issue #297). The guard runs before any RPC, so an
         * oversized import is rejected instead of buffered into protobuf
         * messages and run out of memory mid-stream.
         */
        private int $maxIngestSize = 0,
        /** Optional Context control fields applied to every request (issue #426). */
        private ?RequestContextOptions $requestContext = null,
        /** Resource-control metadata carried on every request (issue #427). */
        private ResourceControl $resourceControl = new ResourceControl(),
        /** Cumulative backoff budget (ms) for one region group's retry loop. */
        private int $maxBackoffMs = 20000,
        /** ServerBusy backoff budget (ms) for one region group's retry loop. */
        private int $serverBusyBudgetMs = 60000,
        /** Wall-clock deadline (ms) for one region group's retry loop. */
        private int $retryDeadlineMs = RetryExecutor::DEFAULT_RETRY_DEADLINE_MS,
        private MetricsInterface $metrics = new NoOpMetrics(),
        /**
         * Client-level retry classifier (issue #719); null keeps the
         * built-in classification.
         *
         * @var (\Closure(TiKvException): \CrazyGoat\TiKV\Client\Retry\RetryVerdict)|null
         */
        private ?Closure $retryClassifier = null,
        ?KeyRedactorInterface $keyRedactor = null,
    ) {
        if ($maxIngestSize < 0) {
            throw new InvalidArgumentException('maxIngestSize must be >= 0');
        }
        $this->keyRedactor = $keyRedactor ?? KeyRedactor::shared();
        $this->debugEnabled = DebugLogging::handlesDebug($logger);
    }

    /**
     * Bulk-import key-value pairs into TiKV via SST ingestion.
     *
     * @param array<string, string> $keyValuePairs Key-value pairs (sorted or unsorted)
     * @param int|null $ttl Time-to-live in seconds (null = no TTL)
     * @param string $columnFamily Column family the SST is written into; an
     *        empty string selects TiKV's default column family (issue #718)
     *
     * @throws GrpcException On gRPC transport error
     * @throws RegionException On region error
     * @throws InvalidStoreAddressException When PD returns a store address
     *     that fails validation (malformed or outside the allowed set)
     * @throws IngestTooLargeException when the payload exceeds
     *     `maxIngestSize`, before any RPC is issued (issue #297)
     * @throws \CrazyGoat\TiKV\Client\Exception\TiKvException when a key's
     *     region cannot be resolved. Fail-closed: `ingest()` returns void, so
     *     it transmits nothing rather than importing a subset of the pairs
     *     and reporting success (issue #187).
     * @throws IngestPartialFailureException when at least one region group was
     *     already ingested and a later one failed permanently or exhausted its
     *     retry budget (issue #197)
     * @throws \CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException when a
     *     region's retry loop exhausted its attempt cap or deadline before any
     *     region group was applied (issue #197)
     */
    public function ingest(array $keyValuePairs, ?int $ttl = null, string $columnFamily = ''): void
    {
        if ($keyValuePairs === []) {
            return;
        }

        // 0. Reject an oversized payload before buffering anything. The
        //    guard is opt-in (0 = unlimited), like the transaction limits of
        //    issue #430.
        $this->assertPayloadWithinLimit($keyValuePairs);

        // 1. Sort input key-value pairs by key (SST requires sorted input).
        ksort($keyValuePairs, SORT_STRING);

        // 2. Get all TiKV stores from PD.
        $stores = $this->pdClient->getAllStores();

        // Each region group gets a fresh retry budget (issue #197). A bulk
        // ingest legitimately runs for minutes, so a budget shared across the
        // sequential groups would make retryDeadlineMs a wall-clock cap on the
        // whole import and fail a group that has not retried once.
        $executor = $this->createRetryExecutor();
        /** @var list<int> $appliedRegionIds */
        $appliedRegionIds = [];

        // 3. Switch all stores to import mode, then do the work.
        //    The try/finally ensures stores are always switched back to normal
        //    mode, even if switching to import mode partially fails.
        $originalException = null;
        try {
            $this->switchStoresMode($stores, SwitchMode::Import);

            // 4. Group sorted keys by region. Only keys are materialised
            //    here; the values stay in the caller's array and the Pair
            //    messages are built one chunk at a time while streaming
            //    (issue #297).
            $grouped = $this->groupKeysByRegion($keyValuePairs);

            // 5. For each region: build SST, stream the write, and ingest.
            //    A retryable region error is retried against a freshly
            //    resolved region; the group order is preserved so a permanent
            //    failure reports exactly the groups already applied.
            foreach ($grouped as $group) {
                /** @var \CrazyGoat\TiKV\Client\Region\Dto\RegionInfo $region */
                $region = $group['region'];
                /** @var string[] $regionKeys */
                $regionKeys = $group['keys'];

                // Best available ID until the retried closure resolves the
                // region; a retry may move the group to a different region
                // (split/merge), so the last resolved ID is reported.
                $failedRegionId = $region->regionId;
                try {
                    $this->ingestRegionKeysWithRetry(
                        $executor,
                        $regionKeys,
                        $keyValuePairs,
                        $ttl,
                        $columnFamily,
                        $failedRegionId,
                        $appliedRegionIds,
                    );
                } catch (TiKvException $e) {
                    if ($appliedRegionIds === []) {
                        throw $e;
                    }

                    throw new IngestPartialFailureException($appliedRegionIds, $failedRegionId, $e);
                }
            }
        } catch (\Throwable $e) {
            $originalException = $e;

            throw $e;
        } finally {
            // 6. Always switch stores back to normal mode, even on failure.
            //    A restore failure must not mask the in-flight ingest
            //    exception (issue #896): BatchDeadlineExceededException
            //    from the restore would otherwise replace even the
            //    IngestPartialFailureException and lose the applied
            //    region IDs. Log it and let the original propagate; with
            //    no original exception the restore failure itself escapes.
            try {
                $this->switchStoresMode($stores, SwitchMode::Normal);
            } catch (\Throwable $restoreFailure) {
                $this->logger->error('Failed to restore stores to normal mode after ingest', [
                    'exception' => $restoreFailure,
                    'ingestFailed' => $originalException instanceof \Throwable,
                ]);
                if (!$originalException instanceof \Throwable) {
                    throw $restoreFailure;
                }
            }
        }
    }

    /**
     * @param array<string, string> $keyValuePairs
     *
     * @throws IngestTooLargeException
     */
    private function assertPayloadWithinLimit(array $keyValuePairs): void
    {
        if ($this->maxIngestSize <= 0) {
            return;
        }

        $bytes = 0;
        foreach ($keyValuePairs as $key => $value) {
            // PHP coerces integer-like string keys ("12345", "0") to int
            // array keys (issue #322).
            $bytes += strlen((string) $key) + strlen($value);
        }

        if ($bytes > $this->maxIngestSize) {
            throw IngestTooLargeException::payloadSize($bytes, $this->maxIngestSize);
        }
    }

    /**
     * Switch all stores to the given mode.
     *
     * Every store's SwitchMode request is dispatched before any response is
     * awaited (at most $maxConcurrency requests in flight), so the pure
     * overhead of an ingest on a many-store cluster no longer scales
     * linearly with the store count (issue #295).
     *
     * Failure semantics match the previous sequential loop: a failure while
     * switching to import mode aborts on the first failing store (the
     * original exception type is preserved), while failures while restoring
     * normal mode are logged and never mask the outcome of the ingest.
     *
     * @param \CrazyGoat\Proto\Metapb\Store[] $stores
     * @throws \Throwable The first underlying failure when importing; the
     *                    exception type matches what the sequential loop
     *                    used to surface (GrpcException, InvalidStoreAddressException, ...)
     */
    private function switchStoresMode(array $stores, int $mode): void
    {
        $modeName = $mode === SwitchMode::Import ? 'import' : 'normal';
        $isImport = $mode === SwitchMode::Import;

        $calls = [];
        foreach ($stores as $store) {
            $address = $store->getAddress();
            if ($address === '') {
                $this->logger->warning('Skipping store with empty address for switch mode', [
                    'storeId' => $store->getId(),
                    'mode' => $modeName,
                ]);
                continue;
            }

            try {
                $this->regionResolver->validateStoreAddress($address, (int) $store->getId());
            } catch (\Throwable $e) {
                $this->logger->error('Failed to switch store to ' . $modeName . ' mode', [
                    'storeId' => $store->getId(),
                    'address' => $address,
                    'exception' => $e,
                ]);

                if ($isImport) {
                    // Import mode: abort before any RPC leaves the client,
                    // exactly like the sequential loop did.
                    throw $e;
                }

                continue;
            }

            $storeId = (int) $store->getId();
            $calls[$storeId] = fn(): GrpcFuture => $this->grpc->callAsync(
                $address,
                self::IMPORT_SST_SERVICE,
                'SwitchMode',
                $this->buildSwitchModeRequest($mode),
                SwitchModeResponse::class,
                $this->timeoutConfig->ingestTimeoutMs,
            );
        }

        if ($calls === []) {
            return;
        }

        try {
            $this->createBatchExecutor()->executeParallelCapped(
                $calls,
                $this->maxConcurrency,
                $this->timeoutConfig->batchDeadlineMs,
            );
        } catch (BatchPartialFailureException $e) {
            foreach ($e->getRegionErrors() as $storeId => $error) {
                $this->logger->error('Failed to switch store to ' . $modeName . ' mode', [
                    'storeId' => $storeId,
                    'exception' => $error,
                ]);
            }

            if ($isImport) {
                // Preserve the original exception type for import mode:
                // rethrow the first underlying error instead of the wrapper.
                // The executor only throws with a non-empty error map.
                $regionErrors = $e->getRegionErrors();
                $firstKey = array_key_first($regionErrors);
                if ($firstKey === null) {
                    return;
                }
                /** @var \CrazyGoat\TiKV\Client\Exception\TiKvException $firstError */
                $firstError = $regionErrors[$firstKey];

                throw $firstError;
            }
        }

        foreach (array_keys($calls) as $storeId) {
            if ($this->debugEnabled) {
                $this->logger->debug('Switched store to ' . $modeName . ' mode', [
                    'storeId' => $storeId,
                ]);
            }
        }
    }

    private function buildSwitchModeRequest(int $mode): SwitchModeRequest
    {
        $request = new SwitchModeRequest();
        $request->setMode($mode);

        return $request;
    }

    private function createBatchExecutor(): BatchAsyncExecutor
    {
        return new BatchAsyncExecutor($this->logger);
    }

    private function createRetryExecutor(): RetryExecutor
    {
        return new RetryExecutor(
            $this->maxBackoffMs,
            $this->serverBusyBudgetMs,
            $this->regionCache,
            $this->grpc,
            $this->regionResolver,
            $this->logger,
            deadlineMs: $this->retryDeadlineMs,
            metrics: $this->metrics,
            classifier: $this->retryClassifier,
            keyRedactor: $this->keyRedactor,
        );
    }

    /**
     * Group sorted keys by region using batch resolution. Only the keys are
     * copied; the values stay in the caller's map and are read lazily while
     * streaming (issue #297).
     *
     * @param array<string, string> $keyValuePairs
     * @return array<int, array{region: \CrazyGoat\TiKV\Client\Region\Dto\RegionInfo, keys: string[]}>
     */
    private function groupKeysByRegion(array $keyValuePairs): array
    {
        $keys = [];
        foreach ($keyValuePairs as $key => $_) {
            // PHP coerces integer-like string keys ("12345", "0") to int
            // array keys; string-cast before passing to the resolver and the
            // proto setter (issue #322).
            $keys[] = (string) $key;
        }

        $resolvedRegions = $this->regionResolver->batchResolveRegions($keys);

        $grouped = [];
        foreach ($keys as $key) {
            // Fails closed rather than skipping: ingest() returns void, so
            // dropping a key would report a successful bulk import that
            // never wrote it (issue #187).
            $region = RegionGrouper::resolvedRegion($resolvedRegions, $key, keyRedactor: $this->keyRedactor);

            $regionId = $region->regionId;
            $grouped[$regionId] ??= ['region' => $region, 'keys' => []];
            $grouped[$regionId]['keys'][] = $key;
        }

        return $grouped;
    }

    /**
     * Ingest one region group, retrying retryable region errors.
     *
     * The region is resolved inside the retried closure, so a `NotLeader`
     * switches to the hinted leader and an `EpochNotMatch` picks up the
     * refreshed region (and its new epoch) before the SST is rebuilt
     * (issue #197).
     *
     * A shrinking split is recovered here as well (issue #895): the keys
     * are sorted, so when the freshly resolved region no longer covers
     * the group's last key, the fitting prefix is ingested into it and
     * the remainder goes through this method recursively against its own
     * region — instead of re-sending an out-of-region SST until the retry
     * budget is exhausted. The containment guard below keeps that
     * recursion progressing even if a resolver ever returned a region
     * that does not contain the first key.
     *
     * @param string[] $keys
     * @param array<string, string> $keyValuePairs
     * @param int $lastResolvedRegionId Set to the region ID of the last
     *     resolution attempt, so a failure reports the region that actually
     *     rejected the SST rather than the grouping-time one
     * @param list<int> $appliedRegionIds Regions actually ingested so far,
     *     appended to immediately after each successful ingest — including
     *     a fitting prefix whose remainder then fails, so the partial
     *     failure report never loses an applied region (issue #895 review)
     *
     * @throws TiKvException
     */
    private function ingestRegionKeysWithRetry(
        RetryExecutor $executor,
        array $keys,
        array $keyValuePairs,
        ?int $ttl,
        string $columnFamily,
        int &$lastResolvedRegionId,
        array &$appliedRegionIds,
    ): void {
        $targetStoreId = null;

        $executor->execute(
            $keys[0],
            function () use (
                $executor,
                $keys,
                $keyValuePairs,
                $ttl,
                $columnFamily,
                &$targetStoreId,
                &$lastResolvedRegionId,
                &$appliedRegionIds,
            ): void {
                // Reset per attempt: a failure inside getRegionInfo() must
                // not report the previous attempt's store (issue #197).
                $targetStoreId = null;

                // Re-resolve on every attempt: a retry must use the region
                // that owns the key now, not the one that failed.
                $region = $this->regionResolver->getRegionInfo($keys[0]);
                $targetStoreId = $region->leaderStoreId;
                $lastResolvedRegionId = $region->regionId;

                // Containment guard (issue #895 review): a resolver that
                // returns a region not containing the first key would make
                // the split recursion below consume nothing and loop.
                // Fail closed instead: without an errorKind the classifier
                // treats this RegionException as fatal, so a contract
                // violation stops here rather than burning the budget.
                if (!KeyOrder::inRange($keys[0], $region->startKey, $region->endKey)) {
                    throw new RegionException('SST ingest', sprintf(
                        'Resolved region %d does not contain its first key %s',
                        $region->regionId,
                        $this->keyRedactor->redactKey($keys[0]),
                    ));
                }

                // Split shrink check (issue #895): keys are sorted, so the
                // keys this region still covers form a prefix; the last
                // key may sit outside after a split.
                $fittingKeys = [];
                $remainingKeys = [];
                foreach ($keys as $key) {
                    if ($region->endKey === '' || KeyOrder::lt($key, $region->endKey)) {
                        $fittingKeys[] = $key;
                    } else {
                        $remainingKeys[] = $key;
                    }
                }

                $this->ingestRegionKeys($region, $fittingKeys, $keyValuePairs, $ttl, $columnFamily);
                if (!in_array($region->regionId, $appliedRegionIds, true)) {
                    $appliedRegionIds[] = $region->regionId;
                }

                if ($remainingKeys === []) {
                    return;
                }

                // The remainder is a fresh group for its own region. A
                // failure here propagates through this closure, so the
                // outer execute() may retry the whole attempt (including
                // the fitting prefix, which re-ingests idempotently) —
                // the same re-run shape a retryable failure after a
                // partial write already had. The outer store attribution
                // is cleared while the remainder runs, so a remainder
                // failure is not recorded against this region's leader;
                // the recursive call attributes its own attempts.
                $targetStoreId = null;
                $this->ingestRegionKeysWithRetry(
                    $executor,
                    $remainingKeys,
                    $keyValuePairs,
                    $ttl,
                    $columnFamily,
                    $lastResolvedRegionId,
                    $appliedRegionIds,
                );
                $targetStoreId = $region->leaderStoreId;
            },
            targetStoreId: static function () use (&$targetStoreId): ?int {
                return $targetStoreId;
            },
        );
    }
    /**
     * Write the keys of a single region via SST Write RPC and ingest.
     *
     * The data chunks are yielded on demand from a generator, so at most one
     * chunk's `Pair` messages exist at a time instead of a full copy of the
     * payload (issue #297).
     *
     * @param string[] $keys
     * @param array<string, string> $keyValuePairs
     *
     * @throws GrpcException
     * @throws RegionException
     */
    private function ingestRegionKeys(
        \CrazyGoat\TiKV\Client\Region\Dto\RegionInfo $region,
        array $keys,
        array $keyValuePairs,
        ?int $ttl,
        string $columnFamily = '',
    ): void {
        $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

        // Build the SST metadata.
        $uuid = $this->generateUuid();
        $range = new Range();
        $range->setStart($keys[0]);
        $range->setEnd($keys[count($keys) - 1]);

        $regionEpoch = new \CrazyGoat\Proto\Metapb\RegionEpoch();
        $regionEpoch->setConfVer($region->epochConfVer);
        $regionEpoch->setVersion($region->epochVersion);

        $totalBytes = 0;
        foreach ($keys as $key) {
            $totalBytes += strlen($key) + strlen($keyValuePairs[$key]);
        }

        $sstMeta = new SSTMeta();
        $sstMeta->setUuid($uuid);
        $sstMeta->setRange($range);
        // An empty string means TiKV's default column family; the SST meta
        // still needs the explicit name (issue #718).
        $sstMeta->setCfName($columnFamily !== '' ? $columnFamily : 'default');
        $sstMeta->setRegionId($region->regionId);
        $sstMeta->setRegionEpoch($regionEpoch);
        $sstMeta->setEndKeyExclusive(false);
        $sstMeta->setTotalKvs(count($keys));
        $sstMeta->setTotalBytes($totalBytes);
        $sstMeta->setCrc32($this->computeCrc32($keys, $keyValuePairs));

        // First request: SST metadata. Subsequent requests are built as the
        // stream consumes the generator, one chunk at a time.
        $requests = $this->buildStreamingRequests($sstMeta, $keys, $keyValuePairs, $ttl);

        // Send via client-streaming RPC.
        /** @var RawWriteResponse $writeResponse */
        $writeResponse = $this->grpc->callStreaming(
            $address,
            self::IMPORT_SST_SERVICE,
            'RawWrite',
            $requests,
            RawWriteResponse::class,
            $this->timeoutConfig->ingestTimeoutMs,
        );

        // Check write response for errors (import_sstpb.Error has getStoreError()).
        $writeError = $writeResponse->getError();
        if ($writeError !== null) {
            $msg = $writeError->getMessage();
            $storeError = $writeError->getStoreError();
            if ($storeError !== null) {
                // Only the human-readable message: an errorpb.Error carries
                // raw key fields (KeyNotInRegion::key, ...), and a protobuf
                // object must never be dumped into a message that reaches the
                // log sink (issue #307, SEC-04).
                $msg .= ': ' . $storeError->getMessage();
            }
            throw new RegionException('SST Write', $msg);
        }

        // Get the resulting SST metas.
        $writtenMetas = $writeResponse->getMetas();
        if (count($writtenMetas) === 0) {
            throw new RegionException('SST Write', 'No SST metas returned from write');
        }

        // Ingest each SST. The server echoes the column family it wrote;
        // a mismatch means the file on the store is not the one this call
        // built. Refuse it here as a RegionException so the per-region
        // partial-failure aggregation keeps the applied-region list,
        // instead of letting the API V2 transformer reject the echoed
        // meta with a plain InvalidArgumentException after the write
        // already landed (issue #718).
        $expectedCf = $columnFamily !== '' ? $columnFamily : 'default';
        foreach ($writtenMetas as $writtenMeta) {
            $echoedCf = $writtenMeta->getCfName();
            if ($echoedCf !== '' && $echoedCf !== $expectedCf) {
                throw new RegionException('SST Write', sprintf(
                    'Server returned an SST meta for column family "%s", expected "%s"',
                    $echoedCf,
                    $expectedCf,
                ));
            }

            $this->ingestSst($address, $region, $writtenMeta);
        }
    }

    /**
     * Ingest a single SST file into a region.
     *
     * @throws GrpcException
     * @throws RegionException
     */
    private function ingestSst(
        string $address,
        \CrazyGoat\TiKV\Client\Region\Dto\RegionInfo $region,
        SSTMeta $sstMeta,
    ): void {
        $ingestRequest = new IngestRequest();
        $ingestRequest->setContext(RegionContextFactory::fromRegionInfo(
            $region,
            requestContext: $this->requestContext,
            resourceControl: $this->resourceControl,
        ));
        $ingestRequest->setSst($sstMeta);

        /** @var IngestResponse $ingestResponse */
        $ingestResponse = $this->grpc->call(
            $address,
            self::IMPORT_SST_SERVICE,
            'Ingest',
            $ingestRequest,
            IngestResponse::class,
            $this->timeoutConfig->ingestTimeoutMs,
        );

        // IngestResponse.error is errorpb.Error (standard region error).
        $error = $ingestResponse->getError();
        if ($error !== null) {
            throw RegionException::fromRegionError($error);
        }
    }

    /**
     * Generate a 16-byte UUID for SST identification.
     *
     * @return string 16-byte binary UUID
     */
    private function generateUuid(): string
    {
        return random_bytes(16);
    }

    /**
     * Build the RawWrite request stream lazily.
     *
     * The generator yields the metadata request first, then one data batch
     * per {@see self::INGEST_CHUNK_SIZE} keys or {@see self::INGEST_CHUNK_BYTES}
     * payload bytes, whichever comes first. Each chunk's `Pair` messages are
     * released as soon as the stream asks for the next request, so the payload
     * is not held as a full `Pair[]` array and a full request array at the
     * same time (issue #297).
     *
     * @param string[] $keys
     * @param array<string, string> $keyValuePairs
     * @return \Generator<int, RawWriteRequest>
     */
    private function buildStreamingRequests(
        SSTMeta $sstMeta,
        array $keys,
        array $keyValuePairs,
        ?int $ttl,
    ): \Generator {
        $metaRequest = new RawWriteRequest();
        $metaRequest->setMeta($sstMeta);
        yield $metaRequest;

        /** @var list<Pair> $pairs */
        $pairs = [];
        $chunkBytes = 0;
        foreach ($keys as $key) {
            $value = $keyValuePairs[$key];
            $entryBytes = strlen($key) + strlen($value);

            $chunkIsFull = count($pairs) >= self::INGEST_CHUNK_SIZE
                || $chunkBytes + $entryBytes > self::INGEST_CHUNK_BYTES;
            if ($pairs !== [] && $chunkIsFull) {
                yield $this->buildBatchRequest($pairs, $ttl);
                $pairs = [];
                $chunkBytes = 0;
            }

            $pair = new Pair();
            $pair->setKey($key);
            $pair->setValue($value);
            $pair->setOp(Pair\OP::Put);
            $pairs[] = $pair;
            $chunkBytes += $entryBytes;
        }

        if ($pairs !== []) {
            yield $this->buildBatchRequest($pairs, $ttl);
        }
    }

    /**
     * @param list<Pair> $pairs
     */
    private function buildBatchRequest(array $pairs, ?int $ttl): RawWriteRequest
    {
        $batch = new RawWriteBatch();
        $batch->setPairs($pairs);
        if ($ttl !== null && $ttl > 0) {
            $batch->setTtl($ttl);
        }

        $request = new RawWriteRequest();
        $request->setBatch($batch);

        return $request;
    }

    /**
     * Compute CRC32 checksum over the region's keys and values in order.
     *
     * `hash_final()` returns the digest as a hexadecimal string, so it must be
     * decoded with `hexdec()` before the cast: casting the hex string directly
     * truncates it at the first non-digit (or yields `0` when it starts with a
     * letter), which is not the CRC32 of anything (issue #196).
     *
     * The target TiKV version does not validate this field on the `RawWrite`
     * path: it builds the SST server-side, echoes the client-supplied
     * `SSTMeta` back (only `cf_name` is overridden) and `Ingest` checks only
     * the API version, not `crc32`, `total_kvs` or `total_bytes`. The true
     * checksum is still sent so that a TiKV version that starts validating it
     * receives a correct value instead of a truncated prefix.
     *
     * @param string[] $keys
     * @param array<string, string> $keyValuePairs
     */
    private function computeCrc32(array $keys, array $keyValuePairs): int
    {
        $ctx = hash_init('crc32b');
        foreach ($keys as $key) {
            hash_update($ctx, $key);
            hash_update($ctx, $keyValuePairs[$key]);
        }

        return (int) hexdec(hash_final($ctx));
    }
}
