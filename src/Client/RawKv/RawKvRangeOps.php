<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\RawKv;

use Closure;
use CrazyGoat\Proto\Kvrpcpb\ChecksumAlgorithm;
use CrazyGoat\Proto\Kvrpcpb\KeyRange;
use CrazyGoat\Proto\Kvrpcpb\RawChecksumRequest;
use CrazyGoat\Proto\Kvrpcpb\RawChecksumResponse;
use CrazyGoat\Proto\Kvrpcpb\RawDeleteRangeRequest;
use CrazyGoat\Proto\Kvrpcpb\RawDeleteRangeResponse;
use CrazyGoat\TiKV\Client\Batch\BatchAsyncExecutor;
use CrazyGoat\TiKV\Client\Batch\BatchCallId;
use CrazyGoat\TiKV\Client\Batch\CheckedGrpcFuture;
use CrazyGoat\TiKV\Client\Cache\RegionCacheInterface;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\SlowLog;
use CrazyGoat\TiKV\Client\Grpc\SlowLogConfig;
use CrazyGoat\TiKV\Client\Grpc\SlowLogOperation;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\Observability\MetricsInterface;
use CrazyGoat\TiKV\Client\Observability\NoOpMetrics;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionContextFactory;
use CrazyGoat\TiKV\Client\Region\RegionErrorHandler;
use CrazyGoat\TiKV\Client\Region\RegionRangeClipper;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\RegionScanBatch;
use CrazyGoat\TiKV\Client\Region\RequestContextOptions;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\Util\KeyOrder;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use Psr\Log\LoggerInterface;

final readonly class RawKvRangeOps
{
    private readonly KeyRedactorInterface $keyRedactor;

    public function __construct(
        private PdClientInterface $pdClient,
        private GrpcClientInterface $grpc,
        private RegionResolver $regionResolver,
        private RegionCacheInterface $regionCache,
        private TimeoutConfig $timeoutConfig,
        private int $maxBackoffMs,
        private int $serverBusyBudgetMs,
        private LoggerInterface $logger,
        private ?SlowLogConfig $slowLogConfig = null,
        private int $retryDeadlineMs = RetryExecutor::DEFAULT_RETRY_DEADLINE_MS,
        private int $maxConcurrency = BatchAsyncExecutor::DEFAULT_MAX_CONCURRENCY,
        private MetricsInterface $metrics = new NoOpMetrics(),
        /** Optional Context control fields applied to every request (issue #426). */
        private ?RequestContextOptions $requestContext = null,
        /** Resource-control metadata carried on every request (issue #427). */
        private ResourceControl $resourceControl = new ResourceControl(),
        /**
         * Client-level retry classifier (issue #719); null keeps the
         * built-in classification.
         *
         * @var (\Closure(TiKvException): \CrazyGoat\TiKV\Client\Retry\RetryVerdict)|null
         */
        private ?Closure $retryClassifier = null,
        ?KeyRedactorInterface $keyRedactor = null,
    ) {
        $this->keyRedactor = $keyRedactor ?? KeyRedactor::shared();
    }

    /**
     * Delete [startKey, endKey) across every region the range spans.
     *
     * Per-region RawDeleteRange requests are fanned out at the wire layer:
     * all sends inside a concurrency window are issued before any wait
     * begins, so server-side latencies overlap instead of accumulating.
     * At most {@see RawKvRangeOps::$maxConcurrency} requests are in flight at any
     * moment (issue #295).
     *
     * Failure semantics differ from a sequential loop: a region whose retry
     * budget is exhausted (or that returns a fatal region error) no longer
     * aborts at the first failing region but surfaces together with the
     * others as a
     * {@see \CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException}.
     * Retryable region errors carried on a response are retried per
     * sub-range inside the wait phase (issue #566), so a leader transfer — or
     * a split whose fresh region still covers the sub-range — recovers
     * transparently; a split that leaves the fresh region smaller than the
     * sub-range still fails closed via
     * {@see self::assertRegionCoversRange()}.
     * deleteRange is idempotent, so retrying the whole operation remains safe.
     *
     * Retries re-resolve the region per attempt (issue #190), so the
     * `scanRegions()` result is pre-populated into the region cache to keep
     * the first attempt a cache hit (no extra PD `getRegion` round trip).
     */
    public function deleteRange(string $startKey, string $endKey, string $columnFamily = ''): void
    {
        RegionRangeClipper::assertForwardRangeOrder($startKey, $endKey, 'deleteRange');

        if ($startKey === $endKey) {
            return;
        }

        // One range operation is one logical operation: every region shares
        // one retry budget (issue #223).
        $executor = $this->createRetryExecutor()->beginOperation();
        $segments = $this->scanAllSegmentsBounded($startKey, $endKey);

        $calls = [];
        /** @var array<int, BatchCallId> $labels */
        $labels = [];
        foreach ($segments as [$region, $rangeStart, $rangeEnd]) {
            $slot = count($calls);
            $calls[] = fn(): CheckedGrpcFuture => $this->deleteRangeWithRetry(
                $executor,
                $rangeStart,
                $rangeEnd,
                $columnFamily,
            );
            $labels[$slot] = new BatchCallId($region->regionId);
        }

        $this->createBatchExecutor()->executeParallelCapped(
            $calls,
            $this->maxConcurrency,
            $this->timeoutConfig->batchDeadlineMs,
            $labels,
        );
    }

    public function deletePrefix(string $prefix, string $columnFamily = ''): void
    {
        $this->deleteRange($prefix, RawKvSplitter::calculatePrefixEndKey($prefix), $columnFamily);
    }

    /**
     * Checksum [startKey, endKey) across every region the range spans and
     * merge the per-region CRC64-XOR results. Requests are fanned out with
     * the same bounded concurrency as {@see self::deleteRange()} (issue #295).
     *
     * Region errors carried on a response are retried per sub-range in the
     * wait phase (issue #566); only a fatal region error or an exhausted
     * retry budget surfaces, as a
     * {@see \CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException}.
     * checksum is idempotent, so retrying the whole operation remains safe.
     *
     * As in {@see self::deleteRange()}, the `scanRegions()` result is
     * pre-populated into the region cache so the per-attempt re-resolution
     * (issue #190) is a cache hit on the first try.
     *
     * RawChecksum has no column-family field: the RPC always reads the
     * default column family. Both `''` and the literal `'default'` are
     * accepted (they name the same CF); any other `$columnFamily` is
     * rejected instead of returning the default column family's checksum as
     * if it covered the configured one (issue #718).
     *
     * @throws InvalidArgumentException When `$columnFamily` is neither empty
     *     nor `'default'`
     * @throws \CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException
     *     When a region's retry budget is exhausted or it returns a fatal
     *     region error
     */
    public function checksum(string $startKey, string $endKey, string $columnFamily = ''): ChecksumResult
    {
        if ($columnFamily !== '' && $columnFamily !== 'default') {
            throw new InvalidArgumentException(sprintf(
                'RawChecksum has no column-family field, so checksumming "%s" is not '
                . 'supported; checksum() reads only the default column family',
                $columnFamily,
            ));
        }

        RegionRangeClipper::assertForwardRangeOrder($startKey, $endKey, 'checksum');

        // One range operation is one logical operation: every region shares
        // one retry budget (issue #223).
        $executor = $this->createRetryExecutor()->beginOperation();
        $segments = $this->scanAllSegmentsBounded($startKey, $endKey);

        $calls = [];
        /** @var array<int, BatchCallId> $labels */
        $labels = [];
        foreach ($segments as [$region, $rangeStart, $rangeEnd]) {
            $slot = count($calls);
            $calls[] = fn(): CheckedGrpcFuture => $this->checksumWithRetry(
                $executor,
                $rangeStart,
                $rangeEnd,
            );
            $labels[$slot] = new BatchCallId($region->regionId);
        }

        $responses = $this->createBatchExecutor()->executeParallelCapped(
            $calls,
            $this->maxConcurrency,
            $this->timeoutConfig->batchDeadlineMs,
            $labels,
        );

        $mergedChecksum = 0;
        $mergedTotalKvs = 0;
        $mergedTotalBytes = 0;

        foreach ($responses as $response) {
            assert($response instanceof RawChecksumResponse);
            $mergedChecksum ^= (int) $response->getChecksum();
            $mergedTotalKvs += (int) $response->getTotalKvs();
            $mergedTotalBytes += (int) $response->getTotalBytes();
        }

        return new ChecksumResult(
            checksum: $mergedChecksum,
            totalKvs: $mergedTotalKvs,
            totalBytes: $mergedTotalBytes,
        );
    }

    /**
     * Issue one RawDeleteRange send for a single clipped sub-range and
     * return an un-waited future so the batch executor can fan out all
     * regions' sends before awaiting any of them.
     *
     * The first attempt is dispatched eagerly (fan-out is preserved), while
     * the wait phase runs the whole dispatch+await cycle under the retry
     * executor. A region error carried on the response — not only a thrown
     * gRPC exception — is therefore retried per sub-range with cache
     * invalidation, leader switching and backoff (issue #566, mirroring the
     * #183 fix for the batch wrappers).
     *
     * The original clipped `[startKey, endKey)` bounds are intentionally kept
     * when the region is re-resolved (issue #190): after a split the fresh
     * region may no longer cover them. The request fails loudly in that case
     * ({@see self::assertRegionCoversRange()}) instead of sending it to the
     * smaller region; there is no split-continuation logic (tracked
     * separately). deleteRange would also be rejected by raftstore
     * (KeyNotInRegion), so refusing client-side is the same fail-closed
     * outcome, just clearer.
     */
    private function deleteRangeWithRetry(
        RetryExecutor $executor,
        string $startKey,
        string $endKey,
        string $columnFamily = '',
    ): CheckedGrpcFuture {
        $targetStoreId = null;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use ($startKey, $endKey, $columnFamily, &$targetStoreId): CheckedGrpcFuture {
                // Resolve the region on every attempt so retries pick up cache
                // invalidation and leader switching (issue #190).
                $region = $this->regionResolver->getRegionInfo($startKey);
                $this->assertRegionCoversRange($region, $startKey, $endKey);
                $targetStoreId = $region->leaderStoreId;
                $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

                $request = new RawDeleteRangeRequest();
                $request->setContext(RegionContextFactory::fromRegionInfo(
                    $region,
                    requestContext: $this->requestContext,
                    resourceControl: $this->resourceControl,
                ));
                $request->setStartKey($startKey);
                $request->setEndKey($endKey);
                if ($columnFamily !== '') {
                    $request->setCf($columnFamily);
                }

                $response = $this->grpc->callAsync(
                    $address,
                    'tikvpb.Tikv',
                    'RawDeleteRange',
                    $request,
                    RawDeleteRangeResponse::class,
                    $this->timeoutConfig->deleteRangeTimeoutMs,
                );

                return CheckedGrpcFuture::fromCallable(
                    fn(): RawDeleteRangeResponse => $this->measure(
                        SlowLogOperation::DeleteRange,
                        $startKey,
                        function () use ($response): RawDeleteRangeResponse {
                            /** @var RawDeleteRangeResponse $resolved */
                            $resolved = $response->wait();
                            RegionErrorHandler::check($resolved, keyRedactor: $this->keyRedactor);

                            $error = $resolved->getError();
                            if ($error !== '') {
                                throw new RegionException('RawDeleteRange', $error);
                            }

                            return $resolved;
                        },
                    ),
                    $response,
                );
            },
            $executor,
            $startKey,
            targetStoreId: static function () use (&$targetStoreId): ?int {
                return $targetStoreId;
            },
        );
    }

    /**
     * Issue one RawChecksum send for a single clipped sub-range and return
     * an un-waited future (fan-out pattern, see deleteRangeWithRetry()).
     *
     * Response-borne region errors are retried in the wait phase exactly as
     * in {@see self::deleteRangeWithRetry()} (issue #566): the first attempt
     * is dispatched eagerly, every retry re-resolves the region and runs
     * under the same retry executor.
     *
     * As in {@see self::deleteRangeWithRetry()}, the clipped bounds are kept
     * on re-resolution. A raw checksum read is silently clamped by the region
     * snapshot rather than rejected, so a region that shrank after
     * enumeration must be refused explicitly: otherwise a success response
     * covering only part of the sub-range would be XOR-merged into the result
     * as if complete.
     */
    private function checksumWithRetry(
        RetryExecutor $executor,
        string $startKey,
        string $endKey,
    ): CheckedGrpcFuture {
        $targetStoreId = null;

        return CheckedGrpcFuture::fromRetryableDispatch(
            function () use ($startKey, $endKey, &$targetStoreId): CheckedGrpcFuture {
                // Resolve the region on every attempt so retries pick up cache
                // invalidation and leader switching (issue #190).
                $region = $this->regionResolver->getRegionInfo($startKey);
                $this->assertRegionCoversRange($region, $startKey, $endKey);
                $targetStoreId = $region->leaderStoreId;
                $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

                $range = new KeyRange();
                $range->setStartKey($startKey);
                if ($endKey !== '') {
                    $range->setEndKey($endKey);
                }

                $request = new RawChecksumRequest();
                $request->setContext(RegionContextFactory::fromRegionInfo(
                    $region,
                    requestContext: $this->requestContext,
                    resourceControl: $this->resourceControl,
                ));
                $request->setAlgorithm(ChecksumAlgorithm::Crc64_Xor);
                $request->setRanges([$range]);

                $response = $this->grpc->callAsync(
                    $address,
                    'tikvpb.Tikv',
                    'RawChecksum',
                    $request,
                    RawChecksumResponse::class,
                    $this->timeoutConfig->checksumTimeoutMs,
                );

                return CheckedGrpcFuture::fromCallable(
                    fn(): RawChecksumResponse => $this->measure(
                        SlowLogOperation::Checksum,
                        $startKey,
                        function () use ($response): RawChecksumResponse {
                            /** @var RawChecksumResponse $resolved */
                            $resolved = $response->wait();
                            RegionErrorHandler::check($resolved, keyRedactor: $this->keyRedactor);

                            $error = $resolved->getError();
                            if ($error !== '') {
                                throw new RegionException('RawChecksum', $error);
                            }

                            return $resolved;
                        },
                    ),
                    $response,
                );
            },
            $executor,
            $startKey,
            targetStoreId: static function () use (&$targetStoreId): ?int {
                return $targetStoreId;
            },
        );
    }

    /**
     * Refuse to send a clipped sub-range when a region re-resolved inside a
     * retry no longer covers it (a post-enumeration split left the fresh
     * region smaller than `[startKey, endKey)`).
     *
     * The two raw paths are not equally safe with a stale upper bound: the
     * raftstore rejects a cross-region delete-range command with
     * `KeyNotInRegion`, but a raw checksum read is silently clamped to the
     * region snapshot, so a success response covering only part of the range
     * would be XOR-merged as if complete. Guard both. The check never fires
     * for a region whose end key equals the clipped sub-range end, or whose
     * end key is empty (unbounded).
     *
     * @throws TiKvException A non-retryable error (deliberately free of every
     *     classifier keyword) so the retry loop stops without replaying the
     *     stale sub-range.
     */
    private function assertRegionCoversRange(RegionInfo $region, string $startKey, string $endKey): void
    {
        if ($region->endKey === '') {
            return;
        }

        if ($endKey !== '' && KeyOrder::gte($region->endKey, $endKey)) {
            return;
        }

        throw new TiKvException(sprintf(
            'Region %d shrank to an upper bound of %s after enumeration and no '
            . 'longer covers the clipped sub-range starting at key %s; refusing '
            . 'a partial operation',
            $region->regionId,
            $this->keyRedactor->redactKey($region->endKey),
            $this->keyRedactor->redactKey($startKey),
        ));
    }

    /**
     * Every clipped segment intersecting [startKey, endKey), fetched from
     * PD in bounded batches (RegionScanBatch::MAX_REGIONS per call)
     * instead of one unbounded scanRegions(..., 0) (issue #671). Each
     * batch is clipped at its own cursor, so a region a merge produced
     * between two batches (starting below the cursor) is read only from
     * the cursor on — never twice, and never through a doctored
     * RegionInfo copy. Regions are pre-populated into the cache so the
     * per-attempt re-resolution (issue #190) is a cache hit first try.
     *
     * @return list<array{RegionInfo, string, string}>
     */
    private function scanAllSegmentsBounded(string $startKey, string $endKey): array
    {
        $clipper = new RegionRangeClipper();
        $segments = [];
        $cursor = $startKey;

        while (true) {
            $batch = array_values($this->pdClient->scanRegions($cursor, $endKey, RegionScanBatch::MAX_REGIONS));
            if ($batch === []) {
                break;
            }

            foreach ($batch as $region) {
                $this->regionCache->put($region);
            }
            foreach ($clipper->clipForward($batch, $cursor, $endKey) as $segment) {
                $segments[] = $segment;
            }

            $lastEndKey = $batch[count($batch) - 1]->endKey;
            if ($lastEndKey === '') {
                break;
            }
            if (KeyOrder::lte($lastEndKey, $cursor)) {
                // No forward progress: continuing would re-ask PD for the
                // same page forever, and stopping would silently report
                // incomplete coverage as complete, so fail loudly.
                throw new TiKvException(sprintf(
                    'PD ScanRegions made no progress at cursor %s (last region ends at %s)',
                    $this->keyRedactor->redactKey($cursor),
                    $this->keyRedactor->redactKey($lastEndKey),
                ));
            }
            if (count($batch) < RegionScanBatch::MAX_REGIONS) {
                break;
            }
            if ($endKey !== '' && KeyOrder::gte($lastEndKey, $endKey)) {
                break;
            }
            $cursor = $lastEndKey;
        }

        return $segments;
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
     * Measure the execution time of a callable and log a warning if it
     * exceeds the configured threshold for the given operation type.
     *
     * @template T
     * @param callable(): T $fn
     * @return T
     */
    private function measure(SlowLogOperation $operation, string $key, callable $fn): mixed
    {
        return SlowLog::measure($this->slowLogConfig, $this->logger, $operation, $key, $fn, keyRedactor: $this->keyRedactor);
    }

    private function createBatchExecutor(): BatchAsyncExecutor
    {
        return new BatchAsyncExecutor($this->logger);
    }
}
