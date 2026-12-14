<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Batch;

use Closure;
use CrazyGoat\Proto\Kvrpcpb\RawBatchGetResponse;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Region\RegionErrorHandler;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\Retry\RetryVerdict;
use Google\Protobuf\Internal\Message;
use Throwable;

/**
 * Lazy region-error-checking wrapper for the dispatch phase of a batch
 * operation.
 *
 * Four construction modes are supported:
 *
 *   1. {@see self::fromGrpcFuture()}: wrap an un-waited {@see GrpcFuture}.
 *      `waitForExecutor()` performs the underlying wait + a region-error
 *      check on the resolved protobuf message. The wrapper itself does not
 *      touch the gRPC channel during dispatch, which is the property that
 *      makes true client-side fan-out possible: the per-region callables
 *      can issue every send before any wait begins.
 *
 *   2. {@see self::fromBatchGetFuture()}: wrap an un-waited {@see GrpcFuture}
 *      for a `RawBatchGetResponse`. `waitForExecutor()` waits, checks the
 *      region error and resolves to the collected `array<array-key, ?string>`
 *      key => value map, so the per-pair error check and the value
 *      collection share one traversal (#303).
 *
 *   3. {@see self::fromCallable()}: wrap a callable that already has run
 *      (or will run) arbitrary work and returns a resolved protobuf
 *      message. This is used by the multi-region split/merge path inside
 *      {@see \CrazyGoat\TiKV\Client\RawKv\RawKvBatch}, which issues sends
 *      for every sub-region up-front and then merges their responses
 *      during the wait phase.
 *
 *   4. {@see self::fromRetryableDispatch()}: combine both — issue the first
 *      attempt eagerly during dispatch, then run the whole dispatch+wait
 *      cycle under a {@see RetryExecutor} during the wait phase so a region
 *      error carried on the response is retried per region (#183).
 *
 * The executor never sees a raw protobuf response without first
 * running {@see RegionErrorHandler::check()} on it (a batch get resolves to
 * the already-checked, collected map instead).
 */
final readonly class CheckedGrpcFuture
{
    /**
     * @param callable(): mixed $waiter         Resolves the future to its
     *                                          result (a protobuf message,
     *                                          an aggregated value for the
     *                                          batchScan fan-out, or the
     *                                          collected key => value map
     *                                          for a batch get)
     * @param list<GrpcFuture>   $inners
     * @param null|callable(): list<GrpcFuture> $innersProvider Live inner
     *        futures for a retryable dispatch (issue #655): consulted on
     *        every access so cancel/isCompleted follow the current attempt.
     * @param null|object $doneState Shared flag object with a public bool
     *        $done, flipped when the waiter ran (synthetic futures have no
     *        inner future to ask, issue #655).
     */
    private function __construct(
        private array $inners,
        private mixed $innersProvider,
        private mixed $waiter,
        private mixed $doneState = null,
    ) {}

    /**
     * Wrap a real, un-waited gRPC future. The wrapper waits on it and runs
     * {@see RegionErrorHandler::check()} on the resolved response.
     */
    public static function fromGrpcFuture(GrpcFuture $future, ?KeyRedactorInterface $keyRedactor = null): self
    {
        return new self(
            inners: [$future],
            innersProvider: null,
            waiter: static function () use ($future, $keyRedactor): Message {
                $response = $future->wait();
                RegionErrorHandler::check($response, keyRedactor: $keyRedactor);
                return $response;
            },
        );
    }

    /**
     * Wrap an un-waited gRPC future for a RawBatchGet response.
     *
     * The waiter checks the response and collects its pairs into a
     * key => value map in a single traversal (issue #303), so
     * RawKvBatch::batchGet() does not have to walk the repeated field a
     * second time. The region error is still checked first, inside the
     * per-region retry wrapper, so the exception surface is unchanged: on
     * the unary path a per-pair KeyError is still wrapped in
     * {@see \CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException} by
     * BatchAsyncExecutor.
     *
     * The future resolves to `array<array-key, ?string>`, not to the raw
     * message.
     */
    public static function fromBatchGetFuture(GrpcFuture $future, ?KeyRedactorInterface $keyRedactor = null): self
    {
        return new self(
            inners: [$future],
            innersProvider: null,
            waiter: static function () use ($future, $keyRedactor): array {
                $response = $future->wait();
                assert($response instanceof RawBatchGetResponse);

                return RegionErrorHandler::checkAndCollectBatchGet($response, keyRedactor: $keyRedactor);
            },
        );
    }

    /**
     * Wrap a callable that, on first invocation, returns the resolved
     * result. Most often this is a protobuf Message; the batchScan fan-out
     * (issue #295) instead aggregates several sub-futures into the final
     * plain-PHP row array during the wait, so any fully-resolved value is
     * accepted — the executor passes it through untouched.
     *
     * The underlying in-flight futures can be supplied when the callable
     * decorates one real gRPC send (e.g. the slow-log timing wrapper) or
     * merges several sends (the multi-region re-split waiters). Keeping them
     * reachable restores `cancel()` / `isCompleted()` semantics instead of
     * degrading the wrapper to a synthetic future that `cancelAll()` cannot
     * reach (issue #655). Backward compatible: existing one-argument call
     * sites keep the synthetic behaviour — they just no longer report
     * `isCompleted() === true` while their waiter has not run.
     *
     * @param callable(): mixed $waiter
     * @param GrpcFuture|list<GrpcFuture>|null|(Closure(): list<GrpcFuture>) $inner
     *        Underlying future(s) for cancel/isCompleted: a future, a list,
     *        a live provider (for wrappers around a retryable dispatch,
     *        whose current attempt's futures change — issue #655 review),
     *        or null when the callable is synthetic.
     */
    public static function fromCallable(callable $waiter, GrpcFuture|array|Closure|null $inner = null): self
    {
        $done = new class {
            public bool $done = false;
        };
        $run = Closure::fromCallable($waiter);

        return new self(
            inners: $inner instanceof GrpcFuture ? [$inner] : (is_array($inner) ? $inner : []),
            innersProvider: $inner instanceof Closure ? $inner : null,
            waiter: static function () use ($run, $done): mixed {
                try {
                    return $run();
                } finally {
                    $done->done = true;
                }
            },
            doneState: $done,
        );
    }

    /**
     * Build a future whose wait retries the whole dispatch+await cycle
     * through $retryExecutor, preserving client-side fan-out: the first
     * attempt is dispatched eagerly (at construction, i.e. during the
     * executor's dispatch phase) and returned as a future; only the wait
     * phase runs the retry loop.
     *
     * The first attempt is issued once, eagerly, so the executor's dispatch
     * phase still stamps every region's send before any wait begins. Its
     * region error (or the dispatch error itself) is fed into
     * $retryExecutor so classification, NotLeader leader-switching, cache
     * invalidation and backoff all run; every retry re-invokes $dispatch()
     * to resolve the region afresh.
     *
     * @param callable(): self $dispatch Issues exactly one fresh attempt
     *        (re-resolving the region) and returns its checked future.
     * @param (callable(TiKvException): RetryVerdict)|null $classifier Optional
     *        retry classifier forwarded to the executor (issue #291): the TxnKv
     *        prewrite/commit paths rely on a caller-provided classifier for
     *        TxnRetryableException — without it the default classification
     *        treats them as fatal. See {@see RetryVerdict} (issue #534).
     * @param (callable(): ?int)|null $targetStoreId Provider of the store the
     *        failed attempt was addressed to (replica reads). Forwarded to
     *        {@see RetryExecutor::execute()} so a transport failure closes
     *        and invalidates the follower's address, not the leader's
     *        (issue #247).
     */
    public static function fromRetryableDispatch(
        callable $dispatch,
        RetryExecutor $retryExecutor,
        string $key,
        ?callable $classifier = null,
        ?callable $targetStoreId = null,
    ): self {
        $first = null;
        $eagerError = null;

        try {
            $first = $dispatch();
        } catch (TiKvException $e) {
            // Defer the dispatch failure to the wait phase so RetryExecutor
            // can classify it, switch leaders / invalidate the cache and
            // apply backoff instead of failing the whole batch.
            $eagerError = $e;
        }

        // The carried futures follow the current attempt (issue #655):
        // the holder is replaced on every dispatch, so cancel() reaches
        // the attempt actually in flight, not the eager first one.
        $holder = new class {
            /** @var list<GrpcFuture> */
            public array $inners = [];
            public bool $done = false;
        };
        if ($first instanceof self) {
            $holder->inners = $first->inners();
        }

        $firstDispatchPending = true;

        $operation = static function () use (
            &$firstDispatchPending,
            $dispatch,
            $first,
            $eagerError,
            $holder,
        ): mixed {
            if (!$firstDispatchPending) {
                $attempt = $dispatch();
                // Cancel the previous attempt's still-in-flight sends
                // before dropping them: a multi-send attempt that failed
                // on a sibling can leave sends running that the holder
                // swap would otherwise orphan until their deadlines
                // (issue #655 review).
                foreach ($holder->inners as $previous) {
                    if (!$previous->isCompleted()) {
                        $previous->cancel();
                    }
                }
                $holder->inners = $attempt->inners();
                return $attempt->waitForExecutor();
            }
            $firstDispatchPending = false;

            if ($eagerError instanceof TiKvException) {
                throw $eagerError;
            }

            // $dispatch() is typed `callable(): self`; if it threw, the
            // TiKvException above rethrows, so $first is the eager future.
            return $first->waitForExecutor();
        };

        return new self(
            inners: [],
            innersProvider: static fn(): array => $holder->inners,
            waiter: static function () use (
                $retryExecutor,
                $key,
                $operation,
                $classifier,
                $targetStoreId,
                $holder,
            ): mixed {
                try {
                    return $retryExecutor->execute(
                        $key,
                        $operation,
                        $classifier,
                        $targetStoreId,
                    );
                } finally {
                    $holder->done = true;
                }
            },
            doneState: $holder,
        );
    }

    /**
     * First underlying gRPC future, when one is carried. Kept for callers
     * that decorate a single send; multi-send wrappers use
     * {@see self::inners()}.
     */
    public function inner(): ?GrpcFuture
    {
        $inners = $this->inners();
        return $inners[0] ?? null;
    }

    /**
     * Every underlying in-flight gRPC future this wrapper currently carries
     * (for a retryable dispatch: the current attempt's). Empty for a purely
     * synthetic waiter.
     *
     * @return list<GrpcFuture>
     */
    public function inners(): array
    {
        if ($this->innersProvider instanceof Closure) {
            return ($this->innersProvider)();
        }
        return $this->inners;
    }

    /**
     * Resolve the future. Returns the underlying protobuf message for real
     * RPCs, or whatever aggregated result the waiter produced for synthetic
     * futures (the batchScan fan-out aggregates its segments into a plain
     * row array, see RawKvScanner::scanRangeAsync()).
     *
     * @throws TiKvException If either the underlying RPC fails or the
     *                       resolved response carries a region/key error.
     */
    public function waitForExecutor(): mixed
    {
        return ($this->waiter)();
    }

    public function isCompleted(): bool
    {
        // A waiter that already ran is done, even when sends it chose not
        // to await (early limit break, sibling failure) are still in
        // flight — those remain reachable through cancel().
        if (is_object($this->doneState) && ($this->doneState->done ?? false)) {
            return true;
        }
        $inners = $this->inners();
        if ($inners === []) {
            // A synthetic waiter that has not run yet is not completed:
            // reporting true here used to tell duplicate-cancellation
            // guards that work still doing I/O was already done (#655).
            // Once the waiter ran (successfully or not) it is done.
            $state = $this->doneState;

            return is_object($state) && property_exists($state, 'done') && $state->done === true;
        }
        foreach ($inners as $inner) {
            if (!$inner->isCompleted()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Cancel every still-in-flight underlying gRPC future. Best-effort:
     * never throws.
     */
    public function cancel(): void
    {
        $state = $this->doneState;
        if (is_object($state) && property_exists($state, 'done')) {
            $state->done = true;
        }
        foreach ($this->inners() as $inner) {
            try {
                if (!$inner->isCompleted()) {
                    $inner->cancel();
                }
            } catch (Throwable) {
                // Best-effort by contract: cancellation during shutdown
                // must never mask the failure that triggered it.
            }
        }
    }
}
