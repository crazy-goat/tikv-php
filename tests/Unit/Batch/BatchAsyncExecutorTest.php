<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Batch;

use CrazyGoat\Proto\Kvrpcpb\RawGetResponse;
use CrazyGoat\TiKV\Client\Batch\BatchAsyncExecutor;
use CrazyGoat\TiKV\Client\Batch\CheckedGrpcFuture;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Exception\BatchDeadlineExceededException;
use CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Tests\Unit\Grpc\GrpcExtensionGate;
use Google\Protobuf\Internal\Message;
use Grpc\Call;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class BatchAsyncExecutorTest extends TestCase
{
    use GrpcExtensionGate;

    public function testExecuteParallelWithSuccessfulCalls(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $calls = [
            1 => fn(): string => 'result1',
            2 => fn(): string => 'result2',
        ];

        $results = $executor->executeParallel($calls);

        $this->assertSame([1 => 'result1', 2 => 'result2'], $results);
    }

    public function testExecuteParallelWithPartialFailure(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $calls = [
            1 => fn(): string => 'result1',
            2 => fn(): never => throw new TiKvException('Region 2 failed'),
        ];

        $this->expectException(BatchPartialFailureException::class);
        $this->expectExceptionMessage('Batch operation partially failed: 1 of 2 regions failed');

        $executor->executeParallel($calls);
    }

    public function testExecuteParallelFailureCarriesSuccessfulPartialResults(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());
        $calls = [
            1 => fn(): string => 'region-1',
            2 => fn(): never => throw new TiKvException('region-2 failed'),
            3 => fn(): string => 'region-3',
        ];

        try {
            $executor->executeParallel($calls);
            $this->fail('Expected BatchPartialFailureException');
        } catch (BatchPartialFailureException $e) {
            $this->assertSame([1 => 'region-1', 3 => 'region-3'], $e->getPartialResults());
            $this->assertSame([2], array_keys($e->getRegionErrors()));
        }
    }

    public function testExecuteParallelWithAllFailure(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $calls = [
            1 => fn(): never => throw new TiKvException('Region 1 failed'),
            2 => fn(): never => throw new TiKvException('Region 2 failed'),
        ];

        try {
            $executor->executeParallel($calls);
            $this->fail('Expected exception');
        } catch (BatchPartialFailureException $e) {
            $this->assertCount(2, $e->getRegionErrors());
            $this->assertSame(2, $e->getTotalRegions());
        }
    }

    public function testExecuteParallelRetainsPartialResultsAndWaitsForAllCallsOnFailure(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        $okCall = $this->createMock(Call::class);
        $okResponse = new RawGetResponse();
        $okResponse->setValue('ok');
        $okCall->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $okResponse->serializeToString(),
            ]);

        $failingCall = $this->createMock(Call::class);
        $failingCall->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 2, 'details' => 'Unavailable'],
            ]);

        $pendingCall = $this->createMock(Call::class);
        $pendingResponse = new RawGetResponse();
        $pendingResponse->setValue('also-ok');
        $pendingCall->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $pendingResponse->serializeToString(),
            ]);
        $pendingCall->expects($this->never())
            ->method('cancel');

        $calls = [
            1 => fn(): GrpcFuture => new GrpcFuture($okCall, RawGetResponse::class),
            2 => fn(): GrpcFuture => new GrpcFuture($failingCall, RawGetResponse::class),
            3 => fn(): GrpcFuture => new GrpcFuture($pendingCall, RawGetResponse::class),
        ];

        try {
            $executor->executeParallel($calls);
            $this->fail('Expected exception');
        } catch (BatchPartialFailureException $e) {
            $this->assertCount(1, $e->getRegionErrors());
            $this->assertSame(3, $e->getTotalRegions());
            $partialResults = $e->getPartialResults();
            $this->assertInstanceOf(RawGetResponse::class, $partialResults[1]);
            $this->assertInstanceOf(RawGetResponse::class, $partialResults[3]);
            $this->assertSame('ok', $partialResults[1]->getValue());
            $this->assertSame('also-ok', $partialResults[3]->getValue());
            $this->assertStringContainsString('1 of 3', $e->getMessage());
        }
    }

    public function testExecuteParallelDoesNotCancelOnHappyPath(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        $okCall = $this->createMock(Call::class);
        $okResponse = new RawGetResponse();
        $okResponse->setValue('ok');
        $okCall->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $okResponse->serializeToString(),
            ]);
        $okCall->expects($this->never())
            ->method('cancel');

        $calls = [
            1 => fn(): GrpcFuture => new GrpcFuture($okCall, RawGetResponse::class),
            2 => fn(): string => 'plain',
        ];

        $results = $executor->executeParallel($calls);

        $this->assertCount(2, $results);
    }

    /**
     * Issue #656: a non-TiKv throwable from a dispatch callable cancels
     * the futures already dispatched before it propagates — the dispatch
     * phase must behave like the wait phase's Throwable escape.
     */
    public function testDispatchPhaseNonTiKvThrowableCancelsDispatchedFutures(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $cancels = 0;
        $inFlight = GrpcFuture::fromWaiter(
            static fn(): RawGetResponse => new RawGetResponse(),
            static function () use (&$cancels): void {
                $cancels++;
            },
        );

        $calls = [
            1 => static fn(): GrpcFuture => $inFlight,
            2 => static function (): never {
                throw new \TypeError('malformed request');
            },
            3 => static fn(): string => 'never reached',
        ];

        try {
            $executor->executeParallel($calls);
            $this->fail('Expected the TypeError to propagate');
        } catch (\Throwable $e) {
            $this->assertInstanceOf(\TypeError::class, $e);
            $this->assertSame('malformed request', $e->getMessage());
        }

        $this->assertSame(1, $cancels, 'the already-dispatched future must be cancelled exactly once');
    }
    // ========================================================================
    // Mixed dispatch-phase and wait-phase failures
    // ========================================================================

    public function testExecuteParallelWithMixedDispatchAndWaitFailures(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        // Region 1: dispatch-phase failure (callable throws)
        // Region 2: wait-phase failure (future returns error status)
        // Region 3: success (future returns OK)

        $okCall = $this->createMock(Call::class);
        $okResponse = new RawGetResponse();
        $okResponse->setValue('region-3-ok');
        $okCall->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $okResponse->serializeToString(),
            ]);

        $failingCall = $this->createMock(Call::class);
        $failingCall->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 2, 'details' => 'Unavailable'],
            ]);

        $calls = [
            1 => fn(): never => throw new TiKvException('dispatch failure'),
            2 => fn(): GrpcFuture => new GrpcFuture($failingCall, RawGetResponse::class),
            3 => fn(): GrpcFuture => new GrpcFuture($okCall, RawGetResponse::class),
        ];

        try {
            $executor->executeParallel($calls);
            $this->fail('Expected BatchPartialFailureException');
        } catch (BatchPartialFailureException $e) {
            $errors = $e->getRegionErrors();
            $this->assertCount(2, $errors);
            $this->assertArrayHasKey(1, $errors);
            $this->assertArrayHasKey(2, $errors);
            $this->assertStringContainsString('dispatch failure', $errors[1]->getMessage());
            $this->assertStringContainsString('Unavailable', $errors[2]->getMessage());
            $this->assertSame(3, $e->getTotalRegions());
            $this->assertInstanceOf(RawGetResponse::class, $e->getPartialResults()[3]);
            $this->assertSame('region-3-ok', $e->getPartialResults()[3]->getValue());
            $this->assertStringContainsString('2 of 3', $e->getMessage());
        }
    }

    /**
     * Issue #655: driving a failing batch through the executor cancels
     * the in-flight futures a synthetic checked future carries — each
     * exactly once — instead of leaving them to their deadlines.
     */
    public function testFailingBatchCancelsSyntheticFutureInnersExactlyOnce(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        /** @var array<string, int> $cancels */
        $cancels = [];
        $makeInner = static function (string $name) use (&$cancels): GrpcFuture {
            return GrpcFuture::fromWaiter(
                static fn(): RawGetResponse => new RawGetResponse(),
                static function () use (&$cancels, $name): void {
                    $cancels[$name] = ($cancels[$name] ?? 0) + 1;
                },
            );
        };

        $calls = [
            1 => static fn(): CheckedGrpcFuture => CheckedGrpcFuture::fromCallable(
                static function (): never {
                    throw new TiKvException('slot one failed');
                },
            ),
            2 => static fn(): CheckedGrpcFuture => CheckedGrpcFuture::fromCallable(
                static fn(): RawGetResponse => new RawGetResponse(),
                [$makeInner('a'), $makeInner('b')],
            ),
        ];

        try {
            $executor->executeParallel($calls);
            $this->fail('Expected BatchPartialFailureException');
        } catch (BatchPartialFailureException) {
        }

        $this->assertSame(['a' => 1, 'b' => 1], $cancels);
    }
    public function testExecuteParallelWithAllWaitPhaseFailures(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        $failingCall1 = $this->createMock(Call::class);
        $failingCall1->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 2, 'details' => 'Unavailable'],
            ]);

        $failingCall2 = $this->createMock(Call::class);
        $failingCall2->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 2, 'details' => 'Unavailable'],
            ]);

        $calls = [
            1 => fn(): GrpcFuture => new GrpcFuture($failingCall1, RawGetResponse::class),
            2 => fn(): GrpcFuture => new GrpcFuture($failingCall2, RawGetResponse::class),
        ];

        try {
            $executor->executeParallel($calls);
            $this->fail('Expected BatchPartialFailureException');
        } catch (BatchPartialFailureException $e) {
            $errors = $e->getRegionErrors();
            $this->assertCount(2, $errors);
            $this->assertArrayHasKey(1, $errors);
            $this->assertArrayHasKey(2, $errors);
            $this->assertStringContainsString('Unavailable', $errors[1]->getMessage());
            $this->assertStringContainsString('Unavailable', $errors[2]->getMessage());
            $this->assertSame(2, $e->getTotalRegions());
        }
    }

    // ========================================================================
    // Fan-out semantics: ensure dispatch happens before any wait begins
    // ========================================================================

    /**
     * Verify the dispatch-phase contract: every callable is invoked exactly
     * once, before any callable's value is awaited. This is the property
     * that gives client-side fan-out (multiple gRPC sends in flight before
     * any wait blocks).
     */
    public function testDispatchPhaseRunsAllCallablesBeforeAnyWait(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $dispatchOrder = [];

        $calls = [
            1 => function () use (&$dispatchOrder): string {
                $dispatchOrder[] = 1;
                return 'a';
            },
            2 => function () use (&$dispatchOrder): string {
                $dispatchOrder[] = 2;
                return 'b';
            },
            3 => function () use (&$dispatchOrder): string {
                $dispatchOrder[] = 3;
                return 'c';
            },
        ];

        // Promote dispatch completions to a wait signal recorded as soon
        // as the executor really begins awaiting. Direct values mean the
        // wait phase is synchronous; this test asserts dispatch order is
        // [1, 2, 3] — i.e. every callable ran before any value returned.
        $results = $executor->executeParallel($calls);

        $this->assertSame([1, 2, 3], $dispatchOrder);
        $this->assertSame(['a', 'b', 'c'], array_values($results));
    }

    public function testAwaitValueFlatForGrpcFuture(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        $response = new RawGetResponse();
        $response->setValue('v');

        $call = $this->createMock(Call::class);
        $call->expects($this->any())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $response->serializeToString(),
            ]);

        $calls = [
            42 => fn(): GrpcFuture => new GrpcFuture($call, RawGetResponse::class),
        ];

        $results = $executor->executeParallel($calls);

        $this->assertCount(1, $results);
        $this->assertInstanceOf(RawGetResponse::class, $results[42]);
        $this->assertSame('v', $results[42]->getValue());
    }

    public function testAwaitValueFlatForCheckedGrpcFuture(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        $response = new RawGetResponse();
        $response->setValue('checked');

        $call = $this->createMock(Call::class);
        $call->expects($this->any())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $response->serializeToString(),
            ]);

        $calls = [
            7 => fn(): CheckedGrpcFuture => CheckedGrpcFuture::fromGrpcFuture(
                new GrpcFuture($call, RawGetResponse::class),
            ),
        ];

        $results = $executor->executeParallel($calls);

        $this->assertCount(1, $results);
        $this->assertInstanceOf(RawGetResponse::class, $results[7]);
        $this->assertSame('checked', $results[7]->getValue());
    }

    public function testCheckedGrpcFutureRegionErrorSurfacesAsPartialFailure(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        // Build a response that carries a region error. CheckedGrpcFuture
        // turns this into a TiKvException at the executor boundary.
        $response = new RawGetResponse();
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('region not available in fixture');
        $response->setRegionError($regionError);

        $call = $this->createMock(Call::class);
        $call->expects($this->any())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $response->serializeToString(),
            ]);

        $calls = [
            9 => fn(): CheckedGrpcFuture => CheckedGrpcFuture::fromGrpcFuture(
                new GrpcFuture($call, RawGetResponse::class),
            ),
        ];

        $this->expectException(BatchPartialFailureException::class);
        $executor->executeParallel($calls);
    }

    // ========================================================================
    // Deadline semantics
    // ========================================================================

    public function testZeroDeadlineIsDisabled(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $calls = [
            1 => fn(): string => 'a',
            2 => fn(): string => 'b',
        ];

        // 0 ms = deadline disabled, must not throw regardless of work done.
        $results = $executor->executeParallel($calls, deadlineMs: 0);

        $this->assertSame([1 => 'a', 2 => 'b'], $results);
    }

    public function testDeadlineExceededDuringDispatchCancelsDispatchedFutures(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        $call = $this->createMock(Call::class);
        $call->expects($this->never())
            ->method('startBatch'); // We never reach send for the second callable
        $call->expects($this->once())
            ->method('cancel');

        // A callable that "costs" some time during dispatch, simulating the
        // reality where region resolution or request building isn't free.
        $slowDispatchCallable = function () use ($call): GrpcFuture {
            usleep(20_000); // 20 ms of work
            return new GrpcFuture($call, RawGetResponse::class);
        };

        $calls = [
            1 => $slowDispatchCallable,
            2 => fn(): string => 'never reached',
        ];

        $this->expectException(BatchDeadlineExceededException::class);
        try {
            $executor->executeParallel($calls, deadlineMs: 10);
        } catch (BatchDeadlineExceededException $e) {
            $this->assertSame(10, $e->getDeadlineMs());
            $this->assertGreaterThanOrEqual(10, $e->getElapsedMs());
            $this->assertArrayHasKey('pendingRegions', $e->getContext());
            /** @var array<int, int> $pending */
            $pending = $e->getContext()['pendingRegions'];
            $this->assertContains(2, array_values($pending));
            throw $e;
        }
    }

    public function testDeadlineExceededDuringWaitCancelsRemainingFutures(): void
    {
        $this->requireGrpcExtension();
        $executor = new BatchAsyncExecutor(new NullLogger());

        $slowCall = $this->createMock(Call::class);
        $slowCall->expects($this->any())
            ->method('startBatch')
            ->willReturnCallback(function (): array {
                // Simulate a slow RPC.
                usleep(50_000);
                return ['status' => ['code' => 0, 'details' => 'OK']];
            });

        $pendingCall = $this->createMock(Call::class);
        $pendingCall->expects($this->never())
            ->method('startBatch');
        $pendingCall->expects($this->once())
            ->method('cancel');

        $calls = [
            1 => fn(): GrpcFuture => new GrpcFuture($slowCall, RawGetResponse::class),
            2 => fn(): GrpcFuture => new GrpcFuture($pendingCall, RawGetResponse::class),
        ];

        $this->expectException(BatchDeadlineExceededException::class);
        $executor->executeParallel($calls, deadlineMs: 10);
    }

    /**
     * The capped/windowed executor must thread the deadline into every
     * window (issue #185 row 6): with maxConcurrency 1 each callable is its
     * own window, so the slow first dispatch exhausts the deadline and the
     * second window must throw. Uses only plain-value callables, so it runs
     * without ext-grpc.
     */
    public function testDeadlineExceededThroughExecuteParallelCapped(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $calls = [
            1 => function (): int {
                usleep(20_000); // 20 ms of dispatch work

                return 1;
            },
            2 => fn(): int => 2,
        ];

        $this->expectException(BatchDeadlineExceededException::class);
        $executor->executeParallelCapped($calls, maxConcurrency: 1, deadlineMs: 10);
    }

    /**
     * The budget is shared by all windows (issue #275): every window alone
     * stays below the deadline, but together they exceed it, so the batch
     * must throw between windows instead of restarting the clock per window.
     */
    public function testDeadlineIsSharedByAllWindows(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $calls = [];
        foreach ([1, 2, 3, 4] as $regionId) {
            $calls[$regionId] = static function () use ($regionId): int {
                usleep(15_000); // 15 ms: one window alone is under the 40 ms deadline

                return $regionId;
            };
        }

        $this->expectException(BatchDeadlineExceededException::class);
        $executor->executeParallelCapped($calls, maxConcurrency: 1, deadlineMs: 40);
    }

    /**
     * Window 1 finishes past the deadline (its wait is not interrupted), so
     * the between-windows check must stop the batch before any callable of
     * window 2 runs.
     */
    public function testWindowTwoIsNeverDispatchedAfterWindowOneExhaustsTheDeadline(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());
        $secondWindowRan = false;

        $calls = [
            1 => static fn(): GrpcFuture => GrpcFuture::fromWaiter(static function (): Message {
                usleep(30_000); // ends past the 20 ms deadline

                return new RawGetResponse();
            }),
            2 => static function () use (&$secondWindowRan): int {
                $secondWindowRan = true;

                return 2;
            },
        ];

        try {
            $executor->executeParallelCapped($calls, maxConcurrency: 1, deadlineMs: 20);
            $this->fail('the deadline must stop the batch between windows');
        } catch (BatchDeadlineExceededException $e) {
            $this->assertFalse($secondWindowRan, 'no callable of window 2 may run');
            $this->assertSame(20, $e->getDeadlineMs());
            $this->assertGreaterThanOrEqual(20, $e->getElapsedMs());
            $this->assertSame([1], $e->getContext()['dispatchedRegions']);
            $this->assertSame([2], $e->getContext()['pendingRegions']);
        }
    }

    /**
     * A deadline that runs out inside a window is reported with the
     * configured deadline, the total elapsed time and every region that has
     * no result, not with the window-local view of the inner executor.
     */
    public function testDeadlineInsideALaterWindowReportsTheWholeBatch(): void
    {
        $executor = new BatchAsyncExecutor(new NullLogger());

        $calls = [
            1 => static fn(): GrpcFuture => GrpcFuture::fromWaiter(static function (): Message {
                usleep(15_000);

                return new RawGetResponse();
            }),
            2 => static fn(): int => 2,
            3 => static function (): int {
                usleep(40_000); // blocks window 2 past the remaining budget

                return 3;
            },
            4 => static fn(): int => 4,
        ];

        try {
            $executor->executeParallelCapped($calls, maxConcurrency: 2, deadlineMs: 40);
            $this->fail('the deadline must stop the batch');
        } catch (BatchDeadlineExceededException $e) {
            $this->assertSame(40, $e->getDeadlineMs(), 'the configured deadline, not the remaining budget');
            $this->assertGreaterThanOrEqual(40, $e->getElapsedMs(), 'the total elapsed time');
            /** @var list<int> $dispatched */
            $dispatched = $e->getContext()['dispatchedRegions'];
            sort($dispatched);
            $this->assertSame([1, 2, 3], $dispatched);
            $this->assertSame([3, 4], $e->getContext()['pendingRegions']);
        }
    }

    public function testTheDeadlineParameterDefaultsToAFiniteValue(): void
    {
        foreach (['executeParallel', 'executeParallelCapped'] as $method) {
            $parameters = (new \ReflectionMethod(BatchAsyncExecutor::class, $method))->getParameters();
            $deadline = array_values(array_filter(
                $parameters,
                static fn(\ReflectionParameter $parameter): bool => $parameter->getName() === 'deadlineMs',
            ))[0];

            $this->assertSame(
                \CrazyGoat\TiKV\Client\Grpc\TimeoutConfig::DEFAULT_BATCH_DEADLINE_MS,
                $deadline->getDefaultValue(),
                $method . '() must not default to "no deadline"',
            );
        }
    }
}
