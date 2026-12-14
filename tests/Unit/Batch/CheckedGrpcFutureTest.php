<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Batch;

use CrazyGoat\Proto\Kvrpcpb\KeyError;
use CrazyGoat\Proto\Kvrpcpb\KvPair;
use CrazyGoat\Proto\Kvrpcpb\RawBatchGetResponse;
use CrazyGoat\Proto\Kvrpcpb\RawGetResponse;
use CrazyGoat\TiKV\Client\Batch\CheckedGrpcFuture;
use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Exception\KeyErrorException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Tests\Unit\Grpc\GrpcExtensionGate;
use CrazyGoat\TiKV\Tests\Unit\Support\SpyKeyRedactor;
use Google\Protobuf\Internal\Message;
use Grpc\Call;
use PHPUnit\Framework\TestCase;

class CheckedGrpcFutureTest extends TestCase
{
    use GrpcExtensionGate;

    public function testFromGrpcFutureReturnsInnerOnAccess(): void
    {
        $this->requireGrpcExtension();
        $call = $this->createMock(Call::class);
        $future = new GrpcFuture($call, RawGetResponse::class);
        $checked = CheckedGrpcFuture::fromGrpcFuture($future);

        $this->assertSame($future, $checked->inner());
        $this->assertFalse($checked->isCompleted());
    }

    public function testFromCallableHasNoInnerFuture(): void
    {
        $checked = CheckedGrpcFuture::fromCallable(
            static fn(): RawGetResponse => new RawGetResponse(),
        );

        $this->assertNull($checked->inner());
        $this->assertSame([], $checked->inners());
        // Issue #655: a synthetic waiter that has not run yet is not
        // completed — it may still be doing I/O behind the callable.
        $this->assertFalse($checked->isCompleted());
    }

    public function testWaitForExecutorRunsUnderlyingWaitAndCheck(): void
    {
        $this->requireGrpcExtension();
        $response = new RawGetResponse();
        $response->setValue('hello');

        $call = $this->createMock(Call::class);
        $call->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $response->serializeToString(),
            ]);

        $future = new GrpcFuture($call, RawGetResponse::class);
        $checked = CheckedGrpcFuture::fromGrpcFuture($future);

        $result = $checked->waitForExecutor();
        $this->assertInstanceOf(RawGetResponse::class, $result);
        $this->assertSame('hello', $result->getValue());
        $this->assertTrue($checked->isCompleted());
    }

    public function testWaitForExecutorSurfacesRegionErrorsAsExceptions(): void
    {
        $this->requireGrpcExtension();
        $response = new RawGetResponse();
        // RegionErrorHandler::check() inspects the top-level region_error;
        // set one to exercise the path.
        $regionError = new \CrazyGoat\Proto\Errorpb\Error();
        $regionError->setMessage('boom');
        $response->setRegionError($regionError);

        $call = $this->createMock(Call::class);
        $call->expects($this->once())
            ->method('startBatch')
            ->willReturn([
                'status' => ['code' => 0, 'details' => 'OK'],
                'message' => $response->serializeToString(),
            ]);

        $future = new GrpcFuture($call, RawGetResponse::class);
        $checked = CheckedGrpcFuture::fromGrpcFuture($future);

        $this->expectException(TiKvException::class);
        $checked->waitForExecutor();
    }

    /**
     * Issue #303 (PERF-16): the batch-get variant resolves to the collected
     * key => value map, not to the raw RawBatchGetResponse, so the caller
     * never walks the repeated pairs field again.
     */
    public function testFromBatchGetFutureResolvesToCollectedKeyValueMap(): void
    {
        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setValue('v1');

        $response = new RawBatchGetResponse();
        $response->setPairs([$pair]);

        $future = GrpcFuture::fromWaiter(static fn(): Message => $response);
        $checked = CheckedGrpcFuture::fromBatchGetFuture($future);

        self::assertSame($future, $checked->inner());
        self::assertSame(['k1' => 'v1'], $checked->waitForExecutor());
    }

    public function testFromBatchGetFutureRedactsPerPairErrorsThroughTheInjectedInstance(): void
    {
        // Issue #811: the per-pair error path redacts through the
        // redactor handed to the factory, not the process-global one.
        $spy = new SpyKeyRedactor();
        $keyError = new KeyError();
        $keyError->setRetryable('too old');

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setError($keyError);

        $response = new RawBatchGetResponse();
        $response->setPairs([$pair]);

        $checked = CheckedGrpcFuture::fromBatchGetFuture(
            GrpcFuture::fromWaiter(static fn(): Message => $response),
            $spy,
        );

        try {
            $checked->waitForExecutor();
            self::fail('Expected a KeyErrorException');
        } catch (KeyErrorException $e) {
            self::assertStringContainsString('redacted(k1)', $e->getMessage());
        }
        self::assertContains('k1', $spy->keys);
    }

    public function testFromBatchGetFutureChecksPerPairErrors(): void
    {
        $keyError = new KeyError();
        $keyError->setRetryable('too old');

        $pair = new KvPair();
        $pair->setKey('k1');
        $pair->setError($keyError);

        $response = new RawBatchGetResponse();
        $response->setPairs([$pair]);

        $checked = CheckedGrpcFuture::fromBatchGetFuture(
            GrpcFuture::fromWaiter(static fn(): Message => $response),
        );

        $this->expectException(KeyErrorException::class);
        $checked->waitForExecutor();
    }

    /**
     * Issue #340 [TEST-20]: a decorator built with fromCallable() has to
     * keep the decorated future's inner GrpcFuture reachable.
     *
     * RawKvBatch::wrapWithLogging() rebuilds the future it decorates as
     * fromCallable() whenever a SlowLogConfig is set, and
     * BatchAsyncExecutor::cancelAll() cancels the in-flight futures of a
     * failed batch through CheckedGrpcFuture::inner(). A wrapper that drops
     * the inner future therefore turns the slow log into "no cancellation
     * at all" — the gRPC calls of a failed batch would leak exactly when
     * the process is under stress.
     */
    public function testFromCallableWithInnerFutureKeepsCancellationCapability(): void
    {
        /** @var array<string, int> $cancels */
        $cancels = [];

        $inner = GrpcFuture::fromWaiter(
            static fn(): RawGetResponse => new RawGetResponse(),
            static function () use (&$cancels): void {
                $cancels['inner'] = ($cancels['inner'] ?? 0) + 1;
            },
        );

        $checked = CheckedGrpcFuture::fromCallable(
            static fn(): RawGetResponse => new RawGetResponse(),
            $inner,
        );

        // The inner future stays reachable, and the completion state is the
        // inner future's — not the wrapper's.
        self::assertSame($inner, $checked->inner());
        self::assertFalse($checked->isCompleted());

        $checked->cancel();

        self::assertSame(['inner' => 1], $cancels);
        self::assertTrue($checked->isCompleted());
    }

    /**
     * Issue #655: a synthetic waiter that merges several in-flight sends
     * carries all of them, and cancel() reaches every one still running —
     * exactly once each, even when cancel() itself is called again.
     */
    public function testFromCallableWithInnerListCancelsEveryInFlightFuture(): void
    {
        /** @var array<string, int> $cancels */
        $cancels = [];
        $make = static function (string $name) use (&$cancels): GrpcFuture {
            return GrpcFuture::fromWaiter(
                static fn(): RawGetResponse => new RawGetResponse(),
                static function () use (&$cancels, $name): void {
                    $cancels[$name] = ($cancels[$name] ?? 0) + 1;
                },
            );
        };

        $first = $make('first');
        $second = $make('second');
        $checked = CheckedGrpcFuture::fromCallable(
            static fn(): RawGetResponse => new RawGetResponse(),
            [$first, $second],
        );

        self::assertSame([$first, $second], $checked->inners());
        self::assertFalse($checked->isCompleted());

        $checked->cancel();
        $checked->cancel();

        self::assertSame(['first' => 1, 'second' => 1], $cancels);
        self::assertTrue($checked->isCompleted());
    }
    public function testCancelDoesNotThrowOrThrow(): void
    {
        // fromGrpcFuture: cancel reaches the underlying GrpcFuture.
        $this->requireGrpcExtension();
        $call = $this->createMock(Call::class);

        $future = new GrpcFuture($call, RawGetResponse::class);
        $checked = CheckedGrpcFuture::fromGrpcFuture($future);
        $checked->cancel();

        // fromCallable: cancel is a no-op (no underlying I/O to cancel).
        $synthetic = CheckedGrpcFuture::fromCallable(
            static fn(): \Google\Protobuf\Internal\Message => new RawGetResponse(),
        );
        $synthetic->cancel();
        $this->assertTrue($synthetic->isCompleted(), 'cancel() settles a synthetic future with no underlying I/O');
    }
}
