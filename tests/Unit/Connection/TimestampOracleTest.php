<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Connection;

use CrazyGoat\Proto\Pdpb\RequestHeader;
use CrazyGoat\Proto\Pdpb\ResponseHeader;
use CrazyGoat\Proto\Pdpb\Timestamp;
use CrazyGoat\Proto\Pdpb\TsoRequest;
use CrazyGoat\Proto\Pdpb\TsoResponse;
use CrazyGoat\TiKV\Client\Connection\PdClient;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Connection\TimestampOracle;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

class TimestampOracleTest extends TestCase
{
    /**
     * A non-positive TSO deadline is a configuration error (issue #276,
     * GRPC-17) and is reported here, where the mistake was made, instead of
     * deep inside the transport.
     */
    public function testANonPositiveTsoTimeoutIsRejected(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('tsoTimeoutMs must be greater than 0, got 0');

        new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
            tsoTimeoutMs: 0,
        );
    }

    /**
     * A non-positive timeout passed to a call is rejected at the call site,
     * not deep inside the transport (issue #276, GRPC-17).
     */
    public function testANonPositiveCallTimeoutIsRejected(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('timeoutMs must be greater than 0, got 0');

        $oracle->getTimestamp(0);
    }

    public function testGetTimestampReturnsComposedTimestamp(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $ts = new Timestamp();
        $ts->setPhysical(1715000000000);
        $ts->setLogical(5);

        $response = new TsoResponse();
        $response->setTimestamp($ts);

        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );
        $result = $oracle->getTimestamp();

        $expected = (1715000000000 << 18) | 5;
        $this->assertSame($expected, $result);
    }

    public function testGetTimestampWithZeroLogical(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $ts = new Timestamp();
        $ts->setPhysical(1715000000000);
        $ts->setLogical(0);

        $response = new TsoResponse();
        $response->setTimestamp($ts);

        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );
        $result = $oracle->getTimestamp();

        $expected = (1715000000000 << 18) | 0;
        $this->assertSame($expected, $result);
    }

    public function testGetTimestampThrowsTiKvExceptionWhenTimestampNull(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $response = new TsoResponse();

        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('TSO response missing timestamp');
        $oracle->getTimestamp();
    }

    /**
     * A present but zero-valued timestamp must be rejected (issue #230,
     * TXN-25): TiKV reads timestamp 0 as "no version", so a transaction
     * started with it would read nothing and write locks no correct
     * resolver can reason about.
     */
    public function testGetTimestampThrowsOnZeroValuedTimestamp(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $this->makeTsoResponse(0, 0, 1), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = $this->makeOracle($grpc);

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('TSO response contained an invalid physical timestamp');
        $oracle->getTimestamp();
    }

    /**
     * The validation lives in the shared extraction path, so an explicit
     * batch is covered too — including a zero physical part hidden behind
     * a non-zero logical counter (issue #230, TXN-25).
     */
    public function testGetTimestampBatchThrowsOnZeroPhysicalWithNonZeroLogical(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $this->makeTsoResponse(0, 7, 1), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = $this->makeOracle($grpc);

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('TSO response contained an invalid physical timestamp');
        $oracle->getTimestampBatch(1);
    }

    /**
     * A negative physical component is equally unusable and must fail
     * closed on the low-resolution path as well (issue #230, TXN-25).
     */
    public function testGetLowResolutionTimestampThrowsOnNegativePhysical(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $this->makeTsoResponse(-1, 0, 1), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = $this->makeOracle($grpc);

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('TSO response contained an invalid physical timestamp');
        $oracle->getLowResolutionTimestamp();
    }

    public function testGetTimestampThrowsOnGrpcExceptionInsteadOfFabricating(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => throw new GrpcException('tso unavailable', 14), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('TSO request failed');
        $oracle->getTimestamp();
    }

    public function testGetTimestampPreservesGrpcStatusCodeOnFailure(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => throw new GrpcException('tso unavailable', 14), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException to be thrown');
        } catch (TiKvException $e) {
            $this->assertSame(14, $e->getCode());
            $this->assertInstanceOf(GrpcException::class, $e->getPrevious());
        }
    }

    public function testGetTimestampLogsErrorOnGrpcException(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => throw new GrpcException('tso unavailable', 14), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())
            ->method('error')
            ->with(
                $this->stringContains('refusing to fabricate'),
                $this->callback(
                    fn(array $context): bool => ($context['error'] ?? null) === 'gRPC error: tso unavailable'
                        && ($context['grpcStatusCode'] ?? null) === 14,
                ),
            );

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            $logger,
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException to be thrown');
        } catch (TiKvException) {
        }
    }

    public function testGetTimestampForwardsTimeoutToGrpcCall(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        $ts = new Timestamp();
        $ts->setPhysical(1715000000000);
        $ts->setLogical(3);

        $response = new TsoResponse();
        $response->setTimestamp($ts);

        $grpc->expects($this->once())
            ->method('call')
            ->with(
                '127.0.0.1:2379',
                'pdpb.PD',
                'Tso',
                $this->isInstanceOf(TsoRequest::class),
                TsoResponse::class,
                5000,
            )
            ->willReturn($response);

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );

        $this->assertSame((1715000000000 << 18) | 3, $oracle->getTimestamp(5000));
    }

    public function testGetTimestampWithRealPdClientInstance(): void
    {
        $ts = new Timestamp();
        $ts->setPhysical(1715000000000);
        $ts->setLogical(1);

        $response = new TsoResponse();
        $response->setTimestamp($ts);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $pdClient = new PdClient($grpc, '127.0.0.1:2379');

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            $pdClient->getClusterId(...),
            $pdClient->setClusterId(...),
            new NullLogger(),
        );
        $result = $oracle->getTimestamp();

        $expected = (1715000000000 << 18) | 1;
        $this->assertSame($expected, $result);
    }

    public function testGetTimestampRetriesOnClusterIdMismatch(): void
    {
        $ts = new Timestamp();
        $ts->setPhysical(1715000000000);
        $ts->setLogical(2);

        $response = new TsoResponse();
        $response->setTimestamp($ts);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new GrpcException('mismatch cluster id, need 42 but got 0', 14)),
                $response,
            );

        $pdClient = new PdClient($grpc, '127.0.0.1:2379');

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            $pdClient->getClusterId(...),
            $pdClient->setClusterId(...),
            new NullLogger(),
        );
        $result = $oracle->getTimestamp();

        $expected = (1715000000000 << 18) | 2;
        $this->assertSame($expected, $result);
        $this->assertSame(42, $pdClient->getClusterId());
    }

    public function testGetTimestampThrowsWhenClusterIdRetryAlsoFails(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new GrpcException('mismatch cluster id, need 42 but got 0', 14)),
                $this->throwException(new GrpcException('still unavailable', 14)),
            );

        $pdClient = new PdClient($grpc, '127.0.0.1:2379');

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            $pdClient->getClusterId(...),
            $pdClient->setClusterId(...),
            new NullLogger(),
        );

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('TSO request failed');
        $oracle->getTimestamp();
    }

    public function testLaterTsoResponseHeaderWithDifferentClusterIdThrows(): void
    {
        $matching = $this->makeTsoResponse(1715000000000, 5, 1);
        $matchingHeader = new ResponseHeader();
        $matchingHeader->setClusterId(100);
        $matching->setHeader($matchingHeader);

        $mismatching = $this->makeTsoResponse(1715000000001, 6, 1);
        $mismatchingHeader = new ResponseHeader();
        $mismatchingHeader->setClusterId(999);
        $mismatching->setHeader($mismatchingHeader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($matching, $mismatching);

        $clusterId = null;
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId): void {
                $clusterId = $id;
            },
            new NullLogger(),
        );

        $this->assertSame([(1715000000000 << 18) + 5], $oracle->getTimestampBatch(1));
        $this->assertSame(100, $clusterId);

        try {
            $oracle->getTimestampBatch(1);
            $this->fail('Expected TiKvException for a later TSO response from another cluster');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: established 100, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertSame(100, $clusterId);
    }

    public function testTsoHeaderClusterIdZeroIsNotLearned(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);
        $header = new ResponseHeader();
        $header->setClusterId(0);
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId): void {
                $clusterId = $id;
            },
            new NullLogger(),
        );

        $this->assertSame((1715000000000 << 18) + 5, $oracle->getTimestamp());
        $this->assertNull($clusterId);
    }

    public function testGetTimestampRejectsClusterIdMismatchThatWouldOverwriteEstablishedId(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);
        $pdClient->expects($this->never())->method('setClusterId');

        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => throw new GrpcException('mismatch cluster id, need 42 but got 0', 14), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
        );

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('Cluster ID mismatch: established 1, server reported 42');
        $oracle->getTimestamp();
    }

    // ==================================================================
    // Batch TSO (issue #420, GAP-06)
    // ==================================================================

    /**
     * Realistic physical base (milliseconds since the epoch) for the pooled
     * timestamp tests. Since issue #230 a response with a zero physical
     * component is rejected, so a pooled handout can no longer be modelled
     * as a bare small integer: the tests keep their readable offsets
     * (1000, 1001, …) on top of this base.
     */
    private const TS_BASE = 1715000000000 << 18;

    private function pooledTs(int $offset): int
    {
        return self::TS_BASE + $offset;
    }

    private function makeTsoResponse(int $physical, int $logical, int $count): TsoResponse
    {
        $ts = new Timestamp();
        $ts->setPhysical($physical);
        $ts->setLogical($logical);

        $response = new TsoResponse();
        $response->setTimestamp($ts);
        $response->setCount($count);

        return $response;
    }

    private function makePooledResponse(int $firstTs, int $count): TsoResponse
    {
        // PD's response timestamp is the highest (last) of the granted
        // range; the oracle derives `first … last` from it. $firstTs is an
        // offset from TS_BASE so the response always carries a positive
        // physical component (issue #230).
        $last = self::TS_BASE + $firstTs + $count - 1;
        $ts = new Timestamp();
        $ts->setPhysical($last >> 18);
        $ts->setLogical($last & ((1 << 18) - 1));

        $response = new TsoResponse();
        $response->setTimestamp($ts);
        $response->setCount($count);

        return $response;
    }

    private function makeOracle(
        GrpcClientInterface&MockObject $grpc,
        ?int $stalenessMs = null,
        ?\Closure $clock = null,
        ?int $poolSize = null,
        ?int $poolMaxAgeMs = null,
        ?\Closure $pid = null,
    ): TimestampOracle {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturn(1);

        return new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn() => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
            $stalenessMs,
            $clock,
            $poolSize,
            $poolMaxAgeMs,
            $pid,
        );
    }

    public function testGetTimestampBatchSendsCountOnWireAndHandsOutConsecutiveTimestamps(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);

        // Logical counter near the 18-bit wrap: the handout must cross
        // into the next physical millisecond while staying monotonic.
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                '127.0.0.1:2379',
                'pdpb.PD',
                'Tso',
                $this->callback(fn(TsoRequest $request): bool => $request->getCount() === 64),
                TsoResponse::class,
                // Issue #260: a TSO call always carries a deadline; `null`
                // means the configured tsoTimeoutMs, not "no timeout".
                TimestampOracle::DEFAULT_TSO_TIMEOUT_MS,
            )
            ->willReturn($this->makeTsoResponse(1715000000000, (1 << 18) - 2, 64));

        $oracle = $this->makeOracle($grpc);
        $range = $oracle->getTimestampBatch(64);

        // PD's response timestamp is the highest of the grant: the handout
        // ends at the response timestamp.
        $this->assertCount(64, $range);
        $this->assertSame(((1715000000000 << 18) + ((1 << 18) - 2)), $range[63]);
        // Monotonic and consecutive; walking back crosses into the
        // previous physical millisecond (plain integer arithmetic).
        for ($i = 1; $i < 64; $i++) {
            $this->assertSame($range[$i - 1] + 1, $range[$i], "element $i");
        }
        $this->assertSame((((1715000000000 << 18) + ((1 << 18) - 2)) - 63), $range[0]);
        $this->assertSame((((1715000000001 << 18)) - 65), $range[0]);
    }

    public function testGetTimestampBatchRejectsCountBelowOne(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('call');

        $oracle = $this->makeOracle($grpc);

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Timestamp batch count must be >= 1');
        $oracle->getTimestampBatch(0);
    }

    public function testGetTimestampBatchRejectsCountAboveMaximum(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('call');

        $oracle = $this->makeOracle($grpc);

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Timestamp batch count must be <= 1000');
        $oracle->getTimestampBatch(TimestampOracle::MAX_TIMESTAMP_POOL_SIZE + 1);
    }

    public function testGetTimestampBatchNeverExceedsGrantedCount(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        // PD grants fewer timestamps than requested (count=2 for count=64).
        $grpc->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $this->makeTsoResponse(1715000000000, 7, 2), default => throw new \RuntimeException("Unexpected method: $method")
        });

        $oracle = $this->makeOracle($grpc);
        $range = $oracle->getTimestampBatch(64);

        $this->assertCount(2, $range);
        $this->assertSame(((1715000000000 << 18) + 6), $range[0]);
        $this->assertSame(((1715000000000 << 18) + 7), $range[1]);
    }

    public function testGetTimestampRequestsPooledBatchAndHandsOutConsecutiveTimestamps(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with(
                '127.0.0.1:2379',
                'pdpb.PD',
                'Tso',
                $this->callback(fn(TsoRequest $request): bool => $request->getCount() === 4),
                TsoResponse::class,
                // Issue #260: a TSO call always carries a deadline; `null`
                // means the configured tsoTimeoutMs, not "no timeout".
                TimestampOracle::DEFAULT_TSO_TIMEOUT_MS,
            )
            ->willReturn($this->makePooledResponse(1000, 4));

        $oracle = $this->makeOracle($grpc, clock: static fn(): int => 1_000_000, poolSize: 4);

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $this->assertSame($this->pooledTs(1001), $oracle->getTimestamp());
        $this->assertSame($this->pooledTs(1002), $oracle->getTimestamp());
        $this->assertSame($this->pooledTs(1003), $oracle->getTimestamp());
    }

    public function testGetTimestampPoolSizeOneDisablesPooling(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(3))
            ->method('call')
            ->with(
                '127.0.0.1:2379',
                'pdpb.PD',
                'Tso',
                $this->callback(fn(TsoRequest $request): bool => $request->getCount() === 1),
                TsoResponse::class,
                // Issue #260: a TSO call always carries a deadline; `null`
                // means the configured tsoTimeoutMs, not "no timeout".
                TimestampOracle::DEFAULT_TSO_TIMEOUT_MS,
            )
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 1),
                $this->makePooledResponse(1001, 1),
                $this->makePooledResponse(1002, 1),
            );

        $oracle = $this->makeOracle($grpc, poolSize: 1);

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $this->assertSame($this->pooledTs(1001), $oracle->getTimestamp());
        $this->assertSame($this->pooledTs(1002), $oracle->getTimestamp());
    }

    public function testGetTimestampRejectsPoolSizeBelowOne(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('call');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Timestamp pool size must be >= 1');
        $this->makeOracle($grpc, poolSize: 0);
    }

    public function testGetTimestampRejectsPoolSizeAboveMaximum(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('call');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Timestamp pool size must be <= 1000');
        $this->makeOracle($grpc, poolSize: TimestampOracle::MAX_TIMESTAMP_POOL_SIZE + 1);
    }

    public function testGetTimestampRejectsNegativePoolMaxAge(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->never())->method('call');

        $this->expectException(\CrazyGoat\TiKV\Client\Exception\InvalidArgumentException::class);
        $this->expectExceptionMessage('Timestamp pool max age must be >= 0');
        $this->makeOracle($grpc, poolMaxAgeMs: -1);
    }

    public function testHundredSequentialGetTimestampsUseFewerThanTenGrpcCalls(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpcCalls = 0;
        $nextTs = 1000;
        $grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                TsoRequest $request,
            ) use (
                &$grpcCalls,
                &$nextTs,
            ): TsoResponse {
                $grpcCalls++;
                $count = $request->getCount();
                $response = $this->makePooledResponse($nextTs, $count);
                $nextTs += $count;

                return $response;
            },
        );

        $oracle = $this->makeOracle($grpc, clock: static fn(): int => 1_000_000);

        $previous = null;
        for ($i = 0; $i < 100; $i++) {
            $ts = $oracle->getTimestamp();
            if ($previous !== null) {
                $this->assertGreaterThan($previous, $ts, "timestamp $i is not strictly increasing");
            }
            $previous = $ts;
        }

        $this->assertLessThan(10, $grpcCalls, '100 pooled calls must fit in fewer than 10 TSO RPCs');
        // 100 calls with the default pool of 64 need exactly two grants.
        $this->assertSame(2, $grpcCalls);
    }

    public function testGetTimestampIsStrictlyMonotonicAcrossPoolRefills(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpcCalls = 0;
        $nextTs = 1000;
        $grpc->method('call')->willReturnCallback(
            function (
                string $address,
                string $service,
                string $method,
                TsoRequest $request,
            ) use (
                &$grpcCalls,
                &$nextTs,
            ): TsoResponse {
                $grpcCalls++;
                $count = $request->getCount();
                $response = $this->makePooledResponse($nextTs, $count);
                $nextTs += $count;

                return $response;
            },
        );

        // A tiny pool forces several refills over the run.
        $oracle = $this->makeOracle(
            $grpc,
            clock: static fn(): int => 1_000_000,
            poolSize: 4,
        );

        $previous = null;
        for ($i = 0; $i < 10; $i++) {
            $ts = $oracle->getTimestamp();
            if ($previous !== null) {
                $this->assertGreaterThan($previous, $ts, "timestamp $i is not strictly increasing");
            }
            $previous = $ts;
        }

        $this->assertSame(3, $grpcCalls, '10 calls with a 4-timestamp pool need three grants');
    }

    public function testGetTimestampDiscardsPoolOutsidePhysicalWindow(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 64),
                $this->makePooledResponse(2000, 64),
            );

        $nowMs = 1_000_000;
        $clock = function () use (&$nowMs): int {
            return $nowMs;
        };
        $oracle = $this->makeOracle($grpc, clock: $clock, poolSize: 64, poolMaxAgeMs: 100);

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $nowMs = 1_000_200; // age 200ms > the 100ms window: pool must be discarded

        $this->assertSame($this->pooledTs(2000), $oracle->getTimestamp());
    }

    public function testDefaultPoolMaxAgeIsFiveMilliseconds(): void
    {
        // Pin the shipped default independently of the bound-relative tests:
        // the pool-age bound is a real-time-ordering safety parameter, so a
        // regression to a larger value must fail loudly here rather than
        // silently pass a test that derives its clock advance from the
        // (now-regressed) constant.
        $this->assertSame(5, TimestampOracle::DEFAULT_TIMESTAMP_POOL_MAX_AGE_MS);
    }

    public function testDefaultPoolMaxAgeAllowsReuseAtTheBound(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        // Exactly one RPC: the second call is still inside the default bound.
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => $this->makePooledResponse(1000, 64), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $nowMs = 1_000_000;
        $clock = function () use (&$nowMs): int {
            return $nowMs;
        };
        // No explicit poolMaxAgeMs: pins the shipped default bound.
        $oracle = $this->makeOracle($grpc, clock: $clock);

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $nowMs += TimestampOracle::DEFAULT_TIMESTAMP_POOL_MAX_AGE_MS;

        $this->assertSame($this->pooledTs(1001), $oracle->getTimestamp());
    }

    public function testDefaultPoolMaxAgeRefillsOncePastTheBound(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 64),
                $this->makePooledResponse(2000, 64),
            );

        $nowMs = 1_000_000;
        $clock = function () use (&$nowMs): int {
            return $nowMs;
        };
        // No explicit poolMaxAgeMs: pins the shipped default bound.
        $oracle = $this->makeOracle($grpc, clock: $clock);

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $nowMs += TimestampOracle::DEFAULT_TIMESTAMP_POOL_MAX_AGE_MS + 1;

        // The stale pool must not be served; a fresh grant is required.
        $this->assertSame($this->pooledTs(2000), $oracle->getTimestamp());
    }

    public function testGetTimestampDiscardsPoolWhenClusterIdChanges(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 64),
                $this->makePooledResponse(2000, 64),
            );

        $clusterId = 1;
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getClusterId')->willReturnCallback(
            function () use (&$clusterId): int {
                return $clusterId;
            },
        );
        $pdClient->method('setClusterId');

        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            fn(): int|string|null => $pdClient->getClusterId(),
            fn(int|string $id) => $pdClient->setClusterId($id),
            new NullLogger(),
            null,
            static fn(): int => 1_000_000,
        );

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $clusterId = 2;

        $this->assertSame($this->pooledTs(2000), $oracle->getTimestamp());
    }

    public function testGetTimestampDiscardsPoolAfterProcessChange(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 64),
                $this->makePooledResponse(2000, 64),
            );

        $pid = 1000;
        $oracle = $this->makeOracle(
            $grpc,
            clock: static fn(): int => 1_000_000,
            pid: function () use (&$pid): int {
                return $pid;
            },
        );

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $pid = 2000; // simulate the pool crossing a fork boundary

        $this->assertSame($this->pooledTs(2000), $oracle->getTimestamp());
    }

    public function testGetTimestampBatchDiscardsPool(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(3))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 64),
                $this->makePooledResponse(5000, 1),
                $this->makePooledResponse(6000, 64),
            );

        $oracle = $this->makeOracle($grpc, clock: static fn(): int => 1_000_000);

        // Fill the pool with 1000..1063; the batch advances PD to 5000 and
        // must drop the pool so getTimestamp() cannot return 1001 next.
        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $this->assertSame([$this->pooledTs(5000)], $oracle->getTimestampBatch(1));
        $this->assertSame($this->pooledTs(6000), $oracle->getTimestamp());
    }

    public function testLowResolutionTimestampDoesNotDisturbPool(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 64),
                $this->makeTsoResponse(1715000000000, 9, 1),
            );

        $oracle = $this->makeOracle(
            $grpc,
            stalenessMs: 100,
            clock: static fn(): int => 1_000_000,
        );

        // Fill the pooled range 1000..1063; 1000 is served by the first call.
        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        // The low-resolution path fetches its own timestamp and must not
        // drop or perturb the pool.
        $this->assertSame(((1715000000000 << 18) + 9), $oracle->getLowResolutionTimestamp());
        // Still served from the pool: no third RPC.
        $this->assertSame($this->pooledTs(1001), $oracle->getTimestamp());
    }

    public function testFailedPoolRefillLeavesNothingPooledToServe(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(3))
            ->method('call')
            ->willReturnOnConsecutiveCalls(
                $this->makePooledResponse(1000, 2),
                $this->throwException(new GrpcException('tso unavailable', 14)),
                $this->makePooledResponse(2000, 1),
            );

        $oracle = $this->makeOracle(
            $grpc,
            clock: static fn(): int => 1_000_000,
            poolSize: 2,
        );

        $this->assertSame($this->pooledTs(1000), $oracle->getTimestamp());
        $this->assertSame($this->pooledTs(1001), $oracle->getTimestamp());

        try {
            // Pool exhausted -> refill; the TSO RPC fails closed.
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException to be thrown');
        } catch (TiKvException) {
        }

        // Nothing from the failed refill may be served: the next call must
        // perform a fresh RPC rather than replay a pooled/stale value.
        $this->assertSame($this->pooledTs(2000), $oracle->getTimestamp());
    }

    // ==================================================================
    // Low-resolution timestamp cache (issue #420, GAP-06)
    // ==================================================================

    public function testLowResolutionTimestampReusesCacheWithinStalenessBound(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        // Exactly one TSO RPC: the second call inside the staleness
        // window must be served from the cache.
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => $this->makeTsoResponse(1715000000000, 9, 1), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $nowMs = 1_000_000;
        $clock = function () use (&$nowMs): int {
            return $nowMs;
        };
        $oracle = $this->makeOracle($grpc, stalenessMs: 100, clock: $clock);

        $this->assertSame(((1715000000000 << 18) + 9), $oracle->getLowResolutionTimestamp());
        $nowMs = 1_000_100; // exactly at the bound: still fresh
        $this->assertSame(((1715000000000 << 18) + 9), $oracle->getLowResolutionTimestamp());
    }

    public function testLowResolutionTimestampRefetchesWhenStalenessBoundExceeded(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->makeTsoResponse(1715000000000, 9, 1),
            $this->makeTsoResponse(1715000000001, 10, 1),
        );

        $nowMs = 1_000_000;
        $clock = function () use (&$nowMs): int {
            return $nowMs;
        };
        $oracle = $this->makeOracle($grpc, stalenessMs: 100, clock: $clock);

        $this->assertSame(((1715000000000 << 18) + 9), $oracle->getLowResolutionTimestamp());
        $nowMs = 1_000_101; // one ms past the bound
        $this->assertSame(((1715000000001 << 18) + 10), $oracle->getLowResolutionTimestamp());
    }

    public function testLowResolutionTimestampRefetchesWhenClockMovesBackwards(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->method('call')->willReturnOnConsecutiveCalls(
            $this->makeTsoResponse(1715000000000, 9, 1),
            $this->makeTsoResponse(1715000000001, 10, 1),
        );

        $nowMs = 1_000_000;
        $clock = function () use (&$nowMs): int {
            return $nowMs;
        };
        $oracle = $this->makeOracle($grpc, stalenessMs: 100, clock: $clock);

        $this->assertSame(((1715000000000 << 18) + 9), $oracle->getLowResolutionTimestamp());
        $nowMs = 999_999; // clock jump backwards: negative age must not count as fresh
        $this->assertSame(((1715000000001 << 18) + 10), $oracle->getLowResolutionTimestamp());
    }

    public function testLowResolutionTimestampWithoutBoundFetchesFreshEveryCall(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => $this->makeTsoResponse(1715000000000, 9, 1), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $oracle = $this->makeOracle($grpc);

        $oracle->getLowResolutionTimestamp();
        $oracle->getLowResolutionTimestamp();
    }

    public function testLowResolutionTimestampZeroStalenessNeverServesCache(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => $this->makeTsoResponse(1715000000000, 9, 1), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $nowMs = 1_000_000;
        $clock = function () use (&$nowMs): int {
            return $nowMs;
        };
        $oracle = $this->makeOracle($grpc, stalenessMs: 0, clock: $clock);

        $oracle->getLowResolutionTimestamp();
        $nowMs = 1_000_001; // any elapsed ms exceeds the 0 bound
        $oracle->getLowResolutionTimestamp();
    }

    // ==================================================================
    // Expected cluster ID (issue #308, SEC-05)
    // ==================================================================

    public function testExpectedClusterIdAcceptsMatchingHeaderId(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);
        $header = new ResponseHeader();
        $header->setClusterId(12345);
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $setCalls = [];
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId, &$setCalls): void {
                $clusterId = $id;
                $setCalls[] = $id;
            },
            new NullLogger(),
            expectedClusterId: 12345,
        );

        $this->assertSame((1715000000000 << 18) + 5, $oracle->getTimestamp());
        $this->assertSame(12345, $clusterId);
        $this->assertSame([12345], $setCalls);
    }

    public function testExpectedClusterIdRejectsMismatchingHeaderId(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);
        $header = new ResponseHeader();
        $header->setClusterId(999);
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $setCalls = [];
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId, &$setCalls): void {
                $clusterId = $id;
                $setCalls[] = $id;
            },
            new NullLogger(),
            expectedClusterId: 12345,
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException for a mismatching TSO header cluster ID');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 12345, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertNull($clusterId);
        $this->assertSame([], $setCalls);
    }

    public function testExpectedClusterIdRejectsHeaderlessTsoResponse(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $setCalls = [];
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId, &$setCalls): void {
                $clusterId = $id;
                $setCalls[] = $id;
            },
            new NullLogger(),
            expectedClusterId: 12345,
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException for a headerless TSO response');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID missing: expected 12345, response carried none',
                $e->getMessage(),
            );
        }

        $this->assertNull($clusterId);
        $this->assertSame([], $setCalls);
    }

    public function testExpectedClusterIdIsCheckedOnLaterTsoResponseHeaders(): void
    {
        $matching = $this->makeTsoResponse(1715000000000, 5, 1);
        $matchingHeader = new ResponseHeader();
        $matchingHeader->setClusterId(12345);
        $matching->setHeader($matchingHeader);

        $mismatching = $this->makeTsoResponse(1715000000001, 6, 1);
        $mismatchingHeader = new ResponseHeader();
        $mismatchingHeader->setClusterId(999);
        $mismatching->setHeader($mismatchingHeader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($matching, $mismatching);

        $clusterId = null;
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId): void {
                $clusterId = $id;
            },
            new NullLogger(),
            expectedClusterId: 12345,
        );

        $this->assertSame([(1715000000000 << 18) + 5], $oracle->getTimestampBatch(1));
        $this->assertSame(12345, $clusterId);

        try {
            $oracle->getTimestampBatch(1);
            $this->fail('Expected TiKvException for a later mismatching TSO header');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 12345, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertSame(12345, $clusterId);
    }

    public function testExpectedClusterIdRejectsMismatchingErrorStringId(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => throw new GrpcException('mismatch cluster id, need 999 but got 0', 2), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $clusterId = null;
        $setCalls = [];
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId, &$setCalls): void {
                $clusterId = $id;
                $setCalls[] = $id;
            },
            new NullLogger(),
            expectedClusterId: 12345,
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException for a mismatching error-string cluster ID');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 12345, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertNull($clusterId);
        $this->assertSame([], $setCalls);
    }

    public function testEstablishedClusterIdCannotBeOverwrittenByErrorString(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => throw new GrpcException('mismatch cluster id, need 999 but got 0', 2), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $clusterId = 100;
        $setCalls = [];
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId, &$setCalls): void {
                $clusterId = $id;
                $setCalls[] = $id;
            },
            new NullLogger(),
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException for an error-string overwrite');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: established 100, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertSame(100, $clusterId);
        $this->assertSame([], $setCalls);
    }

    /**
     * A TSO response header naming another cluster must notify the owning
     * PdClient before the request fails, so the next timestamp request
     * targets a different endpoint (issue #819).
     */
    public function testHeaderClusterIdMismatchInvokesTheRotationCallback(): void
    {
        $mismatching = $this->makeTsoResponse(1715000000000, 5, 1);
        $mismatchingHeader = new ResponseHeader();
        $mismatchingHeader->setClusterId(999);
        $mismatching->setHeader($mismatchingHeader);

        $matching = $this->makeTsoResponse(1715000000001, 6, 1);
        $matchingHeader = new ResponseHeader();
        $matchingHeader->setClusterId(100);
        $matching->setHeader($matchingHeader);

        $address = 'pd1:2379';
        $calledAddresses = [];
        $rotations = 0;

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(
                function (string $calledAddress) use (&$calledAddresses, $mismatching, $matching): TsoResponse {
                    $calledAddresses[] = $calledAddress;

                    return $calledAddress === 'pd1:2379' ? $mismatching : $matching;
                },
            );

        $oracle = new TimestampOracle(
            $grpc,
            function () use (&$address): string {
                return $address;
            },
            static fn(): ?int => null,
            static function (int|string $id): void {},
            new NullLogger(),
            poolSize: 1,
            onTransportFailure: function () use (&$address, &$rotations): void {
                $rotations++;
                $address = 'pd2:2379';
            },
            expectedClusterId: 100,
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException for a mismatching TSO header');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 100, server reported 999',
                $e->getMessage(),
            );
        }

        $this->assertSame(1, $rotations, 'a header mismatch must invoke the rotation callback');
        $this->assertSame('pd2:2379', $address);

        $oracle->getTimestamp();
        $this->assertSame(['pd1:2379', 'pd2:2379'], $calledAddresses);
    }

    /**
     * A mismatch error string that survives callTso()'s one retry is still an
     * endpoint-level failure: the rotation callback must run (issue #819).
     */
    public function testSurvivingErrorStringClusterIdMismatchInvokesTheRotationCallback(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'Tso' => throw new GrpcException('mismatch cluster id, need 100 but got 0', 14), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $clusterId = null;
        $rotations = 0;

        $oracle = new TimestampOracle(
            $grpc,
            'pd1:2379',
            function () use (&$clusterId): ?int {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId): void {
                $clusterId = $id;
            },
            new NullLogger(),
            onTransportFailure: function () use (&$rotations): void {
                $rotations++;
            },
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException when the mismatch survives the inner retry');
        } catch (TiKvException $e) {
            $this->assertStringContainsString('TSO request failed', $e->getMessage());
            $this->assertStringContainsString('mismatch cluster id', $e->getMessage());
        }

        $this->assertSame(1, $rotations);
        $this->assertSame(100, $clusterId);
    }

    /**
     * An invalid payload is a server bug, not a reason to mark the endpoint
     * bad: only the RPC/cluster-ID failure path invokes the rotation
     * callback (issue #819).
     */
    public function testInvalidTsoPayloadDoesNotInvokeTheRotationCallback(): void
    {
        $response = new TsoResponse();
        $header = new ResponseHeader();
        $header->setClusterId(100);
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $rotations = 0;
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            static fn(): ?int => null,
            static function (int|string $id): void {},
            new NullLogger(),
            onTransportFailure: function () use (&$rotations): void {
                $rotations++;
            },
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException for a TSO response without a timestamp');
        } catch (TiKvException $e) {
            $this->assertSame('TSO response missing timestamp', $e->getMessage());
        }

        $this->assertSame(0, $rotations);
    }

    public function testExpectedClusterIdRejectsZero(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('expectedClusterId must be greater than 0, got 0');

        new TimestampOracle(
            $this->createMock(GrpcClientInterface::class),
            '127.0.0.1:2379',
            static fn(): ?int => null,
            static function (int|string $id): void {},
            expectedClusterId: 0,
        );
    }

    public function testExpectedClusterIdRejectsNegative(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('expectedClusterId must be greater than 0, got -1');

        new TimestampOracle(
            $this->createMock(GrpcClientInterface::class),
            '127.0.0.1:2379',
            static fn(): ?int => null,
            static function (int|string $id): void {},
            expectedClusterId: -1,
        );
    }

    // ==================================================================
    // uint64 IDs above PHP_INT_MAX (issue #818)
    // ==================================================================

    public function testExpectedClusterIdAcceptsUint64AbovePhpIntMax(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);
        $header = new ResponseHeader();
        // 2^63: the pure-PHP decoder returns PHP_INT_MIN.
        $header->mergeFromString("\x08" . str_repeat("\x80", 9) . "\x01");
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $setCalls = [];
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): int|string|null {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId, &$setCalls): void {
                $clusterId = $id;
                $setCalls[] = $id;
            },
            new NullLogger(),
            expectedClusterId: '9223372036854775808',
        );

        $this->assertSame((1715000000000 << 18) + 5, $oracle->getTimestamp());
        $this->assertSame('9223372036854775808', $clusterId);
        $this->assertSame(['9223372036854775808'], $setCalls);
    }

    public function testExpectedClusterIdAcceptsMaxUint64(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);
        $header = new ResponseHeader();
        // 2^64-1: the pure-PHP decoder returns -1.
        $header->mergeFromString("\x08" . str_repeat("\xff", 9) . "\x01");
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): int|string|null {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId): void {
                $clusterId = $id;
            },
            new NullLogger(),
            expectedClusterId: '18446744073709551615',
        );

        $this->assertSame((1715000000000 << 18) + 5, $oracle->getTimestamp());
        $this->assertSame('18446744073709551615', $clusterId);
    }

    public function testMismatchingUint64AbovePhpIntMaxFailsClosed(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);
        $header = new ResponseHeader();
        $header->mergeFromString("\x08" . str_repeat("\xff", 9) . "\x01");
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): int|string|null {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId): void {
                $clusterId = $id;
            },
            new NullLogger(),
            expectedClusterId: '9223372036854775808',
        );

        try {
            $oracle->getTimestamp();
            $this->fail('Expected TiKvException for a mismatching out-of-range TSO header');
        } catch (TiKvException $e) {
            $this->assertSame(
                'Cluster ID mismatch: expected 9223372036854775808, '
                . 'server reported 18446744073709551615',
                $e->getMessage(),
            );
        }

        $this->assertNull($clusterId);
    }

    public function testOutOfRangeClusterIdIsSentBackAsUint64RequestHeader(): void
    {
        $response = $this->makeTsoResponse(1715000000000, 5, 1);
        $header = new ResponseHeader();
        $header->mergeFromString("\x08" . str_repeat("\xff", 9) . "\x01");
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())->method('call')->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
            'Tso' => $response, default => throw new \RuntimeException("Unexpected method: $method")
        });

        $clusterId = null;
        $oracle = new TimestampOracle(
            $grpc,
            '127.0.0.1:2379',
            function () use (&$clusterId): int|string|null {
                return $clusterId;
            },
            function (int|string $id) use (&$clusterId): void {
                $clusterId = $id;
            },
            new NullLogger(),
        );

        $oracle->getTimestamp();

        $header = (new \ReflectionMethod(TimestampOracle::class, 'createHeader'))->invoke($oracle);
        $this->assertInstanceOf(RequestHeader::class, $header);
        $this->assertSame(
            '08' . str_repeat('ff', 9) . '01',
            bin2hex($header->serializeToString()),
        );
    }
}
