<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\RawKv;

use CrazyGoat\TiKV\Client\Cache\RegionCache;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;

/**
 * Issue #813: the iterator factories and scanPrefix() validate key sizes
 * before any RPC, like scan()/reverseScan() do. Extension-free: the
 * client is hand-built from mocks, and every test asserts that no gRPC
 * call was sent.
 */
final class RawKvClientScanKeySizeTest extends TestCase
{
    private GrpcClientInterface&MockObject $grpc;

    protected function setUp(): void
    {
        $this->grpc = $this->createMock(GrpcClientInterface::class);
        $this->grpc->expects(self::never())->method('call');
    }

    public function testScanIteratorRejectsOversizedStartKeyBeforeAnyRpc(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanIterator/');

        $this->client()->scanIterator(str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1), '');
    }

    public function testScanIteratorRejectsOversizedEndKeyBeforeAnyRpc(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanIterator/');

        $this->client()->scanIterator('a', str_repeat('k', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testScanPrefixIteratorRejectsOversizedPrefixBeforeAnyRpc(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanPrefixIterator/');

        $this->client()->scanPrefixIterator(str_repeat('p', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testScanPrefixRejectsOversizedPrefixBeforeAnyRpc(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/Key size .* in scanPrefix/');

        $this->client()->scanPrefix(str_repeat('p', RawKvClient::MAX_KEY_SIZE + 1));
    }

    public function testScanIteratorAcceptsEmptyEndKey(): void
    {
        // Empty end key = unbounded: no size validation, and construction
        // alone sends no RPC (iteration would).
        $iterator = $this->client()->scanIterator('a', '');

        self::assertInstanceOf(\CrazyGoat\TiKV\Client\RawKv\ScanIterator::class, $iterator);
    }

    private function client(): RawKvClient
    {
        return new RawKvClient(
            $this->createMock(PdClientInterface::class),
            $this->grpc,
            new RegionCache(),
        );
    }
}
