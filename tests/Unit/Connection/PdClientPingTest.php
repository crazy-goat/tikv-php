<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Connection;

use CrazyGoat\Proto\Pdpb\GetMembersResponse;
use CrazyGoat\Proto\Pdpb\ResponseHeader;
use CrazyGoat\TiKV\Client\Connection\PdClient;
use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use PHPUnit\Framework\TestCase;

class PdClientPingTest extends TestCase
{
    public function testImplementsInterface(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $client = new PdClient($grpc, 'pd:2379');
        $this->assertInstanceOf(PdClientInterface::class, $client);
    }

    public function testPingReturnsClusterIdFromResponseHeader(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(7777);

        $response = new GetMembersResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with('pd:2379', 'pdpb.PD', 'GetMembers')
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379');
        $clusterId = $client->ping();

        $this->assertSame(7777, $clusterId);
        $this->assertSame(7777, $client->getClusterId());
    }

    public function testPingAcceptsMatchingExpectedClusterId(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(12345);

        $response = new GetMembersResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with('pd:2379', 'pdpb.PD', 'GetMembers')
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);

        $this->assertSame(12345, $client->ping());
    }

    public function testPingRejectsMismatchingExpectedClusterId(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(999);

        $response = new GetMembersResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with('pd:2379', 'pdpb.PD', 'GetMembers')
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('Cluster ID mismatch: expected 12345, server reported 999');
        $client->ping();
    }

    public function testPingRejectsHeaderlessResponseWhenExpectedClusterIdIsSet(): void
    {
        $response = new GetMembersResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->with('pd:2379', 'pdpb.PD', 'GetMembers')
            ->willReturn($response);

        $client = new PdClient($grpc, 'pd:2379', expectedClusterId: 12345);

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('Cluster ID missing: expected 12345, response carried none');
        $client->ping();
    }

    public function testPingReturnsNullWhenResponseHasNoHeader(): void
    {
        $response = new GetMembersResponse();

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'GetMembers' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            });

        $client = new PdClient($grpc, 'pd:2379');
        $this->assertNull($client->ping());
    }

    public function testPingReturnsNullWhenHeaderClusterIdIsZero(): void
    {
        $header = new ResponseHeader();
        $header->setClusterId(0);

        $response = new GetMembersResponse();
        $response->setHeader($header);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'GetMembers' => $response,
                default => throw new \RuntimeException("Unexpected method: $method"),
            });

        $client = new PdClient($grpc, 'pd:2379');

        $this->assertNull($client->ping());
        $this->assertNull($client->getClusterId());
    }

    public function testPingRejectsLaterResponseFromAnotherCluster(): void
    {
        $firstHeader = new ResponseHeader();
        $firstHeader->setClusterId(7777);
        $first = new GetMembersResponse();
        $first->setHeader($firstHeader);

        $secondHeader = new ResponseHeader();
        $secondHeader->setClusterId(999);
        $second = new GetMembersResponse();
        $second->setHeader($secondHeader);

        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->exactly(2))
            ->method('call')
            ->willReturnOnConsecutiveCalls($first, $second);

        $client = new PdClient($grpc, 'pd:2379');
        $this->assertSame(7777, $client->ping());

        $this->expectException(TiKvException::class);
        $this->expectExceptionMessage('Cluster ID mismatch: established 7777, server reported 999');
        $client->ping();
    }

    public function testPingPropagatesGrpcError(): void
    {
        $grpc = $this->createMock(GrpcClientInterface::class);
        $grpc->expects($this->once())
            ->method('call')
            ->willReturnCallback(fn(string $addr, string $service, string $method): object => match ($method) {
                'GetMembers' => throw new GrpcException('connection refused', 14), default => throw new \RuntimeException("Unexpected method: $method")
            });

        $client = new PdClient($grpc, 'pd:2379');

        $this->expectException(GrpcException::class);
        $this->expectExceptionMessage('connection refused');
        $client->ping();
    }
}
