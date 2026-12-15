<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\TxnKv;

use CrazyGoat\TiKV\Client\Connection\PdClientInterface;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\TxnKv\TxnKvClient;
use PHPUnit\Framework\TestCase;

/**
 * A client closes only the connections it owns (issue #990, aligning
 * TxnKvClient with RawKvClient, issue #204).
 *
 * The public constructor accepts a PD client and a transport the caller
 * already built, and sharing both between clients is a supported pattern.
 * A destructor that closed those dependencies would break every other client
 * using them, non-deterministically, at whatever point PHP happens to collect
 * the first client. These tests pin the ownership rule on observable
 * behaviour: which `close()` calls reach the dependencies.
 */
class TxnKvClientOwnershipTest extends TestCase
{
    /**
     * The failure scenario from the issue: two clients share one PD client and
     * one transport, one is destroyed, and the survivor keeps working.
     */
    public function testDestroyingOneClientLeavesASharedDependencyUsable(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(67890);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $pdClient->expects($this->never())->method('close');
        $grpc->expects($this->never())->method('close');

        $first = new TxnKvClient($pdClient, $grpc);
        $second = new TxnKvClient($pdClient, $grpc);

        unset($first);

        $this->assertSame(
            67890,
            $second->getClusterId(),
            'destroying the first client closed a connection the second one still uses',
        );
    }

    /**
     * An explicit close() follows the same ownership rule: the caller may
     * close a hand-assembled client and keep using the shared dependencies.
     */
    public function testHandAssembledClientDoesNotCloseItsDependencies(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $pdClient->expects($this->never())->method('close');
        $grpc->expects($this->never())->method('close');

        $client = new TxnKvClient($pdClient, $grpc);

        $client->close();
        $client->close();
    }

    /**
     * Ownership can be transferred explicitly, which is what create() does.
     */
    public function testExplicitOwnershipClosesBothConnections(): void
    {
        $pdClient = $this->createMock(PdClientInterface::class);
        $pdClient->method('getTimestamp')->willReturn(1000);
        $pdClient->method('getClusterId')->willReturn(null);
        $grpc = $this->createMock(GrpcClientInterface::class);

        $pdClient->expects($this->once())->method('close');
        $grpc->expects($this->once())->method('close');

        $client = new TxnKvClient(
            $pdClient,
            $grpc,
            ownsGrpcClient: true,
            ownsPdClient: true,
        );

        $client->close();
        $client->close();
    }

    /**
     * create() builds the bundle itself, so the client owns both connections.
     * The transport half is pinned behaviourally by
     * SharedGrpcClientOwnershipTest; PD has no public seam, so the flag is
     * asserted directly.
     */
    public function testCreateOwnsTheConnectionsItBuilds(): void
    {
        $client = TxnKvClient::create(['127.0.0.1:2379']);

        self::assertTrue($this->property($client, 'ownsGrpcClient'));
        self::assertTrue($this->property($client, 'ownsPdClient'));

        $client->close();
    }

    private function property(TxnKvClient $client, string $name): mixed
    {
        return (new \ReflectionProperty(TxnKvClient::class, $name))->getValue($client);
    }
}
