<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Grpc;

use CrazyGoat\TiKV\Client\Grpc\GrpcClient;
use PHPUnit\Framework\TestCase;

/**
 * Issue #658: a channel carrying a long-lived BatchCommands stream is
 * pinned against eviction.
 *
 * The stream factory takes its channel from the pool and never marks it
 * busy, so the LRU cap (and the idle TTL) could close the channel under
 * the open multiplexed stream. pinChannel() holds one in-flight slot for
 * the stream's lifetime; both evictors already skip busy channels.
 *
 * Ports nothing listens on; channels are created lazily, so no
 * connection is opened. Each test uses its own addresses (ext-grpc
 * shares channels per target process-wide).
 */
final class GrpcClientPinnedChannelTest extends TestCase
{
    use GrpcExtensionGate;

    protected function setUp(): void
    {
        $this->requireGrpcExtension();
    }

    public function testPinnedChannelSurvivesTheMaxChannelsCap(): void
    {
        $client = new GrpcClient(maxChannels: 2);

        $pinned = $client->pinChannel('127.0.0.1:41050');
        $client->getChannel('127.0.0.1:41051');
        $this->assertSame(2, $client->getChannelCount());

        // Creating a third channel must evict an unpinned one, never the
        // pinned stream channel.
        $client->getChannel('127.0.0.1:41052');
        $this->assertSame(2, $client->getChannelCount());
        $this->assertSame($pinned, $client->getChannel('127.0.0.1:41050'));

        // After release the channel is eviction-eligible again: forcing
        // two more creations evicts it (the cap holds one eviction per
        // creation, and the released channel is now the LRU).
        $client->releasePinnedChannel($pinned);
        $client->getChannel('127.0.0.1:41053');
        $client->getChannel('127.0.0.1:41054');
        $this->assertNotSame($pinned, $client->getChannel('127.0.0.1:41050'));
        $this->assertSame(2, $client->getChannelCount());

        $client->close();
    }

    public function testDoubleReleaseDoesNotUnderflowTheInFlightCount(): void
    {
        $client = new GrpcClient(maxChannels: 1);

        $pinned = $client->pinChannel('127.0.0.1:41060');
        $client->releasePinnedChannel($pinned);

        // A second release is clamped at zero by releaseInFlight(): the
        // channel becomes evictable exactly once, as with a settled call.
        $client->releasePinnedChannel($pinned);
        $client->getChannel('127.0.0.1:41061');

        $this->assertNotSame($pinned, $client->getChannel('127.0.0.1:41060'));

        $client->close();
    }
}
