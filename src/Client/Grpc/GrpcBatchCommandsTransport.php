<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Grpc;

use CrazyGoat\Proto\Tikvpb\BatchCommandsRequest;
use CrazyGoat\Proto\Tikvpb\BatchCommandsResponse;
use CrazyGoat\TiKV\Client\Batch\BatchCommands\BatchCommandsCorrelator;
use CrazyGoat\TiKV\Client\Batch\BatchCommands\BatchCommandsStreamInterface;
use CrazyGoat\TiKV\Client\Batch\BatchCommands\BatchCommandsStreamPool;
use CrazyGoat\TiKV\Client\Batch\BatchCommands\BatchCommandsTransportInterface;
use CrazyGoat\TiKV\Client\Exception\BatchCommandsStreamException;

/**
 * Real {@see BatchCommandsTransportInterface}: drives the per-store
 * BatchCommands stream over ext-grpc (issue #418).
 *
 * A stream that fails (closed by the peer, deadline exceeded, wire error)
 * is discarded from the pool; the next exchange re-opens it. The caller
 * (BatchCommandsMultiplexer's user) treats any throw as a signal to fall
 * back to the unary path.
 */
final readonly class GrpcBatchCommandsTransport implements BatchCommandsTransportInterface
{
    public function __construct(
        private BatchCommandsStreamPool $pool,
        private ?ApiV2MessageTransformer $transformer = null,
    ) {
    }

    public function exchange(
        string $address,
        BatchCommandsRequest $request,
        array $requestIds,
        int $timeoutMs,
    ): array {
        $stream = $this->pool->get($address);

        try {
            $wireRequest = $this->transformer?->transformRequest($request, 'tikvpb.BatchCommands') ?? $request;
            $stream->send($wireRequest);

            $responses = BatchCommandsCorrelator::drain(
                $requestIds,
                fn (): ?BatchCommandsResponse => $stream->recv(),
                $timeoutMs,
            );
            if (!$this->transformer instanceof ApiV2MessageTransformer) {
                return $responses;
            }

            return array_map(
                fn (BatchCommandsResponse $response): BatchCommandsResponse => $this->transformer->transformResponse(
                    $response,
                    'tikvpb.BatchCommands',
                ),
                $responses,
            );
        } catch (\InvalidArgumentException $e) {
            // A request-shape rejection (e.g. the API V2 column-family guard,
            // issue #718) is not a stream failure: the stream stays healthy
            // and the caller must see the configuration error as-is.
            throw $e;
        } catch (\Throwable $e) {
            // Dead stream (closed by the peer, deadline fired, transport
            // error) — drop it so the next exchange re-opens one.
            $this->pool->discard($address);
            throw new BatchCommandsStreamException(
                sprintf('BatchCommands exchange to %s failed: %s', $address, $e->getMessage()),
                0,
                $e,
            );
        }
    }

    public function close(): void
    {
        $this->pool->close();
    }

    /**
     * Production wiring: a pool whose factory opens a real
     * BatchCommandsConnection on the GrpcClient's pooled channel for the
     * address (one stream per store, reused across round trips).
     *
     * The channel is pinned for the stream's lifetime (issue #658): the
     * pool's LRU/idle eviction must not close a channel under its open
     * multiplexed stream. The pin is released exactly once, when the
     * stream is closed or discarded (the pool's only two exits).
     *
     * Pinning needs the production clients ({@see GrpcClient} or its
     * ApiV2 decorator over a GrpcClient). A custom GrpcClientInterface
     * falls back to the unpinned channel: its eviction policy is its own.
     */
    public static function forClient(GrpcClientInterface $grpc): self
    {
        $pin = $grpc instanceof GrpcClient || $grpc instanceof ApiV2GrpcClient
            ? static fn(string $address): \Grpc\Channel => $grpc->pinChannel($address)
            : static fn(string $address): \Grpc\Channel => $grpc->getChannel($address);
        $release = $grpc instanceof GrpcClient || $grpc instanceof ApiV2GrpcClient
            ? static fn(\Grpc\Channel $channel) => $grpc->releasePinnedChannel($channel)
            : null;

        return new self(
            new BatchCommandsStreamPool(
                static function (string $address) use ($pin, $release): BatchCommandsStreamInterface {
                    $channel = $pin($address);
                    try {
                        $connection = BatchCommandsConnection::open($channel);
                    } catch (\Throwable $e) {
                        // The stream never opened: hand the pin back at once
                        // instead of holding the channel busy forever.
                        if ($release !== null) {
                            $release($channel);
                        }
                        throw $e;
                    }
                    if ($release === null) {
                        return $connection;
                    }

                    return new class ($connection, $release, $channel) implements BatchCommandsStreamInterface {
                        private bool $released = false;

                        public function __construct(
                            private readonly BatchCommandsConnection $inner,
                            private readonly \Closure $release,
                            private readonly \Grpc\Channel $channel,
                        ) {
                        }

                        public function send(BatchCommandsRequest $request): void
                        {
                            $this->inner->send($request);
                        }

                        public function recv(): ?BatchCommandsResponse
                        {
                            return $this->inner->recv();
                        }

                        public function close(): void
                        {
                            try {
                                $this->inner->close();
                            } finally {
                                if (!$this->released) {
                                    $this->released = true;
                                    ($this->release)($this->channel);
                                }
                            }
                        }
                    };
                },
            ),
            $grpc instanceof ApiV2GrpcClient && $grpc->isApiV2Enabled()
                ? $grpc->messageTransformer()
                : null,
        );
    }
}
