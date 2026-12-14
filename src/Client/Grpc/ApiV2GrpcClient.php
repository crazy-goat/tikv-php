<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Grpc;

use CrazyGoat\TiKV\Client\Batch\GrpcFuture;
use CrazyGoat\TiKV\Client\Codec\CodecInterface;
use CrazyGoat\TiKV\Client\Codec\CodecV2;
use CrazyGoat\TiKV\Client\Codec\Mode;
use Google\Protobuf\Internal\Message;
use Grpc\Channel;

/**
 * Adds API V2 key/context translation around the shared gRPC transport.
 *
 * The application-facing clients deliberately pass user keys to their
 * components. Keeping the translation at the transport boundary means every
 * unary, streaming, and fan-out TiKV request follows the same codec without
 * duplicating key handling in dozens of request builders.
 */
final readonly class ApiV2GrpcClient implements GrpcClientInterface
{
    private ApiV2MessageTransformer $transformer;

    public function __construct(
        private GrpcClientInterface $inner,
        CodecInterface $codec,
        Mode $mode,
    ) {
        $this->transformer = new ApiV2MessageTransformer(
            $codec instanceof CodecV2 ? $codec : null,
            $mode,
        );
    }

    public function isApiV2Enabled(): bool
    {
        return $this->transformer->isEnabled();
    }

    public function messageTransformer(): ApiV2MessageTransformer
    {
        return $this->transformer;
    }

    public function transformRequest(Message $request, string $service): Message
    {
        return $this->transformer->transformRequest($request, $service);
    }

    public function transformResponse(Message $response, string $service): Message
    {
        return $this->transformer->transformResponse($response, $service);
    }

    /**
     * @template T of Message
     * @param class-string<T> $responseClass
     * @return T
     */
    /**
     * @template T of Message
     * @param class-string<T> $responseClass
     * @return T
     * @throws \CrazyGoat\TiKV\Client\Exception\InvalidArgumentException When $timeoutMs is not positive
     */
    public function call(
        string $address,
        string $service,
        string $method,
        Message $request,
        string $responseClass,
        ?int $timeoutMs = null,
    ): Message {
        $response = $this->inner->call(
            $address,
            $service,
            $method,
            $this->transformer->transformRequest($request, $service),
            $responseClass,
            $timeoutMs,
        );

        $transformed = $this->transformer->transformResponse($response, $service);
        /** @var T $transformed */
        return $transformed;
    }

    /**
     * @template T of Message
     * @param class-string<T> $responseClass
     * @return GrpcFuture Un-waited future resolving to T
     * @throws \CrazyGoat\TiKV\Client\Exception\InvalidArgumentException When $timeoutMs is not positive
     */
    public function callAsync(
        string $address,
        string $service,
        string $method,
        Message $request,
        string $responseClass,
        ?int $timeoutMs = null,
    ): GrpcFuture {
        $innerFuture = $this->inner->callAsync(
            $address,
            $service,
            $method,
            $this->transformer->transformRequest($request, $service),
            $responseClass,
            $timeoutMs,
        );

        return GrpcFuture::fromWaiter(
            fn (): Message => $this->transformer->transformResponse($innerFuture->wait(), $service),
            static function () use ($innerFuture): void {
                $innerFuture->cancel();
            },
        );
    }

    /**
     * @template T of Message
     * @param class-string<T> $responseClass
     * @return T
     * @throws \CrazyGoat\TiKV\Client\Exception\InvalidArgumentException When $timeoutMs is not positive
     */
    public function callStreaming(
        string $address,
        string $service,
        string $method,
        iterable $requests,
        string $responseClass,
        ?int $timeoutMs = null,
    ): Message {
        // Transform lazily: the inner transport consumes the generator one
        // request at a time, so API V2 does not buffer a second full copy of
        // the stream (issue #297).
        $transformedRequests = (function () use ($requests, $service): \Generator {
            foreach ($requests as $request) {
                yield $this->transformer->transformRequest($request, $service);
            }
        })();

        $response = $this->inner->callStreaming(
            $address,
            $service,
            $method,
            $transformedRequests,
            $responseClass,
            $timeoutMs,
        );

        $transformed = $this->transformer->transformResponse($response, $service);
        /** @var T $transformed */
        return $transformed;
    }

    public function close(): void
    {
        $this->inner->close();
    }

    public function closeChannel(string $address): void
    {
        $this->inner->closeChannel($address);
    }

    public function reapIdleChannels(): void
    {
        $this->inner->reapIdleChannels();
    }

    public function getChannel(string $address): Channel
    {
        return $this->inner->getChannel($address);
    }

    /**
     * Pin a channel for a long-lived stream (issue #658), delegating to
     * the inner client when it supports pinning.
     */
    public function pinChannel(string $address): Channel
    {
        return $this->pinnableInner()?->pinChannel($address) ?? $this->inner->getChannel($address);
    }

    public function releasePinnedChannel(Channel $channel): void
    {
        $this->pinnableInner()?->releasePinnedChannel($channel);
    }

    /**
     * The innermost client that can pin, recursing through nested ApiV2
     * decorators (issue #658 review); null for a plain custom client.
     */
    private function pinnableInner(): ?GrpcClient
    {
        return match (true) {
            $this->inner instanceof GrpcClient => $this->inner,
            $this->inner instanceof self => $this->inner->pinnableInner(),
            default => null,
        };
    }
}
