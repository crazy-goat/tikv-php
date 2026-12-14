<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Connection;

use CrazyGoat\Proto\Keyspacepb\LoadKeyspaceRequest;
use CrazyGoat\Proto\Keyspacepb\LoadKeyspaceResponse;
use CrazyGoat\Proto\Metapb\Store;
use CrazyGoat\Proto\Pdpb\Error;
use CrazyGoat\Proto\Pdpb\GetAllStoresRequest;
use CrazyGoat\Proto\Pdpb\GetAllStoresResponse;
use CrazyGoat\Proto\Pdpb\GetGCSafePointRequest;
use CrazyGoat\Proto\Pdpb\GetGCSafePointResponse;
use CrazyGoat\Proto\Pdpb\GetMembersRequest;
use CrazyGoat\Proto\Pdpb\GetMembersResponse;
use CrazyGoat\Proto\Pdpb\GetRegionRequest;
use CrazyGoat\Proto\Pdpb\GetRegionResponse;
use CrazyGoat\Proto\Pdpb\GetStoreRequest;
use CrazyGoat\Proto\Pdpb\GetStoreResponse;
use CrazyGoat\Proto\Pdpb\RequestHeader;
use CrazyGoat\Proto\Pdpb\ResponseHeader;
use CrazyGoat\Proto\Pdpb\ScanRegionsRequest;
use CrazyGoat\Proto\Pdpb\ScanRegionsResponse;
use CrazyGoat\Proto\Pdpb\UpdateServiceGCSafePointRequest;
use CrazyGoat\Proto\Pdpb\UpdateServiceGCSafePointResponse;
use CrazyGoat\TiKV\Client\Cache\StoreCache;
use CrazyGoat\TiKV\Client\Cache\StoreCacheInterface;
use CrazyGoat\TiKV\Client\Codec\CodecInterface;
use CrazyGoat\TiKV\Client\Codec\CodecV1;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\InvalidStateException;
use CrazyGoat\TiKV\Client\Exception\PdException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\Observability\DebugLogging;
use CrazyGoat\TiKV\Client\RawKv\Dto\RegionInfoMapper;
use CrazyGoat\TiKV\Client\Region\Dto\RegionInfo;
use CrazyGoat\TiKV\Client\Region\RegionRangeClipper;
use Google\Protobuf\Internal\Message;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

final class PdClient implements PdClientInterface
{
    private ?string $clusterId = null;
    /** Canonical unsigned decimal expected cluster ID (issue #818). */
    private readonly ?string $expectedClusterId;
    private ?TimestampOracle $tso = null;

    /** Whether leader discovery has already run for this client. */
    private bool $leaderDiscovered = false;

    /** @var list<string> all configured PD endpoints */
    private readonly array $pdAddresses;
    /** Address currently used for PD RPCs (leader when discovery succeeded). */
    private string $currentAddress;

    /**
     * Whether this client emits its debug records at all.
     *
     * Every PD RPC logs its method and address, and the regions of a cold
     * cache issue many of them. A logger that discards the record makes the
     * context array pointless, so {@see DebugLogging} asks the logger once,
     * at construction (issue #715). The answer is frozen with the flag:
     * reconfigure the logger before the client is built — see
     * `docs/configuration.md`.
     */
    private readonly bool $debugEnabled;

    /**
     * @param string|list<string> $pdAddresses one PD address or a list of
     *        PD cluster endpoints (issue #416, GAP-02)
     * @param StoreCacheInterface $storeCache store address cache; mandatory,
     *        so a store lookup never costs one PD RPC per operation (issue
     *        #298). The default is a {@see StoreCache} with its default TTL
     * @param TimeoutConfig $timeoutConfig deadlines for the PD and TSO RPCs
     *        (issue #260). Added last so the #416 positional signature stays
     *        stable; the default is {@see TimeoutConfig}
     * @param int|string|null $expectedClusterId cluster ID every PD response
     *        must report (issue #308, SEC-05). null = learn and adopt the ID PD
     *        reports (the historical behaviour). A non-null value must be a
     *        positive int or its canonical unsigned decimal string, so a
     *        uint64 above `PHP_INT_MAX` can be pinned (issue #818); a response
     *        header or a cluster-id mismatch error naming another ID throws
     *        before any retry or data-path request.
     */
    public function __construct(
        private readonly GrpcClientInterface $grpc,
        string|array $pdAddresses,
        private readonly LoggerInterface $logger = new NullLogger(),
        private readonly StoreCacheInterface $storeCache = new StoreCache(),
        private readonly ?int $lowResMaxStalenessMs = null,
        private readonly ?int $tsoPoolSize = null,
        /**
         * Key codec for PD region lookups.
         *
         * TxnKV clients inject a codec with Mode::Txn so region-lookup keys are
         * memory-comparable encoded (matching the encoded space TiKV reports
         * region boundaries in); RawKV uses the default passthrough codec.
         */
        private readonly CodecInterface $codec = new CodecV1(),
        private readonly TimeoutConfig $timeoutConfig = new TimeoutConfig(),
        int|string|null $expectedClusterId = null,
    ) {
        if (is_string($pdAddresses)) {
            $pdAddresses = [$pdAddresses];
        }
        $addresses = [];
        foreach ($pdAddresses as $address) {
            // @phpstan-ignore function.alreadyNarrowedType (runtime guard for untyped callers)
            if (is_string($address) && $address !== '') {
                $addresses[] = $address;
            }
        }
        if ($addresses === []) {
            throw new \InvalidArgumentException('At least one non-empty PD address is required');
        }
        $this->pdAddresses = $addresses;
        $this->currentAddress = $addresses[0];
        $this->expectedClusterId = ClusterId::normalizeExpected($expectedClusterId);
        $this->debugEnabled = DebugLogging::handlesDebug($logger);
    }

    /**
     * Build the cluster-ID guard for one check (issue #902).
     *
     * The guard is deliberately not stored: it takes `$this`-bound
     * closures, and a stored guard would close a
     * PdClient -&gt; guard -&gt; closure -&gt; PdClient cycle that only
     * `gc_collect_cycles()` reclaims. The guard holds no state beyond
     * the expected ID and the closures, so rebuilding it per check is
     * behaviour-identical.
     */
    private function clusterIdGuard(): ClusterIdGuard
    {
        return new ClusterIdGuard(
            $this->getClusterId(...),
            $this->setClusterId(...),
            $this->expectedClusterId,
            $this->logger,
        );
    }

    /**
     * Address the next PD RPC will be sent to (the discovered leader when
     * leader discovery has run). TimestampOracle reads this through the
     * shared closure so TSO follows the same leader as PdClient.
     */
    public function currentPdAddress(): string
    {
        return $this->currentAddress;
    }

    public function getTimestamp(?int $timeoutMs = null): int
    {
        return $this->oracle()->getTimestamp($timeoutMs);
    }

    public function getTimestampBatch(int $count, ?int $timeoutMs = null): array
    {
        return $this->oracle()->getTimestampBatch($count, $timeoutMs);
    }

    public function getLowResolutionTimestamp(?int $timeoutMs = null): int
    {
        return $this->oracle()->getLowResolutionTimestamp($timeoutMs);
    }

    private function oracle(): TimestampOracle
    {
        if (!$this->tso instanceof TimestampOracle) {
            // The oracle's callbacks must not bind $this (issue #902): a
            // callback stored in the oracle that captures the client
            // closes a PdClient -&gt; oracle -&gt; closure -&gt; PdClient cycle
            // reclaimed only by gc_collect_cycles(). Static closures over
            // a WeakReference break the cycle; the oracle is reachable
            // only through this client, so a dead reference means the
            // callbacks are unreachable too.
            $self = \WeakReference::create($this);
            $this->tso = new TimestampOracle(
                $this->grpc,
                static function () use ($self): string {
                    $client = $self->get();

                    return $client === null ? '' : $client->currentAddress;
                },
                static fn(): int|string|null => $self->get()?->getClusterId(),
                static function (int|string $clusterId) use ($self): void {
                    $self->get()?->setClusterId($clusterId);
                },
                $this->logger,
                $this->lowResMaxStalenessMs,
                poolSize: $this->tsoPoolSize,
                onTransportFailure: static function () use ($self): void {
                    $self->get()?->markAddressBad();
                },
                tsoTimeoutMs: $this->timeoutConfig->tsoTimeoutMs,
                expectedClusterId: $this->expectedClusterId,
            );
        }

        return $this->tso;
    }

    public function getRegion(string $key, ?int $timeoutMs = null): RegionInfo
    {
        $request = new GetRegionRequest();
        $request->setHeader($this->createHeader());
        $request->setRegionKey($this->codec->encodeRegionKey($key));

        /** @var GetRegionResponse $response */
        $response = $this->callWithClusterIdRetry(
            'GetRegion',
            $request,
            GetRegionResponse::class,
            timeoutMs: $timeoutMs,
        );

        $region = $response->getRegion();
        if (!$region instanceof \CrazyGoat\Proto\Metapb\Region) {
            // Fail closed: a fabricated regionId=0/leaderStoreId=1 would be
            // cached and silently misroute requests. Throw so the failure is
            // visible instead of corrupting the region cache.
            throw new TiKvException('PD GetRegion returned no region for key');
        }

        return RegionInfoMapper::fromProto($region, $response->getLeader(), $this->codec);
    }

    public function getPrevRegion(string $key, ?int $timeoutMs = null): ?RegionInfo
    {
        $request = new GetRegionRequest();
        $request->setHeader($this->createHeader());
        $request->setRegionKey($this->codec->encodeRegionKey($key));

        /** @var GetRegionResponse $response */
        $response = $this->callWithClusterIdRetry(
            'GetPrevRegion',
            $request,
            GetRegionResponse::class,
            timeoutMs: $timeoutMs,
        );

        $region = $response->getRegion();
        if (!$region instanceof \CrazyGoat\Proto\Metapb\Region) {
            // No adjacent region below the key: the first region of the
            // keyspace, or a gap. This is a normal answer, not an error.
            return null;
        }

        return RegionInfoMapper::fromProto($region, $response->getLeader(), $this->codec);
    }

    public function getKeyspaceId(string $name): int
    {
        $request = new LoadKeyspaceRequest();
        $request->setHeader($this->createHeader());
        $request->setName($name);

        /** @var LoadKeyspaceResponse $response */
        $response = $this->callWithClusterIdRetry(
            'LoadKeyspace',
            $request,
            LoadKeyspaceResponse::class,
            'keyspacepb.Keyspace',
        );
        $keyspace = $response->getKeyspace();
        if ($keyspace === null) {
            throw new TiKvException('PD LoadKeyspace returned no keyspace');
        }

        return (int) $keyspace->getId();
    }

    public function getStore(int $storeId): ?Store
    {
        $cached = $this->storeCache->get($storeId);
        if ($cached instanceof Store) {
            return $cached;
        }

        $request = new GetStoreRequest();
        $request->setHeader($this->createHeader());
        $request->setStoreId($storeId);

        /** @var GetStoreResponse $response */
        $response = $this->callWithClusterIdRetry(
            'GetStore',
            $request,
            GetStoreResponse::class,
        );

        $store = $response->getStore();
        if ($store instanceof Store) {
            $this->storeCache->put($store);
        }

        return $store;
    }

    public function invalidateStore(int $storeId): bool
    {
        if (!$this->storeCache->get($storeId) instanceof Store) {
            return false;
        }

        $this->storeCache->invalidate($storeId);

        return true;
    }

    /**
     * @return Store[]
     */
    public function getAllStores(): array
    {
        $request = new GetAllStoresRequest();
        $request->setHeader($this->createHeader());
        $request->setExcludeTombstoneStores(true);

        /** @var GetAllStoresResponse $response */
        $response = $this->callWithClusterIdRetry(
            'GetAllStores',
            $request,
            GetAllStoresResponse::class,
        );

        /** @var Store[] */
        return iterator_to_array($response->getStores());
    }

    /**
     * @return RegionInfo[]
     */
    public function scanRegions(string $startKey, string $endKey, int $limit = 0, ?int $timeoutMs = null): array
    {
        // Fail closed on a reversed range (issue #850): PD would answer an
        // undefined region list for it, and callers read that as "empty".
        RegionRangeClipper::assertForwardRangeOrder($startKey, $endKey, 'scanRegions');

        [$encodedStart, $encodedEnd] = $this->codec->encodeRange($startKey, $endKey);

        $request = new ScanRegionsRequest();
        $request->setHeader($this->createHeader());
        $request->setStartKey($encodedStart);
        $request->setEndKey($encodedEnd);
        $request->setLimit($limit);

        /** @var ScanRegionsResponse $response */
        $response = $this->callWithClusterIdRetry(
            'ScanRegions',
            $request,
            ScanRegionsResponse::class,
            timeoutMs: $timeoutMs,
        );

        $regions = [];
        $regionMetas = $response->getRegionMetas();
        $leaders = $response->getLeaders();

        foreach ($regionMetas as $index => $region) {
            /** @var \CrazyGoat\Proto\Metapb\Peer|null $leader */
            $leader = $leaders[$index] ?? null;
            $regions[] = RegionInfoMapper::fromProto($region, $leader, $this->codec);
        }

        // Fail closed on a misordered page (issue #901): every consumer
        // binary-searches or clips against this list in start-key order.
        RegionRangeClipper::assertRegionStartsOrdered($regions, 'ScanRegions');

        return $regions;
    }

    public function getClusterId(): int|string|null
    {
        return $this->clusterId === null ? null : ClusterId::toPublic($this->clusterId);
    }

    /**
     * Probe the PD member list to verify connectivity & discover cluster ID.
     *
     * Issues a `GetMembers` RPC against the configured PD address and learns
     * the cluster ID from the response header (if present) and the current
     * PD leader from the response's member list (issue #234 — the leader is
     * what every subsequent PD and TSO RPC targets, and `GetMembers` is the
     * RPC that reports it, so a health check that discarded it was
     * reporting less than it had learned). Returns the cluster ID on
     * success; returns null if the response carried no cluster ID header or
     * reported `0`. When an expected cluster ID is configured (issue #308,
     * SEC-05), a response without a cluster ID header is a protocol
     * violation and throws instead of returning null.
     * Unlike getRegion(), this call does NOT look up any user data and never
     * fails with "no region" — making it suitable as a health check.
     *
     * @throws GrpcException On transport error
     * @throws PdException On a PD-level error in the response header
     * @throws TiKvException On PD-level error
     */
    public function ping(): int|string|null
    {
        $request = new GetMembersRequest();
        $request->setHeader($this->createHeader());

        /** @var GetMembersResponse $response */
        $response = $this->callWithClusterIdRetry(
            'GetMembers',
            $request,
            GetMembersResponse::class,
        );

        $this->learnClusterId($response);
        $this->adoptDiscoveredLeader($response);

        return $this->getClusterId();
    }

    /**
     * Fetch the cluster's current GC safe point from PD.
     *
     * {@inheritdoc} The header error is raised by the shared choke point
     * ({@see checkHeader()}) as a {@see PdException}; the full contract
     * (including the fail-closed error handling) is documented on
     * PdClientInterface.
     */
    public function getGCSafePoint(): int
    {
        $request = new GetGCSafePointRequest();
        $request->setHeader($this->createHeader());

        /** @var GetGCSafePointResponse $response */
        $response = $this->callWithClusterIdRetry(
            'GetGCSafePoint',
            $request,
            GetGCSafePointResponse::class,
        );

        return $this->uint64ToInt($response->getSafePoint(), 'GC safe point');
    }

    /**
     * Register or refresh a service GC safe point with PD.
     *
     * {@inheritdoc}
     */
    public function updateServiceGCSafePoint(string $serviceId, int $safePoint, int $ttlSeconds): ?int
    {
        if ($serviceId === '') {
            throw new \InvalidArgumentException('serviceId must be a non-empty string');
        }
        if ($ttlSeconds <= 0 && $safePoint !== 0) {
            // Removal (ttl <= 0 — PD removes the service safe point for any
            // non-positive TTL) is defined against the existing
            // registration, not a new hold: PD ignores the safe point for
            // ttl <= 0, but a caller passing both a removal and a positive
            // hold is almost certainly confusing two operations.
            throw new \InvalidArgumentException(
                'safePoint must be 0 when ttlSeconds is <= 0 (removal)',
            );
        }

        $request = new UpdateServiceGCSafePointRequest();
        $request->setHeader($this->createHeader());
        $request->setServiceId($serviceId);
        $request->setSafePoint((string) $safePoint);
        $request->setTtl((string) $ttlSeconds);

        try {
            /** @var UpdateServiceGCSafePointResponse $response */
            $response = $this->callWithClusterIdRetry(
                'UpdateServiceGCSafePoint',
                $request,
                UpdateServiceGCSafePointResponse::class,
            );
        } catch (GrpcException | PdException $e) {
            // A cluster without service GC safe points is a supported
            // configuration, so "this PD does not implement the RPC" is a
            // soft failure: report "GC will not be held back" rather than
            // failing the caller. The soft-fail has to catch the header
            // error too (PdException) and not only the gRPC status, because
            // the shared choke point turns both into the same shape of
            // failure (issue #234).
            if (!$this->isUnsupportedFeatureError($e->getMessage())) {
                throw $e;
            }

            $this->logger->warning(
                'PD does not support service GC safe points; GC will not be held back',
                ['serviceId' => $serviceId, 'error' => $e->getMessage()],
            );

            return null;
        }

        return $this->uint64ToInt($response->getMinSafePoint(), 'min GC safe point');
    }

    /**
     * Convert a uint64 proto scalar to a PHP int, rejecting values above
     * PHP_INT_MAX.
     *
     * Real TSO-derived safe points (~1e17) sit far below 2^63, so the cast
     * is safe in practice — but the generated gencode intval()s an
     * out-of-range uint64 into a *negative* PHP int, and silently returning
     * a negative safe point would be worse than failing loudly.
     */
    private function uint64ToInt(int|string $raw, string $what): int
    {
        if (is_string($raw) && !preg_match('/^-?\d+$/', $raw)) {
            throw new TiKvException(sprintf('PD returned a non-numeric %s: %s', $what, $raw));
        }

        $value = (int) $raw;
        if (is_string($raw) && $raw !== (string) $value) {
            // A decimal string that does not round-trip through int is
            // either out of the 64-bit range (clamped to PHP_INT_MAX) or
            // non-canonical — both are protocol violations, not safe points.
            throw new TiKvException(sprintf('PD returned an invalid %s: %s', $what, $raw));
        }

        if ($value < 0) {
            // Either an out-of-range uint64 wrapped negative, or PD sent
            // nonsense; both are protocol violations, not safe points.
            throw new TiKvException(sprintf('PD returned an invalid %s: %s', $what, (string) $raw));
        }

        return $value;
    }

    public function setClusterId(int|string $clusterId): void
    {
        $canonical = ClusterId::normalizeExpected($clusterId, 'clusterId');
        if ($canonical === null) {
            // normalizeExpected() only returns null for a null input, which
            // the non-nullable parameter rules out.
            throw new \LogicException('Cluster ID must be set');
        }

        ClusterIdGuard::assertMatches($this->expectedClusterId, $this->clusterId, $canonical);

        $this->clusterId = $canonical;
    }

    public function close(): void
    {
        // PdClient does NOT own the GrpcClient — it is shared and managed
        // by the high-level client (RawKvClient or TxnKvClient). Only
        // close PdClient-specific resources.
        $this->storeCache->clear();
        $this->tso = null;
        $this->clusterId = null;
        // Reset the failover state too so a closed-then-reused client
        // re-runs leader discovery and starts from the first configured
        // endpoint again (the PD leader may have changed while closed).
        $this->leaderDiscovered = false;
        $this->currentAddress = $this->pdAddresses[0];
    }

    private function createHeader(): RequestHeader
    {
        $header = new RequestHeader();
        if ($this->clusterId !== null) {
            // The generated setter clamps a numeric string above PHP_INT_MAX
            // through intval(); the two's-complement int keeps the encoder's
            // uint64 varint correct (issue #818).
            $header->setClusterId(ClusterId::toSignedInt($this->clusterId));
        }

        return $header;
    }

    /**
     * Read the pdpb.Error out of a PD response header.
     *
     * PD reports request failures inside the response header (pdpb.Error)
     * rather than as gRPC status errors, so a response can carry a failure
     * with a gRPC `OK` status and an empty payload. Returns null when the
     * response carries no error — including a response that is not a pdpb
     * one at all (the `keyspacepb.Keyspace` service answers with its own
     * header shape).
     */
    private function headerError(Message $response): ?Error
    {
        if (!method_exists($response, 'getHeader')) {
            return null;
        }

        $header = $response->getHeader();
        if (!$header instanceof ResponseHeader) {
            return null;
        }

        $error = $header->getError();

        return $error instanceof Error ? $error : null;
    }

    /**
     * Fail closed on a PD application-level error carried in the response
     * header (issue #234).
     *
     * This is the *single* choke point: every PD response the client obtains
     * — from {@see callWithClusterIdRetry()} and from the GetMembers
     * discovery path — passes through here, so a method added later cannot
     * forget to check. A header carrying a pdpb.Error is an error even when
     * its message text is empty (a typed-but-silent error is still an
     * error), and treating it as success turns a documented fail-closed
     * method into a source of fabricated defaults: `getRegion()` throws
     * "returned no region", `getStore()` returns `null` (which becomes a
     * `StoreNotFoundException` for a store that does exist) and
     * `scanRegions()` returns `[]` — which makes
     * {@see \CrazyGoat\TiKV\Client\RawKv\RawKvRangeOps::deleteRange()}
     * return normally having deleted nothing, a correctness failure rather
     * than an outage.
     *
     * The presence of the error message is the signal; `pdpb.ErrorType` is
     * carried on the exception for classification only, so a *not leader*
     * rejection can be told apart from a `NOT_BOOTSTRAPPED` one.
     *
     * @throws PdException when the response header carries a pdpb.Error
     */
    private function checkHeader(Message $response, string $method): void
    {
        $error = $this->headerError($response);
        if (!$error instanceof Error) {
            return;
        }

        throw new PdException(
            $method,
            (int) $error->getType(),
            (string) $error->getMessage(),
        );
    }

    /**
     * True when an error text means "this PD does not implement the
     * requested feature" (old PD versions / GC v1 clusters).
     */
    private function isUnsupportedFeatureError(string $message): bool
    {
        return str_contains($message, 'Unknown method')
            || str_contains($message, 'unknown method')
            || str_contains($message, 'Unimplemented')
            || str_contains($message, 'unimplemented')
            || str_contains($message, 'not supported')
            || str_contains($message, 'Not Supported');
    }

    /**
     * Execute a PD gRPC call with automatic cluster ID mismatch retry and
     * multi-endpoint failover (issue #416, GAP-02; header errors #234).
     *
     * Three layers:
     *  - inner ({@see callCurrentAddressWithClusterIdRetry}): the historical
     *    "mismatch cluster id, need X but got 0" retry against one address,
     *    and the {@see checkHeader()} choke point that fails closed on a PD
     *    application-level error carried in the response header — on *every*
     *    response it obtains, so a returned response is always
     *    header-checked;
     *  - outer: on any remaining transport failure, on a *not leader* header
     *    error, or on a cluster-ID mismatch (header or surviving error
     *    string), the current address is marked bad, the PD leader is
     *    re-discovered via GetMembers against the remaining configured
     *    endpoints, and the call is retried against the new address — at
     *    most once per configured endpoint. A not-leader rejection is the one
     *    header error another endpoint can satisfy, so it rotates instead of
     *    failing; every other header error (`NOT_BOOTSTRAPPED`,
     *    `INVALID_VALUE`, …) is fatal here, because retrying cannot help.
     *    A cluster-ID mismatch is endpoint-specific too: another configured
     *    PD may serve the expected cluster (issue #819). The expected-ID and
     *    established-ID checks still run on every attempt, and the mismatch
     *    is rethrown once no endpoint remains.
     *
     * @template T of Message
     * @param class-string<T> $responseClass
     * @return T
     */
    private function callWithClusterIdRetry(
        string $method,
        Message $request,
        string $responseClass,
        string $service = 'pdpb.PD',
        ?int $timeoutMs = null,
    ): Message {
        $this->discoverLeaderOnce();

        $attempted = [];
        while (true) {
            $attempted[] = $this->currentAddress;
            try {
                return $this->callCurrentAddressWithClusterIdRetry(
                    $method,
                    $request,
                    $responseClass,
                    $service,
                    $timeoutMs,
                );
            } catch (PdException $e) {
                if (!$e->isNotLeader()) {
                    throw $e;
                }

                // Not-leader reuses the transport failover machinery rather
                // than a second rotation implementation: the endpoint is
                // just as unusable, so the same "re-discover, retry once per
                // remaining endpoint" rule applies (issue #234).
                $next = $this->failoverAfterNotLeader($e, $method, $attempted);
                if ($next === null) {
                    throw $e;
                }
                $this->currentAddress = $next;
            } catch (GrpcException $e) {
                // A mismatch error string that survived the inner retry means
                // this endpoint still serves another cluster. It is as
                // unusable as a dead one, so it takes the same rotation path
                // (issue #819); the transport branch handles everything else.
                $next = ClusterIdGuard::extractFromError($e->getMessage()) !== null
                    ? $this->failoverAfterClusterIdMismatch($e, $method, $attempted)
                    : $this->failoverAfterTransportFailure($e, $method, $attempted);
                if ($next === null) {
                    throw $e;
                }
                $this->currentAddress = $next;
            } catch (InvalidStateException $e) {
                // A closed transport is not a cluster-ID mismatch: rotation
                // would only repeat the same failure on every endpoint.
                throw $e;
            } catch (TiKvException $e) {
                // A response header naming another cluster (or carrying none
                // while an expected ID is configured) escapes the inner
                // layer as a TiKvException. The endpoint cannot serve this
                // call, but another configured one may (issue #819). Only
                // cluster-ID failures reach here: the inner layer's other
                // throws are PdException and GrpcException, caught above.
                $next = $this->failoverAfterClusterIdMismatch($e, $method, $attempted);
                if ($next === null) {
                    throw $e;
                }
                $this->currentAddress = $next;
            }
        }
    }

    /**
     * On first use with multiple endpoints, prefer the PD leader.
     *
     * Discovery is best-effort: any failure (single endpoint, unreachable
     * peers) leaves the current address in place — the failover path will
     * rediscover on the first transport failure.
     */
    private function discoverLeaderOnce(): void
    {
        if ($this->leaderDiscovered || count($this->pdAddresses) < 2) {
            return;
        }

        $this->leaderDiscovered = true;
        try {
            $leader = $this->discoverLeaderAddress([]);
            if ($leader !== null) {
                $this->currentAddress = $leader;
            }
        } catch (GrpcException | TiKvException) {
            // Nearly unreachable: discoverLeaderAddress() catches these per
            // endpoint. Kept as defense in depth — discovery is opportunistic
            // and must never break the PD call it precedes; fall back to the
            // configured order (the failover path will rediscover on the
            // first transport failure).
        }
    }

    /**
     * Mark the current address bad and find another member to try.
     *
     * Runs GetMembers against every configured endpoint that has not been
     * tried yet; on success switches to the discovered leader (when it is
     * one of our endpoints and not already failed) or to the endpoint that
     * answered the discovery call. Returns null when every endpoint is down.
     *
     * @param list<string> $attempted addresses already tried for this call
     */
    private function failoverAfterTransportFailure(GrpcException $e, string $method, array $attempted): ?string
    {
        return $this->failoverToAnotherEndpoint($e, 'PD endpoint failed, attempting failover', $method, $attempted);
    }

    /**
     * A not-leader header error makes the current endpoint as unusable as a
     * dead one, so it takes the same re-discovery path (issue #234) — the
     * same "retry once per remaining configured endpoint" rule, the same
     * {@see discoverLeaderAddress()}, and the same budget. Not a second
     * rotation implementation on purpose: the two failure modes differ only
     * in *why* the endpoint cannot serve the call.
     *
     * @param list<string> $attempted
     */
    private function failoverAfterNotLeader(PdException $e, string $method, array $attempted): ?string
    {
        return $this->failoverToAnotherEndpoint(
            $e,
            'PD answered not-leader, rotating to another endpoint',
            $method,
            $attempted,
        );
    }

    /**
     * A cluster-ID mismatch (a response header naming another cluster, or an
     * error string that survived the inner retry) makes the endpoint unable
     * to serve this call, exactly like a dead one. It takes the same
     * re-discovery path, the same "retry once per remaining configured
     * endpoint" rule and the same budget (issue #819). The identity check
     * still runs on every retry; only a *different* endpoint can satisfy it.
     *
     * @param list<string> $attempted
     */
    private function failoverAfterClusterIdMismatch(TiKvException $e, string $method, array $attempted): ?string
    {
        return $this->failoverToAnotherEndpoint(
            $e,
            'PD endpoint reported a different cluster ID, rotating to another endpoint',
            $method,
            $attempted,
        );
    }

    /**
     * @param list<string> $attempted addresses already tried for this call
     */
    private function failoverToAnotherEndpoint(
        TiKvException $e,
        string $logMessage,
        string $method,
        array $attempted,
    ): ?string {
        $this->logger->warning($logMessage, [
            'method' => $method,
            'failedAddress' => $this->currentAddress,
            'error' => $e->getMessage(),
        ]);

        try {
            $next = $this->discoverLeaderAddress($attempted);
        } catch (\Throwable $discoveryError) {
            // Nearly unreachable: discoverLeaderAddress() catches per
            // endpoint. Kept as defense in depth — a throw here would abort
            // the failover instead of reporting the original error.
            $this->logger->warning('PD leader rediscovery failed', [
                'error' => $discoveryError->getMessage(),
            ]);
            return null;
        }

        if ($next === null) {
            return null;
        }

        $this->logger->info('PD failover selected new address', ['newAddress' => $next]);

        return $next;
    }

    /**
     * Ask PD for its member list and resolve the leader's client URL.
     *
     * Tries each configured endpoint not in $excluded until one answers.
     * Returns the leader member's client URL when it maps to one of our
     * configured endpoints (and is not excluded); otherwise the URL of the
     * endpoint that answered (PD followers answer GetMembers too and carry
     * the current leader in the response). Returns null when the response
     * carries no usable leader/members.
     *
     * @param list<string> $excluded
     */
    private function discoverLeaderAddress(array $excluded): ?string
    {
        foreach ($this->pdAddresses as $candidate) {
            if (in_array($candidate, $excluded, true)) {
                continue;
            }

            try {
                $response = $this->callGetMembers($candidate);
            } catch (\Throwable) {
                // Any per-candidate failure (transport, cluster ID, or an
                // unparsable wire answer) skips this endpoint; letting it
                // escape would mask the original failover reason (#819).
                continue;
            }

            $leaderUrl = $this->resolveLeaderUrl($response);
            if (
                $leaderUrl !== null
                && !in_array($leaderUrl, $excluded, true)
                && in_array($leaderUrl, $this->pdAddresses, true)
            ) {
                return $leaderUrl;
            }

            // No usable leader mapping — the endpoint that answered is as
            // good a next hop as any (it is reachable and knows the leader).
            // $candidate cannot be excluded here: the loop top skipped
            // excluded candidates already.
            return $candidate;
        }

        return null;
    }

    private function callGetMembers(string $address): GetMembersResponse
    {
        $request = new GetMembersRequest();
        $request->setHeader($this->createHeader());

        /** @var GetMembersResponse $response */
        $response = $this->grpc->call(
            $address,
            'pdpb.PD',
            'GetMembers',
            $request,
            GetMembersResponse::class,
            $this->timeoutConfig->pdTimeoutMs,
        );

        $this->learnClusterId($response);
        // The discovery path is the *other* producer of PD responses, so it
        // gets the same choke point as callWithClusterIdRetry(). A
        // GetMembers answer carrying a header error is not a member list;
        // the caller (discoverLeaderAddress) treats the endpoint as not
        // having answered and moves to the next one.
        $this->checkHeader($response, 'GetMembers');

        return $response;
    }

    /**
     * Point the client at the leader a GetMembers response names.
     *
     * Called from {@see ping()}, whose whole purpose is to probe PD and
     * learn about it: `GetMembers` is the RPC that reports the leader and
     * the member URLs, and discarding everything but the cluster ID (the
     * pre-#234 behaviour) threw away the one answer a health check should
     * act on. A leader URL that is not one of the configured endpoints is
     * ignored — it is an address PD advertises that we were never given, and
     * the configured-endpoint validation is what keeps a rogue PD from
     * redirecting traffic.
     */
    private function adoptDiscoveredLeader(GetMembersResponse $response): void
    {
        $this->leaderDiscovered = true;

        $leader = $this->resolveLeaderUrl($response);
        if ($leader === null || !in_array($leader, $this->pdAddresses, true)) {
            return;
        }

        $this->currentAddress = $leader;
        $this->logger->info('PD leader recorded from GetMembers', ['newAddress' => $leader]);
    }

    /**
     * Resolve the client URL of the member whose ID equals
     * GetMembersResponse.leader.member_id.
     *
     * Returns the leader's first client URL that maps to one of the
     * configured endpoints when one exists; otherwise the leader's first
     * client URL — which may NOT be one of the configured endpoints (PD may
     * advertise addresses we were not given). The caller must therefore
     * validate the returned URL against the configured endpoints before
     * using it. Returns null when there is no leader member, the leader is
     * absent from the member list, or the leader has no client URLs.
     */
    private function resolveLeaderUrl(GetMembersResponse $response): ?string
    {
        $leader = $response->getLeader();
        if (!$leader instanceof \CrazyGoat\Proto\Pdpb\Member) {
            return null;
        }

        $leaderMemberId = (string) $leader->getMemberId();
        foreach ($response->getMembers() as $member) {
            if ((string) $member->getMemberId() !== $leaderMemberId) {
                continue;
            }

            $urls = [];
            foreach ($member->getClientUrls() as $url) {
                $urls[] = (string) $url;
            }

            foreach ($urls as $url) {
                if (in_array($url, $this->pdAddresses, true)) {
                    return $url;
                }
            }

            return $urls[0] ?? null;
        }

        return null;
    }

    /**
     * Called by TimestampOracle (via the onTransportFailure callback) when a
     * TSO RPC fails at transport level or reports another cluster ID, so the
     * next call — PD's or TSO's — targets another endpoint (issue #819).
     */
    private function markAddressBad(): void
    {
        $failed = $this->currentAddress;
        $next = $this->discoverLeaderAddress([$failed]);
        if ($next !== null) {
            $this->currentAddress = $next;
            $this->logger->info('PD failover after TSO transport failure', ['newAddress' => $next]);
        }
    }

    /**
     * Execute a PD gRPC call against the current address with automatic
     * cluster ID mismatch retry.
     *
     * On first connect the client sends cluster_id=0. PD may reject with
     * "mismatch cluster id, need X but got 0". We extract X, cache it,
     * and retry exactly once.
     *
     * This is also the {@see checkHeader()} choke point: it runs on *both*
     * responses (the first attempt and the cluster-id retry), so a response
     * this method returns is always header-checked, whatever
     * {@see callWithClusterIdRetry()} grows in future.
     *
     * @template T of Message
     * @param class-string<T> $responseClass
     * @return T
     */
    private function callCurrentAddressWithClusterIdRetry(
        string $method,
        Message $request,
        string $responseClass,
        string $service = 'pdpb.PD',
        ?int $timeoutMs = null,
    ): Message {
        $deadlineMs = $timeoutMs ?? $this->timeoutConfig->pdTimeoutMs;
        if ($this->debugEnabled) {
            $this->logger->debug('PD gRPC call', ['method' => $method, 'address' => $this->currentAddress]);
        }
        try {
            $response = $this->grpc->call(
                $this->currentAddress,
                $service,
                $method,
                $request,
                $responseClass,
                $deadlineMs,
            );

            $this->learnClusterId($response);
            $this->checkHeader($response, $method);

            return $response;
        } catch (GrpcException $e) {
            $extractedId = ClusterIdGuard::extractFromError($e->getMessage());
            if ($extractedId !== null) {
                // The error string is server-controlled: validate it before
                // adopting it, so it cannot override an expected or an
                // already-established cluster ID (issue #308, SEC-05).
                $this->clusterIdGuard()->checkReportedInError($extractedId);

                $this->logger->warning(
                    'Cluster ID mismatch, retrying',
                    ['method' => $method, 'clusterId' => $extractedId],
                );
                $this->setClusterId($extractedId);
                if (method_exists($request, 'setHeader')) {
                    $request->setHeader($this->createHeader());
                }

                $response = $this->grpc->call(
                    $this->currentAddress,
                    $service,
                    $method,
                    $request,
                    $responseClass,
                    $deadlineMs,
                );

                $this->learnClusterId($response);
                $this->checkHeader($response, $method);

                return $response;
            }

            throw $e;
        }
    }

    /**
     * Verify the cluster ID from a successful PD response header.
     *
     * The learning and verification rules live in {@see ClusterIdGuard} and
     * are shared with {@see TimestampOracle} (issue #250, REG-19). Every
     * response is checked, not only the first one: a later header naming a
     * different cluster throws before the response reaches the caller. When
     * an expected cluster ID is configured (issue #308, SEC-05), a response
     * without a cluster-ID header is a protocol violation: leaving the ID
     * unset would let a server bypass the check simply by omitting the
     * header.
     */
    private function learnClusterId(Message $response): void
    {
        $header = method_exists($response, 'getHeader') ? $response->getHeader() : null;

        if (!is_object($header) || !method_exists($header, 'getClusterId')) {
            $this->clusterIdGuard()->check(null);

            return;
        }

        /** @var int|string $clusterId */
        $clusterId = $header->getClusterId();
        $this->clusterIdGuard()->check($clusterId);
    }
}
