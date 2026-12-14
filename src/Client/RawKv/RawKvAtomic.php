<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\RawKv;

use CrazyGoat\Proto\Kvrpcpb\RawCASRequest;
use CrazyGoat\Proto\Kvrpcpb\RawCASResponse;
use CrazyGoat\TiKV\Client\Exception\CasIndeterminateException;
use CrazyGoat\TiKV\Client\Exception\GrpcException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Grpc\GrpcClientInterface;
use CrazyGoat\TiKV\Client\Grpc\GrpcStatusCode;
use CrazyGoat\TiKV\Client\Grpc\SlowLog;
use CrazyGoat\TiKV\Client\Grpc\SlowLogConfig;
use CrazyGoat\TiKV\Client\Grpc\SlowLogOperation;
use CrazyGoat\TiKV\Client\Grpc\TimeoutConfig;
use CrazyGoat\TiKV\Client\Region\RegionContextFactory;
use CrazyGoat\TiKV\Client\Region\RegionErrorHandler;
use CrazyGoat\TiKV\Client\Region\RegionResolver;
use CrazyGoat\TiKV\Client\Region\RequestContextOptions;
use CrazyGoat\TiKV\Client\Region\ResourceControl;
use CrazyGoat\TiKV\Client\Retry\ErrorKind;
use CrazyGoat\TiKV\Client\Retry\RetryExecutor;
use CrazyGoat\TiKV\Client\Retry\RetryVerdict;
use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

final readonly class RawKvAtomic
{
    private KeyRedactorInterface $keyRedactor;

    public function __construct(
        private GrpcClientInterface $grpc,
        private RegionResolver $regionResolver,
        private TimeoutConfig $timeoutConfig,
        private LoggerInterface $logger = new NullLogger(),
        private ?SlowLogConfig $slowLogConfig = null,
        /** Optional Context control fields applied to every request (issue #426). */
        private ?RequestContextOptions $requestContext = null,
        /** Resource-control metadata carried on every request (issue #427). */
        private ResourceControl $resourceControl = new ResourceControl(),
        ?KeyRedactorInterface $keyRedactor = null,
    ) {
        $this->keyRedactor = $keyRedactor ?? KeyRedactor::shared();
    }

    public function compareAndSwap(
        string $key,
        ?string $expectedValue,
        string $newValue,
        int $ttl,
        RetryExecutor $retryExecutor,
        string $columnFamily = '',
    ): CasResult {
        // CAS (and therefore putIfAbsent) is not idempotent: if the server
        // applied the write and the response was lost, retrying on a
        // transport error would re-send the CAS against the new state and
        // report a false failure (issue #239). Region errors (NotLeader,
        // EpochNotMatch, …) are rejected *before* the write is proposed and
        // remain safe to retry. A transport error on the RawCompareAndSwap
        // RPC itself leaves the outcome indeterminate; it is wrapped in
        // CasIndeterminateException at the call site, with the GrpcException
        // preserved as `previous`.
        //
        // A GrpcException from region or store resolution (PD unreachable)
        // is definitive — the request was never sent — so it is rethrown
        // unchanged instead of being reported as an indeterminate swap.
        // The fatal verdict runs the executor's own fatal path, which also
        // closes a broken channel (issue #534).
        $classifier = static function (TiKvException $e): RetryVerdict {
            if ($e instanceof CasIndeterminateException) {
                // Never retried, whatever a client-level classifier says:
                // a per-call verdict wins over options['retryClassifier']
                // (issue #719 precedence), and re-sending a CAS whose
                // outcome is unknown could report a false failure.
                return RetryVerdict::fatal();
            }

            if ($e instanceof GrpcException) {
                return RetryVerdict::fatal();
            }

            // No opinion on everything else: fall through to the executor's
            // client-level classifier (issue #719) and then the built-in
            // classification. Returning ErrorClassifier::classify() here
            // would be a per-call verdict and would shadow
            // options['retryClassifier'] for CAS/putIfAbsent.
            return RetryVerdict::pass();
        };

        $targetStoreId = null;

        return $retryExecutor->execute($key, function () use (
            $key,
            $expectedValue,
            $newValue,
            $ttl,
            $columnFamily,
            &$targetStoreId,
        ): CasResult {
            // Reset per attempt: a failure inside getRegionInfo() must not
            // report the previous attempt's store (issue #197, #434).
            $targetStoreId = null;
            $region = $this->regionResolver->getRegionInfo($key);
            $targetStoreId = $region->leaderStoreId;
            $address = $this->regionResolver->resolveStoreAddress($region->leaderStoreId);

            $request = new RawCASRequest();
            $request->setContext(RegionContextFactory::fromRegionInfo(
                $region,
                requestContext: $this->requestContext,
                resourceControl: $this->resourceControl,
            ));
            $request->setKey($key);
            $request->setValue($newValue);

            if ($expectedValue === null) {
                $request->setPreviousNotExist(true);
            } else {
                $request->setPreviousNotExist(false);
                $request->setPreviousValue($expectedValue);
            }

            if ($ttl > 0) {
                $request->setTtl($ttl);
            }
            if ($columnFamily !== '') {
                $request->setCf($columnFamily);
            }

            try {
                $response = $this->measure(SlowLogOperation::Write, $key, fn(): RawCASResponse => $this->grpc->call(
                    $address,
                    'tikvpb.Tikv',
                    'RawCompareAndSwap',
                    $request,
                    RawCASResponse::class,
                    $this->timeoutConfig->writeTimeoutMs,
                ));
            } catch (GrpcException $e) {
                if (!$this->isIndeterminateTransportFailure($e)) {
                    // The server rejected the request before applying it (bad
                    // credentials, invalid argument, resource exhaustion, …):
                    // the swap definitively did not happen.
                    throw $e;
                }

                // The request may have been applied and its response lost, so
                // the outcome is indeterminate. Do not retry, and do not let
                // a bare transport exception look like a definitive failure.
                throw new CasIndeterminateException(
                    sprintf(
                        'RawCompareAndSwap failed at the transport level for key %s;'
                        . ' the swap outcome is indeterminate. Re-read the key to'
                        . ' determine whether the write was applied',
                        $this->keyRedactor->redactKey($key),
                    ),
                    $e,
                );
            }
            /** @var RawCASResponse $response */
            try {
                RegionErrorHandler::check($response, keyRedactor: $this->keyRedactor);
            } catch (RegionException $e) {
                if ($e->errorKind === ErrorKind::UndeterminedResult) {
                    // The region error reports an unknown outcome: the
                    // server may have applied the swap and lost which way
                    // it went. A CAS is not idempotent, so re-sending it
                    // (the classifier's plain RegionMiss retry) could
                    // report a false failure against the new state. Surface
                    // the indeterminate outcome instead (issue #853), with
                    // the RegionException preserved as `previous`.
                    throw new CasIndeterminateException(
                        sprintf(
                            'RawCompareAndSwap was answered with UndeterminedResult for key %s;'
                            . ' the swap outcome is indeterminate. Re-read the key to'
                            . ' determine whether the write was applied',
                            $this->keyRedactor->redactKey($key),
                        ),
                        $e,
                    );
                }

                throw $e;
            }

            $error = $response->getError();
            if ($error !== '') {
                throw new RegionException('RawCompareAndSwap', $error);
            }

            return new CasResult(
                swapped: $response->getSucceed(),
                previousValue: $response->getPreviousNotExist() ? null : $response->getPreviousValue(),
            );
        }, $classifier, targetStoreId: static function () use (&$targetStoreId): ?int {
            return $targetStoreId;
        });
    }

    /**
     * Whether a gRPC failure on the CAS request leaves the outcome unknown.
     *
     * A status that rejects the request before it is applied is definitive:
     * the swap did not happen, and reporting it as indeterminate would push
     * the caller into an unnecessary re-read (or, worse, a lock owner to
     * believe it may hold a lock it never acquired). The remaining statuses —
     * a lost response, a deadline, a reset connection, an internal or unknown
     * error, an unrecognised code — can arrive after the server applied the
     * write, so they are indeterminate.
     */
    private function isIndeterminateTransportFailure(GrpcException $e): bool
    {
        $status = GrpcStatusCode::tryFrom($e->grpcStatusCode);

        return !in_array(
            $status,
            [
                GrpcStatusCode::InvalidArgument,
                GrpcStatusCode::NotFound,
                GrpcStatusCode::AlreadyExists,
                GrpcStatusCode::PermissionDenied,
                GrpcStatusCode::ResourceExhausted,
                GrpcStatusCode::FailedPrecondition,
                GrpcStatusCode::OutOfRange,
                GrpcStatusCode::Unimplemented,
                GrpcStatusCode::Unauthenticated,
            ],
            true,
        );
    }

    /**
     * Measure the execution time of a callable and log a warning if it
     * exceeds the configured threshold for the given operation type.
     *
     * @template T
     * @param callable(): T $fn
     * @return T
     */
    private function measure(SlowLogOperation $operation, string $key, callable $fn): mixed
    {
        return SlowLog::measure($this->slowLogConfig, $this->logger, $operation, $key, $fn, keyRedactor: $this->keyRedactor);
    }
}
