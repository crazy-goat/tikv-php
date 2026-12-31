<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Region;

use CrazyGoat\TiKV\Client\Util\ServerText;

/**
 * Formats a KeyError variant field into a human-readable detail string.
 *
 * Shared by RegionErrorHandler (per-key errors inside region-error
 * responses) and TwoPhaseCommitter::handleHeartbeatError() (issue #492),
 * so both surfaces describe every KeyError variant identically.
 */
final class KeyErrorDescriber
{
    /**
     * @param string $operation operation label for the empty-payload
     *     fallback (issue #847): an error with no variant set renders as
     *     `unknown error during <operation>` instead of a bare
     *     `unknown error`, so the message keeps its context. Callers that
     *     already prefix the operation may pass '' (the default) and get
     *     the historical text. Never key material either way.
     */
    public static function describe(?object $keyError, string $operation = ''): string
    {
        if ($keyError === null) {
            return self::unknownText($operation);
        }

        $parts = [];

        // String variant fields: include the payload text (lowercase prefix,
        // matching the historical RegionErrorHandler message format).
        foreach (['getRetryable' => 'retryable', 'getAbort' => 'abort'] as $method => $name) {
            if (method_exists($keyError, $method)) {
                $v = $keyError->{$method}();
                if ($v !== '' && $v !== null) {
                    $parts[] = "{$name}: " . ServerText::sanitise((string) $v);
                }
            }
        }

        // Message variant fields: variant name is the detail.
        foreach (self::MESSAGE_FIELDS as $method) {
            if (method_exists($keyError, $method)) {
                $value = $keyError->{$method}();
                if ($value !== null) {
                    $parts[] = substr($method, 3);
                }
            }
        }

        return $parts !== [] ? implode(', ', $parts) : self::unknownText($operation);
    }

    private static function unknownText(string $operation): string
    {
        return $operation !== '' ? "unknown error during {$operation}" : 'unknown error';
    }

    private const MESSAGE_FIELDS = [
        'getLocked', 'getConflict', 'getAlreadyExist', 'getDeadlock',
        'getCommitTsExpired', 'getTxnNotFound', 'getCommitTsTooLarge',
        'getAssertionFailed', 'getPrimaryMismatch', 'getTxnLockNotFound',
    ];
}
