<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\TxnKv;

use CrazyGoat\Proto\Kvrpcpb\KeyError;
use CrazyGoat\TiKV\Client\Region\KeyErrorDescriber;

/**
 * The single KeyError → outcome mapping (issue #847), shared by the
 * heartbeat, prewrite, commit, rollback, pessimistic-lock, read and
 * resolve-lock handlers. Before this class every handler re-implemented
 * the `locked`/`retryable`/`abort`/fallback branches with different
 * precedence — the shape that let #559 ship (one handler missed the
 * fail-closed fallback).
 *
 * TiKV does NOT set at most one variant field: newer releases co-set the
 * compatibility `retryable` string with `conflict` and with
 * `txn_lock_not_found`. Each profile therefore decides structured
 * variants before the compatibility strings, except where a documented
 * precedence says otherwise:
 *
 * - Heartbeat: `retryable`, then `abort`, then `locked` (never resolved —
 *   the only lock a heartbeat can report is the caller's own primary).
 * - Prewrite: `deadlock`, `locked`, `conflict`, the named variants,
 *   then `abort`, then `retryable`. (Before #847 the strings were tested
 *   before the named variants; the flip changes only the message text
 *   on co-set errors, still `TransactionConflictException`.)
 * - PessimisticLock: `deadlock`, `locked`, `conflict`, then `abort`,
 *   then `retryable` (same message-only flip as prewrite).
 * - Read: `locked`, then `abort`, then `retryable` — a co-set GC abort
 *   surfaces as the typed `TxnAbortedByGcException` (#847).
 * - Rollback: `locked`, then `abort` (a fatal abort is never swallowed by
 *   a structured variant — #559), then the success variants
 *   `txn_not_found`/`txn_lock_not_found`, then `conflict`, then `retryable`.
 * - Commit: `retryable`, then `abort`; every structured variant stays
 *   Unknown (fail-closed base exception), as before.
 * - ResolveLock: `abort`, then `txn_not_found`/`txn_lock_not_found` as
 *   Named (fatal here — unlike rollback, a resolve response cannot prove
 *   the lock is gone), then `retryable`.
 *
 * `$operation` only feeds the empty-payload fallback text
 * ({@see KeyErrorDescriber::describe()}); it never carries key material.
 */
final class KeyErrorMapper
{
    public static function map(KeyError $error, KeyErrorProfile $profile, string $operation = ''): KeyErrorOutcome
    {
        return match ($profile) {
            KeyErrorProfile::Heartbeat => self::mapHeartbeat($error, $operation),
            KeyErrorProfile::Prewrite => self::mapPrewrite($error, $operation),
            KeyErrorProfile::Commit => self::mapCommit($error, $operation),
            KeyErrorProfile::Rollback => self::mapRollback($error, $operation),
            KeyErrorProfile::PessimisticLock => self::mapPessimisticLock($error, $operation),
            KeyErrorProfile::Read => self::mapRead($error, $operation),
            KeyErrorProfile::ResolveLock => self::mapResolveLock($error, $operation),
        };
    }

    private static function mapHeartbeat(KeyError $error, string $operation): KeyErrorOutcome
    {
        if (($retryable = $error->getRetryable()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Retryable, detail: $retryable);
        }
        if (($abort = $error->getAbort()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Abort, detail: $abort);
        }
        if (($locked = $error->getLocked()) !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Locked, locked: $locked);
        }

        return self::unknown($error, $operation);
    }

    private static function mapPrewrite(KeyError $error, string $operation): KeyErrorOutcome
    {
        if (($deadlock = $error->getDeadlock()) !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Deadlock, deadlock: $deadlock);
        }
        if (($locked = $error->getLocked()) !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Locked, locked: $locked);
        }
        if ($error->getConflict() !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Conflict);
        }
        // Named but previously unhandled variants (issue #214, TXN-09):
        // each is a definite, typed client outcome. `commit_ts_expired`
        // and `txn_lock_not_found` deliberately stay Unknown (fail-closed
        // describer fallback), as before.
        $named = self::namedVariant([
            'already_exist' => $error->getAlreadyExist(),
            'assertion_failed' => $error->getAssertionFailed(),
            'primary_mismatch' => $error->getPrimaryMismatch(),
            'txn_not_found' => $error->getTxnNotFound(),
            'commit_ts_too_large' => $error->getCommitTsTooLarge(),
        ]);
        if ($named instanceof KeyErrorOutcome) {
            return $named;
        }
        if (($abort = $error->getAbort()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Abort, detail: $abort);
        }
        if (($retryable = $error->getRetryable()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Retryable, detail: $retryable);
        }

        return self::unknown($error, $operation);
    }

    private static function mapCommit(KeyError $error, string $operation): KeyErrorOutcome
    {
        if (($retryable = $error->getRetryable()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Retryable, detail: $retryable);
        }
        if (($abort = $error->getAbort()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Abort, detail: $abort);
        }

        return self::unknown($error, $operation);
    }

    private static function mapRollback(KeyError $error, string $operation): KeyErrorOutcome
    {
        if (($locked = $error->getLocked()) !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Locked, locked: $locked);
        }
        // `abort` before the success variants: a known-fatal transaction
        // must never be swallowed as "already gone" (#559).
        if (($abort = $error->getAbort()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Abort, detail: $abort);
        }
        // The lock (or the whole transaction) is already gone: nothing left
        // to clean up. Checked before `conflict`/`retryable` because TiKV
        // co-sets `retryable` with `txn_lock_not_found` (newer releases).
        if ($error->getTxnNotFound() !== null || $error->getTxnLockNotFound() !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::TxnGone);
        }
        if ($error->getConflict() !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Conflict);
        }
        if (($retryable = $error->getRetryable()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Retryable, detail: $retryable);
        }

        return self::unknown($error, $operation);
    }

    private static function mapPessimisticLock(KeyError $error, string $operation): KeyErrorOutcome
    {
        if (($deadlock = $error->getDeadlock()) !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Deadlock, deadlock: $deadlock);
        }
        if (($locked = $error->getLocked()) !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Locked, locked: $locked);
        }
        if ($error->getConflict() !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Conflict);
        }
        if (($abort = $error->getAbort()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Abort, detail: $abort);
        }
        if (($retryable = $error->getRetryable()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Retryable, detail: $retryable);
        }

        return self::unknown($error, $operation);
    }

    private static function mapRead(KeyError $error, string $operation): KeyErrorOutcome
    {
        if (($locked = $error->getLocked()) !== null) {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Locked, locked: $locked);
        }
        // `abort` before `retryable` (issue #847): a GC abort co-set with
        // the compatibility string must surface as the typed
        // TxnAbortedByGcException, not as a generic conflict.
        if (($abort = $error->getAbort()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Abort, detail: $abort);
        }
        if (($retryable = $error->getRetryable()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Retryable, detail: $retryable);
        }

        return self::unknown($error, $operation);
    }

    private static function mapResolveLock(KeyError $error, string $operation): KeyErrorOutcome
    {
        if (($abort = $error->getAbort()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Abort, detail: $abort);
        }
        $named = self::namedVariant([
            'txn_not_found' => $error->getTxnNotFound(),
            'txn_lock_not_found' => $error->getTxnLockNotFound(),
        ]);
        if ($named instanceof KeyErrorOutcome) {
            return $named;
        }
        if (($retryable = $error->getRetryable()) !== '') {
            return new KeyErrorOutcome(KeyErrorOutcomeKind::Retryable, detail: $retryable);
        }

        return self::unknown($error, $operation);
    }

    /**
     * @param array<string, mixed> $variants tag => variant payload (null when unset)
     */
    private static function namedVariant(array $variants): ?KeyErrorOutcome
    {
        foreach ($variants as $tag => $value) {
            if ($value !== null) {
                return new KeyErrorOutcome(KeyErrorOutcomeKind::Named, detail: $tag);
            }
        }

        return null;
    }

    private static function unknown(KeyError $error, string $operation): KeyErrorOutcome
    {
        return new KeyErrorOutcome(
            KeyErrorOutcomeKind::Unknown,
            detail: KeyErrorDescriber::describe($error, $operation),
        );
    }
}
