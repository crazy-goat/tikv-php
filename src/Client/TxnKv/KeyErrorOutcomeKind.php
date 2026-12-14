<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\TxnKv;

/**
 * The variant class a {@see KeyErrorMapper} call decided on (issue #847).
 * TiKV co-sets fields (e.g. `retryable` with `conflict` or
 * `txn_lock_not_found`), so the mapper — not each handler — owns the
 * precedence that picks exactly one of these per error.
 */
enum KeyErrorOutcomeKind
{
    case Locked;
    case Deadlock;
    case Conflict;
    /** A named structured variant the profile treats as fatal; detail is its tag. */
    case Named;
    /** `txn_not_found` / `txn_lock_not_found` where the profile treats them as success. */
    case TxnGone;
    /** The compatibility `abort` string; detail is its (unsanitised) text. */
    case Abort;
    /** The compatibility `retryable` string; detail is its (unsanitised) text. */
    case Retryable;
    /** No variant the profile distinguishes; detail is the describer text. */
    case Unknown;
}
