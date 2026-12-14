<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\TxnKv;

/**
 * The operation whose KeyError precedence a {@see KeyErrorMapper} call
 * applies (issue #847). Each profile carries its own explicit precedence
 * table and success set; the handlers differ only there, not in variant
 * scanning that used to be copy-pasted (and occasionally missed — #559).
 */
enum KeyErrorProfile
{
    /** KvTxnHeartBeat: compatibility strings win; `locked` is never resolved. */
    case Heartbeat;
    /** KvPrewrite: the full structured set, fail-closed on unknown variants. */
    case Prewrite;
    /** KvCommit: only the compatibility strings are distinguished. */
    case Commit;
    /** KvBatchRollback / KvPessimisticRollback: `txn_not_found` variants are success. */
    case Rollback;
    /** KvPessimisticLock: deadlock first, `locked` retried in-loop. */
    case PessimisticLock;
    /** KvGet / KvBatchGet / KvScan per-pair errors. */
    case Read;
    /** KvResolveLock responses (LockResolver): abort/gone fail, retryable retries. */
    case ResolveLock;
}
