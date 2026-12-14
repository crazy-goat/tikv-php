<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\TxnKv;

use CrazyGoat\Proto\Kvrpcpb\AlreadyExist;
use CrazyGoat\Proto\Kvrpcpb\Deadlock;
use CrazyGoat\Proto\Kvrpcpb\KeyError;
use CrazyGoat\Proto\Kvrpcpb\LockInfo;
use CrazyGoat\Proto\Kvrpcpb\TxnLockNotFound;
use CrazyGoat\Proto\Kvrpcpb\WriteConflict;
use CrazyGoat\TiKV\Client\Region\KeyErrorDescriber;
use CrazyGoat\TiKV\Client\TxnKv\KeyErrorMapper;
use CrazyGoat\TiKV\Client\TxnKv\KeyErrorOutcomeKind;
use CrazyGoat\TiKV\Client\TxnKv\KeyErrorProfile;
use PHPUnit\Framework\TestCase;

/**
 * The shared KeyError mapping (issue #847): one precedence table per
 * operation profile, structured variants before the compatibility
 * strings except where a profile documents otherwise. TiKV co-sets
 * fields (e.g. `retryable` with `conflict` / `txn_lock_not_found`), so
 * the co-set cases below pin the winner per profile.
 */
final class KeyErrorMapperTest extends TestCase
{
    private function lockedError(): KeyError
    {
        $error = new KeyError();
        $error->setLocked(new LockInfo());

        return $error;
    }

    public function testPrewriteConflictWinsOverCoSetRetryable(): void
    {
        $error = new KeyError();
        $error->setConflict(new WriteConflict());
        $error->setRetryable('conflict text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Prewrite, 'prewrite');

        self::assertSame(KeyErrorOutcomeKind::Conflict, $outcome->kind);
    }

    public function testPrewriteNamedVariantWinsOverCoSetAbort(): void
    {
        $error = new KeyError();
        $error->setAlreadyExist(new AlreadyExist());
        $error->setAbort('abort text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Prewrite, 'prewrite');

        self::assertSame(KeyErrorOutcomeKind::Named, $outcome->kind);
        self::assertSame('already_exist', $outcome->detail);
    }

    public function testPrewriteDeadlockWinsOverLocked(): void
    {
        $error = $this->lockedError();
        $error->setDeadlock(new Deadlock());

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Prewrite, 'prewrite');

        self::assertSame(KeyErrorOutcomeKind::Deadlock, $outcome->kind);
        self::assertNotNull($outcome->deadlock);
    }

    public function testPrewriteEmptyPayloadIsUnknownWithOperationContext(): void
    {
        $outcome = KeyErrorMapper::map(new KeyError(), KeyErrorProfile::Prewrite, 'prewrite');

        self::assertSame(KeyErrorOutcomeKind::Unknown, $outcome->kind);
        self::assertSame('unknown error during prewrite', $outcome->detail);
    }

    public function testRollbackTxnLockNotFoundIsSuccessEvenWithCoSetRetryable(): void
    {
        $error = new KeyError();
        $error->setTxnLockNotFound(new TxnLockNotFound());
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Rollback, 'rollback');

        self::assertSame(KeyErrorOutcomeKind::TxnGone, $outcome->kind);
    }

    public function testRollbackAbortWinsOverTxnLockNotFound(): void
    {
        $error = new KeyError();
        $error->setTxnLockNotFound(new TxnLockNotFound());
        $error->setAbort('abort text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Rollback, 'rollback');

        self::assertSame(KeyErrorOutcomeKind::Abort, $outcome->kind);
        self::assertSame('abort text', $outcome->detail);
    }

    public function testRollbackConflictWinsOverCoSetRetryable(): void
    {
        $error = new KeyError();
        $error->setConflict(new WriteConflict());
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Rollback, 'rollback');

        self::assertSame(KeyErrorOutcomeKind::Conflict, $outcome->kind);
    }

    public function testHeartbeatRetryableWinsOverAbortAndLocked(): void
    {
        $error = $this->lockedError();
        $error->setAbort('abort text');
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Heartbeat, 'heartbeat');

        self::assertSame(KeyErrorOutcomeKind::Retryable, $outcome->kind);
        self::assertSame('retryable text', $outcome->detail);
    }

    public function testHeartbeatLockedCarriesTheLockPayload(): void
    {
        $outcome = KeyErrorMapper::map($this->lockedError(), KeyErrorProfile::Heartbeat, 'heartbeat');

        self::assertSame(KeyErrorOutcomeKind::Locked, $outcome->kind);
        self::assertInstanceOf(LockInfo::class, $outcome->locked);
    }

    public function testCommitLockedStaysUnknownFailClosed(): void
    {
        $outcome = KeyErrorMapper::map($this->lockedError(), KeyErrorProfile::Commit, 'commit');

        self::assertSame(KeyErrorOutcomeKind::Unknown, $outcome->kind);
        self::assertSame('Locked', $outcome->detail);
    }

    public function testReadAbortWinsOverCoSetRetryable(): void
    {
        $error = new KeyError();
        $error->setAbort('GC life time is shorter than the transaction start ts');
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Read, 'get');

        self::assertSame(KeyErrorOutcomeKind::Abort, $outcome->kind);
    }

    public function testReadLockedWinsOverCoSetAbort(): void
    {
        $error = $this->lockedError();
        $error->setAbort('abort text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Read, 'get');

        self::assertSame(KeyErrorOutcomeKind::Locked, $outcome->kind);
    }

    public function testPessimisticLockUnnamedVariantIsUnknown(): void
    {
        $error = new KeyError();
        $error->setAlreadyExist(new AlreadyExist());

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::PessimisticLock, 'pessimistic lock');

        self::assertSame(KeyErrorOutcomeKind::Unknown, $outcome->kind);
        self::assertSame('AlreadyExist', $outcome->detail);
    }

    public function testResolveLockTxnLockNotFoundIsNamedFatalEvenWithRetryable(): void
    {
        $error = new KeyError();
        $error->setTxnLockNotFound(new TxnLockNotFound());
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::ResolveLock);

        self::assertSame(KeyErrorOutcomeKind::Named, $outcome->kind);
        self::assertSame('txn_lock_not_found', $outcome->detail);
    }

    public function testResolveLockAbortWinsOverCoSetRetryable(): void
    {
        $error = new KeyError();
        $error->setAbort('abort text');
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::ResolveLock);

        self::assertSame(KeyErrorOutcomeKind::Abort, $outcome->kind);
    }

    public function testPessimisticLockAbortWinsOverCoSetRetryable(): void
    {
        $error = new KeyError();
        $error->setAbort('abort text');
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::PessimisticLock, 'pessimistic lock');

        self::assertSame(KeyErrorOutcomeKind::Abort, $outcome->kind);
        self::assertSame('abort text', $outcome->detail);
    }

    public function testCommitRetryableWinsOverCoSetAbort(): void
    {
        // Commit keeps the pre-#847 order: retryable before abort.
        $error = new KeyError();
        $error->setAbort('abort text');
        $error->setRetryable('retryable text');

        $outcome = KeyErrorMapper::map($error, KeyErrorProfile::Commit, 'commit');

        self::assertSame(KeyErrorOutcomeKind::Retryable, $outcome->kind);
        self::assertSame('retryable text', $outcome->detail);
    }

    public function testEmptyPayloadPerProfileNamesTheOperation(): void
    {
        $cases = [
            [KeyErrorProfile::Read, 'get', 'unknown error during get'],
            [KeyErrorProfile::Commit, 'commit', 'unknown error during commit'],
            [KeyErrorProfile::PessimisticLock, 'pessimistic lock', 'unknown error during pessimistic lock'],
            [KeyErrorProfile::ResolveLock, 'resolve lock', 'unknown error during resolve lock'],
        ];

        foreach ($cases as [$profile, $operation, $expected]) {
            $outcome = KeyErrorMapper::map(new KeyError(), $profile, $operation);
            self::assertSame(KeyErrorOutcomeKind::Unknown, $outcome->kind);
            self::assertSame($expected, $outcome->detail);
        }
    }
    public function testDescriberEmptyPayloadFallsBackWithOperationContext(): void
    {
        self::assertSame('unknown error during scan', KeyErrorDescriber::describe(new KeyError(), 'scan'));
        self::assertSame('unknown error during scan', KeyErrorDescriber::describe(null, 'scan'));
        self::assertSame('unknown error', KeyErrorDescriber::describe(new KeyError()));
        self::assertSame('unknown error', KeyErrorDescriber::describe(null));
    }

    public function testDescriberWithOperationKeepsVariantTextUnchanged(): void
    {
        $error = new KeyError();
        $error->setAbort('abort text');

        self::assertSame('abort: abort text', KeyErrorDescriber::describe($error, 'scan'));
    }
}
