# Error Handling Reference

Complete reference for every exception thrown by the TiKV PHP Client: the
class hierarchy, which operations throw which exceptions, whether **you**
(the caller) should retry, and the recommended catch order for a production
service.

## Table of Contents

1. [Exception Hierarchy](#exception-hierarchy)
2. [Caller Retryability](#caller-retryability)
3. [Idempotency and Retry Safety](#idempotency-and-retry-safety)
4. [RawKvClient Operations](#rawkvclient-operations)
5. [Transaction Operations](#transaction-operations)
6. [Recommended Catch Order](#recommended-catch-order)
7. [Retry Budgets Behind Every Operation](#retry-budgets-behind-every-operation)
8. [GC Safe Points and Long-Running Reads](#gc-safe-points-and-long-running-reads)

## Exception Hierarchy

Every failure raised by this library derives from
[`TiKvException`](../src/Client/Exception/TiKvException.php), which itself
extends PHP's `\RuntimeException`. One deliberate exception lives outside
that hierarchy: [`InvalidArgumentException`](../src/Client/Exception/InvalidArgumentException.php)
extends `\InvalidArgumentException` directly — it is **not** a
`TiKvException` (and not a `RuntimeException` either), so a bare
`catch (TiKvException $e)` will never swallow an argument-validation error.

```
\RuntimeException
└── TiKvException                                  src/Client/Exception/
    ├── BatchCommandsStreamException                src/Client/Exception/  (internal; does not escape RawKvClient)
    ├── BatchDeadlineExceededException              src/Client/Exception/
    ├── BatchPartialFailureException                src/Client/Exception/
    ├── CasIndeterminateException                   src/Client/Exception/
    ├── ClientClosedException                       src/Client/Exception/
    ├── GrpcException                               src/Client/Exception/
    ├── HealthCheckException                        src/Client/Exception/
    ├── InvalidStateException                       src/Client/Exception/
    ├── InvalidStoreAddressException                src/Client/Exception/
    ├── KeyErrorException                           src/Client/Exception/
    ├── KeyOutOfBoundsException                     src/Client/Exception/  (API V2 keyspace)
    ├── IngestPartialFailureException               src/Client/Exception/
    ├── IngestTooLargeException                     src/Client/Exception/
    ├── PdException                                 src/Client/Exception/
    ├── RegionException                             src/Client/Exception/
    ├── ScanLimitExceededException                  src/Client/Exception/
    ├── StoreNotFoundException                      src/Client/Exception/
    ├── StoreUnavailableException                   src/Client/Exception/
    ├── RetryBudgetExhaustedException               src/Client/Retry/
    ├── DeadlockException                           src/Client/TxnKv/Exception/
    ├── LockWaitTimeoutException                    src/Client/TxnKv/Exception/
    ├── TransactionConflictException                src/Client/TxnKv/Exception/
    ├── TransactionTooLargeException                src/Client/TxnKv/Exception/
    ├── TxnAbortedByGcException                     src/Client/TxnKv/Exception/
    ├── TxnRetryableException                       src/Client/TxnKv/Exception/
    └── UndeterminedCommitException                 src/Client/TxnKv/Exception/

\InvalidArgumentException  ← outside the TiKvException hierarchy
└── InvalidArgumentException                        src/Client/Exception/
```

Every `TiKvException` subclass is `final`; `TiKvException`
itself is the only non-final class in the tree (it is the intended base for
any custom project-wide exception work).

> The client never throws a raw `\Exception`, `\RuntimeException` or
> `\InvalidArgumentException` as an operation failure: everything that can
> reach your code from a TiKV operation is one of the classes above.
> The three bootstrap/environment errors described next are the deliberate
> exceptions.

Three failures outside that hierarchy come from the redaction helper rather
than from an operation:

- [`KeyRedactor::setRedactor()`](../src/Client/Util/KeyRedactor.php) and
  `KeyRedactor::setSalt()` throw `\LogicException` when called after the first
  `KeyRedactor::redact()` call. This is a programming/bootstrap error: install
  the redactor and the salt before creating the first client. No RawKV or
  TxnKV operation calls these setters, so an operation cannot raise it.
- `KeyRedactor::setSalt()` throws
  `CrazyGoat\TiKV\Client\Exception\InvalidArgumentException` when a non-`null`
  salt is shorter than `KeyRedactor::MIN_SALT_BYTES` (16 bytes). This is a
  configuration error at bootstrap: lengthen the secret, pass `null` for the
  default 32 random bytes, or use `KeyRedactor::generateSalt()`.
- `KeyRedactor::redact()` throws `\Random\RandomException` when
  `random_bytes()` fails while generating the default salt on first use. This
  is an environment failure, not a TiKV operation failure. Configure a fixed
  salt with `KeyRedactor::setSalt()` at bootstrap if the platform can fail this
  way, or let it surface and treat it as fatal: the client will not fall back
  to a weak salt.

`TiKvException` itself is also thrown **directly** — no more specific subclass —
by `throw new TiKvException(...)` statements across multiple call
sites (some inside shared private helpers), so a `catch` on any single
subclass will not match these; only a bare `catch (TiKvException $e)` does.
Several are
fail-closed defense-in-depth paths that are unreachable unless a collaborator's
contract changes (noted per row):

| Site | Thrown when | Message (verbatim in `src/`) |
|---|---|---|
| `PdClient::getRegion()` | PD returned no region for the requested key. Fail-closed by design: a fabricated region would be cached and silently misroute requests. A PD *header error* is a separate, earlier failure — see [`PdException`](#what-each-class-means) below. Reachable from every region-resolved operation. | `PD GetRegion returned no region for key` |
| `PdClient::getKeyspaceId()` | PD answered `LoadKeyspace` with no keyspace. Fail-closed: the codec cannot be built without a keyspace ID, and defaulting to `0` would address the wrong keyspace. | `PD LoadKeyspace returned no keyspace` |
| `PdClient::uint64ToInt()` (private) | A PD uint64 scalar (`GC safe point` / `min GC safe point`) was non-numeric, did not round-trip through a PHP int (out of 64-bit range or non-canonical), or was negative. Called from `getGCSafePoint()` and `updateServiceGCSafePoint()`. Three throw statements. | `PD returned a non-numeric %s: %s` / `PD returned an invalid %s: %s` |
| `TimestampOracle::requestTimestampRange()` (private; reached from `getTimestamp()`, `getTimestampBatch()` and the pool refill) | The TSO RPC failed. **Re-wraps a `GrpcException`** (preserved as `getPrevious()`, gRPC status code kept) into the base class, so `catch (GrpcException)` around a transaction begin/commit will **not** match. Reachable from every timestamp mint (`begin()`, `commit()`, …). | `TSO request failed: %s` (sprintf'd with the wrapped message) |
| `TimestampOracle::extractTimestampRange()` (private, same call) | The TSO response carried no timestamp, or a present timestamp whose physical component is not positive (issue #230, TXN-25). Fail-closed: no local timestamp — and never the unusable timestamp 0 — is fabricated. | `TSO response missing timestamp` / `TSO response contained an invalid physical timestamp` |
| `SafePointCache::get()` | PD returned a negative GC safe point (defensive; PD safe points are uint64). Caught by `TxnKvClient::validateStartTsAgainstGcSafePoint()`, which degrades to a warning (fail-open), so it does not normally reach the caller. | `PD returned invalid GC safe point: %d` |
| `TwoPhaseCommitter` heartbeat (reachable via `Transaction::heartbeat()`) | `KvTxnHeartBeat` reported a `retryable` or `abort` KeyError payload → `TransactionConflictException`; a `locked` payload → `TxnRetryableException` (`BackoffType::TxnLock`, deliberately **not** `LockResolver::resolveLock()`ed — the only lock a heartbeat can report is the calling transaction's own primary lock, and resolving it would roll the transaction back under itself); any other payload variant (`txn_not_found`, `txn_lock_not_found`, …) → the base class with the variant named, via the shared `KeyErrorDescriber` (see [#492](https://github.com/crazy-goat/tikv-php/issues/492)). | `Heartbeat failed: retryable: <server text>` / `Heartbeat failed: abort: <server text>` / `Heartbeat failed: locked key <redacted primary>` / `Heartbeat failed: <variant>` |
| `TwoPhaseCommitter` prewrite (reachable via `Transaction::commit()`) | `KvPrewrite` reported a `KeyError`: `deadlock` → `DeadlockException` (key/hash/lockTs); `locked` → resolves the lock then `TxnRetryableException`; `conflict` / `retryable` / `abort` and `already_exist` / `assertion_failed` / `primary_mismatch` / `txn_not_found` / `commit_ts_too_large` → `TransactionConflictException`; any other variant (`commit_ts_expired`, `txn_lock_not_found`, …) → the base class with the variant named, via `KeyErrorDescriber`. Precedence on co-set fields (issue #847): the named variants and `abort` now beat the compatibility `retryable` string (before #847 the strings were tested first) — same `TransactionConflictException`, more specific message. Fail-closed (issue #214): before that fix, unhandled variants fell out of the loop and prewrite was treated as successful, so `KvCommit` ran against keys that held no lock. Since issue #213, prewrite runs inside the shared retry executor with the transaction classifier: region errors (`NotLeader`, `EpochNotMatch`, `RegionNotFound`, `ServerIsBusy`) and a resolved `locked` conflict are auto-retried (the region is re-resolved on each attempt, and a split that leaves the prewrite group spanning regions is re-grouped and sent per region), while `DeadlockException`, `TransactionConflictException` and unrecognised variants are fatal and escape `commit()`. | `Deadlock detected during prewrite` / `Lock conflict during prewrite, resolved - retry` / `Write conflict during prewrite` / `Prewrite failed: <variant>` |
| `TwoPhaseCommitter` pessimistic lock (reachable from eager `Transaction::set()`/`delete()`, explicit `Transaction::lockKeys()`/`getForUpdate()`, and deferred `commit()`) | `KvPessimisticLock` reported a `KeyError`: `deadlock` → `DeadlockException`; `locked` → resolves the lock then `TxnRetryableException`; `conflict` / `abort` / `retryable` → `TransactionConflictException` (on a co-set `abort`+`retryable`, `abort` wins since issue #847 — message-only change); any other variant → the base class with the variant named, via `KeyErrorDescriber` (fail-closed, issue #454). | `Pessimistic lock failed: <variant>` |
| `TwoPhaseCommitter` rollback (reachable via `Transaction::rollback()`, the `__destruct()` cleanup and the empty-write-set `commit()` cleanup) | `KvBatchRollback` / `KVPessimisticRollback` reported a `KeyError`. Structured variants win over the compatibility `retryable` string: `locked` → resolves the lock then `TxnRetryableException`; `abort` → `TransactionConflictException` (checked before the success/conflict/retryable branches, so a fatal abort cannot be swallowed); `txn_not_found` / `txn_lock_not_found` → intentional success even when `retryable` is co-set (the transaction or its lock is already gone, so there is nothing left to clean up); `conflict` → `TransactionConflictException` (a structured conflict wins over the co-set `retryable` string, matching prewrite and pessimistic lock); a bare `retryable` → `TxnRetryableException`; any other variant, including an empty `KeyError` → the base class with the variant named, via `KeyErrorDescriber` (fail-closed, issue [#559](https://github.com/crazy-goat/tikv-php/issues/559)). Before the fix, unhandled variants fell through, so `rollback()` cleared the write set and reported `RolledBack` although the server had not confirmed the rollback, leaving the locks until their TTL expired. Since issue #231 the attempted rollback is terminal even when it throws: the state is closed and the status is `RolledBack`, while the exception still reaches the caller and any remaining locks expire with their TTL. | `Lock encountered during rollback, resolved - retry` / `Abort during rollback: <server text>` / `Write conflict during rollback` / `Retryable error during rollback: <server text>` / `Rollback failed: <variant>` |
| `LockResolver` resolve (reachable from any read or write that meets a lock, through `resolveLock()` / `resolveLocks()`) | `KvResolveLock` reported a `KeyError`. Structured variants are decided before the compatibility `retryable` string: `abort`, `txn_not_found`, `txn_lock_not_found` (newer TiKV co-sets `retryable` with the last one) and any other variant that does not co-set `retryable` → the base class with the variant named via `KeyErrorDescriber` (fail-closed, issue [#844](https://github.com/crazy-goat/tikv-php/issues/844)); a bare `retryable` (or an unknown variant co-setting it) → a retryable `TxnRetryableException` instead. Unlike rollback (#559) the two "already gone" variants are not success: a resolve response carries no per-key outcome, so it cannot prove that the lock this call was asked to clear is gone. All four call sites (`resolveLockCommitted()`, `resolveLockRolledBack()`, the batch `resolveKeys()` and `resolveAsyncCommitLocks()`) apply the rule; a region error while grouping the async-commit keys propagates to the caller's retry executor instead of being swallowed. | `ResolveLock failed: <variant>` |
| `TxnReader::handleReadKeyError()` (private; reached by `get()`, `batchGet()`, and `scan()`) | An unrecognised transactional read `KeyError` variant is fail-closed rather than treated as a missing value. Locks are resolved and retried separately; retryable errors become `TransactionConflictException`; GC aborts become `TxnAbortedByGcException` (a co-set `abort` wins over `retryable`, issue #847). In a batch response a fatal pair (abort/retryable/unknown) pre-empts lock resolution: the typed fatal surfaces before any `KvResolveLock` RPC is sent (issue #847, from #221). | `Get failed: <variant>` / `BatchGet failed: <variant>` / `Scan failed: <variant>` |
| `RegionResolver::batchResolveRegions()` | PD returned regions that do not cover one of the requested keys. Fail-closed: a silently dropped key would be lost from the batch. | `PD could not resolve the region for key %s; refusing to silently drop it from the batch` (key redacted) |
| `RegionGrouper::resolvedRegion()` | The single accessor every region-grouping loop reads its resolved map through, so the message and the redacted key are the same everywhere. Thrown when the map lacks the key the loop is grouping; the resolver above already fails closed, so this is defense in depth and unreachable unless that contract changes. **Reached from** `groupKeysByRegionBatch()` (so `batchGet()`, `batchDelete()`, `LockResolver`, `TwoPhaseCommitter`), `groupItemsByRegion()` (`TwoPhaseCommitter`), `TxnReader::batchGetFromTiKV()`, `RawKvBatch::batchPut()` and its three multi-region re-split paths, and `SstIngestor::groupKeysByRegion()`. Skipping the key instead of throwing was silent data loss — `batchPut()`/`batchDelete()`/`ingest()` return `void`, and `batchGet()` cannot tell a skipped key from a missing one (issue #187). | `Region could not be resolved for key %s; refusing to silently drop it from the batch` (key redacted) |
| `RawKvRangeOps::assertRegionCoversRange()` (private; called from `deleteRange()` and `checksum()`) | The resolved region shrank to an upper bound that no longer covers the clipped sub-range (split after enumeration). Deliberately free of every retry-classifier keyword so the retry loop stops without replaying the stale sub-range; a clamped raw read would otherwise be reported as a complete delete/checksum (issue #190). | `Region %d shrank to an upper bound of %s after enumeration and no longer covers the clipped sub-range starting at key %s; refusing a partial operation` (keys redacted) |

`LockResolver::checkTxnStatus()` has its own fail-closed rule: a `KeyError` in
a `CheckTxnStatusResponse` is not a status. It is logged and rethrown as a
retryable `TxnRetryableException` (`BackoffType::TxnLock`), so the caller's
retry executor asks again; reading the response's zeroed `commit_version` as
"not committed" would send `KvResolveLock` at commit ts 0 and destroy a
transaction whose outcome was never determined. Region errors and gRPC failures
already propagate. The async-commit secondary check follows the same rule:
`checkSecondaryLocks()` rethrows a `KeyError` from a
`CheckSecondaryLocksResponse` as a retryable `TxnRetryableException` and lets a
region error from grouping propagate, so an empty `locks` list caused by a
failed RPC is never read as "rolled back". Only a successful response may drive
the commit/rollback decision (issue #224, TXN-19).

`LockResolver`'s resolve RPC follows the same rule. An errored
`ResolveLockResponse` is not a resolution: all four call sites
(`resolveLockCommitted()`, `resolveLockRolledBack()`, the batch `resolveKeys()`
and `resolveAsyncCommitLocks()`) inspect `getError()` after the region-error
check. `abort`, `txn_not_found`, `txn_lock_not_found` — the last one even when
newer TiKV co-sets the compatibility `retryable` string — and any unknown
variant fail closed with the base `TiKvException`
(`ResolveLock failed: <variant>`); only a bare `retryable` string becomes a
retryable `TxnRetryableException` (`BackoffType::TxnLock`). Before issue #844
the error was ignored, so the lock survived and the resolved-lock tracker
recorded a transaction that was never resolved. An async-commit grouping
failure is likewise not success: the `RegionException` from grouping the keys
propagates to the caller's retry executor instead of being logged and
swallowed. `txn_not_found` / `txn_lock_not_found` are deliberately not success
here (unlike rollback, #559): a resolve response has no per-key outcome, so it
cannot prove that the lock is gone.

### What Each Class Means

| Class | Parent | Meaning |
|---|---|---|
| [`BatchCommandsStreamException`](../src/Client/Exception/BatchCommandsStreamException.php) | `TiKvException` | Internal BatchCommands stream failure (peer half-close, malformed message, drain deadline). `RawKvBatch::tryMultiplex()` catches it and falls back to the unary path, so it does not escape `RawKvClient`; a direct caller of `BatchCommandsMultiplexer` can still see it |
| [`BatchDeadlineExceededException`](../src/Client/Exception/BatchDeadlineExceededException.php) | `TiKvException` | A batch operation exceeded its wall-clock deadline; accessors: `getDeadlineMs()`, `getElapsedMs()`, `getContext()` |
| [`BatchPartialFailureException`](../src/Client/Exception/BatchPartialFailureException.php) | `TiKvException` | A fanned-out batch operation failed on some regions; accessors: `getRegionErrors()`, `getFailedRegionIds()`, `getFailedCallIds()`, `getTotalRegions()` |
| [`CasIndeterminateException`](../src/Client/Exception/CasIndeterminateException.php) | `TiKvException` | A `compareAndSwap()` / `putIfAbsent()` transport failure, or an `UndeterminedResult` answer (issue #853), left the swap outcome unknown (the write may have been applied). The original failure is preserved as `getPrevious()`; `getGrpcStatusCode()` exposes the status code for a transport failure (null for a region-error answer). Re-read the key to determine the outcome — do not retry blindly |
| [`ClientClosedException`](../src/Client/Exception/ClientClosedException.php) | `TiKvException` | The operation was attempted after `$client->close()` |
| [`GrpcException`](../src/Client/Exception/GrpcException.php) | `TiKvException` | gRPC transport/status error; carries `public readonly int $grpcStatusCode` |
| [`KeyErrorException`](../src/Client/Exception/KeyErrorException.php) | `TiKvException` | A per-pair `KeyError` reported on a response where key errors are not handled by the caller (e.g. a per-pair error on a raw scan); previously reported as `RegionException` and retried as a region miss |
| [`KeyOutOfBoundsException`](../src/Client/Exception/KeyOutOfBoundsException.php) | `TiKvException` | API V2 only: a key is outside the configured keyspace or carries a malformed keyspace prefix. Thrown by `CodecV2::encodeKey()`/`decodeKey()` at the transport boundary, so any operation that sends or decodes a key can raise it |
| [`HealthCheckException`](../src/Client/Exception/HealthCheckException.php) | `TiKvException` | `healthCheck()` could not reach PD; wraps the underlying cause via `getPrevious()` |
| [`InvalidArgumentException`](../src/Client/Exception/InvalidArgumentException.php) | `\InvalidArgumentException` | Invalid argument (empty key, oversized key/value, negative scan limit, bad option value, a column family other than the default on `checksum()` or on an API V2 client). **Outside** the `TiKvException` hierarchy |
| [`InvalidStateException`](../src/Client/Exception/InvalidStateException.php) | `TiKvException` | Client/transaction is in a state that cannot serve the call (e.g. CAS without atomic mode, transaction already committed) |
| [`InvalidStoreAddressException`](../src/Client/Exception/InvalidStoreAddressException.php) | `TiKvException` | PD returned a store address that failed validation (not a bare `host:port`, reserved scheme, out-of-range port, or outside the allowed host policy) |
| [`PdException`](../src/Client/Exception/PdException.php) | `TiKvException` | PD reported an application-level error in a `pdpb.ResponseHeader.error` — `NOT_BOOTSTRAPPED`, `ErrNotLeader`, `INVALID_VALUE`, … — which arrives with a gRPC `OK` status and an **empty payload**, so reading it as a success produced a silently wrong result (issue #234). Raised by the single choke point every PD response passes through, so it covers `getRegion()`, `scanRegions()`, `getStore()`, `getAllStores()`, `getKeyspaceId()`, `ping()`, both GC-safe-point methods and the `GetMembers` discovery path. Public properties: `$method`, `$errorType` (raw `pdpb.ErrorType`), `$pdErrorMessage`; methods `getErrorTypeName()` and `isNotLeader()`. A typed error with an **empty** message is still an error and renders as `unknown PD error (header error with empty message)` |
| [`RegionException`](../src/Client/Exception/RegionException.php) | `TiKvException` | Region-level error reported by TiKV (NotLeader, EpochNotMatch, ServerIsBusy, …); carries `public readonly ?NotLeaderHint $notLeader` (the library's own value object with `regionId`, `leaderPeerId` and `leaderStoreId`, not the generated proto message), `?ErrorKind $errorKind`, the `?EpochNotMatch $epochNotMatch` payload and the `?RegionInfo $cachedRegion` entry that produced the error (used to seed the new regions' leader on the `current_regions` refresh path, issue #246) |
| [`ScanLimitExceededException`](../src/Client/Exception/ScanLimitExceededException.php) | `TiKvException` | An unbounded scan (`limit: 0`) hit a row cap: the RawKV path collected more than `options['maxScanRows']` rows (default 100000, issue #191), the transactional path more than `Transaction::MAX_SCAN_LIMIT` rows (10240, issue #440); accessors: `getMaxRows()`, `getScannedRows()`. Thrown instead of silently truncating. On the RawKV path the cap is `options['maxScanRows']` (raise it, or switch to `scanIterator()`/`scanPrefixIterator()`); the transactional path has no option (its cap is `Transaction::MAX_SCAN_LIMIT`) and has to page the range explicitly — the iterators are a **raw** read and do not see the transaction's own writes |
| [`StoreNotFoundException`](../src/Client/Exception/StoreNotFoundException.php) | `TiKvException` | The store backing a region leader is missing from PD; carries `public readonly int $storeId` |
| [`StoreUnavailableException`](../src/Client/Exception/StoreUnavailableException.php) | `TiKvException` | The store is in its health cooldown (issue #424, GAP-10), so `RegionResolver::resolveStoreAddress()` refused to route to it. Carries `public readonly int $storeId`; classified as a retryable `TiKvRpc` backoff, so the caller's retry loop waits the cooldown out and then probes the store again |
| [`RetryBudgetExhaustedException`](../src/Client/Retry/RetryBudgetExhaustedException.php) | `TiKvException` | The internal retry loop exhausted one of its four bounds: the attempt cap, the wall-clock deadline, the cumulative backoff budget or the ServerBusy budget; accessors: `attempts()`, `elapsedOrBackoffMs()`, `getPrevious()` (original error), `getRawKey()` (the un-redacted key, kept out of the message — see #269) |
| [`DeadlockException`](../src/Client/TxnKv/Exception/DeadlockException.php) | `TiKvException` | Pessimistic locking detected a deadlock; accessors: `getDeadlockKey()`, `getDeadlockKeyHash()`, `getLockTs()` |
| [`LockWaitTimeoutException`](../src/Client/TxnKv/Exception/LockWaitTimeoutException.php) | `TiKvException` | A pessimistic lock wait exhausted its budget (`maxBackoffMs`); the configured per-request wait is `lockWaitTimeMs`, accepted by `TxnKvClient::create()` (client-wide) or `begin()` (per transaction, issue #443), and the value actually sent is capped by the request's gRPC deadline (issue #229); accessors: `getKey()` (redacted message), `getTimeoutMs()` / `getBudgetMs()` (the exhausted budget) and `getConfiguredWaitTimeoutMs()` (the configured wait, before the caps) |
| [`TransactionConflictException`](../src/Client/TxnKv/Exception/TransactionConflictException.php) | `TiKvException` | Write conflict / abort reported during prewrite, commit or pessimistic lock; accessor: `getConflictingKeys()` |
| [`TransactionTooLargeException`](../src/Client/TxnKv/Exception/TransactionTooLargeException.php) | `TiKvException` | A write or read would exceed one of the transaction's size limits (issues #430 and #297): `maxTxnEntryCount`, `maxTxnEntrySize` or `maxTxnTotalSize` for the write set, or `maxReadSetEntries` / `maxReadSetTotalSize` for the read set, all set on `begin()`; accessors: `getLimitName()`, `getLimit()`, `getActual()`. A write throws from `set()`/`delete()` before the write is buffered and before any RPC; a read throws from `get()`/`batchGet()`/`getForUpdate()`/`scan()`/`reverseScan()` before the fetched value is retained (a scan records its rows after the range has been read) |
| [`IngestTooLargeException`](../src/Client/Exception/IngestTooLargeException.php) | `TiKvException` | An `ingest()` payload would exceed `options['maxIngestSize']` (issue #297); accessors: `getLimitName()`, `getLimit()`, `getActual()`. Thrown before the cluster is switched into import mode and before any RPC |
| [`IngestPartialFailureException`](../src/Client/Exception/IngestPartialFailureException.php) | `TiKvException` | `ingest()` failed after at least one region group was already imported (issue #197). Accessors: `getAppliedRegionIds()` (the region IDs that were written) and `getFailedRegionId()`; `getPrevious()` carries the original `RegionException` / `RetryBudgetExhaustedException` / … Re-run the whole call — SST ingestion is idempotent for identical input |
| [`TxnAbortedByGcException`](../src/Client/TxnKv/Exception/TxnAbortedByGcException.php) | `TiKvException` | The transaction's start timestamp is below the cluster's GC safe point — the data it would read has been garbage collected. Raised by GC safe-point validation at `begin()` (default-on, `options['gcSafePointValidation'] => false` to disable) or when TiKV rejects a read with the "GC life time is shorter than transaction duration" abort |
| [`TxnRetryableException`](../src/Client/TxnKv/Exception/TxnRetryableException.php) | `TiKvException` | A lock was encountered and resolved inside a transactional operation, or a `CheckTxnStatus` response carried an error — safe to retry with the carried `public readonly BackoffType $backoffType` |
| [`UndeterminedCommitException`](../src/Client/TxnKv/Exception/UndeterminedCommitException.php) | `TiKvException` | The commit outcome is unknown (client-go's `ErrResultUndetermined`): the primary-key commit RPC failed at the transport level, so the commit may or may not have been applied — the transaction must NOT be rolled back; resolve out of band (e.g. `CheckTxnStatus`) |
| `TiKvException` | `\RuntimeException` | Base class of every library exception |

## Caller Retryability

The client already retries transient errors internally (`NotLeader`,
`EpochNotMatch`, `ServerIsBusy`, `StaleCommand`, `RegionNotFound`, gRPC
transport errors and more — see
[Retry Budgets](#retry-budgets-behind-every-operation)). Your catch block is
therefore a *last resort*, not another retry loop: wrapping calls in your own
retry multiplies the total wait on top of what the library already spent.

Verdict legend:

- **Never retry** — retrying reproduces the same failure deterministically.
- **Do not retry blindly** — retrying may be correct only after you inspect
  the exception or change something.
- **Retry if idempotent** — the client already retried internally and gave
  up; one more caller-level attempt is safe only when repeating the operation
  cannot corrupt data.
- **New transaction** — retry by building a fresh transaction object; the
  current one must be discarded.

| Exception | Caller verdict |
|---|---|
| `InvalidArgumentException` | **Never retry** — programming or input error |
| `InvalidStateException` | **Never retry** — fix the calling code / lifecycle first |
| `ClientClosedException` | **Never retry** on that client instance — reopen a new client if appropriate |
| `InvalidStoreAddressException` | **Never retry** — classified fatal before any retry backoff (`ErrorClassifier::classify()` returns a fatal `RetryVerdict`), so the client did not retry and will not succeed next time without configuration change |
| `StoreUnavailableException` | **Retried automatically** — the store is in its one-second health cooldown and the client's own retry loop waits it out; seeing it means the retry budget ran out before the store recovered, so re-driving the operation later is safe for idempotent calls |
| `KeyErrorException` | **Never retry** — a per-pair key error is a deterministic rejection of that key; fix the request, not the retry count |
| `KeyOutOfBoundsException` | **Never retry** — API V2 only: the key is outside the configured keyspace (or its prefix is malformed). Fix the key or the keyspace configuration |
| `PdException` | **Do not retry blindly** — read `$errorType` first (or `getErrorTypeName()`). A **not-leader** rejection (`isNotLeader()`) is the one header error another endpoint can satisfy, and the client already rotated the PD endpoint and retried once per remaining endpoint before letting it reach you, so a second failure means no configured endpoint can serve the call. `NOT_BOOTSTRAPPED` and `INCOMPATIBLE_VERSION` resolve on their own (wait for the cluster, upgrade PD) and retrying only multiplies the RPC load; `INVALID_VALUE` means the request itself is wrong. **No user data was touched** — the failure is in the metadata plane — so re-driving the operation is safe for idempotent ops once PD is healthy (issue #234) |
| `ScanLimitExceededException` | **Never retry** — the same query will hit the same guard. Switch to `scanIterator()`/`scanPrefixIterator()` (constant memory), raise `options['maxScanRows']`, or page the range explicitly |
| `HealthCheckException` | Probe result only — no user data was touched. Re-probe after an interval instead of tight-looping |
| `TransactionConflictException` | **New transaction** — the transaction's writes were not applied |
| `TransactionTooLargeException` | **Never retry the same operation** — the rejected write was not buffered and no RPC was sent, so the transaction is still usable; commit the smaller write set or start a new transaction with larger `maxTxn*` / `maxReadSet*` limits. A rejected read did reach TiKV, but repeating it would hit the same read-set budget |
| `IngestTooLargeException` | **Never retry the same payload** — split the input into smaller batches and call `ingest()` again; nothing was written |
| `IngestPartialFailureException` | **Retry if idempotent** — the call is partially applied: `getAppliedRegionIds()` names the regions already written, and the remaining regions were not. Re-running the **whole** call converges (identical pairs are idempotent); a TTL restarts on the re-run |
| `DeadlockException` | **New transaction** |
| `TxnAbortedByGcException` | **New transaction** — the start timestamp is permanently behind GC; retrying the same transaction cannot succeed. For reads that must outlive `gc_life_time`, register a service safe point first (`TxnKvClient::holdGcSafePoint()`) |
| `LockWaitTimeoutException` | **New transaction** — the pessimistic locks were not acquired, the transaction cannot proceed |
| `TxnRetryableException` | Escapes only when the surrounding executor gives up; treat like other txn errors: **new transaction** unless the op is idempotent |
| `RetryBudgetExhaustedException` | **Retry if idempotent** — the client already retried internally until one of its budgets ran out (attempt cap, deadline, cumulative backoff or ServerBusy budget); check `getPrevious()` for the root cause |
| `RegionException` | **Retry if idempotent** — same reasoning; the client already retried, and both the retry executor and `RegionErrorHandler::check()` invalidated the cached region only when the error was a routing error (`EpochNotMatch`, `RegionNotFound`, `KeyNotInRegion`, `StoreNotMatch`, `RegionNotInitialized`, `NotLeader` without a usable hint — one that is absent, names an unknown peer, or names a learner or witness). An `EpochNotMatch` that carries a usable `current_regions` payload refreshes the cache instead of forcing a PD lookup; an empty or unusable payload still invalidates. A `StoreNotMatch` also drops the store address it names, so the next attempt re-resolves it through PD instead of reusing a stale address (issue #247). `ServerIsBusy`, `DiskFull`, `IsWitness` and `RecoveryInProgress` are retried without a cache drop |
| `GrpcException` | **Retry if idempotent** — same reasoning; transport-level errors were already retried with backoff. A retryable transport failure also drops the address of the store it could not reach, so a rescheduled store is re-resolved from PD on the next attempt instead of being retried on its old address (issue #247). On `compareAndSwap()`/`putIfAbsent()` it is raised only when the failure happened **before the request was applied**: either it was never sent (e.g. PD unreachable during region resolution) or the server rejected it (`UNAUTHENTICATED`, `PERMISSION_DENIED`, …). The swap definitively did not happen |
| `CasIndeterminateException` | **Do not retry blindly** — the CAS transport failure or `UndeterminedResult` answer leaves the outcome unknown: the swap may already have been applied. Re-read the key and decide from what you find; never treat it as "not swapped" or "lock not acquired" |
| `UndeterminedCommitException` | **Do not retry blindly** — the primary-key commit failed at the transport level, so the commit may or may not have been applied. Do not re-invoke `commit()` on the same transaction and never roll it back: start a new transaction and re-read the keys before re-applying. `getPrevious()` carries the transport error |
| `StoreNotFoundException` | **Do not retry blindly** — PD no longer knows the store backing the region. The retry executor treats it as a fatal routing error and invalidates the cached region when the missing store belongs to it (issue #627), so the next request re-resolves instead of serving the same stale entry until its TTL expires. The store still has to come back in PD; a short caller-side delay-then-retry is reasonable for idempotent ops, but inspect the exception's public `$storeId` property first |
| `BatchPartialFailureException` | **Do not retry blindly** — the operation is *partially applied*: some sub-batches succeeded, others failed. `getRegionErrors()` is keyed by internal call indices (not region IDs, not user keys), but `getFailedRegionIds()` names the real TiKV region IDs of the failed calls and `getFailedCallIds()` maps each index to its region and sub-batch. The affected keys are still unknown; treat the batch as partially applied and re-check per key (see [Batch operations are not atomic](operations.md), and the per-operation verdicts in [Idempotency and Retry Safety](#idempotency-and-retry-safety)) |
| `BatchDeadlineExceededException` | **Do not retry blindly** — also partially applied; `getContext()['pendingRegions']` lists the fan-out slots without a result (internal sub-batch or segment indices), and `['pendingRegionIds']`/`['dispatchedRegionIds']` carry the real TiKV region IDs when the call site supplied fan-out descriptors. Neither names your user keys. A batch that finishes inside the deadline is unaffected; the deadline is finite by default (`batchDeadlineMs`, 60000 ms) and `0` disables it. `Transaction::commit()` never throws it after the commit point (see below) |
| `BatchCommandsStreamException` | **Do not retry blindly** — an internal BatchCommands stream-layer failure (the peer half-closed the stream before every request was answered, a wire message was malformed, or the drain deadline expired). `RawKvBatch::tryMultiplex()` catches it and re-runs the affected calls on the unary path, so it does not escape `RawKvClient`; a direct caller of `BatchCommandsMultiplexer` must fall back the same way instead of replaying the failed stream |

### Transaction::commit() and double-apply

`BatchDeadlineExceededException` cannot cause a double apply. The secondary-commit fan-out runs after the commit point, so `commit()` logs a batch deadline there and returns normally. The leftover secondary locks are resolved by readers. The prewrite fan-out still throws it, because the transaction is not committed yet. A rollback fan-out throws it like a partial failure; the transaction is still marked `RolledBack` and closed (issue #231), so there is no second rollback to call — any locks the interrupted fan-out left behind expire with their TTL.

When the prewrite fan-out fails, `commit()` throws only the **first** failing region's error — the failing group with the lowest dispatch index, the one the sequential loop would have aborted with (#291). The fan-out is windowed by `maxConcurrency` (default 16, issue #789): each window dispatches at most that many secondary sub-batches. Absent the batch deadline, every window is dispatched even after a failure and the executor collects each window's failures, so the whole secondary fan-out is attempted and no failure is lost. The failures after the first reach the caller only through the log: a `warning` record `Prewrite fan-out failed for some regions` with `failedRegions` (the number of failed calls in the whole fan-out, so a region with several sub-batches can contribute more than one), `totalRegions` (the number of calls in the whole secondary fan-out), and `errors`, one entry per failed call carrying `regionId`, `subBatchIndex` and the error message (#431, #789). A `batchDeadlineMs` expiry during a window's wait phase takes precedence: the executor cancels the remaining futures, discards the errors it has already collected and throws `BatchDeadlineExceededException` instead, whose context names every call without a result across the dispatched windows, including windows that never started; that path writes no summary (see the previous paragraph). The exception itself keeps the pre-#291 first-error contract, so a caller that needs every failure (to decide which regions to re-read, for example) must read that log record. In the default two-phase path the primary region's prewrite is awaited on its own before the secondary fan-out starts, so a primary failure surfaces directly; a multi-region async commit deliberately prewrites the primary **last** (the primary lock is the commit-decision barrier — see [Fast Commit Modes](configuration.md#fast-commit-modes-txnkv)), so the fan-out runs first and a primary failure surfaces after it. The secondary-commit fan-out after the commit point does not throw at all (see above).

`commit()` deserves special care because a network failure at exactly the
wrong moment leaves the outcome *unknown*: the commit may have taken effect
even though the RPC returned an error. Two facts about the implementation
matter:

1. On retry-after-failure, `commit()` **reuses** the commit timestamp stored
   on the transaction state instead of allocating a new one (#217) — a second
   `commit()` can never commit the same writes at two different timestamps.
2. Once the commit phase succeeds, the transaction status becomes `Committed`
   and a second `commit()` call is rejected with `InvalidStateException`
   (#217/#83).
3. A **transport-level** failure (`GrpcException`) on the primary-key
   `KvCommit` RPC raises
   [`UndeterminedCommitException`](../src/Client/TxnKv/Exception/UndeterminedCommitException.php)
   and leaves the status `Undetermined` (#216): the commit may already be
   applied, so the transaction is closed and never rolled back — resolve the
   ambiguity out of band (e.g. re-check the primary key's status). A
   `KeyError`-based commit failure still propagates as a definite failure.

Safe pattern:

```php
try {
    $txn->set('k', 'v');
    $txn->commit();
} catch (\CrazyGoat\TiKV\Client\Exception\TiKvException $e) {
    // Outcome unknown → verify before re-applying:
    // start a NEW transaction and re-read your keys. Only re-run the whole
    // business operation if re-reading shows it did NOT apply. Blindly
    // re-committing the SAME transaction object is never correct: if the
    // first attempt actually committed, the state is closed and commit()
    // throws InvalidStateException; if it did not, conflicts must be
    // resolved against fresh reads anyway.
}
```

For RawKV there is no transaction boundary: `put()`/`delete()` are naturally
idempotent (same value rewritten), but `compareAndSwap()`,
`putIfAbsent()` and counter-style read-modify-write patterns are **not** —
after an ambiguous exception their precondition is unknown, so re-read before
re-applying. A transport failure on the CAS request itself raises
`CasIndeterminateException`; a plain `GrpcException` there means the request
was never sent or was rejected before it was applied, so the swap definitively
did not happen. The per-operation verdicts are in
[Idempotency and Retry Safety](#idempotency-and-retry-safety).

## Idempotency and Retry Safety

[Caller Retryability](#caller-retryability) answers "may I retry this
*exception*?". This section answers the other half: "may I repeat this
*operation*?". The two are different questions. A `GrpcException` is
retryable in the sense that the client already retried it — but repeating a
`compareAndSwap()` is still wrong, because the operation itself is not
idempotent.

An **ambiguous failure** is one where the client cannot tell whether the
request was applied: a gRPC deadline exceeded, a connection reset, or a
[`RetryBudgetExhaustedException`](../src/Client/Retry/RetryBudgetExhaustedException.php)
(the internal retry loop gave up). After such a failure the caller has to
decide: *repeat the operation*, or *assume it was applied and verify*. The
tables below give that verdict for every public operation of `RawKvClient`,
`TxnKvClient` and `Transaction`, and for the `ScanIterator` `RawKvClient`
hand out. The lower-level helpers behind them (`RawKvScanner`,
`SstIngestor`, the connection layer) carry the verdict of the operation
that uses them.

Two questions are answered per operation:

- **Idempotent** — does repeating the operation with the same arguments
  converge to the same state? For a **write** that means the same result
  ends up in the cluster; for a **read** it means the call has no side
  effect at all — a read answers from the *current* state, so the answer
  can of course differ when the data changed in between. Inside a
  transaction the snapshot is fixed at `startTs`, so a repeated read
  answers the same.
- **Safe to retry after an ambiguous failure** — may the caller repeat the
  operation without first re-reading the state?

Verdict legend:

- **Yes** — repeating the operation is safe; the state converges (a read
  simply answers again).
- **No** — repeating the operation can produce a *different* result than the
  first attempt. Re-read the affected state and decide from that.
- **With care** — repeating converges only under the condition stated in the
  notes; outside it the call fails instead of converging.

The Notes column narrows a verdict: it names the part that does *not*
converge (a TTL that restarts on every attempt, a lock TTL that is
extended) or the condition under which the operation converges at all. A
narrowed verdict is still a verdict — the operation stays safe to repeat,
only the timing it produces differs.

### RawKV operations

| Operation | Idempotent | Safe to retry after an ambiguous failure | Notes |
|---|---|---|---|
| `RawKvClient::get()` | Yes | Yes | Read-only. A repeated read returns the *current* value, which may differ from the first answer when a concurrent write landed in between |
| `RawKvClient::getKeyTTL()` | Yes | Yes | Read-only. The TTL keeps counting down, so the second answer can be smaller |
| `RawKvClient::getKeyTTLResult()` | Yes | Yes | Read-only. The TTL keeps counting down, so the second answer can be smaller; `exists` can also change if the key expires or is written in between |
| `RawKvClient::batchGet()` | Yes | Yes | Read-only. A `BatchPartialFailureException` returns **no** results — re-run the whole call |
| `RawKvClient::scan()`, `RawKvClient::scanPrefix()`, `RawKvClient::reverseScan()`, `RawKvClient::batchScan()` | Yes | Yes | Read-only. The rows are the same set the first call returned unless the data changed in between |
| `RawKvClient::scanIterator()`, `RawKvClient::scanPrefixIterator()` | Yes | Yes | Read-only, but **lazy**: the failure surfaces from the iteration, not from the factory call. A new iterator starts again at the beginning of the range. Exception: the cursor-progress `TiKvException` (#312) is not transient, so do not loop on it |
| `ScanIterator::current()`, `ScanIterator::key()`, `ScanIterator::next()`, `ScanIterator::valid()`, `ScanIterator::rewind()` | Yes | Yes | Read-only. `next()` and `valid()` issue the scan RPCs, so an ambiguous failure surfaces from the iteration, not from the factory call — repeat the iteration from the beginning of the range (`rewind()` restarts the same iterator at the range's first key). After `RawKvClient::close()`, a page fetch throws `ClientClosedException` before issuing an RPC |
| `RawKvClient::checksum()` | Yes | Yes | Read-only. Retryable region errors carried in a per-region response are retried per sub-range first; a fatal region error or an exhausted retry budget aborts the call with a `BatchPartialFailureException` instead of returning a partial result, so the merged CRC64-XOR covers the whole range |
| `RawKvClient::put()` | Yes | Yes | The same key/value is written again, so the final value is the same. With a TTL the **TTL restarts on every attempt** — the TTL travels as a relative number of seconds and TiKV computes the expiry when it applies the write — so a retry extends the key's lifetime. In atomic mode the write also carries `for_cas` and takes TiKV's atomic path, but it stays an unconditional overwrite of the same value |
| `RawKvClient::delete()` | Yes | Yes | Deleting an already-deleted key is not an error |
| `RawKvClient::batchPut()` | Yes | Yes | The same key/value pairs converge, and the TTL restarts on every attempt as for `put()`. A `BatchPartialFailureException` leaves an **unknown subset** written — re-run the whole batch |
| `RawKvClient::batchDelete()` | Yes | Yes | Deleting an already-deleted key is not an error. A `BatchPartialFailureException` leaves an unknown subset deleted — re-run the whole batch |
| `RawKvClient::deleteRange()` | Yes | Yes | The range is deleted region by region; re-running deletes what is left. A `BatchPartialFailureException` leaves an unknown subset deleted |
| `RawKvClient::deletePrefix()` | Yes | Yes | A wrapper around `deleteRange()` |
| `RawKvClient::ingest()` | Yes (same input) | **With care** | Region groups are retried internally, but the import is not atomic: a permanent failure throws `IngestPartialFailureException` naming the applied regions. Re-run the **whole** call, never a part of it — see [Ingest retries per region but is not atomic](#ingest-retries-per-region-but-is-not-atomic). The TTL restarts on every attempt, exactly as for `put()`, so a retry extends the keys' lifetime |
| `RawKvClient::compareAndSwap()` | **No** | **No** | See [The CAS and putIfAbsent retry hazard](#the-cas-and-putifabsent-retry-hazard) |
| `RawKvClient::putIfAbsent()` | **No** | **No** | The same call as `compareAndSwap()` with `previous_not_exist = true` — see [The CAS and putIfAbsent retry hazard](#the-cas-and-putifabsent-retry-hazard) |
| `RawKvClient::setAtomicForCAS()`, `RawKvClient::isAtomicForCAS()` | Yes | Yes | Client-local flag; no cluster state is touched |
| `RawKvClient::setColumnFamily()`, `RawKvClient::getColumnFamily()` | Yes | Yes | Client-local setting; no cluster state is touched. On an API V2 client the next request with a value other than `''` or `'default'` throws `InvalidArgumentException` (API V2 supports only the keyspace default column family) |
| `RawKvClient::create()`, `RawKvClient::close()` | Yes | Yes | `create()` validates the options (`InvalidArgumentException` on a bad option) and, with `apiVersion => 2`, reads PD to resolve the keyspace — on the default V1 path it does not contact PD at all. `close()` is idempotent — a second call does nothing |
| `RawKvClient::getClusterId()`, `RawKvClient::healthCheck()` | Yes | Yes | A local accessor and a read-only PD probe; no user data is touched. Both throw `ClientClosedException` after `close()` |
| `RawKvClient::getMetrics()` | Yes | Yes | Pure accessor |
| `RawKvClient::reapIdleChannels()` | Yes | Yes | Local only: drops the cached gRPC channels that were idle past `idleTtlMs`, sends no RPC. A no-op after `close()` |
| `RawKvClient::refreshRegionCache()`, `RawKvClient::preloadRegions()` | Yes | Yes | Cache warming only: re-reads region metadata from PD and stores it; no user data is touched. A PD failure is logged and the old cache entry is kept (nothing is thrown for it); both are no-ops after `close()` |

### TxnKV operations

| Operation | Idempotent | Safe to retry after an ambiguous failure | Notes |
|---|---|---|---|
| `TxnKvClient::begin()` | Yes | Yes | It mints a fresh start timestamp and returns a fresh transaction, so a retry produces a **new** transaction, never a continuation of the old one. A `TxnAbortedByGcException` means the start timestamp is permanently behind the GC safe point — begin again *later*, not again right now |
| `TxnKvClient::beginOptimistic()` | Yes | Yes | Same as `begin()`: it mints a fresh start timestamp and returns a fresh transaction, so a retry produces a **new** transaction |
| `TxnKvClient::beginPessimistic()` | Yes | Yes | Same as `begin()`: it mints a fresh start timestamp and returns a fresh transaction, so a retry produces a **new** transaction |
| `TxnKvClient::holdGcSafePoint()` | Yes | Yes | Registering the same service safe point twice with the same arguments is the same registration — PD keeps the minimum safe point **across all service ids**, and a re-registration under the same service id replaces that id's entry |
| `TxnKvClient::releaseGcSafePoint()` | Yes | Yes | A removal is idempotent; releasing a service safe point that is not registered changes nothing |
| `TxnKvClient::create()`, `TxnKvClient::close()` | Yes | Yes | `create()` validates the options and, with `apiVersion => 2`, reads PD to resolve the keyspace — on the default V1 path it does not contact PD at all. `close()` is idempotent; outside PHP's shutdown sequence it rolls back the client's still-active transactions before releasing the resources they depend on, and a rollback failure is logged rather than thrown — the transaction is still terminal (`RolledBack`, closed, issue #231), not retried. Once PHP is shutting down the rollback is skipped and the locks expire with the lock TTL (see [Shutdown and destructors](configuration.md#shutdown-and-destructors)) |
| `TxnKvClient::getClusterId()`, `TxnKvClient::healthCheck()` | Yes | Yes | A local accessor and a read-only PD probe; no user data is touched |
| `TxnKvClient::getMetrics()` | Yes | Yes | Pure accessor |
| `TxnKvClient::pdClient()` | Yes | Yes | Pure accessor; returns the PD client the TxnKV client owns. It is closed by `TxnKvClient::close()`, so treat the reference as stale afterwards |
| `TxnKvClient::reapIdleChannels()` | Yes | Yes | Local only: drops the cached gRPC channels that were idle past `idleTtlMs`, sends no RPC. A no-op after `close()` |
| `TxnKvClient::refreshRegionCache()`, `TxnKvClient::preloadRegions()` | Yes | Yes | Cache warming only: re-reads region metadata from PD and stores it; no user data is touched. A PD failure is logged and the old cache entry is kept (nothing is thrown for it); both are no-ops after `close()` |
| `Transaction::get()`, `Transaction::batchGet()`, `Transaction::scan()`, `Transaction::reverseScan()` | Yes | Yes | Read-only inside the transaction's snapshot at `startTs`, so a repeated read sees the same version of the data. A reverse scan reads `[endKey, startKey)` in descending order (issue #435) |
| `Transaction::set()`, `Transaction::delete()` | Yes (same value) | **With care** | The value is buffered locally, so the same call twice writes the same thing. But in the default eager pessimistic mode the physical lock is acquired *before* the call returns: a failed `set()`/`delete()` may have left a lock behind and leaves the transaction unwritable (`InvalidStateException` on the next write). Repeating therefore converges only while the transaction is still writable. The transaction cannot be continued — discard it and begin a new one |
| `Transaction::deleteRange()` | Yes (same range) | **With care** | The keys are read at the snapshot and buffered as deletes, so a second call over the same range buffers the same tombstones (already-deleted keys are hidden by the scan and skipped). It inherits `set()`/`delete()`'s eager pessimistic-lock hazard: a failed call may leave locks behind and make the transaction unwritable. The range is capped at `Transaction::MAX_SCAN_LIMIT` rows and counts against the write-set limits; the whole batch is validated before any lock is acquired, so an oversized range fails without buffering or locking anything. A failed lock call still leaves the transaction unwritable and attempts a best-effort rollback — do not continue the same transaction (issue #435) |
| `Transaction::lockKeys()` | Yes (same keys) | **With care** | Locking a key the transaction already holds is a no-op in this client (already-locked keys are skipped) and a re-lock by the same transaction is idempotent on the server. A failed call leaves the transaction unwritable and attempts a best-effort rollback; whether that cleanup RPC succeeds or fails, the transaction ends terminal (`RolledBack`, closed, issue #231), so a retry needs a new transaction |
| `Transaction::getForUpdate()` | Yes | **With care** | A locking read: it acquires a pessimistic lock and returns the latest committed value without writing anything. Repeating it returns the current value and re-locks the same key. With `trackReadSet`, the consumed value (or `null` for a missing key) is added to the read set and can throw `TransactionTooLargeException`; a read-set rejection is not a failed lock, so the transaction stays usable with the lock held until `commit()`/`rollback()`. A failed lock call leaves the transaction unwritable and attempts a best-effort rollback; whether that cleanup RPC succeeds or fails, the transaction ends terminal (`RolledBack`, closed, issue #231), so a retry needs a new transaction |
| `Transaction::commit()` | **No** | **No** | See [Transaction commit and the new-transaction rule](#transaction-commit-and-the-new-transaction-rule) |
| `Transaction::rollback()` | Yes | **With care** | Rolling back an already-rolled-back transaction is a semantic no-op, but the client rejects it: `rollback()` requires an `Active` transaction and raises `InvalidStateException` otherwise. Never retry after a failure: an attempted rollback is terminal (issue #231), even when an RPC throws, and never after an `UndeterminedCommitException`, where the transaction was closed on purpose and must not be rolled back. A rollback response carrying an unrecognised `KeyError` throws the base `TiKvException`, but the transaction is still `RolledBack` and closed — the remaining locks expire with their TTL (issue #559) |
| `Transaction::heartbeat()` | Yes | Yes | It only extends the primary lock's TTL, so repeating it grants another TTL — the lock outlives a single call, and nothing else changes. It requires a **writable** transaction (`InvalidStateException` otherwise) and a **pessimistic** one: an optimistic transaction holds no primary lock, so TiKV answers with a `KeyError` that surfaces as a retryable `TxnRetryableException` |
| `Transaction::getTxnId()`, `Transaction::getStartTs()`, `Transaction::getCommitTs()`, `Transaction::getStatus()`, `Transaction::isPessimistic()`, `Transaction::getPriority()`, `Transaction::getWriteSet()`, `Transaction::getReadSet()`, `Transaction::getWriteSetSize()`, `Transaction::getWriteSetCount()`, `Transaction::getReadSetSize()`, `Transaction::getReadSetCount()` | Yes | Yes | Local state getters; no cluster state is touched |
| `Transaction::clearReadSet()` | Yes | Yes | Drops the local read set and resets its accounting; no RPC. A no-op when `trackReadSet` is false |

### The CAS and putIfAbsent retry hazard

`compareAndSwap()` — and `putIfAbsent()`, which is the same call with
`previous_not_exist = true` — is the one RawKV write that is **not**
idempotent, and the client does not retry it on transport errors on purpose
(#239). A transport failure on the `RawCompareAndSwap` RPC is wrapped in
[`CasIndeterminateException`](../src/Client/Exception/CasIndeterminateException.php),
which preserves the original `GrpcException` as `getPrevious()`, so a
deadline exceeded or a connection reset reaches the caller **unretried** and
typed as an unknown outcome. Region errors (`NotLeader`, `EpochNotMatch`, …)
are different: they are rejected before the write is proposed, so the client
still retries them automatically. The one exception is `UndeterminedResult`:
it reports an unknown outcome, so since issue #853 a CAS answered with it
surfaces as `CasIndeterminateException` (with the `RegionException` as
`getPrevious()`) and is never retried. Other operations keep the bounded
`RegionMiss` retry for this kind. A transport failure **before** the request is sent (PD unreachable while
resolving the region or store) is definitive
and stays a plain `GrpcException`; it must not be mistaken for an
indeterminate swap. The same is true of an application-level gRPC rejection
of the CAS request (`UNAUTHENTICATED`, `PERMISSION_DENIED`,
`INVALID_ARGUMENT`, `RESOURCE_EXHAUSTED`, `UNIMPLEMENTED`, …): the server
refused it, so no swap happened. Ambiguous outcomes — `DEADLINE_EXCEEDED`,
`UNAVAILABLE`, `ABORTED`, `INTERNAL`, `UNKNOWN`, `CANCELLED`, `DATA_LOSS` and
unrecognised codes — become `CasIndeterminateException`.

The failure mode is the reason. The server may have applied the swap and lost
the response; the client cannot tell, so it does not retry and leaves the
decision to the caller. The caller must not retry blindly either:

- **`compareAndSwap('counter', '5', '6')`.** The first attempt wrote `'6'`
  and its response was lost. The retry compares `'6'` against the expected
  `'5'` and answers `swapped: false` with `previousValue: '6'` — the caller
  reads "somebody else changed the value", although it was its own first
  attempt that changed it. A caller that reports this as a lost update has
  lost a write.
- **`putIfAbsent('lock:resource', 'owner-1')`.** The first attempt wrote
  `'owner-1'`; the retry finds the key present and returns `'owner-1'` — the
  caller concludes "the lock is held by somebody else" and walks away, while
  it in fact holds the lock itself. A distributed-lock user must treat a
  thrown exception as *indeterminate*, never as "not acquired".

The recovery is the same in both cases: **re-read the key and decide from
what you find.** If the value is already the one you wanted to write, the
first attempt succeeded; if it is something else, somebody else won the race
and you have to decide again. The CAS loop in
[Compare And Swap](operations.md#compare-and-swap-cas) does exactly that.

### Ingest retries per region but is not atomic

`RawKvClient::ingest()` runs **each region group** through the retry executor
(issue #197). A retryable region error (`NotLeader`, `EpochNotMatch`,
`ServerIsBusy`, …) or a retryable transport error is retried against a freshly
resolved region. Each region group has its own retry budget, so a slow but
successful group does not consume the next group's retries.

What the client does **not** do is make the import atomic across regions. A
permanent failure stops at that region group and propagates:

- [`IngestPartialFailureException`](../src/Client/Exception/IngestPartialFailureException.php)
  when at least one earlier group was already ingested; `getAppliedRegionIds()`
  names those regions and `getPrevious()` carries the underlying error;
- the original exception when nothing was applied yet.

Three consequences:

1. **The final content converges.** The same key/value pairs produce the same
   data and every region is overwritten by its SST, so repeating the call is
   not a double-apply. With a TTL the **TTL restarts on every attempt**,
   exactly as for `put()`: the TTL travels as a relative number of seconds
   and TiKV computes the expiry when it applies the write, so a re-run
   extends the keys' lifetime — the values converge, the expiry does not.
2. **The cluster may hold a partial import.** The regions ingested before the
   failure keep their data; the rest was never written. Use
   `getAppliedRegionIds()` to report or reconcile the partial state, then
   re-run the whole call — it converges.
3. **A killed process leaves the cluster in import mode.** The switch back to
   normal mode runs in a `finally` block, so an exception is safe — but a
   SIGKILL, an OOM kill or an execution-time abort is not, and every store
   stays in import mode, which changes the behaviour of every client of the
   cluster. See [Ingest](operations.md#ingest) for the recovery procedure.

Practical rule: run `ingest()` in a supervised CLI process, size the batch so
that you can afford to re-run it, and re-run the **whole** call after a
failure — never a part of it.

### Transaction commit and the new-transaction rule

`Transaction::commit()` is not idempotent as a whole, and the client makes an
asymmetry inside it that the caller never sees:

- The **primary** region's `KvCommit` is deliberately **not** retried. A
  transport failure there raises
  [`UndeterminedCommitException`](../src/Client/TxnKv/Exception/UndeterminedCommitException.php)
  (#216): the commit may already be applied, so the transaction is closed and
  is never rolled back. Re-issuing the commit with the same `start_version`
  and `commit_version` would be safe on the wire, but the client cannot know
  the outcome and the transaction object is finished.
- The **secondary** regions' commits **are** retried automatically, because a
  commit is idempotent for a fixed `start_version` + `commit_version`:
  replaying it cannot write the data twice.

**Guidance: after a failed `commit()`, begin a new transaction.** Never
re-invoke `commit()` on the same object:

- if the first attempt reached the commit point, the status is `Committed` and
  a second `commit()` raises `InvalidStateException`;
- if it did not, the conflicts have to be resolved against fresh reads
  anyway;
- if the outcome is undetermined, the write may be applied — re-read the keys
  in a **new** transaction before re-applying, or you double-apply.

```php
use CrazyGoat\TiKV\Client\TxnKv\Exception\UndeterminedCommitException;

const TXN_ATTEMPTS = 3;

$value = 'v';

for ($attempt = 1; $attempt <= TXN_ATTEMPTS; $attempt++) {
    $txn = $tikv->begin();      // a NEW transaction every round
    try {
        // Re-read before writing: a previous round may have committed.
        if ($txn->get('k') !== $value) {
            $txn->set('k', $value);
        }
        $txn->commit();
        break;
    } catch (UndeterminedCommitException $e) {
        // The commit may already be applied. The next round re-reads the
        // key in a NEW transaction and re-applies only if it is not there.
        if ($attempt === TXN_ATTEMPTS) {
            throw $e;
        }
    }
}
```

Conflicts and deadlocks are retried the same way — with a new transaction and
a jittered delay; see
[Retrying transactions safely](#retrying-transactions-safely).

## RawKvClient Operations

One row per public method. "Throws" lists every exception class the method
can raise, verified against both the `@throws` annotations and the method
bodies. Three configuration/routing exceptions are deliberately *not* repeated
in every row: `InvalidStoreAddressException` can escape an operation that
resolves a store address on the RPC path, `PdException` can escape an
operation that resolves a region or a store through PD, and — with
`options['apiVersion'] => 2` — `KeyOutOfBoundsException` can escape an
operation that sends or decodes a key outside the configured keyspace. These
apply to a resolution that runs before a batch fan-out; a resolution inside
the fan-out is reported in `BatchPartialFailureException` instead. Treat them
as an additional possibility for every row that includes `RegionException`.
(Since issue #234 every PD response header is checked, so
a PD application-level error such as `NOT_BOOTSTRAPPED` is raised as
`PdException` instead of degrading into an empty result — e.g. `scanRegions()`
can no longer return `[]` for a failed `ScanRegions`, so `deleteRange()`
cannot report success having deleted nothing.)

`StoreNotFoundException` and `RetryBudgetExhaustedException` *are* listed on
the operations that can throw them directly. On the default unary path, the
fanned-out batch and range operations (`batchGet()`, `batchPut()`,
`batchDelete()`, `batchScan()`, `deleteRange()`, `deletePrefix()` and
`checksum()`) report a per-region failure — including the operation's
exhausted retry budget or a missing store — inside
`BatchPartialFailureException::getRegionErrors()` instead of throwing the
wrapped type. A retryable region error carried in a range response is retried
per sub-range in the wait phase before it can reach that wrapper (issue #566),
so only a fatal region error or an exhausted budget is reported there. With
`options['batchCommands']` enabled, the multiplexed entry
setup resolves store addresses before that wrapper, so
`StoreNotFoundException` can escape `batchGet()`, `batchPut()` and
`batchDelete()` directly, and `batchGet()` can also let a per-pair
`KeyErrorException` escape. `ingest()` runs each region group through its own
retry loop: an exhausted budget or a missing store escapes directly when no
group was applied yet, and is wrapped in `IngestPartialFailureException` when
an earlier group already landed (issue #197).

| Method | Throws | Notes |
|---|---|---|
| `__construct` | `InvalidArgumentException` | Bad option values (`retryDeadlineMs < 0`, `maxConcurrency < 1`, `maxScanRows < 1`) |
| `create()` | `InvalidArgumentException`, `PdException`, `GrpcException`, `TiKvException` | Empty PD endpoints array; invalid `options['tls']` material, `options['timeout']`, `options['slowLog']`, `options['metrics']`, `options['allowedStoreHosts']`, `options['storeHostPolicy']`, `options['allowedStorePorts']`, `options['retryDeadlineMs']`, `options['maxConcurrency']`, `options['maxScanRows']`. The PD exceptions are raised only when `options['apiVersion'] => 2` makes `create()` resolve the keyspace |
| `setAtomicForCAS(bool)` / `isAtomicForCAS()` | — | Plain setters/getters, nothing thrown |
| `setColumnFamily(string)` / `getColumnFamily()` | — | Plain setters/getters, nothing thrown |
| `get(string)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException` | Key validated non-empty + size limit before the RPC. `RetryBudgetExhaustedException` means the internal retry loop exhausted one of its four bounds (attempt cap, wall-clock deadline, cumulative backoff or ServerBusy budget) |
| `put(string, string, int $ttl = 0)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException` | Same validation as `get()` plus value size |
| `delete(string)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException` | Idempotent at the TiKV level |
| `getKeyTTL(string)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException` | Returns `null` both when the key is missing and when it has no TTL; use `getKeyTTLResult()` to tell them apart |
| `getKeyTTLResult(string)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException` | Returns a `KeyTtl` with `exists` and `ttlSeconds`, distinguishing a missing key (`exists: false`) from one without an expiry (`exists: true, ttlSeconds: null`) |
| `compareAndSwap(...)` | `ClientClosedException`, `InvalidArgumentException`, `InvalidStateException`, `RegionException`, `CasIndeterminateException`, `GrpcException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException` | `InvalidStateException` with `CompareAndSwap requires atomic mode (enable via setAtomicForCAS(true))` when atomic mode is off. `CasIndeterminateException` means the swap may have been applied; a `GrpcException` here means the request was never sent or was rejected before it was applied, so the swap definitively did not happen |
| `putIfAbsent(...)` | `ClientClosedException`, `InvalidArgumentException`, `InvalidStateException`, `RegionException`, `CasIndeterminateException`, `GrpcException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException` | Delegates to `compareAndSwap()`; requires atomic mode (`setAtomicForCAS(true)`), same `InvalidStateException` message. `CasIndeterminateException` means the value may have been stored |
| `batchGet(array)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchPartialFailureException`, `BatchDeadlineExceededException`, `KeyErrorException`, `StoreNotFoundException`, `TiKvException` | Empty input returns `[]` without RPC. A region's `RetryBudgetExhaustedException` is reported inside `BatchPartialFailureException::getRegionErrors()`. `KeyErrorException` and `StoreNotFoundException` escape directly only with `options['batchCommands']` enabled. `TiKvException` is the fail-closed unresolved-region error before any send |
| `batchPut(array, int\|array $ttl = 0)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchPartialFailureException`, `BatchDeadlineExceededException`, `StoreNotFoundException`, `TiKvException` | Per-key validation happens before any send. On the default unary path, retry-budget and missing-store failures are wrapped as for `batchGet()`; with `options['batchCommands']`, a missing store can escape directly. `TiKvException` is the fail-closed unresolved-region error before any send |
| `batchDelete(array)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchPartialFailureException`, `BatchDeadlineExceededException`, `StoreNotFoundException`, `TiKvException` | Per-key validation happens before any send. On the default unary path, retry-budget and missing-store failures are wrapped as for `batchGet()`; with `options['batchCommands']`, a missing store can escape directly. `TiKvException` is the fail-closed unresolved-region error before any send |
| `scanIterator(...)` | `ClientClosedException`, `InvalidArgumentException` | `batchSize` and the range order are validated synchronously in the factory call (`ScanIterator::__construct`, bounds 1..10240; a reversed range is rejected before any RPC); the underlying scan RPCs — and their retry-budget/store exceptions — happen during iteration |
| `scanPrefixIterator(string, int $batchSize = 1024, bool $keyOnly = false)` | `ClientClosedException`, `InvalidArgumentException` | Same synchronous validation as `scanIterator()` |
| `ScanIterator::next()` / `ScanIterator::valid()` | `ClientClosedException`, `RegionException`, `GrpcException`, `KeyErrorException`, `StoreNotFoundException`, `RetryBudgetExhaustedException`, `TiKvException` | Fetch the next page. The iterator throws the scan exceptions lazily; `TiKvException` also covers a page that does not advance the cursor |
| `scan(string, string, int $limit = 0, bool $keyOnly = false)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchDeadlineExceededException`, `KeyErrorException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException`, `ScanLimitExceededException` | Limit validated (`'Scan limit must be 0 or greater'`; max 10240 per RPC) and a reversed range rejected, both before any RPC. `limit: 0` returns the whole range by paging internally; collecting more than `options['maxScanRows']` rows throws `ScanLimitExceededException` instead of truncating (issue #191). A bounded scan returns at most `limit` rows, so a result whose count equals the limit may be truncated (issue #440). `BatchDeadlineExceededException` comes from a page fanned out across several regions |
| `scanPrefix(string, int $limit = 0, bool $keyOnly = false)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchDeadlineExceededException`, `KeyErrorException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException`, `ScanLimitExceededException` | Delegates to `scan()`; same `limit: 0` pagination + guard semantics |
| `reverseScan(...)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `KeyErrorException`, `TiKvException`, `StoreNotFoundException`, `RetryBudgetExhaustedException`, `ScanLimitExceededException` | Limit validated and a reversed range (`startKey` sorts before `endKey`) rejected, both before any RPC; `limit: 0` pages internally (descending bound moves down each page) and is guarded by `options['maxScanRows']` |
| `batchScan(array $ranges, int $eachLimit, bool $keyOnly = false)` | `ClientClosedException`, `InvalidArgumentException`, `BatchPartialFailureException`, `BatchDeadlineExceededException` | Every range is truncated to `eachLimit` rows, so a range whose returned count equals `eachLimit` may hold more rows (issue #440); `eachLimit` is required (`1..10240`) and `0` is rejected. Every range is validated before the first send; one malformed range (not a `[startKey, endKey]` pair of strings) or reversed range rejects the whole call. The client sends one `RawBatchScan` per region, and requests to distinct regions fan out **concurrently**, capped by `options['maxConcurrency']` (default 16); order preserved. A PD failure during region enumeration is wrapped in `BatchPartialFailureException`. A region error, transport failure or missing store re-runs the whole call through the retrying per-range `RawScan` path; if that also fails, the `RegionException`, `GrpcException`, retry-budget failure or missing store is wrapped in `BatchPartialFailureException::getRegionErrors()`. Overlapping ranges use the per-range path directly. `options['timeout']['batchDeadlineMs']` covers enumeration and the fan-out; the fallback shares the remaining budget |
| `deleteRange(string, string)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchPartialFailureException`, `BatchDeadlineExceededException`, `TiKvException` | A reversed range is rejected before any RPC. Concurrent per-region deletes; idempotent, so a `BatchPartialFailureException` may be retried whole. A retry-budget or store failure is wrapped; the pre-fan-out PD region enumeration can throw the base `TiKvException` (for example from a custom `PdClientInterface`) |
| `deletePrefix(string)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchPartialFailureException`, `BatchDeadlineExceededException`, `TiKvException` | Rejects empty prefixes, all-`0xFF` prefixes and prefixes above `MAX_KEY_SIZE` before any RPC; range errors surface from `deleteRange()` semantics. The pre-fan-out PD region enumeration can throw the base `TiKvException` |
| `checksum(string, string)` | `ClientClosedException`, `InvalidArgumentException`, `RegionException`, `GrpcException`, `BatchPartialFailureException`, `BatchDeadlineExceededException`, `TiKvException` | A reversed range is rejected before any RPC. Concurrent per-region checksums; idempotent. A retry-budget or store failure is wrapped; the pre-fan-out PD region enumeration can throw the base `TiKvException` (for example from a custom `PdClientInterface`) |
| `ingest(array, ?int $ttl = null)` | `ClientClosedException`, `InvalidArgumentException`, `GrpcException`, `RegionException`, `InvalidStoreAddressException`, `StoreNotFoundException`, `RetryBudgetExhaustedException`, `IngestPartialFailureException`, `BatchDeadlineExceededException`, `TiKvException` | SST import path; store mode switches fan out concurrently. Each region group is retried against a freshly resolved region. A permanent failure with no applied group rethrows the original exception; once a group has landed it is wrapped in `IngestPartialFailureException` (issue #197) |
| `getClusterId(): int|string|null` | `ClientClosedException` | Returns `null` when unknown; returns the canonical unsigned decimal string for a uint64 above `PHP_INT_MAX`; throws after `close()` |
| `healthCheck(): int|string|null` | `ClientClosedException`, `HealthCheckException` | Wraps any PD failure into `HealthCheckException` |
| `getMetrics(): MetricsInterface` | — | Pure accessor |
| `reapIdleChannels(): void` | — | Local only: drops the cached gRPC channels that were idle past `idleTtlMs`, sends no RPC. A no-op after `close()`. With the built-in collaborators nothing throws; a throwing injected gRPC transport or logger can still escape |
| `refreshRegionCache(bool $force = false): int` | — | Local cache maintenance through PD; a non-forced call inside the refresh interval returns `0`; otherwise returns the distinct regions the cache still holds that PD confirmed. With the built-in collaborators it throws nothing (PD failures abort the tick); a throwing injected cache or logger can still escape. A no-op returning `0` after `close()` |
| `preloadRegions(array $ranges): int` | `InvalidArgumentException` | Resolves and caches the regions of the given ranges through PD without serving a read; returns the number cached. While open, a malformed or reversed range is rejected before any PD call — after `close()` the method returns `0` without validating; a PD failure only abandons its range. Range keys are not size-checked (they go to PD region enumeration only, see `docs/helpers/decisions.md`). A throwing injected cache `put()` or logger can still escape and stop later ranges. A no-op returning `0` after `close()` |
| `close(): void` | — | Swallows and logs shutdown errors |
| `__destruct()` | — | Delegates to `close()`; for a constructed client it never throws |

## Transaction Operations

`StoreNotFoundException`, `InvalidStoreAddressException`, `PdException`
(and, under API V2, `KeyOutOfBoundsException`) can escape any method below
whose row includes `RegionException` — they resolve regions or store
addresses on the RPC path just the same.

| Method | Throws | Notes |
|---|---|---|
| `__construct` | `InvalidArgumentException` | `retryDeadlineMs < 0`, `lockWaitTimeMs < 0`, a negative `maxTxnEntryCount`/`maxTxnEntrySize`/`maxTxnTotalSize`/`maxReadSetEntries`/`maxReadSetTotalSize`, or a `maxTxnBatchSize`/`maxTxnBatchCount`/`maxConcurrency` below 1 |
| `getTxnId()` / `getStartTs()` / `getCommitTs()` / `getStatus()` / `isPessimistic()` / `getPriority()` / `getWriteSet()` / `getReadSet()` / `getWriteSetSize()` / `getWriteSetCount()` / `getReadSetSize()` / `getReadSetCount()` / `clearReadSet()` | — | State getters and local reset, nothing thrown |
| `get(string)` | `InvalidStateException`, `TiKvException`, `TransactionTooLargeException`, `TransactionConflictException`, `RegionException`, `GrpcException` | Locks resolved inline; a lock hit surfaces as `TxnRetryableException` (subclass of `TiKvException`) consumed by the retry executor. The value is added to the read set only with `trackReadSet` |
| `getForUpdate(string)` | `InvalidStateException`, `TransactionTooLargeException`, `TransactionConflictException`, `DeadlockException`, `LockWaitTimeoutException`, `TiKvException`, `RegionException`, `GrpcException` | A locking read; the value consumed from the lock response (or `null` for a missing key) is added to the read set only with `trackReadSet`. A failed lock leaves the transaction terminal (`RolledBack`, closed, issue #231) |
| `batchGet(array)` | `InvalidStateException`, `TiKvException`, `TransactionTooLargeException`, `TransactionConflictException`, `RegionException`, `GrpcException` | Per-region reads use the shared retry executor; locked keys are resolved and the read is retried before a terminal error is exposed. With `trackReadSet`, the whole `KvBatchGet` response is materialised before the read-set limit is checked, so the peak of one call can exceed the budget |
| `scan(string, string, int $limit = 0)` | `InvalidArgumentException`, `InvalidStateException`, `TiKvException`, `TransactionTooLargeException`, `TransactionConflictException`, `RegionException`, `GrpcException`, `ScanLimitExceededException` | Limit normalized/rejected ('Scan limit must be 0 or greater', max 10240). `limit: 0` reads the whole range up to `Transaction::MAX_SCAN_LIMIT` (10240) rows; a range with more rows throws `ScanLimitExceededException` instead of returning a truncated result (issue #440). A bounded scan returns at most `limit` rows, so a result whose count equals the limit may be truncated. With `trackReadSet`, the returned rows are recorded in the read set after the range is read, a key the transaction also wrote is skipped, and every scanned key keeps the scan's timestamp as its `for_update_ts` (issue #724) |
| `set(string, string)` | `InvalidStateException`, `TiKvException`, `TransactionConflictException`, `TransactionTooLargeException`, `DeadlockException`, `LockWaitTimeoutException`, `RegionException`, `GrpcException` | Buffers the value locally; default pessimistic mode acquires the physical lock before returning, so lock errors surface here. A failed eager lock triggers best-effort cleanup rollback; whether that cleanup succeeds or fails, the transaction ends terminal (issue #231), so a retry needs a new transaction. Set `eagerPessimisticLocks => false` to defer locking to `commit()`. A write that exceeds `maxTxnEntryCount`/`maxTxnEntrySize`/`maxTxnTotalSize` throws before the lock RPC (issue #430) |
| `delete(string)` | `InvalidStateException`, `TiKvException`, `TransactionConflictException`, `TransactionTooLargeException`, `DeadlockException`, `LockWaitTimeoutException`, `RegionException`, `GrpcException` | Same eager pessimistic-lock behavior and failure cleanup as `set()`; the tombstone remains buffered until commit. The same write-set limits apply, counting the key bytes only |
| `commit()` | `InvalidStateException`, `TiKvException` (incl. [`UndeterminedCommitException`](../src/Client/TxnKv/Exception/UndeterminedCommitException.php)), `TransactionConflictException`, `DeadlockException`, `LockWaitTimeoutException`, `RegionException`, `GrpcException` | See [double-apply section](#transactioncommit-and-double-apply); since issue #213 prewrite runs inside the shared retry executor, so region errors and resolved `locked` conflicts are auto-retried while deadlocks/conflicts still escape. A prewrite failure throws **only the first failing region's error** (lowest dispatch index); the other failing calls across all windows are logged in the `Prewrite fan-out failed for some regions` warning and never reach the caller — see [the prewrite fan-out paragraph](#transactioncommit-and-double-apply) |
| `rollback()` | `InvalidStateException`, `TiKvException`, `RegionException`, `GrpcException` | Only an `Active` transaction may be rolled back; a failed RPC still marks it `RolledBack` and closes it (issue #231), so the exception propagates but there is no retry — remaining locks expire with their TTL |
| `heartbeat(?int $adviseLockTtlMs = null): int` | `InvalidStateException`, `TiKvException`, `RegionException`, `GrpcException` | Extends the primary lock TTL |

(`TxnRetryableException` is a subclass of `TiKvException`, so rows listing
`TiKvException` cover it implicitly; it is listed explicitly wherever the
code raises it as the *most specific* type.)

## Recommended Catch Order

Catch from the most specific to the most general. Because
`InvalidArgumentException` sits outside the hierarchy, it must have its own
catch arm — placing it after `catch (TiKvException)` would make it dead code.

```php
use CrazyGoat\TiKV\Client\Exception\BatchPartialFailureException;
use CrazyGoat\TiKV\Client\Exception\ClientClosedException;
use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Exception\InvalidStateException;
use CrazyGoat\TiKV\Client\Exception\TiKvException;
use CrazyGoat\TiKV\Client\Exception\RegionException;
use CrazyGoat\TiKV\Client\Retry\RetryBudgetExhaustedException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\DeadlockException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\LockWaitTimeoutException;
use CrazyGoat\TiKV\Client\TxnKv\Exception\TransactionConflictException;

try {
    $result = $client->get($key);
} catch (InvalidArgumentException $e) {
    // 1. Outside the TiKv hierarchy — programming/input error. Log loudly,
    //    fix the caller. Never retry.
} catch (ClientClosedException | InvalidStateException $e) {
    // 2. Lifecycle misuse. Fix the code path; reopening a client is the
    //    only remedy for ClientClosedException.
} catch (
    DeadlockException
    | LockWaitTimeoutException
    | TransactionConflictException $e
) {
    // 3. Transaction-level conflicts: discard this transaction, start a
    //    NEW one (fresh begin()), optionally with bounded attempts and
    //    jittered delay between rounds.
} catch (BatchPartialFailureException $e) {
    // 4. Partially applied batch. getRegionErrors() is keyed by internal
    //    sub-batch indices (not region IDs, not user keys), so the affected
    //    keys are unknown — re-check per key instead of re-driving "just
    //    those"; idempotent operations can be retried whole (see operations.md).
} catch (RetryBudgetExhaustedException $e) {
    // 5. The client already retried to its budget. For idempotent work a
    //    single delayed retry is acceptable; otherwise fail the request.
    //    getPrevious() holds the root cause.
} catch (RegionException | GrpcException $e) {
    // 6. Remaining cluster/transport errors the client chose not to retry
    //    (fatal kinds such as RaftEntryTooLarge, KeyNotInRegion,
    //    FlashbackInProgress). Retry only if idempotent.
} catch (TiKvException $e) {
    // 7. Any other library failure (StoreNotFoundException,
    //    InvalidStoreAddressException, PdException, HealthCheckException,
    //    TxnRetryableException, ...). Default: do not retry. PdException
    //    additionally carries the `$errorType` property — see its retryability row.
}
```

A production service typically does not need all seven arms: arms 1–2 should
be impossible in reviewed code (let them bubble to your global handler), and
arm 7 is the safety net that decides "fail the request".

### Retrying transactions safely

```php
const TXN_ATTEMPTS = 3;

for ($attempt = 1; $attempt <= TXN_ATTEMPTS; $attempt++) {
    $txn = $tikv->begin();
    try {
        $current = $txn->get('counter');
        $txn->set('counter', (string) ((int) $current + 1));
        $txn->commit();
        break;
    } catch (
        TransactionConflictException
        | DeadlockException
        | LockWaitTimeoutException $e
    ) {
        if ($attempt === TXN_ATTEMPTS) {
            throw $e;
        }
        usleep(random_int(10_000, 50_000)); // jittered back-off
        // loop → brand-new transaction, fresh reads
    }
}
```

The new transaction re-reads every value it depends on — never replay writes
into a stale snapshot.

## Retry Budgets Behind Every Operation

Every RawKV operation (and every transactional read/commit) runs through
`RetryExecutor`, whose budgets decide when an error stops being retried
internally and surfaces to your `catch` block. The lazy iterator factories
defer their RPCs to `ScanIterator::next()`/`valid()`, and `ingest()` runs one
retry loop with a fresh budget per region group (issue #197).

| Budget | Default | Exhaustion behaviour |
|---|---|---|
| Attempt cap (`maxAttempts`) | 30 | Throws `RetryBudgetExhaustedException` |
| Wall-clock deadline (`retryDeadlineMs`) | 30000 ms | Throws `RetryBudgetExhaustedException`; `0` disables the deadline |
| Cumulative backoff (`maxBackoffMs`) | 20000 ms | Throws `RetryBudgetExhaustedException` with the original error in `getPrevious()` |
| ServerBusy budget (`serverBusyBudgetMs`) | 60000 ms | Throws `RetryBudgetExhaustedException` with the original error in `getPrevious()` |

Notes:

- The time budgets are scoped to **one logical operation**, not to one
  region or one `RetryExecutor::execute()` call (issue #223, TXN-18).
  `RetryExecutor::beginOperation()` returns an executor whose calls share
  one `maxBackoffMs`, `serverBusyBudgetMs` and wall-clock deadline, and the
  client's fan-out entry points use one for all their regions and pages.
  A later operation starts from zero, so a read-heavy transaction cannot
  starve its commit, while a single operation's fan-out is bounded by one
  budget. The attempt cap stays per retry loop (one region/page).
- A budget value of `0` does **not** disable the cumulative-backoff or
  ServerBusy budgets — it exhausts on the first charge. Only
  `retryDeadlineMs=0` disables its budget (restoring the pre-#294 unbounded
  behaviour).
- The ServerBusy budget and the deadline are independent, and the deadline
  is checked (with each backoff sleep clamped to the remaining budget)
  before the sleep. The budget is charged from the scheduled backoff before
  that clamp, so with the defaults (30 s deadline, 60 s budget) the
  accumulated charge is bounded by roughly `deadline + 10 s` ≈ 40 s and the
  30 s deadline always binds before the 60 s ServerBusy budget: a sustained
  `ServerIsBusy` episode surfaces as `RetryBudgetExhaustedException` with
  the `ServerIsBusy` error in `getPrevious()`, not as a rethrown region
  error. The deadline is guaranteed to bind first only while the budget is
  at least one maximum ServerBusy backoff (~10 s) above it; when the budget
  is within ~10 s of the deadline or below it, either can bind, and a
  budget that binds first throws the same exception class. See
  [ServerBusy Budget vs Retry Deadline](configuration.md#serverbusy-budget-vs-retry-deadline).
- Deadline checks run *before* each attempt; worst-case worker occupancy is
  therefore approximately the deadline plus one more in-flight attempt
  (bounded by the gRPC timeout).
- Lock resolution inside a retry loop (a `KeyError.locked` during prewrite,
  rollback or a transactional read) shares the same remaining deadline: its
  `CheckTxnStatus` (and the TSO fetch it performs), `CheckSecondaryLocks` and
  `ResolveLock` RPCs are capped by it. The resolver converts the remaining
  budget into one absolute deadline at its entry, so the nested RPCs share
  the same live budget and none is given a deadline beyond the operation's
  `retryDeadlineMs`. A live lock is still reported as retryable (the executor
  owns the backoff) and the resolver never sleeps for the lock TTL; the
  executor's deadline check raises `RetryBudgetExhaustedException` when the
  budget is spent. With `retryDeadlineMs=0` the configured
  `lockResolveTimeoutMs`/`tsoTimeoutMs` apply unchanged.
- `ErrorClassifier` decides which errors are retryable: NotLeader /
  EpochNotMatch / ServerIsBusy / StaleCommand / RegionNotFound and friends
  retry with typed backoff curves, while `RaftEntryTooLarge`,
  `KeyNotInRegion`, `FlashbackInProgress`, `FlashbackNotPrepared` and
  `InvalidStoreAddressException` are fatal immediately. A fatal
  `KeyNotInRegion` still drops the cached region for the key before the
  exception propagates, so the next request re-resolves instead of repeating
  the same misroute until the entry's TTL expires; the other fatal kinds do not
  drop it, because they say nothing about which region owns the key. (#233)
- An `EpochNotMatch` normally carries the regions that now cover the stale
  range. `RetryExecutor` maps them and updates the cache before the next
  attempt, so a split or merge does not cost one PD `GetRegion` per client.
  The payload is used only when every returned region maps cleanly, the old
  leader store is still one of its peers, a same-ID region has a strictly
  newer epoch, and at least one returned region contains the key; otherwise
  the ordinary invalidate-and-resolve-through-PD fallback runs. A successful
  refresh is a superseding `put()`, not an error-driven invalidation, so the
  retry executor emits no `regionInvalidated()` metric for it — it emits one
  positive counter instead, `regionCacheHit('epoch_not_match_refresh')`, which
  is how a dashboard separates a payload refresh from a PD fallback (issue
  #858). At TxnKV call
  sites `RegionErrorHandler::check()` has already dropped the stale entry and
  emitted `region_error:epoch_not_match` before the executor sees the
  exception; its empty/unusable-payload fallback keeps
  `retry_region_error:epoch_not_match` only where the stale entry is still
  cached (e.g. RawKV). (#246)
- A `StoreNotMatch` region error, and a retryable transport failure against a
  store, drop that store's address from the store cache as well as the cached
  region. The next attempt therefore asks PD for a fresh `GetStore`; without
  the drop a rescheduled TiKV pod kept its old address in the cache for the
  rest of its TTL (up to 660 s with the defaults) and every retry reopened a
  channel to the dead endpoint. Non-routing errors such as `ServerIsBusy`
  keep the address, exactly as they keep the region (issue #245). The
  invalidation is logged with reason `store_not_match` or `transport_error`.
  (#247)
- The channel a transport failure closes is the one of the store the failed
  attempt actually targeted, not one re-derived from the region cache. Every
  retrying RPC path — RawKV `get`/`getKeyTTL`/`getKeyTTLResult`/`put`/`delete`, `batchGet`/
  `batchPut`/`batchDelete`, forward and reverse scans, `deleteRange` and
  `checksum`, and TxnKV `get`/`batchGet`/`scan`, prewrite, secondary commit,
  rollback, pessimistic rollback, heartbeat and lock resolution — reports its
  target store to `RetryExecutor::execute()` or
  `CheckedGrpcFuture::fromRetryableDispatch()`.
  A follower chosen by a replica read therefore evicts and closes the
  follower's channel, and a leader switch that happened after the attempt
  cannot tear down the healthy new leader's channel (issue #248). A
  `GrpcException` also carries the address the call was sent to, so a
  transport failure inside a nested RPC — lock resolution runs against the
  primary's region, which need not be the read's or write's region — closes
  the channel that actually failed. Only a broken-connection status
  (`UNAVAILABLE`) closes the channel; a `DEADLINE_EXCEEDED` on a slow but
  healthy connection is still retried (and its store address re-resolved)
  without a channel teardown. A multi-region fan-out records each sub-future's
  store and reports it before awaiting that sub-future. A retried-and-succeeded
  call closes only the channel of an attempt that actually failed, and a
  non-routing retry closes none. (#248)
- A fanned-out batch or range operation (`batchGet()`, `batchPut()`,
  `batchDelete()`, `batchScan()`, `deleteRange()`, `deletePrefix()`,
  `checksum()`) reports a region's `RetryBudgetExhaustedException` inside
  `BatchPartialFailureException::getRegionErrors()`; it is not thrown
  directly. `ingest()` gives every region group a fresh retry budget, so an
  exhausted budget is reported directly when no group was applied yet and
  wrapped in `IngestPartialFailureException` once one has landed (issue #197).
- A region error carried in a range response is not the end of the operation:
  `deleteRange()` and `checksum()` run each sub-range's dispatch+await cycle
  under the retry executor (issue #566), so `NotLeader`, `EpochNotMatch`,
  `ServerIsBusy` and friends are retried with the budgets above before a
  `BatchPartialFailureException` can report them.
- NotLeader ownership inside the lock resolver follows the same rule as
  everywhere else: `LockResolver` threads `notLeaderOwnedByRetryExecutor`
  from `resolveLock()` / `resolveLocks()` through every region-error check on
  the lock-resolution path — `KvCheckTxnStatus`, `KvCheckSecondaryLocks`, the
  batch `KvResolveLock` and the async-commit finalization
  (`resolveAsyncCommitLocks()`). At executor-owned call sites (prewrite and
  rollback after #213/#502, the `TxnReader` read retries) the flag is `true`,
  so `RegionErrorHandler::check()` leaves the region cached and
  `RetryExecutor::handleNotLeader()` owns the drop and the valid-hint leader
  switch. The pessimistic-lock loop has no enclosing executor and passes
  `false`, so `check()` self-invalidates with `'not_leader'` before throwing
  (issue #568).

See also:

- [Operations guide](operations.md) — what each method does
- [Configuration guide](configuration.md) — `retryDeadlineMs`,
  `serverBusyBudgetMs`, `maxBackoffMs`, `maxConcurrency`, `maxScanRows` options
- [Troubleshooting](troubleshooting.md) — symptom-first problem solving
- [Advanced features](advanced.md) — retry-strategy chapter

## GC Safe Points and Long-Running Reads

TiKV's GC periodically removes old versions of data. Everything below the
cluster's **GC safe point** is unreachable for reads: a transaction whose
`startTs` is older than the safe point cannot read any more and is rejected
by TiKV with the abort text `GC life time is shorter than transaction
duration`.

### Read-side validation (on by default)

`TxnKvClient` validates every fresh start timestamp against the cluster's
GC safe point at `begin()`:

- The safe point is fetched from PD (`GetGCSafePoint`) and cached for **30 s**
  by default (configurable via `options['gcSafePointRefreshMs']`, must be
  `>= 1`), so validation adds no PD round trip per transaction.
- When the timestamp is already behind the safe point, `begin()` throws
  [`TxnAbortedByGcException`](../src/Client/TxnKv/Exception/TxnAbortedByGcException.php)
  immediately instead of letting the transaction fail later, mid-read.
- A PD failure while refreshing the safe point **degrades to a warning**
  (fail-open): begin() proceeds, the transaction simply runs unvalidated.
  Validation is a fast-fail optimization, never a new failure mode.
- Disable entirely with `options['gcSafePointValidation'] => false` (e.g.
  for tooling that must construct transactions against a PD subset).

The same failure is also caught at the read itself: `get()` and `scan()`
map TiKV's GC abort to the same `TxnAbortedByGcException` (previously the
abort fell through silently and the read returned as if the key did not
exist).

### Holding GC back for a long-running job

A scan, report job or batch export that may legitimately run longer than
the cluster's `gc_life_time` should register a **service safe point** with
a TTL before it starts, and refresh it periodically:

```php
$txn = $client->begin();
$client->holdGcSafePoint($txn->getStartTs(), ttlSeconds: 120);

try {
    // limit: 0 (the default) reads at most Transaction::MAX_SCAN_LIMIT
    // (10240) rows for a transactional scan; a larger range throws
    // ScanLimitExceededException — page it with an explicit limit instead.
    foreach ($txn->scan($start, $end) as $row) {
        // ... long-running processing ...
        $client->holdGcSafePoint($txn->getStartTs(), ttlSeconds: 120); // refresh before expiry
    }
    $txn->commit();
} finally {
    $client->releaseGcSafePoint(); // orderly shutdown: let GC advance again
}
```

- A transactional scan with the default `limit: 0` reads at most
  `Transaction::MAX_SCAN_LIMIT` (10240) rows and throws
  `ScanLimitExceededException` for a larger range (issue #440), so the example
  above covers one page. For a job over a bigger range, page it with an
  explicit `limit` and the last key received as the next start bound, holding
  the GC safe point across every page.
- While the registration is fresh, GC will not advance past the safe point
  you registered, and reads at that timestamp keep working.
- `holdGcSafePoint()` returns the resulting min safe point across all
  services (the value GC is actually held at), or `null` when the cluster's
  PD does not support service safe points (older PD / GC v1) — treat `null`
  as "GC is not held", and keep jobs under `gc_life_time`.
- Choose a TTL comfortably longer than your refresh period so a crashed
  worker cannot block cluster GC forever; a lapsed TTL releases the hold
  automatically.
- The default service ID is per client instance (`tikv-php-txnkv-<random>`),
  so two clients never overwrite each other's registration; pass an explicit
  `$serviceId` to share a hold between cooperating processes.
