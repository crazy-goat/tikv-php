# FAQ — Recurring Pitfalls

Frequently asked questions and recurring pitfalls in crazy-goat/tikv-php.
Sections are ordered roughly by how often they bite, except that new ones are
added directly below the index (newest first).

**Index** — one link per section, in file order.

A new section goes directly below this index, newest first, and its link
goes at the top of the list. The fixed insertion point is what keeps two
branches that learn something at the same time from conflicting at the end
of the file.

<!-- index:start -->
- [The pick-issue.sh drift check fails on an upstream-only change (issue #1091)](#the-pick-issuesh-drift-check-fails-on-an-upstream-only-change-issue-1091)
- [A `uint64` above `PHP_INT_MAX` wraps when decoded but clamps when set](#a-uint64-above-php_int_max-wraps-when-decoded-but-clamps-when-set)
- [A reflective probe cannot pass an argument by reference with `invoke()`](#a-reflective-probe-cannot-pass-an-argument-by-reference-with-invoke)
- [Detect the cluster mode with a V2 RawKV read — the error names the storage mode](#detect-the-cluster-mode-with-a-v2-rawkv-read--the-error-names-the-storage-mode)
- [A fresh TiKV cluster bumps region epochs for ~10 s after the stores register (issue #713)](#a-fresh-tikv-cluster-bumps-region-epochs-for-10-s-after-the-stores-register-issue-713)
- [A test that reads a value out of the file under test pins the relation, not the value (issue #731)](#a-test-that-reads-a-value-out-of-the-file-under-test-pins-the-relation-not-the-value-issue-731)
- [A transactional scan is a read: one timestamp for every returned key](#a-transactional-scan-is-a-read-one-timestamp-for-every-returned-key)
- [A lock-resolution deadline fix starts from the current LockResolver, not from #470's TTL sleep](#a-lock-resolution-deadline-fix-starts-from-the-current-lockresolver-not-from-470s-ttl-sleep)
- [RetryExecutor unit tests that need zero-sleep retries: use DataIsNotReady or an explicit classifier](#retryexecutor-unit-tests-that-need-zero-sleep-retries-use-dataisnotready-or-an-explicit-classifier)
- [Sizing a retry-budget regression test under equal jitter: do the min-cumulative-sleep math](#sizing-a-retry-budget-regression-test-under-equal-jitter-do-the-min-cumulative-sleep-math)
- [The retry budget is per logical operation, not per execute() call](#the-retry-budget-is-per-logical-operation-not-per-execute-call)
- [With the default settings the retry deadline fires before the ServerBusy budget](#with-the-default-settings-the-retry-deadline-fires-before-the-serverbusy-budget)
- [Store-health invalidation runs after the retry invalidation, so only sibling regions remain](#store-health-invalidation-runs-after-the-retry-invalidation-so-only-sibling-regions-remain)
- [PHPStan: `$this->fail()` directly after a call whose closure always throws is dead code](#phpstan-this-fail-directly-after-a-call-whose-closure-always-throws-is-dead-code)
- [E2E tests need a running TiKV cluster (Docker)](#e2e-tests-need-a-running-tikv-cluster-docker)
- [The Compose image runs as a non-root user; match `HOST_UID`/`HOST_GID`](#the-compose-image-runs-as-a-non-root-user-match-host_uidhost_gid)
- [Protobuf `RepeatedField` is not a PHP array — `iterator_to_array()` before `array_map()`](#protobuf-repeatedfield-is-not-a-php-array--iterator_to_array-before-array_map)
- [Unit tests don't need TiKV — gRPC tests do](#unit-tests-dont-need-tikv--grpc-tests-do)
- [`composer.json` requires `ext-grpc`, but the unit job installs without it](#composerjson-requires-ext-grpc-but-the-unit-job-installs-without-it)
- [PHP coerces numeric-string array keys to int — string-cast at every typed consumption point](#php-coerces-numeric-string-array-keys-to-int--string-cast-at-every-typed-consumption-point)
- [Associative-array write APIs carry PHP's array-key semantics — canonical decimal keys collapse, non-canonical ones survive](#associative-array-write-apis-carry-phps-array-key-semantics--canonical-decimal-keys-collapse-non-canonical-ones-survive)
- [The same array-key rule applies to every READ/WRITE map keyed by a TiKV key](#the-same-array-key-rule-applies-to-every-readwrite-map-keyed-by-a-tikv-key)
- [There is no pre-push hook in this repo](#there-is-no-pre-push-hook-in-this-repo)
- [CI is skipped entirely for non-collaborators](#ci-is-skipped-entirely-for-non-collaborators)
- [gh issue list returns at most 30 issues by default](#gh-issue-list-returns-at-most-30-issues-by-default)
- [No `gh milestone` subcommand — use the API](#no-gh-milestone-subcommand--use-the-api)
- [Work starts from the lowest open version milestone](#work-starts-from-the-lowest-open-version-milestone)
- [E2E job runs two clusters, one at a time](#e2e-job-runs-two-clusters-one-at-a-time)
- [Coverage is enforced: the floor lives in `bin/check-coverage.php`](#coverage-is-enforced-the-floor-lives-in-bincheck-coveragephp)
- [Every TiKV `*_ts` protobuf field must be a PD TSO timestamp, never a monotonic-clock value](#every-tikv-_ts-protobuf-field-must-be-a-pd-tso-timestamp-never-a-monotonic-clock-value)
- [gRPC target strings accept more than host:port — always validate PD-supplied addresses](#grpc-target-strings-accept-more-than-hostport--always-validate-pd-supplied-addresses)
- [PHP properties can never be typed `callable` (even nullable) — use `Closure`](#php-properties-can-never-be-typed-callable-even-nullable--use-closure)
- [`$` in PCRE matches before a trailing newline — anchor with `\A…\z` for strict string validation](#-in-pcre-matches-before-a-trailing-newline--anchor-with-az-for-strict-string-validation)
- [Classify the store-address host before policy matching — IPs are not DNS names](#classify-the-store-address-host-before-policy-matching--ips-are-not-dns-names)
- [Store ports are part of the trust decision — the default policy rejects privileged ports](#store-ports-are-part-of-the-trust-decision--the-default-policy-rejects-privileged-ports)
- [The shared-suffix rule must be derived from DNS-name PD hosts only](#the-shared-suffix-rule-must-be-derived-from-dns-name-pd-hosts-only)
- [grpc-core 1.80 registers more resolver schemes than the classic set](#grpc-core-180-registers-more-resolver-schemes-than-the-classic-set)
- [The pessimistic-lock retry loop usually exits via the do-while condition, not the budget guard](#the-pessimistic-lock-retry-loop-usually-exits-via-the-do-while-condition-not-the-budget-guard)
- [`PessimisticLockRequest.wait_timeout` has three meanings, and 0 is not "no wait"](#pessimisticlockrequestwait_timeout-has-three-meanings-and-0-is-not-no-wait)
- [Retry closures must re-resolve the region inside the loop — scans resolve on the sub-range start, reverse scans on the sub-range end](#retry-closures-must-re-resolve-the-region-inside-the-loop--scans-resolve-on-the-sub-range-start-reverse-scans-on-the-sub-range-end)
- [`RegionErrorHandler::check()` uses the same routing table but its own metric prefix](#regionerrorhandlercheck-uses-the-same-routing-table-but-its-own-metric-prefix)
- [`RegionErrorHandler::check()` is a closed-set `instanceof` dispatch, not duck typing (PERF-16, issue #303)](#regionerrorhandlercheck-is-a-closed-set-instanceof-dispatch-not-duck-typing-perf-16-issue-303)
- [PHPStan `ternary.alwaysFalse` fires for by-ref bool flags mutated in a sibling closure — sequence mocks instead](#phpstan-ternaryalwaysfalse-fires-for-by-ref-bool-flags-mutated-in-a-sibling-closure--sequence-mocks-instead)
- [PHPStan remembers a helper's return value across calls — poll loops need `@phpstan-impure`](#phpstan-remembers-a-helpers-return-value-across-calls--poll-loops-need-phpstan-impure)
- [Bash 3.2 portability: process substitution, tab-IFS, BSD/GNU sed/date](#bash-32-portability-process-substitution-tab-ifs-bsdgnu-seddate)
- [A negative scan limit is a uint32 overflow, not a no-op — reject it before the wire](#a-negative-scan-limit-is-a-uint32-overflow-not-a-no-op--reject-it-before-the-wire)
- [Metrics on a shared collaborator: nullable + accessor + in-place attach, and one sole owner per emission reason](#metrics-on-a-shared-collaborator-nullable--accessor--in-place-attach-and-one-sole-owner-per-emission-reason)
- [Wrapping a formerly-direct call site in RetryExecutor flips its NotLeader ownership — and mocks must answer getByKey() and expect its invalidate()s](#wrapping-a-formerly-direct-call-site-in-retryexecutor-flips-its-notleader-ownership--and-mocks-must-answer-getbykey-and-expect-its-invalidates)
- [Error-handling docs must be derived from source, not from the issue text](#error-handling-docs-must-be-derived-from-source-not-from-the-issue-text)
- [The 0.x semver facts: Composer's caret is patch-only, and a finding's `[Unreleased]` anchor expires](#the-0x-semver-facts-composers-caret-is-patch-only-and-a-findings-unreleased-anchor-expires)
- [A guard test only guards where CI runs it — the `docs-regex` decides that](#a-guard-test-only-guards-where-ci-runs-it--the-docs-regex-decides-that)
- [TTL mode and TxnKV are mutually exclusive — say it at every enable-ttl recommendation](#ttl-mode-and-txnkv-are-mutually-exclusive--say-it-at-every-enable-ttl-recommendation)
- [PHPUnit `--fail-on-skipped`: any skip fails, and mocking `\Grpc\Call` without ext-grpc ERRORs (not skips)](#phpunit---fail-on-skipped-any-skip-fails-and-mocking-grpccall-without-ext-grpc-errors-not-skips)
- [A PHPUnit suite selector that matches nothing exits 0 — use `--fail-on-empty-test-suite`](#a-phpunit-suite-selector-that-matches-nothing-exits-0--use---fail-on-empty-test-suite)
- [Rector version drift: local rector ≠ CI rector (no committed composer.lock)](#rector-version-drift-local-rector--ci-rector-no-committed-composerlock)
- [PHPUnit attributes: docblock must IMMEDIATELY precede the declaration (issue #452)](#phpunit-attributes-docblock-must-immediately-precede-the-declaration-issue-452)
- [Don't test generated proto setter behavior in unit tests (PR #498)](#dont-test-generated-proto-setter-behavior-in-unit-tests-pr-498)
- [Catching a RegionException around `RegionErrorHandler::check()` is safe because check() invalidates BEFORE throwing](#catching-a-regionexception-around-regionerrorhandlercheck-is-safe-because-check-invalidates-before-throwing)
- [Replica reads: selection must live inside the retry closure, and DataIsNotReady is an exclusion signal](#replica-reads-selection-must-live-inside-the-retry-closure-and-dataisnotready-is-an-exclusion-signal)
- [Re-grouping a key batch restores the retry budget — cap the regroups](#re-grouping-a-key-batch-restores-the-retry-budget--cap-the-regroups)
- [Channel arguments change ext-grpc's persistent-channel key (#265)](#channel-arguments-change-ext-grpcs-persistent-channel-key-265)
- [There is no `grpc.http2.initial_window_size` channel arg (#423)](#there-is-no-grpchttp2initial_window_size-channel-arg-423)
- [ext-grpc's persistent channels are shared and reference-counted (#283)](#ext-grpcs-persistent-channels-are-shared-and-reference-counted-283)
- [The issue's suggested fix can silently differ from what the test suite needs — reflection seams over protected methods](#the-issues-suggested-fix-can-silently-differ-from-what-the-test-suite-needs--reflection-seams-over-protected-methods)
- [Escaping a RetryExecutor retry loop for control flow: throw a non-TiKvException](#escaping-a-retryexecutor-retry-loop-for-control-flow-throw-a-non-tikvexception)
- [TxnKV E2E can flake with a one-off empty scan on a fresh CI cluster](#txnkv-e2e-can-flake-with-a-one-off-empty-scan-on-a-fresh-ci-cluster)
- [`git log master..HEAD --oneline` is the definitive "what's in this PR" check](#git-log-masterhead---oneline-is-the-definitive-whats-in-this-pr-check)
- [Service safe-point E2E tests must assert invariants, never exact values](#service-safe-point-e2e-tests-must-assert-invariants-never-exact-values)
- [The commit-point guard for rollback() must be on the status, not commitTs (TXN-10)](#the-commit-point-guard-for-rollback-must-be-on-the-status-not-committs-txn-10)
- [A failed rollback is still terminal — finalise in a finally (issue #231, TXN-26)](#a-failed-rollback-is-still-terminal--finalise-in-a-finally-issue-231-txn-26)
- [The classifier contract is a RetryVerdict — return a decision, not a throw (issue #534)](#the-classifier-contract-is-a-retryverdict--return-a-decision-not-a-throw-issue-534)
- [A rebase can leave stray conflict markers in docs — grep before finishing](#a-rebase-can-leave-stray-conflict-markers-in-docs--grep-before-finishing)
- [RegionCache overlap removal on put() — touching ranges are not overlapping](#regioncache-overlap-removal-on-put--touching-ranges-are-not-overlapping)
- [A PdClientInterface mock auto-returns \[\] from scanRegions — grouping comes back empty (loud since #187)](#a-pdclientinterface-mock-auto-returns--from-scanregions--grouping-comes-back-empty-loud-since-187)
- [Adding a `TiKvException` subclass means updating `docs/error-handling.md` in the same commit](#adding-a-tikvexception-subclass-means-updating-docserror-handlingmd-in-the-same-commit)
- [gRPC status codes, not exception type, decide GrpcException retries — and detail text must not leak into classification](#grpc-status-codes-not-exception-type-decide-grpcexception-retries--and-detail-text-must-not-leak-into-classification)
- [Jittered backoff makes "exact retry count" budget tests flaky — assert the range that distinguishes the budget semantics](#jittered-backoff-makes-exact-retry-count-budget-tests-flaky--assert-the-range-that-distinguishes-the-budget-semantics)
- [Budget carry-over detection becomes probabilistic under jittered backoff](#budget-carry-over-detection-becomes-probabilistic-under-jittered-backoff)
- [Issue duplication: a fix's refactor can silently close an older issue — grep the source before coding](#issue-duplication-a-fixs-refactor-can-silently-close-an-older-issue--grep-the-source-before-coding)
- [A stray Markdown fence can become a legitimate closer — render the file before deleting it](#a-stray-markdown-fence-can-become-a-legitimate-closer--render-the-file-before-deleting-it)
- [Equal-jitter randomness can collapse the separating boundary in budget assertions — assert `<=` over more iterations, never strict `<`](#equal-jitter-randomness-can-collapse-the-separating-boundary-in-budget-assertions--assert--over-more-iterations-never-strict-)
- [An unresolvable key fails the whole call — do not "handle" the exception by writing the rest](#an-unresolvable-key-fails-the-whole-call--do-not-handle-the-exception-by-writing-the-rest)
- [Doc enum/const lists drift — regenerate them from code, never hand-write](#doc-enumconst-lists-drift--regenerate-them-from-code-never-hand-write)
- [PHPUnit mock `willReturnCallback` closures on PHP 8.5 must use explicit `use` — implicit capture yields null](#phpunit-mock-willreturncallback-closures-on-php-85-must-use-explicit-use--implicit-capture-yields-null)
- [A constant named "capacity" used as a shift amount shifts away the whole timestamp — name bit counts explicitly](#a-constant-named-capacity-used-as-a-shift-amount-shifts-away-the-whole-timestamp--name-bit-counts-explicitly)
- [TSO batching / low-res cache semantics (#420)](#tso-batching--low-res-cache-semantics-420)
- [BatchPartialFailureException's array keys are call indices; use getFailedRegionIds() for region IDs](#batchpartialfailureexceptions-array-keys-are-call-indices-use-getfailedregionids-for-region-ids)
- [Capturing gRPC requests in a helper-scoped PHPUnit mock callback — closure must take `$requests` by reference](#capturing-grpc-requests-in-a-helper-scoped-phpunit-mock-callback--closure-must-take-requests-by-reference)
- [Tests pinning a not-yet-merged contract — a temporary guard, now removed](#tests-pinning-a-not-yet-merged-contract--a-temporary-guard-now-removed)
- [RawKvBatch dispatches through `callAsync()` — tests use a dead endpoint, not a dead channel (issue #273)](#rawkvbatch-dispatches-through-callasync--tests-use-a-dead-endpoint-not-a-dead-channel-issue-273)
- [Several legacy RawKvBatchTest TTL tests dispatch nothing (silently before #187)](#several-legacy-rawkvbatchtest-ttl-tests-dispatch-nothing-silently-before-187)
- [Unit tests can silently pass because batch grouping dropped every key — check for a missing scanRegions mock](#unit-tests-can-silently-pass-because-batch-grouping-dropped-every-key--check-for-a-missing-scanregions-mock)
- [PD `scanRegions(start, end)` is half-open — the maximum batch key needs an appended `\x00`](#pd-scanregionsstart-end-is-half-open--the-maximum-batch-key-needs-an-appended-x00)
- [Byte order for TiKV key ordering — never PHP's default `sort()` or loose `<`/`>=`](#byte-order-for-tikv-key-ordering--never-phps-default-sort-or-loose-)
- [Stubbing rollback tests: batchResolveRegions() reads the region cache first and throws on an unresolvable key since #187](#stubbing-rollback-tests-batchresolveregions-reads-the-region-cache-first-and-throws-on-an-unresolvable-key-since-187)
- [`willReturnOnConsecutiveCalls()` on `getByKey()` is a bet on how many cache lookups the code performs (#288)](#willreturnonconsecutivecalls-on-getbykey-is-a-bet-on-how-many-cache-lookups-the-code-performs-288)
- [Bounding a fan-out: reuse executeParallelCapped() before building a new windowed executor](#bounding-a-fan-out-reuse-executeparallelcapped-before-building-a-new-windowed-executor)
- [Rector's PrivatizeFinalClassMethodRector also demotes private static test helpers to instance methods](#rectors-privatizefinalclassmethodrector-also-demotes-private-static-test-helpers-to-instance-methods)
- [Pooling TSO timestamps: keep the low-res path off the pool, and bound the pool by our own clock (#292)](#pooling-tso-timestamps-keep-the-low-res-path-off-the-pool-and-bound-the-pool-by-our-own-clock-292)
- [Adding a method to `RegionCacheInterface` is how you keep old scan tests passing (#293)](#adding-a-method-to-regioncacheinterface-is-how-you-keep-old-scan-tests-passing-293)
- [`executeScanForRegion()`'s `$limit <= 0` sentinel means "unbounded" — continuation callers must pass the real budget (#293)](#executescanforregions-limit--0-sentinel-means-unbounded--continuation-callers-must-pass-the-real-budget-293)
- [PHP arrow functions capture by value once — a `fn() => array_shift($seq)` stub replays the first element](#php-arrow-functions-capture-by-value-once--a-fn--array_shiftseq-stub-replays-the-first-element)
- [The unbounded scan fan-out is windowed, and the batchScan sub-response region error is now guarded (#293)](#the-unbounded-scan-fan-out-is-windowed-and-the-batchscan-sub-response-region-error-is-now-guarded-293)
- [`RawBatchScan` returns a flat kv list — per-range grouping needs disjoint ranges (#433)](#rawbatchscan-returns-a-flat-kv-list--per-range-grouping-needs-disjoint-ranges-433)
- [TxnKV region lookups must be MCE-encoded (GAP-01)](#txnkv-region-lookups-must-be-mce-encoded-gap-01)
- [Prewrite `KeyError` handling must be exhaustive and fail-closed (TXN-09, issue #214)](#prewrite-keyerror-handling-must-be-exhaustive-and-fail-closed-txn-09-issue-214)
- [Raw user keys must not appear in exception messages either — redact and expose via a typed accessor (GRPC-10)](#raw-user-keys-must-not-appear-in-exception-messages-either--redact-and-expose-via-a-typed-accessor-grpc-10)
- [`KeyRedactor::redact()` output is unquoted for non-empty keys — pass it to an unquoted `%s`, and anchor key-redaction guards to the `sprintf()` argument list](#keyredactorredact-output-is-unquoted-for-non-empty-keys--pass-it-to-an-unquoted-s-and-anchor-key-redaction-guards-to-the-sprintf-argument-list)
- [The pessimistic-lock error loop is also exhaustive/fail-closed (TXN-25, issue #454)](#the-pessimistic-lock-error-loop-is-also-exhaustivefail-closed-txn-25-issue-454)
- [Range-op retries: dispatch-phase re-resolve (#190) and response-borne retry (#566)](#range-op-retries-dispatch-phase-re-resolve-190-and-response-borne-retry-566)
- [Batch region errors: eager first dispatch + retry in the waiter (#183)](#batch-region-errors-eager-first-dispatch--retry-in-the-waiter-183)
- [EpochNotMatch `current_regions` has no leader — seed it from the stale cached entry (issue #246)](#epochnotmatch-current_regions-has-no-leader--seed-it-from-the-stale-cached-entry-issue-246)
- [A refreshed EpochNotMatch can leave a prewrite group spanning regions — re-group before retry (issue #246)](#a-refreshed-epochnotmatch-can-leave-a-prewrite-group-spanning-regions--re-group-before-retry-issue-246)
- [`limit: 0` scans paginate and are guarded, not capped (RAW-06, issue #191)](#limit-0-scans-paginate-and-are-guarded-not-capped-raw-06-issue-191)
- [A scan cap that is *reached* is not a scan that was *truncated* — probe for one more row](#a-scan-cap-that-is-reached-is-not-a-scan-that-was-truncated--probe-for-one-more-row)
- [The optimistic prewrite primary region is always processed first — the heartbeat guard only bites for async commit (TXN-13, #218)](#the-optimistic-prewrite-primary-region-is-always-processed-first--the-heartbeat-guard-only-bites-for-async-commit-txn-13-218)
- [TxnHeartBeat on a successfully one-phase-committed txn returns `TxnNotFound` — never heartbeat after `try_one_pc` (TXN-13 review)](#txnheartbeat-on-a-successfully-one-phase-committed-txn-returns-txnnotfound--never-heartbeat-after-try_one_pc-txn-13-review)
- [A feature-gap fix obligates a docs sweep of its own "currently only the first…" claims](#a-feature-gap-fix-obligates-a-docs-sweep-of-its-own-currently-only-the-first-claims)
- [`unlink()` needs write permission on the **parent directory**, not on the file](#unlink-needs-write-permission-on-the-parent-directory-not-on-the-file)
- [PHPUnit counts a verified mock as one assertion — `expectNotToPerformAssertions()` asserts nothing and back-fires](#phpunit-counts-a-verified-mock-as-one-assertion--expectnottoperformassertions-asserts-nothing-and-back-fires)
- [A TTL array shorter than the pair list breaks the `int[]` contract — the count check belongs in the public helper](#a-ttl-array-shorter-than-the-pair-list-breaks-the-int-contract--the-count-check-belongs-in-the-public-helper)
- [A proto3 default is not serialized — an explicit `CommandPri::Normal` is wire-neutral](#a-proto3-default-is-not-serialized--an-explicit-commandprinormal-is-wire-neutral)
- [A cached gRPC channel must never be closed while calls run on it — `maxChannels` is a soft cap (#278)](#a-cached-grpc-channel-must-never-be-closed-while-calls-run-on-it--maxchannels-is-a-soft-cap-278)
- [A PD mock that ignores the `ScanRegions` limit breaks the batched region loader (issue #282)](#a-pd-mock-that-ignores-the-scanregions-limit-breaks-the-batched-region-loader-issue-282)
- [A scratch tree that symlinks `vendor/` silently runs the *branch's* sources](#a-scratch-tree-that-symlinks-vendor-silently-runs-the-branchs-sources)
- [Counting gRPC cancellations in a test: `GrpcFuture::__destruct()` always cancels, so keep your own reference](#counting-grpc-cancellations-in-a-test-grpcfuture__destruct-always-cancels-so-keep-your-own-reference)
- [The batch executor cancels on a deadline breach and on an unexpected throwable — not on a `TiKvException`](#the-batch-executor-cancels-on-a-deadline-breach-and-on-an-unexpected-throwable--not-on-a-tikvexception)
- [An audit issue's premise can expire: the slow-log wrapper has kept the inner future since #183](#an-audit-issues-premise-can-expire-the-slow-log-wrapper-has-kept-the-inner-future-since-183)
- [Documenting a deprecated option key: guard the quoted form, check the premise, and describe the code as it is](#documenting-a-deprecated-option-key-guard-the-quoted-form-check-the-premise-and-describe-the-code-as-it-is)
- [An audit issue's "this loop is sequential" premise expires — read the tree before re-implementing](#an-audit-issues-this-loop-is-sequential-premise-expires--read-the-tree-before-re-implementing)
- [A region layout built from variable-width keys ("k1", "k10") makes the regions overlap — the cache then drops one of them](#a-region-layout-built-from-variable-width-keys-k1-k10-makes-the-regions-overlap--the-cache-then-drops-one-of-them)
- [The `slowLog` option is RawKV-only](#the-slowlog-option-is-rawkv-only)
- [Infection forces `stopOnDefect="true"` — one PHP warning truncates the whole mutation score](#infection-forces-stopondefecttrue--one-php-warning-truncates-the-whole-mutation-score)
- [A relative timing control in a unit test needs a warmup, or protobuf autoload lands in the first measured phase](#a-relative-timing-control-in-a-unit-test-needs-a-warmup-or-protobuf-autoload-lands-in-the-first-measured-phase)
- [A token-scanning guard test must recognise how `token_get_all()` spells a property, an operator and a keyword](#a-token-scanning-guard-test-must-recognise-how-token_get_all-spells-a-property-an-operator-and-a-keyword)
- [A PHPCS exclude pattern of `*.cache` silently excludes every path that contains "cache"](#a-phpcs-exclude-pattern-of-cache-silently-excludes-every-path-that-contains-cache)
- [A `NullLogger` subclass may record: deciding from `log()` alone silences it](#a-nulllogger-subclass-may-record-deciding-from-log-alone-silences-it)
- [A guard that asks the logger once freezes the answer](#a-guard-that-asks-the-logger-once-freezes-the-answer)
- [`0` means "disabled" in one knob and "invalid" in another — the knob decides](#0-means-disabled-in-one-knob-and-invalid-in-another--the-knob-decides)
- [An `options['timeout']` / `options['slowLog']` entry the client cannot apply is a startup error, not a no-op](#an-optionstimeout--optionsslowlog-entry-the-client-cannot-apply-is-a-startup-error-not-a-no-op)
- [MCE marker for a key is 0xFF - pad, not a fixed value (issue #252)](#mce-marker-for-a-key-is-0xff---pad-not-a-fixed-value-issue-252)
- [A test double for `PdClient::getRegion()` must contain the key (#253)](#a-test-double-for-pdclientgetregion-must-contain-the-key-253)
- [GrpcClient: every RPC must be metered through `startRpc()` / `completeRpc()`, never `rpcStarted()` / `rpcCompleted()` directly](#grpcclient-every-rpc-must-be-metered-through-startrpc--completerpc-never-rpcstarted--rpccompleted-directly)
- [Why does `composer update` not install the newest packages? (#311)](#why-does-composer-update-not-install-the-newest-packages-311)
- [Why is the `PdClient` store cache not nullable? (#298)](#why-is-the-pdclient-store-cache-not-nullable-298)
- [The idle sweep of `GrpcClient` must run on the cache-hit path too, and tests age channels with the injected clock (#277)](#the-idle-sweep-of-grpcclient-must-run-on-the-cache-hit-path-too-and-tests-age-channels-with-the-injected-clock-277)
- [The batch deadline is finite by default, and checked only between waits (#275)](#the-batch-deadline-is-finite-by-default-and-checked-only-between-waits-275)
- [Destructors log best-effort and skip rollback during shutdown (#287)](#destructors-log-best-effort-and-skip-rollback-during-shutdown-287)
<!-- index:end -->

## The pick-issue.sh drift check fails on an upstream-only change (issue #1091)

`bin/pick-issue.sh` mirrors `standard/pick-issue.sh` in `crazy-goat/.github`. The
`lint` job fetches that file from upstream `main` on every run and diffs it against
`bin/pick-issue.sh`; the mutable fetch is intentional drift detection, so a pin would
defeat it. An upstream-only change can therefore turn an unrelated pull request red.
That is the sync duty, not a broken check: copy `standard/pick-issue.sh` from
`crazy-goat/.github` main over `bin/pick-issue.sh` exactly, commit it in the pull
request, and push again. Do not pin, edit or disable the fetch. When the fetch itself
fails (network error, timeout or a moved upstream URL), the job prints
`pick-issue.sh fetch failed` and exits non-zero; retry the job instead of syncing
the file (issue #1150). See `docs/workflow.md` ("Shared standard files").

## A `uint64` above `PHP_INT_MAX` wraps when decoded but clamps when set

The pure-PHP protobuf runtime treats a `uint64` field as a 64-bit PHP int, so
the two directions of a value above `PHP_INT_MAX` are asymmetric:

- **Decoding** wraps to two's complement: `2^63` becomes `PHP_INT_MIN` and
  `2^64-1` becomes `-1`. The generated getter is annotated `int|string`, but
  the pure-PHP runtime returns the wrapped int.
- **Setting** a numeric string clamps: `GPBUtil::checkUint64()` runs
  `intval()` on it, so `setClusterId('18446744073709551615')` stores
  `PHP_INT_MAX` and encodes the wrong varint. A negative int is left alone and
  the encoder writes the correct uint64 varint for it.

Do not "fix" a wrapped decode by comparing against a positive int, and do not
pass the canonical decimal string to a generated `uint64` setter. Convert the
canonical value to its two's-complement form instead: `ClusterId::toSignedInt()`
does this for cluster IDs (`-1 - (2^64-1 - value)`), and
`PdClient::uint64ToInt()` is the fail-closed counterpart for GC safe points.
The round trip is pinned by `ClusterIdTest` and by the request-header tests in
`PdClientTest` / `TimestampOracleTest`: decoded `PHP_INT_MIN` / `-1`, encoded
back to the same `08 …` varint. See `docs/configuration.md` ("Cluster Identity
Verification") for the user-facing contract (issue #818).

## A reflective probe cannot pass an argument by reference with `invoke()`

`ReflectionMethod::invoke($target, $argument)` always passes `$argument` by
value. A method that declares the parameter by reference (`isHandling(int|string &$level)`)
therefore emits `Argument #1 ($level) must be passed by reference, value
given` **before** the call throws, and the warning escapes to the user even
though the probe catches the `TypeError` and falls back (issue #716).

Use `ReflectionMethod::invokeArgs($target, [&$argument])` instead: the array
element is a reference, so a by-reference parameter is satisfied, and a
by-value parameter accepts a reference just as well. One call shape covers
both signatures, with no warning and no need to inspect
`getParameters()`.
## Detect the cluster mode with a V2 RawKV read — the error names the storage mode

The per-mode end-to-end runners have to know whether the cluster is V1,
V1TTL or API V2 before a suite starts (issue #730). TiKV exposes no
cluster-level mode endpoint, but one API V2 RawKV read answers all three
without writing anything (`tests/E2E/ClusterMode.php`, called by
`bin/cluster-mode.php`):

- an API V2 server serves the read normally;
- a V1TTL server refuses it with `Api version in request does not match with
  TiKV storage, cmd: raw_get, storage: V1ttl, request: V2`;
- a V1 server refuses it with the same message naming `storage: V1`.

The refusal carries the server's storage mode, and the probe parses that
token. Do not replace it with a V1 raw TTL request: measured against TiKV
8.5.5, `getKeyTTL()` against a V1 cluster did not answer within 10 s (the
retry budget expired), and a `put()` with a TTL returned the documented
`ttl is not enabled` error only after ~2.2 s and wrote a key. The probe is
best-effort by design: when it cannot reach a store (for example a host run
where PD advertises `tikv1:20160`, which resolves only inside the compose
network) it warns and lets the suite run, and `tests/E2E/ClusterProbe.php`
reports the unreachable cluster with a better message.
## A fresh TiKV cluster bumps region epochs for ~10 s after the stores register (issue #713)

The end-to-end readiness gate used to accept the cluster as soon as PD listed
all three stores as `Up`, and the TxnKV suite then flaked roughly every third
or fourth run with `RegionException: RegionError failed: EpochNotMatch current
epoch of region N is conf_ver: 1 version: 5` in a test that had done nothing
unusual. A fresh TiKV 8.5.5 cluster reports its bootstrap state in three
stages (measured with `/pd/api/v1/regions`, counting from the moment the
third store appears):

| time | regions | epoch | peers per region |
|---|---|---|---|
| 0 s | 1 | `version 1`, `conf_ver 1` | 1 |
| ~3 s | 5 (split into the TiKV table regions) | `version 5`, `conf_ver 1` | 1 |
| ~10 s | 5 | `version 5`, `conf_ver 5` | 3 |

Both later steps bump the region epoch. A client that cached a region before a
step sends a stale epoch afterwards and gets `EpochNotMatch`; the retry path
refreshes the cache, so ordinary reads and the prewrite recover — but the
**primary commit is deliberately not retried** (a transport failure there
leaves the outcome undetermined, and the response-borne check has no retry
loop either), so a transaction whose prewrite runs before a bump and whose
commit runs after it fails outright. That is the exact shape of the CI
failure: the suite started 0.5 s after the stores were Up and one commit
straddled the ~3 s split. The same stale cache also surfaces as
`PD could not resolve the region` when a lookup lands between the split
steps and the fresh region is not in the cache yet — the symptom in the
original #713 report.

Do not "fix" this in the client by retrying the primary commit blindly, and do
not make the gate wait for a fixed number of seconds. Readiness now means
"every region carries its full replica set" (`TIKV_REGION_PEER_COUNT`, three
on the default topology), which is exactly the point after which a fresh
cluster stops changing the layout on its own; the check lives in
`scripts/lib/wait-for-cluster.sh` (shared by `scripts/test-e2e.sh`,
`scripts/test-e2e-apiv2.sh` and `make up`, issue #905) and in the two inline
waits of the `e2e-tests` job in `.github/workflows/ci.yml`. The inline waits
stay inline because they poll the host-published PD endpoint
(`127.0.0.1:2379`) from the runner without entering the `pd` container,
whereas the script gate probes PD inside the container via `compose exec`;
they assert the same condition (every store Up and `MIN_PEERS >= 3`).
The script gate additionally requires every service container to report
healthy — `pd` via its API health endpoint and each TiKV via its 20180
status port (issue #904); the inline waits keep the store/peer condition only.

## A test that reads a value out of the file under test pins the relation, not the value (issue #731)

`tests/Unit/Bin/CoverageFloorCheckTest.php` greps `DEFAULT_COVERAGE_FLOOR` out of
`bin/check-coverage.php` and drives the check with it. That is the right shape — the
script owns the value and the test cannot drift from it — but it does **not** guard the
value: a scratch copy of the script with the constant set to 86.5, 88.2 (or 100.0) passes
the whole suite, because every fixture is derived from whatever the constant says. What
the test pins is the comparison (below the floor fails, at or above it passes, a report a
tenth of a point below it fails, `--floor` overrides the default).

Two consequences worth remembering:

1. **Do not describe such a test as pinning the constant.** The coverage floor is a ratchet
   by convention: raising it is a deliberate edit in `bin/check-coverage.php` and the diff
   is the review. A prose claim that the suite "pins the floor value" is wrong, and the
   changelog carried exactly that claim until issue #731.
2. **Do not confuse the two directions.** A guard that derives a list from `src/` (option
   keys, subclasses, table rows) catches drift, because the source changes without the
   docs. A test that reads the value under test and asserts *with* it pins only the
   relation — so the value must not be restated in prose either, or the copy becomes
   another place to keep in step. The coverage floor is now named only as
   `DEFAULT_COVERAGE_FLOOR`, and `bin/check-coverage.php` prints the value it applied.

## A transactional scan is a read: one timestamp for every returned key

`Transaction::scan()` used to record only the **write-set** keys in
`$readTsByKey`, so a pessimistic `scan()` followed by a `set()` of a scanned
key minted a fresh TSO as `for_update_ts` and TiKV could not see a commit that
happened between the scan and the write — the lost update #209 prevents for
`get()`/`batchGet()` (issue #724). A scan reads every row at the transaction's
snapshot (`startTs`), so one timestamp taken before the RPC covers the whole
scan: `Transaction::scan()` assigns it to every returned key after the reader
returns, and `TxnReader::finalizeScanResults()` records the same rows in the
tracked read set (skipping a key the transaction also wrote, which returns the
buffered value, not a snapshot read). The assignment uses `??=`, so an earlier
`get()` timestamp wins — it is the more conservative one, because any commit
after it becomes a conflict. Pinned by
`TransactionTest::testEagerPessimisticWriteAfterScanReusesTheScansTimestamp`
and `::testScanRecordsTheScannedKeysInTheTrackedReadSet`; both fail when the
per-row `readTsByKey` assignment or the `setReadValue()` loop is dropped.

## A lock-resolution deadline fix starts from the current LockResolver, not from #470's TTL sleep

Issue #569 describes `LockResolver` capping a lock-TTL `usleep()` at
`maxBackoffMs`, but #206 removed that sleep: a live lock now raises
`TxnRetryableException` and the caller's `RetryExecutor` owns the backoff.
The remaining overshoot is the lock-resolution RPC time (`lockResolveTimeoutMs`
defaults to 5 s and the TSO fetch to 3 s), not a sleep. The seam is
`RetryBudget`: `RetryExecutor::beginOperation()` returns an executor whose
`execute()` calls share one budget, and `RetryExecutor::currentBudget()` exposes
that same object. `RetryBudget::remainingDeadlineMs()` computes the live value
at call time, and `TwoPhaseCommitter` / `TxnReader` pass it into
`LockResolver::resolveLock()` / `resolveLocks()`. `LockResolver` converts that
value once into an absolute deadline and recomputes the live remaining time
before every nested RPC, so the TSO fetch, `CheckTxnStatus`,
`CheckSecondaryLocks` and `ResolveLock` share one budget instead of each
starting from the full snapshot. Do not reintroduce a sleep in `LockResolver`:
it would break the #206 resolve-then-retry contract. The budget is the single
source of truth for the deadline; do not add a second context object next to
it. The live value is computed at call time, so time spent inside the current
attempt's RPC is already deducted; a snapshot taken before the attempt would
overstate it.

## RetryExecutor unit tests that need zero-sleep retries: use DataIsNotReady or an explicit classifier

Since issue #241 (REG-10) `EpochNotMatch` classifies as `BackoffType::EpochNotMatch`
(2 ms base, 500 ms cap, equal jitter) instead of `None` — so a test that threw
`TiKvException('EpochNotMatch …')` 29 times to hit the attempt cap now sleeps
~10 s of real wall clock and burns ~11 s of budget. To keep a retry test fast
and deterministic: (a) throw `DataIsNotReady` — still the only zero-sleep class,
so the attempt cap fires in milliseconds; (b) pass an explicit
`fn (): RetryVerdict => RetryVerdict::retry(BackoffType::None)` classifier; or (c) when you WANT the new behavior,
use a small `maxBackoffMs` (e.g. 50) so the sleep budget exhausts after a
handful of 2/4/8/16 ms retries — a regression test can then assert
`attempts < DEFAULT_MAX_ATTEMPTS` and a minimum wall-clock elapsed time.
Remember that budget exhaustion for sleep-budget classes also throws
`RetryBudgetExhaustedException` (with the original TiKvException in
`getPrevious()`), and that
`Backoff::exponential(..., equalJitter: true)` returns `[base/2, base]` — so
`sleepMs(100)` for a cap of 500 returns in `[250, 500]`, never exactly the cap.

## Sizing a retry-budget regression test under equal jitter: do the min-cumulative-sleep math

`BackoffType::sleepMs()` delegates to `Backoff::exponential()`, which takes
`equalJitter` **per call site** — the enum's `equalJitter()` match decides it.
Any NEW `BackoffType` case must opt into jitter explicitly or it silently
gets full (non-jittered) exponential sleeps; there is no default jitter.

When a regression test must prove "budget exhausts before the attempt cap",
size `maxBackoffMs` from the worst case, not the happy path: with equal
jitter on base `b`, attempt n sleeps in `[b·2^n/2, b·2^n]` (capped), so the
**minimum** cumulative sleep after k retries is `b·(2^k − 1)` — for
`EpochNotMatch` (b=2): 1, 3, 7, 15, 31, 63. A `maxBackoffMs: 50` budget
therefore exhausts by retry ~6 under ANY jitter draw (63 > 50), which is what
makes `assertLessThan(DEFAULT_MAX_ATTEMPTS, $attempts)` un-flakeable.
Conversely a wall-clock `elapsedMs` lower bound must be provable from the
sleeps alone (budget exhaustion implies > 50 ms of sleeps), not from
scheduling overhead. The #241 tests in `RetryExecutorTest` are the reference
implementation of this sizing.

## The retry budget is per logical operation, not per execute() call

Since issue #223 a client's fan-out entry points wrap their `RetryExecutor`
in `beginOperation()`, so every `execute()` call for one scan, batch,
transactional read, commit, rollback or range operation charges the same
`maxBackoffMs`, `serverBusyBudgetMs` and wall-clock deadline. A standalone
`RetryExecutor` still resets the budget on every `execute()` call (issue
#271), and `beginOperation()` on the same executor starts a new operation.
Consequence for tests: a multi-region `RawKvScanner`/`RawKvRangeOps`/
`TxnReader` operation shares one budget across regions (a later region gets
no fresh budget after an earlier one spent it), while two calls to
`execute()` on a bare executor each get a full budget. The attempt cap stays
per `execute()` call (one retry loop), so a wide fan-out does not exhaust it
on ordinary one-retry-per-region traffic.

## With the default settings the retry deadline fires before the ServerBusy budget

`RetryExecutor` charges `serverBusyBudgetMs` (60 s) only for `ServerBusy`
backoff sleeps, while `retryDeadlineMs` (30 s) is checked before every
attempt and before every sleep, with the sleep clamped to the remaining
deadline. The budget accumulator is charged the pre-clamp sleep, so it can
exceed the wall clock by up to one maximum ServerBusy sleep: the
accumulated charge is bounded by roughly `deadline + 10 s` ≈ 40 s, still
below the 60 s budget. With the defaults the deadline therefore always binds
first and the ServerBusy budget is unreachable — raising it alone changes
nothing. The deadline is guaranteed to bind first only while the budget is
at least one maximum ServerBusy backoff (~10 s) above it; when the budget is
within ~10 s of the deadline or below it, either can bind. Diagnostics
differ only in the message: the deadline throws
`RetryBudgetExhaustedException` with `Retry deadline (...) exhausted`, while
an exhausted ServerBusy budget throws the same class with
`ServerBusy budget (...) exhausted`; both carry the original `ServerIsBusy`
error in `getPrevious()`. See
[ServerBusy Budget vs Retry Deadline](../configuration.md#serverbusy-budget-vs-retry-deadline).

## Store-health invalidation runs after the retry invalidation, so only sibling regions remain

Issue #424 records a transport failure at the end of `RetryExecutor`'s catch,
after the existing routing invalidation has already dropped the region the
failed attempt was routed through. `RegionResolver::recordStoreFailure()`
therefore invalidates the *other* cached regions whose leader is the same
store, with reason `store_unhealthy`; the failing region is already gone under
`retry_region_error` (or `fatal_region_error`). A test that asserts one
`store_unhealthy` emission must cache a second region on the same store.
Success recording is skipped when the caller supplied no target-store provider
and no failure state is tracked, so the common success path does not pay an
extra cache lookup; once a failure is recorded, the leader lookup runs so a
success can reset the counter.

Failure recording uses the exception's own `targetAddress`, resolved through
`RegionResolver`'s address-to-store index, not the outer operation's provider.
That is what keeps a PD outage (`pd:2379` is a configured PD endpoint and is
never in the index) and a nested lock-resolution RPC against store B from
demoting store A. An address that was never validated through
`RegionResolver::validateStoreAddress()` is deliberately not guessed: a
synthetic or direct `GrpcClient` address records nothing. `CasIndeterminateException`
is unwrapped to its underlying `GrpcException` before this check.

The consecutive-failure counter expires after `DEFAULT_FAILURE_WINDOW_MS`
(60 s), so isolated failures spread over time never accumulate into a
demotion. An unhealthy store does **not** become healthy when its cooldown
expires: it is half-open and routable, but `isHealthy()` and a gauge fed from
`storeHealthChanged()` stay false until a probe actually succeeds. This is
intentional — the cooldown is not evidence of recovery.

## PHPStan: `$this->fail()` directly after a call whose closure always throws is dead code

A test like `try { $executor->execute($k, fn () => throw …); $this->fail(...); } catch (TiKvException) {}`
gets `deadCode.unreachable` at PHPStan L9: the closure's unconditional `throw`
makes `execute()`'s success path unreachable, so PHPStan proves the statement
after the call never runs. Do NOT "fix" it with a by-ref `$exhausted = false`
flag set in the catch and `assertTrue($exhausted)` after — that trips the
other trap (`method.alreadyNarrowedType`: PHPStan proves the flag is always
true, the exact escape hatch documented for #503 does not apply here because
the flag is set in a catch, not a sibling closure). Just drop the flag and the
`fail()`: keep the empty catch with a comment, and assert on observable state
after the try/catch (attempt counts, elapsed time) — those assertions fail
anyway if the code under test misbehaves (issue #241).

## E2E tests need a running TiKV cluster (Docker)

The `E2E-RawKV` and `E2E-TxnKV` testsuites require real TiKV nodes. Start
the cluster with `make up` (PD on 2379, tikv1/2/3 on 20160/20161/20162),
stop with `make down`. If state gets corrupted: `make clean && make up`.

## The Compose image runs as a non-root user; match `HOST_UID`/`HOST_GID`

`Dockerfile` creates an unprivileged `app` user and runs Composer, PHPUnit and
the default `CMD` as it. `docker-compose.yml` bind-mounts the checkout at
`/app`, so the image user must be the checkout owner or Composer cannot write
`vendor/` and PHPUnit cannot write `.phpunit.cache/`. Compose builds the user
from `HOST_UID`/`HOST_GID`; the `Makefile` and the E2E runner scripts fill both
from `id -u` / `id -g`. A direct `docker compose build`/`run` on a host whose
owner is not `1000` needs them in the environment, and changing them requires a
rebuild because they are build args. The symptom of a mismatch is
`Permission denied` under `/app` during `composer install` or a test run.

A host GID that already exists in Alpine does not fail the build. macOS
`staff` is GID 20 and Alpine owns several low GIDs, so the `app` group falls
back to a free GID and the build prints a warning; the bind mount is governed
by the owner UID, so writes still work. A host UID that already exists (for
example `ntp` or `guest`) is reused numerically, and `USER` is numeric so no
passwd entry is required. `APP_UID=0` is refused with an explicit error
instead of silently building a root-running image.

If you used the previous root-running image, `vendor/` and `.phpunit.cache/`
in an existing checkout are root-owned and the first run as `app` fails with
`Permission denied`. Fix it once:

```bash
sudo chown -R "$(id -u):$(id -g)" vendor .phpunit.cache
```

or remove both and let Composer and PHPUnit recreate them:

```bash
rm -rf vendor .phpunit.cache && composer install
```

The base image digest is pinned in `Dockerfile`; bump it together with the
`alpine:3.21` tag.

## Protobuf `RepeatedField` is not a PHP array — `iterator_to_array()` before `array_map()`

Proto getters returning repeated fields (`PrewriteRequest::getMutations()`,
`BatchGetResponse` pairs, …) return a `Google\Protobuf\Internal\RepeatedField`
which is iterable but not an `array`: `array_map()`/`array_keys()` on it
throw a `TypeError` under `declare(strict_types=1)`. Wrap with
`iterator_to_array()` first (or index into it / foreach), and remember PHP
coerces numeric-string keys, so `(string)`-cast keys taken from proto fields.

## Unit tests don't need TiKV — gRPC tests do

- `composer test:unit` (`--testsuite Unit`) mocks gRPC calls — fast, no
  cluster, no `grpc` extension needed.
- `composer test:grpc` (`--testsuite Grpc`) exercises real gRPC connections;
  without the extension it fails the run locally.

## `composer.json` requires `ext-grpc`, but the unit job installs without it

`composer.json` declares `"ext-grpc": ">=1.57"` — the library cannot work
without the extension. The `unit-tests` CI job (`.github/workflows/ci.yml`)
deliberately runs **without** it, because the Unit suite must stay
extension-free (see the section above). Two consequences:

- The install step of that job uses
  `composer install --ignore-platform-req=ext-grpc`. **Do not add
  `extensions: grpc` to that job**: the obvious "fix" for a red unit job
  would silently delete the guarantee that the Unit suite runs without the
  extension. Every other job (lint, `grpc-unit-tests`, `integration-tests`,
  the two E2E jobs, and the mutation job) installs the extension and
  therefore enforces the requirement.
- The flag has a second effect: Composer drops the ignored requirement from
  the generated `vendor/composer/platform_check.php`, so the autoloader still
  boots on a machine without the extension. Without the flag the generated
  check would abort before the first test.

The local scripts follow the same rule: `bin/worktree-setup.sh` (used by
`bin/worktree.sh`) and `scripts/test.sh` add `--ignore-platform-req=ext-grpc`
**only when the extension is really missing**, so the requirement is enforced
on a machine that has it (an extension that is too old is still reported) and
the Unit-only workflow keeps working on one that has not. Re-check both
whenever the job's PHP setup changes.

A missing extension must not hide the transport tests, though (issue #284):

- `phpunit.xml` enables `displayDetailsOnSkippedTests` and
  `displayDetailsOnTestsThatTriggerWarnings`; `GrpcExtensionGate` emits one
  `E_USER_WARNING` per skipped class (once, not once per test), so every run
  names each skipped transport class and its reason instead of reducing it to
  one `S`. The warning is what makes the class visible in the TestDox output
  the CI jobs and composer scripts use, because the TestDox printer ignores
  `displayDetailsOnSkippedTests`.
- The gate's message names the test class, the `ext-grpc >= 1.57` requirement
  and `pecl install grpc`, and points at `composer test:grpc`.
- The `grpc-unit-tests` job sets `REQUIRE_GRPC_EXTENSION=1`; if `ext-grpc`
  disappears from its PHP setup, the gate calls `self::fail()` with that
  message instead of skipping. The job also passes `--fail-on-skipped`, so a
  skip fails the build either way.
- The `unit-tests` job needs no such flag: it passes `--fail-on-skipped`, so a
  transport test that leaks into the Unit suite fails there instead of
  skipping.

## PHP coerces numeric-string array keys to int — string-cast at every typed consumption point

When a string that parses as an integer is used as an array key (`$map['12345']`,
`$map['0']`), PHP stores it as an **int** key; there is no way to keep
`'12345'` as a string key. Under `declare(strict_types=1)` this silently breaks
every typed consumer of that key: `validateKeyNotEmpty(string $key)`, proto
`setKey(string $var)`, `scanRegions(string $startKey)` all throw a TypeError
that `catch (TiKvException)` does not catch, and `getPrimaryKey(): string`
throws when the stored key is returned. Rules learned fixing it (issue #322):
key-returning accessors (`getPrimaryKey()`, `getWriteKeys()`) must cast
`(string)` before returning; every point that hands a foreach key to a
string-typed parameter or setter must cast `(string) $key`; and lists built
with `array_keys()` from such maps are normalized to strings at the public
API boundary — `Transaction::batchGet()`, the transaction scan result merge,
and `RawKvClient::batchGet()/batchDelete()` accept `string|int` elements,
cast ints back to strings, and reject anything else with
`InvalidArgumentException` (never `strval()` arbitrary elements silently).
The same applies to keys *returned* by TiKV: scan responses and
`BatchGetResponse` pairs store `'12345'` as int 12345 inside PHP maps, so
`array_keys()` results must be string-cast before `hasWriteSetKey()` lookups,
and merged result maps must not be combined with `array_merge()` (it
renumbers int keys and drops numeric-string entries). A unit test that builds
the map with a *literal* key also
hides the bug in reverse: PHPStan infers the literal as `array<int, string>`
and rejects the `array<string, string>` parameter, so construct the map via a
string-typed key parameter (helper method) to test the real-world contract.

## Associative-array write APIs carry PHP's array-key semantics — canonical decimal keys collapse, non-canonical ones survive

The cast-at-every-consumption-point rule above applies to the associative
write APIs too: `batchPut()` / `ingest()` are declared `array<string, string>`
but only *canonical* decimal-integer strings (`'12345'`, `'0'`) are coerced to
int array keys. Leading-zero (`'00'`, `'0123'`), leading-plus or minus-zero
(`'+1'`, `'-0'`), decimal (`'1.0'`) and out-of-int-range forms stay **string**
keys (a canonical negative such as `'-1'` does coerce), so `'0'`
and `'00'` are NOT the same key and do not collide. Every foreach key is
string-cast before validation/setting (`(string) $key` in
`RawKvClient::batchPut()`/`ingest()`, `RawKvBatch::batchPut()` and
`SstIngestor::buildPairs()` — #322), so a coerced key is stored under its
original bytes. Consequence for callers: a canonical decimal byte-string and
the integer it equals cannot coexist as two entries in one associative array;
use the list APIs (`batchGet()`/`batchDelete()` accept `string|int` elements)
or per-key `put()` when that distinction matters. #192 (RAW-07) re-filed the
same decimal-key `TypeError` already fixed by #322 — grep the source and
`git log -S` the cited lines before implementing an audit finding (see the
duplication entry below).

## The same array-key rule applies to every READ/WRITE map keyed by a TiKV key

`batchGet()` takes a **list** of keys and returns a **map**, and the map is
built with `$ordered[$key] = ...` (`RawKvBatch::batchGet()`,
`TxnReader::batchGetFromTiKV()`), so the coercion is unavoidable: a canonical
decimal key ('1000', '0', '-5') comes back under its `int` form. That is why
the four `batchGet()` docblocks declare `array<array-key, ?string>` and not
`array<string, ?string>` (issue #261) — `array<string, ?string>` is false at
runtime for those keys. One caveat the write-side entry above does not spell
out for the READ map: the coercion also requires the value to **fit in a PHP
int**, so a canonical decimal that overflows stays a `string` key —
`'9223372036854775808'` (PHP_INT_MAX + 1) and `'-9223372036854775809'` do,
while `'-9223372036854775808'` (PHP_INT_MIN) does. A 20-digit TiKV key
(big-int IDs, nanosecond epochs) therefore comes back as a `string` even
though it is canonical decimal.

The rule is lossless, so nothing misfiles: PHP casts a string *lookup* the same
way, `$result['1000']` resolves the entry stored as int 1000, and the
non-canonical forms ('01000', '1e3') stay string keys with their own entries.
What a consumer must still do is cast a `foreach` key before handing it to a
`string`-typed parameter, exactly as the write-side entry above says.

Every map this client builds with a **TiKV key as the array key** inherits the
rule, so all of them declare `array-key`:

- `RawKvClient::batchGet()`, `RawKvBatch::batchGet()`,
  `Transaction::batchGet()` and `TxnReader::batchGet()` (the canonical
  paragraph, with the full rule, lives on `RawKvClient::batchGet()`);
- `Transaction::getWriteSet()` / `TransactionState::getWriteSet()` and
  `Transaction::getReadSet()` / `TransactionState::getReadSet()` — same shape,
  so read-your-writes and a write-set consumer see the same int keys;
- `TransactionState::setWriteSet()`, whose parameter is key-keyed too;
- `RegionResolver::batchResolveRegions()` — a **public** map, even more exposed
  than `RawKvBatch::batchGet()`. Its `RegionGrouper` consumers look the region
  up with the original key bytes (`$resolved[$key]`), so the coercion is
  invisible to them, but the map is public and its declaration used to say
  `array<string, RegionInfo>`.

`Transaction::$readTsByKey` (private) is the same shape and is declared
`array-key` for the same reason, but it never leaves the object, so it is a
correctness-of-the-declaration fix only, not an API change.

Pinned by `tests/Unit/RawKv/RawKvBatchArrayKeyTest.php` (the BatchCommands
multiplexer is the ext-grpc-free transport seam), its public-boundary sibling
`tests/Unit/RawKv/RawKvClientBatchGetArrayKeyTest.php` (issue #202, RAW-17 —
the same finding as #261, filed separately by the audit; the production fix
already shipped in #603, so only the client-level regression test was added)
and `tests/Unit/TxnKv/TxnReaderArrayKeyTest.php`.

## There is no pre-push hook in this repo

Lint is only enforced in CI. Run `composer lint` locally before pushing to
avoid wasting a CI cycle.

## CI is skipped entirely for non-collaborators

`.github/workflows/ci.yml` starts with a `check-actor` job: only the repo
owner or collaborators with admin/maintain/write permission trigger CI.
External contributors must ask a maintainer to review and run the workflow.

## gh issue list returns at most 30 issues by default

Always pass `--limit` (e.g. `--limit 150`) when triaging issues or searching
for duplicates, otherwise issues beyond the first page are silently missed.
Same applies to `gh pr list`.

## No `gh milestone` subcommand — use the API

This gh version has no `milestone` command. List milestones via the API:

```bash
gh api "repos/crazy-goat/tikv-php/milestones?state=open&per_page=100" \
  --jq '.[] | "\(.title)\topen:\(.open_issues)"'
```

Filter issues by milestone with `gh issue list --milestone "<title>"`
(and `gh issue create --milestone "<title>"`).

## Work starts from the lowest open version milestone

Issues are grouped into version milestones (`v0.4.0` … `v0.14.0` open;
`v0.3.0` and lower closed). Pick the next issue only from the **lowest-version
milestone that still has open issues**; higher milestones wait. Within the
milestone, severity labels decide: `severity:critical` → `high` → `medium` →
`low`.

## E2E job runs two clusters, one at a time

CI's `e2e-tests` job first boots a V1ttl cluster (`docker-compose.yml`)
for RawKV, tears it down with `-v`, then boots a V1 cluster
(`docker-compose.txnkv.yml`) for TxnKV. Locally the TxnKV setup is also
available via `docker compose -f docker-compose.yml -f
docker-compose.txnkv.yml up`.

## Coverage is enforced: the floor lives in `bin/check-coverage.php`

CI runs the `Unit` and `Grpc` suites together under PCOV in the `grpc-unit-tests` job, uploads the
Clover report as the `coverage-clover` artifact and fails the build when the line coverage drops
below the floor. The floor is `DEFAULT_COVERAGE_FLOOR` in `bin/check-coverage.php` and it
is a ratchet — it only moves up. The value is not repeated here: the script prints the
floor it applied, so there is nothing to keep in step. `composer test:coverage` runs the
same suites and the same check, so a red build is reproducible locally.

Two traps when measuring coverage:

1. **The metric excludes the generated `src/Proto` classes.** `phpunit.xml` excludes them from the
   `<source>` set; they are ~62 % of the executable lines of `src/` and are not hand-written, so
   counting them would report 42 % for the same run.
2. **A local run needs a coverage driver.** PCOV wins over Xdebug when both are installed
   (`SebastianBergmann\CodeCoverage\Driver\Selector` checks PCOV first), and the two measure the
   same metric within a few tenths of a point — but only with Xdebug in coverage mode
   (`xdebug.mode=coverage`; the default `develop` mode makes PHPUnit refuse to collect and warn
   that `XDEBUG_MODE=coverage` has to be set). `composer test:coverage` passes
   `-d xdebug.mode=coverage` for that reason. `ext-grpc` is required too: the `Grpc` suite mocks
   `\Grpc\Call`, which is a hard error (not a skip) without the extension. Neither driver is a
   project dependency: install PCOV with `sudo apt-get install php-pcov` or `pecl install pcov`
   (then add `extension=pcov.so` to `php.ini`). `composer test:coverage` also raises
   `memory_limit` to `-1`, because the combined run does not fit the common 128M default.

`phpunit.xml` configures no coverage report on purpose (issue #556): a report block there makes
every bare `vendor/bin/phpunit` run request a driver, so on the documented local setup
(`xdebug.mode=debug`) it exits 1 with the warning above although every test passed, and with a
driver in coverage mode it leaves `coverage.xml` / `coverage-html/` behind. The report is requested
on the command line by `composer test:coverage` and the CI coverage job.

## Every TiKV `*_ts` protobuf field must be a PD TSO timestamp, never a monotonic-clock value

TiKV interprets every timestamp protobuf field (`caller_start_ts`,
`current_ts`, `start_version`, `commit_version`, `for_update_ts`, …) as a
PD TSO timestamp: `physical_ms_since_epoch << 18 | logical`, on the order of
`1e17`. `hrtime()`/`microtime()` return boot/process-relative values (~`1e9`)
that are orders of magnitude smaller, are not comparable across processes,
and reset on reboot. Sending them in a timestamp field breaks TiKV's lock
TTL-expiry and min-commit-ts logic (issue #270: abandoned locks were never
detected as expired). Always obtain timestamps from
`PdClientInterface::getTimestamp()` (PD TSO, fails closed). The only
legitimate uses of `hrtime`/`microtime` in timestamp positions are duration
measurements (differences) and logging. Since issue #260 every `Tso` RPC carries
a finite deadline anyway — `TimeoutConfig::$tsoTimeoutMs` (default 3 s) when the
caller passes no `$timeoutMs` — so `TimestampOracle::getTimestamp()`'s optional
argument only ever *overrides* the configured value; there is no longer a way to
ask for an unbounded TSO fetch.

## gRPC target strings accept more than host:port — always validate PD-supplied addresses

The grpc-core channel constructor (`Grpc\Channel`) treats the target string
as a URI: besides `host:port` it also accepts `unix:/path/to.sock`,
`unix-abstract:<name>`, `dns:///host:port`, `ipv4:` and `ipv6:` schemes, and
an empty check on the address lets all of them through. Since store addresses
arrive from PD (a network peer, plaintext by default), every address used as a
channel target must be validated before it reaches `new Channel()`. In this
repo `RegionResolver::resolveStoreAddress()` enforces a strict `host:port`
regex unconditionally and throws the distinct `InvalidStoreAddressException`
(logged) instead of `StoreNotFoundException` when PD returns something else
(issue #306, SEC-03).

## PHP properties can never be typed `callable` (even nullable) — use `Closure`

`private ?callable $x` and `private callable $x` are fatal errors in every
PHP version, including 8.5 (only parameters and return types accept
`callable`). When a class needs to hold a callable, type the property
`?\Closure` and convert user-supplied callables at the boundary with
`Closure::fromCallable()` (see `ConnectionFactory::resolveStoreHostValidation()`,
added for issue #306). PHPStan level 9 also rejects casting `mixed` to string
(`(string) $level` in a PSR-3 `log($level, …)` implementation) — narrow with
`is_string()` instead.

## `$` in PCRE matches before a trailing newline — anchor with `\A…\z` for strict string validation

In PHP, `preg_match('/^...$/', $s)` returns 1 for `"evil:20160\n"` because `$`
also matches immediately before a final newline. Any strict string-format
check (store addresses, identifiers, ports) must use `\A…\z` instead — and
when the validated value is numeric, also range-check it (`0` or `99999` pass
`\d{1,5}`). This bit the SEC-03 store-address validation in issue #306: the
original `/^[A-Za-z0-9._-]+:\d{1,5}$/` accepted a trailing-newline address
(the gRPC target parser tolerates it) and out-of-range ports; the fixed
`RegionResolver::parseHostPort()` parses host/port explicitly with `\A…\z`
anchors and a 1–65535 port range, and additionally accepts bracketed IPv6
(`[2001:db8::1]:20160`) with an `inet_pton` check on the host.

## Classify the store-address host before policy matching — IPs are not DNS names

The default PD-derived store-host policy (issue #306, SEC-03 round 2) must
classify the host before applying any rule; DNS-style suffix matching on an
IP literal is a security hole. Bracketed IPv6 literals are trusted only when
byte-identical (`inet_pton`) to a configured PD IPv6 endpoint — zone-id forms
(`[fe80::1%eth0]:20160`; PHP ≥ 8.2 `inet_pton` accepts them) and IPv4-mapped
forms (`[::ffff:10.0.0.1]:20160`) are rejected, no subnet/suffix rules apply.
IPv4 literals only match by byte equality or /16 subnet (first two octets) —
`10.0.0.1` shares the textual suffix `.0.1` with `127.0.0.1` and must NOT
match it. Digit-leading hosts (`2130706433`, `017700000001`, `0x7f000001`)
are system-resolver numeric-IP aliases and are rejected. Separately, a host
that is itself a reserved gRPC/URI scheme name (`unix:20160`, `dns:20160`,
`ipv4:20160`, `vsock:20160`, …) is rejected case-insensitively in
`RegionResolver::validateStoreAddress()` before the policy runs, because
grpc-core treats the prefix as a URI scheme at `new Channel()` time.

## Store ports are part of the trust decision — the default policy rejects privileged ports

A store host that passes the default PD-derived policy is only half the
trust question: with PD at `10.0.0.1:2379` the /16 rule admits
`10.0.0.2:1`, and an exact trusted host with port `1` is equally
dangerous — a compromised PD could redirect traffic to an arbitrary
service on the same host or subnet. Since round 3 of SEC-03 (issue #306)
the default policy therefore requires the store port to be `>= 1024`
unless it is explicitly listed in the new `options['allowedStorePorts']`;
when that option is set, the port must be in the list (it narrows or
relaxes the guard). On the explicit `allowedStoreHosts` path ports stay
unrestricted unless `allowedStorePorts` is set (backward compatible).
`storeHostPolicy` receives the full `host:port` and is never touched by
the port policy.

## The shared-suffix rule must be derived from DNS-name PD hosts only

Round 3 of SEC-03 (issue #306) closed a second suffix bypass: the default
policy derives the last-two-DNS-label suffix from the configured PD
hosts, but with PD at `10.0.0.1:2379` the textual suffix `.0.1` admitted
`attacker.0.1:20160` even though the PD host is an IP literal. The suffix
rule now runs only when the PD host is a real dotted DNS name
(`isDottedDnsName()`): entries that parse via `inet_pton` (IPv4/IPv6
literals, including IPv4-mapped forms like `::ffff:127.0.0.1`), that are
digit-leading (`123.456.789`), or single-label never contribute a suffix.
Exact-match and /16 rules are unchanged.

## grpc-core 1.80 registers more resolver schemes than the classic set

Besides `unix`, `unix-abstract`, `dns`, `ipv4`, `ipv6`, `vsock`, `http`,
`https`, `tcp`, `tls`, grpc-core 1.80 also treats `xds`,
`google-c2p` and `google-c2p-experimental` as URI schemes when they
appear as the host part of a channel target (`xds:20160` etc.). The
reserved-scheme rejection set in `RegionResolver::validateStoreAddress()`
must keep up with the grpc-core release that ships with the runtime —
when bumping the `grpc` extension, re-check the scheme list added for
SEC-03 (issue #306).

## The pessimistic-lock retry loop usually exits via the do-while condition, not the budget guard

In `TwoPhaseCommitter::lockKeysInternal()` (called by
`pessimisticLockBatch()` and the eager `lockKeys()`) the per-attempt
`remainingMs <= 0` guard looks like the retry-budget exit, but it is almost
unreachable: `delayMs` is capped by `remainingMs` before sleeping, so
`elapsedMs` lands exactly on `maxBackoffMs` and the loop leaves through the
`while ($elapsedMs < maxBackoffMs)` condition instead (issue #219, TXN-14).
Both exits must be treated as "lock acquisition failed" — the fix throws
`LockWaitTimeoutException` after the loop whenever `$needRetry` is still
true. Unit-test tip: pass a small `maxBackoffMs` (e.g. 100) to
`createTransaction(['maxBackoffMs' => …])` to exercise budget exhaustion
without sleeping the full default 20 s budget — and `maxBackoffMs = 0`
hits the `remainingMs <= 0` guard after the very first locked response.

The retry delay is `min(100 × 2^attempt, 10000)` ms, clipped to the
remaining budget, so the sleeps grow 200, 400, 800 … and the last one
never overshoots `maxBackoffMs`. The loop has no injectable clock, so the
schedule is pinned from the `Pessimistic lock conflict, retrying` debug
record's `delayMs` context rather than wall-clock timing
(`TransactionTest::testPessimisticLockRetryDelayGrowsAndIsCappedByBudget`).

`for_update_ts` deliberately does **not** advance on a retry
(`TransactionTest::testPessimisticLockRetryKeepsForUpdateTsAcrossAttempts`).
The audit issue that asked for a fresh PD timestamp per attempt (#337,
TEST-17) assumed client-go's statement-retry semantics, but this loop only
retries the RPC of one logical statement: a new `for_update_ts` after the
wait would let a stale read-modify-write value pass the later prewrite
constraint check. The caller has to retry the statement (a new read
timestamp) instead.

## `PessimisticLockRequest.wait_timeout` has three meanings, and 0 is not "no wait"

The protobuf field carries **milliseconds** and its zero value is *not*
"do not wait": `0` means "use TiKV's own default timeout"
(`pessimistic-txn.wait-for-lock-timeout`, 1 s by default), a negative value
means "do not wait at all", and only a positive value is a real wait. So a
client that wants to bound the wait must send a positive number — sending 0
silently hands the decision back to the server (issue #443, DIV-07, which is
also the case the audit finding quoted: the field was never set at all).

The client derives the value from the remaining lock-wait budget, like
client-go's `calculateEffectiveWaitTime`: the value sent to TiKV is
`min(lockWaitTimeMs, remaining budget, RPC deadline - 100 ms)`, so it never
exceeds the budget and shrinks as the budget is consumed. The budget that
shrinks is the **backoff** budget of the key group (`maxBackoffMs` minus the
sleep already spent), not the wall clock — the group's RPC time is not part
of it, so the total occupancy of a contended key is the budget plus the
server-side waits of the attempts, not `maxBackoffMs` alone. The
`RPC deadline - 100 ms` term is the #229 cap described below; `0` is exempt
from both the shrink and the cap because it delegates the timeout to TiKV.

Note that the issue's *first* acceptance criterion ("exhausting the budget
raises `LockWaitTimeoutException` instead of continuing to prewrite") was
already satisfied by #219/#500 before #443 was worked on — an audit issue's
premise can expire while it waits in the milestone (the same trap as #394).
The remaining gap was the missing `wait_timeout` and the missing knob.

The #229 review found three residuals, fixed together: a positive
`lockWaitTimeMs` is capped by the request's gRPC deadline (`writeTimeoutMs`
minus a 100 ms headroom), because a server-side wait at or above the client
deadline can only end in `GrpcException` (`DEADLINE_EXCEEDED`) rather than
`KeyIsLocked`; when the deadline is shorter than the headroom the request
carries `-1` ("do not wait"). `lockWaitTimeMs` is accepted by `create()` as
a client-wide default, with `begin()` overriding it per transaction.
`LockWaitTimeoutException` now carries both timeouts: `getTimeoutMs()` /
`getBudgetMs()` are the exhausted `maxBackoffMs` budget, and
`getConfiguredWaitTimeoutMs()` is the configured per-request wait before the
budget and deadline caps (the message renders `0` as "TiKV default"). The
budget is the timeout that actually expired — the exception is raised by the
client-side loop, not by TiKV's server-side wait timer — so the historical
accessor keeps its value.

## Retry closures must re-resolve the region inside the loop — scans resolve on the sub-range start, reverse scans on the sub-range end

`RetryExecutor` invalidates the region cache on routing errors
(`NotLeader`/`EpochNotMatch`/`RegionNotFound`/`StoreNotMatch`/…) and switches
leader hints on `NotLeader`, but those updates only take effect if the
retried closure asks `RegionResolver::getRegionInfo()` again on every
attempt. Scan closures (issue #267, GRPC-08) used to capture the
`RegionInfo` resolved before the loop, so every retry re-sent the same
stale region/epoch/leader up to the attempt cap. The fix moves resolution
inside the closure AND pre-populates the cache with the `scanRegions()`
result (otherwise every sub-range does an extra PD `getRegion` round trip
per attempt and `switchLeader` hints are ignored). Subtleties: the forward
scan resolves on the sub-range *start* (strictly inside the region, so
`getByKey` hits); the reverse scan resolves on the sub-range *end* (the
lower bound), because the wire start key can sit exactly on the region's
end boundary where the cache lookup misses and PD answers with the
*neighbouring* region. After a split the fresh region is smaller, so the
wire range must be re-clipped on every attempt (end key for forward,
start/upper key for reverse). The blanket "TiKV rejects ranges that cross
region boundaries" holds only for write commands: raftstore rejects a
cross-region delete-range command with `KeyNotInRegion`, but raw read paths
(scan/checksum) are silently clamped by the region snapshot, so a client that
keeps a stale upper bound receives a partial success — re-clip or guard
explicitly. The same stale-capture bug in `RawKvRangeOps`
(deleteRange/checksum) was fixed by #190: resolution now happens inside the
retry closure and the `scanRegions()` result is pre-populated into the
region cache (so the first attempt is a cache hit). Because of the #295
fan-out the original retry closure only observed dispatch-phase failures:
response-borne region errors surfaced at wait time as
`BatchPartialFailureException`. Issue #566 closed that gap by moving
`deleteRange`/`checksum` onto `CheckedGrpcFuture::fromRetryableDispatch()`
(the #183 pattern used by the batch wrappers): the first attempt is still
dispatched eagerly, while the wait phase runs the whole dispatch+await cycle
under the retry executor, so a `NotLeader`/`EpochNotMatch`/… carried in the
response is retried and the region is re-resolved on every attempt. A region
that shrank after enumeration (a split) is also guarded by
`RawKvRangeOps::assertRegionCoversRange()`: `deleteRange` fails closed, and
`checksum` refuses a partial result — its data read is silently clamped by
the region snapshot, so a truncated checksum would otherwise be XOR-merged
as if complete. The original clipped bounds are kept and there is no
split-continuation (independent limitation). The rollback closures
(`batchRollback()`, `pessimisticRollbackAll()` in `TwoPhaseCommitter`)
had the same bug and were fixed the same way (#502): `getRegionInfo()`
inside the closure on every attempt — there the group's
`batchResolveRegions()` already populated the cache, so the first
attempt is a cache hit and no extra PD round trip is added. Unlike the
scan fix, the retry does not re-clip or re-group: after a split the
re-resolved region may not cover the whole key group and the server
keeps erroring until the budget is exhausted (documented limitation,
same as the #500 lock path).

## `RegionErrorHandler::check()` uses the same routing table but its own metric prefix

`RegionErrorHandler::check()` is a second drop path beside the retry
executor: TxnKV call sites pass their `$cache` and `$regionId`, so `check()`
invalidates before the `RegionException` reaches `RetryExecutor`. Since
issue #245 both paths gate the drop on the same
`RetryExecutor::invalidatesRoutingKind()` table, so
`ServerIsBusy`/`DiskFull`/`IsWitness`/`RecoveryInProgress` keep the cached
entry there too. `check()` builds the `RegionException` first because the
typed `ErrorKind` lives on it. The handler keeps its own reason prefix —
`region_error:<kind>`, and plain `region_error` for an unclassified error —
rather than `retry_region_error:<kind>`: the latter means "RetryExecutor
dropped the entry before scheduling another attempt", while `check()` may run
outside any retry executor. Do not collapse the two labels, and do not
assume the executor owns every drop.

## `RegionErrorHandler::check()` is a closed-set `instanceof` dispatch, not duck typing (PERF-16, issue #303)

`check()` used to call `method_exists()` twice on every response. It now
matches the response against the explicit set of types the client sends
(`RawGetResponse`, `RawBatchGetResponse`, the transactional responses, …) and
calls the getter only in the matching arm. The generated protobuf classes
share no interface, so the set lives in the two `match (true)` blocks inside
`check()` (region error first, then the top-level error); a new response type
that can carry a `region_error` or a top-level `error` must be added there, or
`check()` will silently treat it as clean. That is deliberate for an object
the handler does not know (the `stdClass` test pins it): the handler only
sees the client's own response types in production, and duck-typing a
`getRegionError()` method was exactly the reflection cost the issue removed.
The `regionErrorResponseProvider` / `topLevelErrorResponseProvider` data
providers in `RegionErrorHandlerTest` enumerate the 24 region-error types and
the 18 `getError()` types, so removing one from a match fails the suite
instead of silently accepting that response.

The batch-get path also walks its repeated `pairs` field once. The unary path
resolves to the collected `array<array-key, ?string>` from
`CheckedGrpcFuture::fromBatchGetFuture()` /
`RegionErrorHandler::checkAndCollectBatchGet()`; the multiplexed path calls
`check(..., checkPairErrors: false)` in `tryMultiplex()` and collects with
`RegionErrorHandler::collectBatchGetPairs()` in `RawKvBatch::batchGet()`.
Both loops throw the same `KeyErrorException` at the same point in the order
(region error first, then the first bad pair), so the exception surface is
unchanged: the unary path still wraps it in `BatchPartialFailureException`,
the multiplexed path still lets it escape. Do not "simplify" by moving the
pair check out of the per-region waiter on the unary path — that would change
the wrapper the caller sees.

## PHPStan `ternary.alwaysFalse` fires for by-ref bool flags mutated in a sibling closure — sequence mocks instead

When a test shares state between mocked-method callbacks through a
by-ref bool (`$flag = false; A sets $flag; B reads $flag ? x : y`),
PHPStan analyses each closure in isolation, proves the flag is always
false inside B, and reports `ternary.alwaysFalse` at level 9
(`if.alwaysFalse` for the equivalent if). For mock call sequences with a
deterministic order (e.g. stale region served for the closure's first
resolution and the executor's invalidation lookup, then a miss) use
`willReturnOnConsecutiveCalls($stale, $stale, null)` instead of a shared
flag — it models the same state machine, is order-visible in the test,
and is PHPStan-clean.

## PHPStan remembers a helper's return value across calls — poll loops need `@phpstan-impure`

Polling a cluster for a state change (PD learning a new region boundary, a
leader moving) means calling the same predicate again and again:

```php
while (!$this->regionStartsAt($splitKey) && $attempt < 5) {
    $attempt++;
    /* split-region RPC, then: */
    for ($i = 0; $i < 30; $i++) {
        if ($this->regionStartsAt($splitKey)) {  // if.alwaysFalse
            break;
        }
        usleep(500_000);
    }
}
```

PHPStan cannot see the state change through the interface, so it remembers the
first `false` and reports `if.alwaysFalse` on every later call (with the
negation in the loop condition it is `booleanNot.alwaysTrue` instead — the
shape of the finding changes, the cause does not). It fires for a closure
exactly as for a private method, and only once the call is repeated: a single
call in a `for` body is fine. Fix it by stating the truth rather than by
restructuring the loop:

```php
/**
 * @phpstan-impure
 */
private function regionStartsAt(string $splitKey): bool
```

`TxnKvE2ETest::splitTxnKeyspaceIntoRegions()` — the only polling loop left in
the tree — escapes this by accident: it wraps the same predicate in
`count($regionsForWorkloadRange())`, and `count()` hides the call from the value
cache. Do not copy that shape expecting it to stay clean if the `count()` ever
goes away. This is the same trap as the by-ref-flag entry below, seen from the
other side: there the state is invisible to PHPStan and mock call sequences
model it; here the state is genuinely external, so the honest annotation is the
fix.

## Bash 3.2 portability: process substitution, tab-IFS, BSD/GNU sed/date

Lessons from building `bin/pick-issue.sh` (#457); the script itself is the
reference implementation of each workaround.

- **Process substitution leaks file descriptors inside long loops on bash
  3.2.** A `<( ... )` used inside a `while ... done` loop keeps its
  descriptor open until the *loop* ends, not the iteration: after a few
  hundred lookups the fd limit is exhausted and a later `read` blocks
  forever on a pipe nobody writes (hangs with no error). Split the data
  once per item with parameter expansion (`${var//"$SEP"/$'\n'}`) and
  iterate the pieces with a here-string (`<<<`).
  **Update (#461):** the script no longer uses process substitution *at
  all*. The label lookup is a `case` pattern over the `\x1f`-joined field
  (`case "$SEP$1$SEP" in *"$SEP$2$SEP"*)` — pure parameter expansion, no
  descriptor and no fork; the title-signal table is an array, not a
  here-string; the JSON step reads a plain file. `tests/Unit/Bin/
  PickIssueScriptGuardTest.php` fails if a process substitution comes back.
  The generic lesson is the one the incident paid for: on bash 3.2 a
  `<( ... )` inside a loop is a descriptor leak, and once the descriptor
  table is full the next `fork` wedges inside the macOS post-fork handler
  (`xpc_atfork_child` → `setenv` → `malloc`), where `SIGTERM` is ignored —
  that is how four runs of the script burned 100 % CPU for 21 h and had to
  be killed with `kill -9`.
- **A command substitution per iteration is a fork per iteration.**
  `score_line()` read the wall clock with `date +%s` for every issue; it is
  now read once for the whole run and passed in. The same reasoning applies
  to any helper called from a per-item loop: a `$(...)` is a fork, and a
  fork on a full descriptor table is the wedge above.
- **bash 3.2 is unsupported, but only warned about.** The script detects
  `BASH_VERSINFO` and prints a warning on stderr below bash 4; bash 5 is
  the supported environment (`brew install bash`). It warns instead of
  aborting because the script is descriptor-safe on 3.2 now, and the macOS
  system bash is the default interpreter on the platform the incident was
  reported from.
- **`IFS=$'\t' read` collapses empty fields.** Tab is IFS whitespace, so
  `a<TAB><TAB>b` parses as two fields, not three — an issue without
  labels shifted `created_at`/`comments` and produced invalid JSON. Use a
  non-whitespace separator (e.g. `\x1f`, stripped from the data in the
  `gh api --jq` projection) or put the variable-length part in a trailing
  field.
- **GNU and BSD ports of sed/date differ.** BSD `sed` has no `:a;N;$!ba`
  newline-joining idiom — park newlines on a control char with `tr`
  first; `date -d <ts>` is GNU, `date -j -f '%Y-%m-%dT%H:%M:%SZ' <ts>` is
  BSD — detect the implementation at runtime.

## A negative scan limit is a uint32 overflow, not a no-op — reject it before the wire

`RawKvScanner::validateScanLimit(int $limit)` handled `0` (→ `MAX_SCAN_LIMIT`)
and `> MAX_SCAN_LIMIT` (→ throw) but passed any negative value straight
through to `RawScanRequest::setLimit()`. That protobuf field is `uint32`,
so `setLimit(-1)` serialises to `4294967295` and TiKV runs an effectively
unbounded scan (OOM in the PHP worker, sustained load on the cluster) —
`MAX_SCAN_LIMIT` exists precisely to prevent this and was bypassed. The
fix (issue #332) rejects negatives with
`InvalidArgumentException('Scan limit must be 0 or greater')` placed
*before* the `=== 0` check, using the exact message `TxnReader::normalizeScanLimit()`
already used so the RawKV and TxnKV paths agree. Lesson: any signed PHP int
that feeds a `uint*` protobuf field must be range-checked at the entry
point, not just for the obvious upper bound — a negative wraps to a huge
unsigned value. `batchScan`/`scanIterator` use a `<= 0` guard with their
own ('eachLimit'/'batchSize' must be greater than 0) messages; the scan
limit itself uses the 'Scan limit must be 0 or greater' message.

Issue #310 was filed before the fix shipped in v0.4.0 (#332); by the time it
was picked up, `scan(-1)` already threw. The remaining gap was that nothing
asserted the rejection happens before the scan RPC (a pessimistic
`Transaction::scan()` still fetches its read timestamp first), so #310 adds
tests and docs, not a guard — check the code before implementing an audit
finding (the same premise-expiry trap as #394 and #361 above).

## Metrics on a shared collaborator: nullable + accessor + in-place attach, and one sole owner per emission reason

Issue #474 (regionInvalidated()) settled three rules worth reusing:

1. **Attach-if-absent wiring needs a nullable collaborator.** Do not default
   the constructor param to a live instance (`NoOpMetrics`) — every cache then
   looks "already wired" and the client-side check can never fire. Declare the
   property/param `?MetricsInterface = null`, expose a
   `metrics(): ?MetricsInterface` accessor, emit via `$this->metrics?->...`.
2. **Never clone or rebind a user-supplied shared object.** The first cut used
   a clone-returning `withMetrics()`, which silently dropped the wiring for
   every component holding the original cache (the clone went into one client,
   the rest kept the un-wired original). The final shape is an in-place
   mutator: `attachMetricsIfAbsent()` assigns only when the backend is null;
   client constructors call it on the promoted readonly property — mutation,
   not rebinding.
3. **One sole owner per metric reason per call site.** At executor-owned
   sites, NotLeader region errors flow through BOTH
   `RegionErrorHandler::check()` and `RetryExecutor::handleNotLeader()`; if
   both invalidate, each attempt double-counts and — worse — check() drops
   the region before handleNotLeader can switchLeader() to a still-valid
   hint. `check()` therefore skips NotLeader oneofs there, while
   `handleNotLeader()` owns the actual drop. Non-executor call sites pass
   `notLeaderOwnedByRetryExecutor: false` and self-invalidate with
   `'not_leader'` instead. Gate any choke-point emission on an actual state
   change (`removeById(): bool`) so retry storms count one real drop instead of
   one per attempt.

## Wrapping a formerly-direct call site in RetryExecutor flips its NotLeader ownership — and mocks must answer getByKey() and expect its invalidate()s

When issue #213 moved `TwoPhaseCommitter`'s prewrite loop under
`RetryExecutor::execute()`, two follow-ups were mandatory and easy to miss:
(1) `RegionErrorHandler::check(..., notLeaderOwnedByRetryExecutor: false)` and
the prewrite `locked` `LockResolver::resolveLock(..., false)` had to drop the
`false` again — inside a retry closure the executor's `handleNotLeader()` is
the sole NotLeader owner (#474), and leaving `false` double-invalidates and
breaks valid-hint leader switching. Any future "run X under the retry
executor" change must audit every check/resolve call in X. (2) Re-resolving
the region inside the closure adds a `RegionResolver::getRegionInfo()` call,
which in tests means **every mocked-cache commit test must now stub
`getByKey`** — a mock's `put()` from `batchResolveRegions()` stores nothing,
so an unstubbed `getByKey` returns null and `PdClientInterface::getRegion()`
tries (and fails, RegionInfo is final) to auto-generate a return value. The
first-attempt cache hit is only real with a real `RegionCache`.

(3) A **third** hazard of the same shape arrived with #233: the invalidation
moved *above* the fatal `throw $e`, so a fatal routing `RegionException`
(`KeyNotInRegion` today) now costs one more `getByKey()` and — if the double
answers with a region — one more `invalidate()`. A test whose cache double
stubs `getByKey()` and drives a fatal routing error therefore sees an extra
`invalidate()` it never declared, which breaks an `expects(never())` or an
`expects($this->once())` call count. The `never()` expectations that exist
today are safe for two *different* reasons, worth knowing instead of
re-deriving: `CheckedGrpcFutureRetryableDispatchTest`'s NotLeader-with-hint
case never reaches the fatal block because `handleNotLeader()` claims it
first (it returns `BackoffType::NotLeader` ahead of the classifier chain — the
predicate would in fact answer `true` for it), and its `RaftEntryTooLarge`
`RegionException` carries a typed non-routing kind, so the predicate rejects it
before touching the cache. The kind-less synthetic case is covered separately
by `testBareBatchErrorStringRegionExceptionIsFatal`.

## Error-handling docs must be derived from source, not from the issue text

Issue #394 [DOC-28] (docs/error-handling.md) said "fifteen exception classes";
the real count was **sixteen** — PR #472 had added
`BatchPartialFailureException` after the issue was written. When a docs task
involves enumerating classes/methods/exceptions, grep the source tree at
implementation time and treat the issue's numbers as stale-by-default. Same
class of trap as #376: an audit issue's premise can silently expire when a
later PR changes the code it describes.

The same rule applies to the per-operation idempotency table added for issue
#409 [DOC-43]: the issue's own table named seven operation groups, while the
real public surface is every method of `RawKvClient`, `TxnKvClient`,
`Transaction` and the `ScanIterator` `RawKvClient` hands out — including the
lazy ones and the accessors. Two distinctions that only the code shows:

- **A handle is not the operation.** `RawKvClient::scanIterator()` /
  `scanPrefixIterator()` validate their arguments and return an iterator;
  the RPCs happen later, while the caller iterates. The failure therefore
  surfaces from the iteration, and the "retry" is *create a new iterator*,
  not *call the factory again*. `Transaction::commit()` is the mirror image:
  the failure belongs to the commit, but the recovery belongs to the
  transaction — after a failed `commit()` the answer is "begin a new
  transaction", because the old object is closed.
- **The commit asymmetry is invisible from the outside.** `Transaction::commit()`
  looks like one call, but the client retries the *secondary* regions' commits
  (a commit is idempotent for a fixed `start_version` + `commit_version`) and
  deliberately does **not** retry the *primary* region's commit: a transport
  failure there leaves the outcome undetermined, so `UndeterminedCommitException`
  is raised and the transaction is closed without a rollback. Nothing in the
  public API says so — it has to be written down.

One more verdict that is not derivable from the request alone: `put()`,
`batchPut()` and `ingest()` send the TTL as a *relative* number of seconds
and TiKV computes the expiry when it applies the write, so **every attempt
restarts the countdown** — a caller-side retry of a TTL write extends the
key's lifetime rather than keeping the original deadline.

A guard that keeps a documentation table exhaustive has to look for the
**row**, not for the name: a guard that searches the whole section for
`` `Class::method()` `` is satisfied by a prose mention, so deleting the
row and keeping the sentence leaves it green. Parse the table rows, take
the operation names from the first cell and read the verdict from the
verdict cells — then a deleted row fails the suite, and so does a row whose
verdict cell was emptied. The same guard must assert that the
reflection-derived operation list is **not empty**: a renamed class or a
changed namespace would otherwise leave it comparing `[]` with `[]`.

## The 0.x semver facts: Composer's caret is patch-only, and a finding's `[Unreleased]` anchor expires

Two facts about the pre-1.0 line, learned while publishing the stability
policy (issue #406):

1. **Composer resolves a caret constraint on a `0.x` version to the patch
   range of that minor line.** `^0.8`, `^0.8.0` and `~0.8.0` all mean
   `>=0.8.0 <0.9.0`; the caret only widens past the minor line when the
   leftmost non-zero digit is not 0. So the constraint that admits the next
   minor — and therefore a breaking change — is `^0`, `0.*` or `*` (plus the
   two-segment tilde `~0.8`, which means `>=0.8 <1.0.0`), **not** `^0.8`.
   An audit finding that warns "teams will configure `^0.2` and be surprised"
   is therefore wrong about the tool it names. Check the resolved range
   (`Composer\Semver\Semver::satisfies()`, or `composer why-not`) before
   repeating such a claim in the documentation.

2. **A finding's `[Unreleased]` anchor expires when the release is cut.**
   Issue #406 pointed at `CHANGELOG.md:95` and `:106` inside `[Unreleased]`;
   by the time it was worked on, v0.4.0 had been released and both entries
   (the `RawKv` → `Region` namespace move, #111, and the
   `setAtomicForCAS(true)` prerequisite for CAS, #103) sat in the released
   section. Grep for the content, not for the line number, and mark the entry
   where it lives now — the released section is still the honest place for
   it, because that is the version a consumer upgrades from.

## A guard test only guards where CI runs it — the `docs-regex` decides that

The `changes` job (`.github/workflows/ci.yml`) classifies a pull request as
documentation-only when **every** changed file matches its `docs-regex`, and
then skips the unit tests. The default `docs-regex` of the shared workflow
counts every `*.md` as documentation; this repository narrows it to
`AGENTS.md`, `LICENSE*`, the issue templates, the pull request template and
`.gitignore`, so a change in `README.md`, in `docs/**` **or in
`CHANGELOG.md`** already runs the unit tests. The concrete list lives in the
workflow file — this entry states the rule, the file carries the list.

The trap: a guard test that **reads** a file has to run when that file
changes. While the stability policy was being published (issue #406),
`CHANGELOG.md` was still in the `docs-regex`, so the release pull request —
which touches the changelog and nothing else — was classified as
documentation-only and the guard never ran there; the mismatch surfaced in
the next unrelated code pull request, months away from its cause. The
changelog was removed from the `docs-regex` in the very change that published
the policy. Two rules follow:

1. A file that a guard test reads must be **outside** the `docs-regex`, so the
   guard runs in the pull request that changes the file. The rule is
   machine-checked for the changelog: `StabilityPolicyGuardTest` fails when
   the `docs-regex` of the workflow classifies `CHANGELOG.md` as
   documentation-only.
2. A guard that compares documentation with the *current* release has to fail
   **at** the release cut, and the release pull request has to update the
   documentation in the same commit (`docs/release-workflow.md` lists the
   step). A guard that "follows the next release" is only useful if it is
   executed there.

The price of the rule: a changelog-only pull request is a "code change" and
runs the whole matrix, the two Docker E2E jobs included. That is deliberate —
a release pull request runs the matrix anyway (it touches `README.md`), and
the guard belongs to the required `ci-ok` gate, where a failure blocks the
merge.
## TTL mode and TxnKV are mutually exclusive — say it at every enable-ttl recommendation

TiKV with `[storage] enable-ttl = true` runs in V1TTL storage mode, which
serves RawKV-with-TTL but **not** transactional requests; a single cluster
cannot serve both (see `src/Proto/Kvrpcpb/APIVersion.php`: "V1TTL is only
available to RawKV"). The repo itself splits E2E by mode: `tikv.toml` has
`enable-ttl = true` (RawKV suite), `tikv-v1.toml` omits it (TxnKV suite via
the `docker-compose.txnkv.yml` override). Lesson from issue #405 [DOC-39]:
every doc/example that recommends `enable-ttl` must carry the exclusivity
note, the TxnKV docs must state the default-V1-mode prerequisite, and there
is **no verbatim server error string** to quote for "TxnKV fails on a
TTL-enabled cluster" — a troubleshooting entry for it must use prose
diagnosis, not a fake `**Error:**` code block (the file's convention is
that quoted strings are verifiable verbatim). Switching `enable-ttl` on a
live cluster requires wiping data — an operational migration.

## PHPUnit `--fail-on-skipped`: any skip fails, and mocking `\Grpc\Call` without ext-grpc ERRORs (not skips)

Facts verified empirically (PHPUnit 11.5.55, PR #484 for #323/#358/#359):

1. `--fail-on-skipped` / `failOnSkipped="true"` makes **any** skipped test
   (runtime `markTestSkipped()` AND `@requires`-based skips) exit 1. There is
   no "only runtime skips" escape hatch.
2. `createMock(\Grpc\Call::class)` with **no** `grpc` extension is a hard
   `UnknownTypeException` **error**, not a skip — so a per-method
   `@requires extension grpc` cannot keep a `Call`-mocking test in a job
   without ext: the test skips (fails under `--fail-on-skipped`) if the
   annotation fires, or errors if it doesn't.
3. Consequence: in a suite that runs without ext (the `unit-tests` CI job),
   **any** test that mocks `\Grpc\Call` must live in a different suite, not be
   gated. The pattern used in PR #484: whole classes that mock `Call` move to
   the `Grpc` testsuite (`phpunit.xml` `<file>` entries + `<exclude>` from
   `Unit`); tests that are pure PHP (drive the executor with
   `CheckedGrpcFuture::fromCallable`, no `Call`) stay in `Unit` ungated.
4. A file may belong to **one** selected suite per run. Listing the same file
   in two suites that are selected together (the CI coverage job runs
   `Unit,Grpc`) makes PHPUnit emit the test-runner warning "Cannot add file …
   as it was already added to test suite …", and the run then **exits 1** even
   though every test passed. `ParallelRangeOpsCapTest` and
   `CheckedGrpcFutureRetryableDispatchTest` were listed in both suites until
   issue #362; they now live in `Unit` only, which the coverage job runs too.
5. `php -n vendor/bin/phpunit --testsuite Unit --fail-on-skipped` is a
   **stricter** local simulation than CI's unit job: `php -n` ignores
   `php.ini`, so none of the extensions configured there are loaded, while
   CI runs `shivammathur/setup-php` with its default extension set and lacks
   only `ext-grpc`.
6. XML comment gotcha hit while documenting this: XML comments cannot
   contain `--` — the phrase `--testsuite` inside an XML comment breaks
   parsing with "Double hyphen within comment". Use "testsuite selector".

## A PHPUnit suite selector that matches nothing exits 0 — use `--fail-on-empty-test-suite`

Facts verified empirically (PHPUnit 11.5.57, issue #361):

1. `--testsuite` accepts a **comma-separated list** — `--testsuite
   E2E-RawKV,E2E-TxnKV` runs both suites in one process (the list is split on
   `,` in `TextUI/Configuration/Xml/TestSuiteMapper.php`). Both the
   `--testsuite X` and the `--testsuite=X` spelling work. The list buys
   nothing for the end-to-end suites, though: they need cluster modes of
   their own, so one cluster cannot serve two of them (V1TTL for RawKV, V1
   for TxnKV, API V2 for ApiV2 — see AGENTS.md and
   [TxnKV Fails on a TTL-Enabled Cluster](../troubleshooting.md#txnkv-fails-on-a-ttl-enabled-cluster)).
2. A selector that matches **no** suite prints "No tests executed!" and exits
   **0**. That is how issue #361 found `composer test:e2e`: the script
   selected a suite named `E2E`, which `phpunit.xml` never declared (the
   suites are `E2E-RawKV`, `E2E-TxnKV` and `E2E-ApiV2`). The premise expired
   before v0.8.0 — PR #594 renamed the selector to `E2E-RawKV` — so no
   released version had a green no-op E2E command. The lesson stands: an
   audit issue's premise can silently expire when a later PR changes the
   code it describes (see "Error-handling docs must be derived from source,
   not from the issue text" above).
3. `--fail-on-empty-test-suite` is the flag that turns that into a non-zero
   exit code ("Signal failure using shell exit code when no tests were
   run"). It is available in every `^11.0` (verified in 11.0.0).
   `--fail-on-skipped` is **not** a substitute: it says nothing about an empty
   selection.
4. `--fail-on-skipped` is the wrong tool for the E2E suites: they skip
   legitimately (`tests/E2E/PdFailoverE2ETest.php` skips without Docker
   access, `tests/E2E/TxnKvE2ETest.php` skips without `proc_open`), so it
   would turn an ordinary developer machine into a red run.
5. **A skipped test counts as a test, so `--fail-on-empty-test-suite` does
   not fire on it.** Measured: `phpunit --testsuite E2E-ApiV2
   --fail-on-empty-test-suite` prints "Tests: 4, Assertions: 0, Skipped: 4"
   and exits **0** — a green run that tested nothing, the very failure mode
   the flag was added for. The API V2 suite skips itself unless
   `TIKV_API_VERSION=2` is set (`tests/E2E/ApiV2E2ETest.php`), so a runner
   that leaves the variable out turns the lane into a no-op. The lane that
   owns the suite (`scripts/test-e2e-suite.sh`) therefore sets
   `TIKV_API_VERSION=2` itself, requires `TIKV_ALT_KEYSPACE` (the second
   keyspace the suite compares against — without it one test skips) and adds
   `--fail-on-skipped`, which is safe there because the suite has no
   legitimate skip once the environment is set. `scripts/test-e2e-apiv2.sh`
   (the Docker lane) does the same.
6. A missing cluster is loud anyway, and it is fast: `tests/E2E/ClusterProbe.php`
   asks PD for its member list before the first test of a class and **fails**
   the class when PD does not answer. Without the probe every single test
   spent the client's whole retry budget (measured: 18.8 s) before it
   reported the connection error, so the 242 end-to-end tests needed about an
   hour to print their summary. The probe fails instead of skips on purpose:
   a skipped suite looks exactly like a suite that tested nothing.
7. The probe's message has to name the endpoint **and** the way out: the
   default `pd:2379` is a Docker Compose service name and resolves only
   inside the compose network, so a run on the host needs
   `PD_ENDPOINTS=localhost:<published PD port>`. A message that only says
   "make up starts the cluster" sends a developer who already started it in
   circles.
8. The rules are pinned by `tests/Unit/Ci/TestSuiteSelectorGuardTest.php`, which
   scans `composer.json`, `scripts/*.sh`, the `Makefile`, the
   `docker-compose*.yml` files and `.github/workflows/*.yml`:
   - every `--testsuite` selector must name a suite `phpunit.xml` declares;
   - every PHPUnit invocation must pass `--fail-on-empty-test-suite` — by
     name (`phpunit`) as well as by path (`vendor/bin/phpunit`);
   - every end-to-end suite must be selected by some runner, so none is
     quietly forgotten;
   - no single PHPUnit invocation may select two end-to-end suites, because
     they need cluster modes of their own and such a run could never be
     green;
   - a runner that selects the API V2 suite must run it with
     `TIKV_API_VERSION=2`, so the lane cannot skip its whole suite.

## Rector version drift: local rector ≠ CI rector (no committed composer.lock)

Historical note: since #311 `composer.lock` is committed and CI installs
from it, so this drift only appears after a `composer update`. Entry below
describes the state before that.

The repo had **no committed `composer.lock`**, so CI's `composer install`
resolves the latest rector within `^2.3` every run, while local devs use
whatever `vendor/` happens to hold (this repo historically pinned 2.4.3).
When rector 2.6.x shipped (2026-08), CI's Lint job started flagging 8 files
that local rector didn't, failing **every** PR — filed as #485, fixed in
PR #486. Lessons:

1. `composer rector` local green does NOT mean CI lint green. Reproduce CI
   with a scratch rector: `cd /tmp && composer require rector/rector:^2.6`
   then `/tmp/rector26/vendor/bin/rector process --dry-run`.
2. Rector 2.6's `ReadOnlyPropertyRector` + `RemoveUnusedPrivateMethodRector`
   chain can **delete `setUp()`** that initialises the now-readonly props,
   leaving them uninitialised → every test in the class errors "must not be
   accessed before initialization". And `PrivatizeFinalClassMethodRector`
   making `setUp()` private is a PHPUnit **fatal error** ("must be protected
   or weaker") — PHPUnit requires ≥ protected. Neither transform is safe for
   PHPUnit lifecycle methods: skip such files wholesale in `rector.php`
   (`->withSkip([__DIR__ . '/tests/…'])`) rather than adopt a broken
   transform.
3. The safe part of the 2.6 drift is `IfToNullCoalescingAssignRector`
   (`if (isset($x[$k])) { $x[$k] = init; }` → `$x[$k] ??= init;`) — apply it
   to src files freely; it is semantics-preserving.

Also: XML comments must not contain `--` (see above).

## PHPUnit attributes: docblock must IMMEDIATELY precede the declaration (issue #452)

Converting doc-comment metadata to PHPUnit 11 attributes (PR #490, issue #452)
hit one trap worth remembering:

1. PHPStan L9 associates a `/** @param ... */` docblock with the function only
   if it IMMEDIATELY precedes it. An attribute placed between the docblock and
   the function (`#[DataProvider(...)]` above the docblock) silently breaks the
   association → `missingType.iterableValue`. Canonical order is
   **docblock → attribute → function** (see tests/Unit/Grpc/GrpcResponseParserTest.php).
   The remaining docblock is still needed: attributes cannot express
   `@param array{...}` shapes for PHPStan.
2. Method-level `@covers \Foo::bar` maps to `#[CoversMethod(Foo::class, 'bar')]`
   (attribute exists in PHPUnit 11.5; argument order is className, methodName).
3. After conversion verify with `vendor/bin/phpunit --testsuite Unit
   --no-coverage --display-phpunit-deprecations` → must print
   `PHPUnit Deprecations: 0`; baseline comparison counts are Tests: 743,
   Warnings: 5 (pre-existing; the run still exits 1 because of them).

## Don't test generated proto setter behavior in unit tests (PR #498)

`PdClientGcSafePointTest::testUpdateServiceGcSafePointRejectsOutOfRangeUint64`
asserted that the generated `UpdateServiceGCSafePointResponse::setMinSafePoint()`
throws for an out-of-range uint64 string. That behavior depends on the
protobuf extension version: it threw locally but silently accepted the value
on CI (PHP 8.2–8.4) → unit tests failed only in CI. Rule: never assert on
gencode internals; test OUR code instead — here `PdClient::uint64ToInt()` was
strengthened (string→int round-trip check catches clamped out-of-range
values) and the test calls it via Reflection, which is deterministic across
platforms.

## Catching a RegionException around `RegionErrorHandler::check()` is safe because check() invalidates BEFORE throwing

`RegionErrorHandler::check()` (with `notLeaderOwnedByRetryExecutor: false`) invalidates the
region from the cache and THEN throws — so a call site that wraps `grpc->call()` +
`check()` in `try { … } catch (RegionException $e)` gets cache invalidation for free and
can simply retry: the next attempt's `RegionResolver::getRegionInfo()` sees a cache miss,
reaches PD, and picks up the new epoch/leader. The re-resolve must happen INSIDE the retry
loop (stale-capture class, #267/#500) — a region/peers pair hoisted above the loop would
replay the stale epoch on every attempt. Do not catch and ignore a NotLeader hint without
any invalidation: without `notLeaderOwnedByRetryExecutor: false` (or an owner like
`RetryExecutor::handleNotLeader()`) the stale entry would survive up to the ~600 s TTL.
Budget note (#500): retrying region errors inside `pessimisticLockBatch()`'s do-while
charges the existing backoff schedule to the lock-wait budget, so exhaustion surfaces as
the last RegionException — not `LockWaitTimeoutException` (no lock conflict was reported).

## Replica reads: selection must live inside the retry closure, and DataIsNotReady is an exclusion signal

Three rules from issue #421 (`RegionContextFactory::resolveTarget()`):

1. **Peer selection is per-attempt state, like region resolution.** The
   `ReplicaReadPolicy` selects a peer for every retry attempt inside the
   read closure (the same stale-capture lesson as #267); never hoist a
   resolved `ReplicaReadTarget` above the loop. The selected store id (not
   just the leader's) must also feed `resolveStoreAddress()`.
2. **`DataIsNotReady` is a replica-lag signal, not a region miss.** It is
   classified as `BackoffType::None` (immediate retry); the read closure
   catches the `RegionException`, remembers the failing store id in a
   by-ref local (`$excludedStore`) and the next attempt excludes it — with
   a single follower left this degrades to the leader. Sync paths
   (get/getKeyTTL/scan/txn reads) do this, and so does the transactional
   `batchGet()` dispatch (issue #815): the exclusion is declared next to the
   per-region retry wrapper and written from the wait-phase catch through a
   callback (`TxnReader::batchGetForRegionWithRetry()`), because the response
   error surfaces at wait time, after peer selection already ran.
   (get/getKeyTTL/scan/txn reads) do this. The async batchGet dispatch
   runs its wait phase inside the retry executor since #222 (PR #806), so
   the `RegionException` is raised inside the retry closure, but
   `TxnReader::batchGetForRegionAsync()` does not pass an
   `excludedStoreId` to `RegionContextFactory::resolveTarget()` and has no
   `ErrorKind::DataIsNotReady` catch yet. A batchGet re-pick therefore
   relies on the random choice among replicas and can land on the same
   lagging peer until the retry budget runs out; the missing exclusion is
   tracked in issue #815.
3. **No new store-label cache is needed.** `StoreCache` already caches the
   full `metapb.Store` message *including* its labels, and
   `RegionResolver::getStore()` exposes it; the issue's "extend StoreCache
   to retain labels" premise had already expired (it retains the whole
   proto). `RegionContextFactory::resolveTarget()` takes a
   `Closure(int): ?Store` instead of the resolver, so it is unit-testable
   without mocking the final `RegionResolver`.

Review note (PR review of the #421 branch): a `$leaderFallback`/`forceLeader`
parameter was removed from `resolveTarget()` — it was never set to `true`;
the actual leader fallback is the exclusion path (`excludedStoreId` → empty
candidate list → degrade to leader inside `resolveTarget()`). If you ever add
a real leader fallback trigger, remember a leader that answers DataIsNotReady
under Leader+staleRead otherwise loops on itself at zero backoff until the
attempt cap. The async batchScan path likewise never tracked exclusions: it
declared `$excludedStore` with no `DataIsNotReady` catch inside its retry
closure, so the unused plumbing was removed there too.

## Re-grouping a key batch restores the retry budget — cap the regroups

`pessimisticLockBatch()` re-grouped its keys against the fresh region layout
after a split (issue #503), but each re-group also reset the per-group
`$elapsedMs` budget declared inside the group loop — a pathological repeated
split/region-error loop would retry forever. A cap (`PESSIMISTIC_LOCK_MAX_REGROUPS`,
10) now bounds the re-groups; exceeding it rethrows the last `RegionException`.
PHPStan L9 trap hit while adding the cap: a local `$regroupsUsed = 0` counter
incremented only inside the regroup branch is proven always-0 at the check
site (single-pass narrowing) → `identical.alwaysFalse` / `alwaysFalse`.
Workaround: collect regroups into an array and test
`count($regroups) >= CAP` (same escape hatch as the by-ref-flag lesson above).

The transactional `batchGet()` has the same recovery shape (issue #815):
`TxnReader::batchGetForRegionWithRetry()` re-resolves the group's first key on
every attempt and checks every key with `KeyOrder::inRange()`; when the fresh
region no longer covers the group, it re-groups with
`RegionResolver::batchResolveRegions()`, dispatches one sub-batch per fresh
region before awaiting any of them, and merges their pairs. Without the
containment check a split between the initial grouping and the dispatch turns
into a fatal `KeyNotInRegion` (or a `null` for keys outside the re-resolved
region). The replica exclusion is threaded separately: the wait-phase catch of
`batchGetForRegionAsync()` reports the lagging store through a callback into
the retry wrapper, so the assignment lands on a local PHPStan can follow
instead of on a by-ref parameter it cannot connect across a future boundary.

## Channel arguments change ext-grpc's persistent-channel key (#265)

`Grpc\Channel` keys its shared-channel cache on the target + the options
array, so once `GrpcClient` started passing `grpc.*` channel arguments
(issue #265) two `GrpcClient` instances with different
`maxReceiveMessageBytes`/keepalive settings get *distinct* underlying
channels even for the same address. Consequence to remember: any future
per-instance channel option added to `createChannel()` must flow through
the same argument array (and its defaults must be deterministic, not
environment-dependent), otherwise instances that should share a channel
silently fork extra TCP connections. `GrpcClient::channelArgs()` is the
single seam — its output is the effective channel key material — and it is
unit-tested via reflection in the Unit suite (`GrpcClientChannelArgsTest`)
without ext-grpc, since no real channel is created.

## There is no `grpc.http2.initial_window_size` channel arg (#423)

The gRPC HTTP/2 initial stream window is not a channel argument of its own.
`grpc.http2.lookahead_bytes` (`GRPC_ARG_HTTP2_STREAM_LOOKAHEAD_BYTES`) is the
knob: `chttp2_transport.cc::read_channel_args()` feeds it to
`settings.SetInitialWindowSize()` and `flow_control.set_target_initial_window_size()`.
`grpc.http2.initial_window_size` — the name used in issue #423's sketch — does
not exist and is silently ignored by the core, so `GrpcClient` maps
`initialWindowSizeBytes` to `lookahead_bytes`.

`lookahead_bytes` alone does **not** pin the window: while
`grpc.http2.bdp_probe` is true (the default) the chttp2 transport's
`PeriodicUpdate()` overwrites `target_initial_window_size_` from its BDP
estimate and memory pressure almost immediately, so the configured value is
only a starting point. `GrpcClient` therefore also emits
`grpc.http2.bdp_probe => 0` when `initialWindowSizeBytes > 0`; the cost is a
fixed window that no longer adapts to the link. Do not "fix" that by dropping
the bdp_probe arg — the configured window would not stick.

## ext-grpc's persistent channels are shared and reference-counted (#283)

`Grpc\Channel` keys its process-global persistent-channel table on the
target, a SHA-1 of the channel arguments and a SHA-1 of the credentials
(`ChannelCredentials::createInsecure()` returns `null`, so a plaintext
channel contributes no credentials hash — a TLS and a plaintext client for
the same address therefore never share a channel). Two handles built from
the same key share **one** underlying `grpc_channel` — as long as the key is
in that table: ext-grpc persists **one channel per target** by default, and a
channel created beyond that bound is private to its handle ("The number of
channel for the target is maxed out bounded"). Measured: two handles
on one target open a single TCP connection. `Channel::close()` is a
reference-count decrement (`php_grpc_channel_unref()`), **not** a destroy —
the channel survives until its last holder releases it, and the persistent
table is one of those holders.

Connection identity has a second layer: gRPC core gives each `ClientChannel`
a subchannel from a local pool or from its process-global subchannel pool (the
default, `grpc.use_local_subchannel_pool` false), and the global pool shares
subchannels — and therefore TCP connections — among channels
(`client_channel.cc`, `GetSubchannelPool()`). A different `grpc_channel` is
therefore not automatically a different connection.

Consequences worth remembering:

- closing one `GrpcClient` cannot invalidate a channel another
  `GrpcClient` holds — the audit finding GRPC-24 assumed otherwise, and the
  assumption was verified false against the deployed extension (grpc 1.83.0;
  the persistent-channel code is unchanged in the oldest supported release,
  1.57, so the conclusion holds across the supported range);
- a shared channel is always in the persistent table (a channel that is not
  persisted is never shared), so `close()` is safe even for a channel nobody
  else holds;
- `GrpcClient::closeChannel()` forces a reconnect in both layers: it drops the
  cached handle and builds the replacement with `'force_new' => true` (keeps
  it out of ext-grpc's persistent table) and
  `'grpc.use_local_subchannel_pool' => 1` (keeps its subchannel out of gRPC
  core's global pool), so the next call gets a new underlying channel on a new
  subchannel and a new TCP connection (issue #717; measured by counting TCP
  accepts). The retry path is its caller — it closes the channel after an
  `UNAVAILABLE` because that connection just failed. The idle and the LRU
  eviction are different: they drop the cached handle but keep both pools, so
  a later call reuses the warm connection;
- `GrpcClient::close()` does **not** release the TCP connection either: the
  persistent entry keeps the channel alive until the process ends (or until
  the per-target bound drops the entry);
- `Grpc\Call` keeps a reference to the PHP `Grpc\Channel` object, and
  `Call::startBatch()` throws `RuntimeException("startBatch Error. Channel is
  closed")` once that object was closed — so closing a channel that still
  carries in-flight calls breaks them. Issue #278 therefore defers the close
  of a busy channel in `closeChannel()` and in the idle and the LRU
  eviction; `close()` closes the channels it deferred when the client shuts
  down, which ends the calls that were still running on them.

## The issue's suggested fix can silently differ from what the test suite needs — reflection seams over protected methods

Issue #265 suggested asserting channel args "via a seam or a protected
factory method". `GrpcClient` is `final` and creates `Grpc\Channel`
directly, so a protected seam was not viable without opening the class;
the implemented seam is a `private channelArgs()` method inspected with
`\ReflectionMethod` from a pure-PHP Unit test (no ext-grpc needed —
`createChannel()` is never invoked). Same reflection style the existing
`GrpcClientTest` uses for private properties; keeping these tests out of
the `Grpc` suite means the arg wiring is covered by the no-extension CI job.

## Escaping a RetryExecutor retry loop for control flow: throw a non-TiKvException

The rollback regroup fix (#505) needed to break out of
`RetryExecutor::execute()` when the re-resolved region no longer covers the
key group — but `execute()` catches `TiKvException` and retries it, so a
region-style signal would be swallowed. The trick: throw an exception that
extends plain `\RuntimeException`, not `TiKvException` (`RollbackRegroupSignal`,
`src/Client/TxnKv/RollbackRegroupSignal.php`) — it escapes the executor and is
caught in `TwoPhaseCommitter`'s new `while ($pendingKeys !== [])` loop, which
re-groups this group's keys plus all not-yet-processed groups' keys. The
signal is a deliberate control-flow exception, marked `@internal`; keep it out
of the `TiKvException` hierarchy or the executor will retry it forever.

## TxnKV E2E can flake with a one-off empty scan on a fresh CI cluster

PR #506's CI failed once with `TxnKvE2ETest::testScanWithLimitOneReturnsSingleKey`
asserting `actual size 0` for keys committed moments earlier — no exception, just
an empty `KvScan` answer. The PR's replica-read changes are no-ops in leader mode
(`RegionContextFactory::resolveTarget()` returns the identical leader context), and
the suite passes repeatedly on a fresh local cluster (full suite ×3, targeted
test ×10). Re-running the failed CI job went green. Diagnosis: transient infra
flake, not a code regression. If it recurs, suspect the scan loop in
`TxnReader::executeScanForRegion()` — an empty batch with `$pending > 0` and no
split exits silently (see `while (true)` loop, `break` conditions); a one-off
empty answer for non-empty data is never retried.
Fixed in #512: such an empty batch is now re-asked once (see
`MAX_EMPTY_SCAN_REATTEMPTS`, and decisions.md for the trade-off). Tests: a
mocked `KvScan` that answers empty is now called twice, and any `getByKey()`
consecutive-return stub needs one more value. The truncation probe is
re-asked too: a transient empty probe would otherwise make `scan(limit: 0)`
return a truncated range silently.

E2E note: `docker compose run --rm php-test …` recreates the tikv
containers it depends on; if the cluster was just (re)started the run
container's DNS can fail with "Name does not resolve tikv1:20160" and the
whole suite errors. `scripts/test-e2e.sh` now waits until all four service
containers are running and PD reports all three stores `Up` before the first
test (issue #514), so the flake is gone from the full run; a manual `make up`
followed by a per-mode script still needs ~20 s.

## `git log master..HEAD --oneline` is the definitive "what's in this PR" check

When asked whether a branch contains an unrelated commit, the commit existing
somewhere in the repo (`git show <sha>` works) proves nothing: e.g. during
review of fix/237-region-retry-deadline, commit 144f864 (pdEndpoints
validation, #51) looked suspicious but was already merged into master, so
`git log master..HEAD` contained only the one relevant commit. Always diff
against the merge base (`master...branch`), not against the repo's commit
graph.

## Service safe-point E2E tests must assert invariants, never exact values

PD registers its own `gc_worker` service safe point and advances the GC
safe point at a rate limited by `gc_life_time`, so exact-value assertions
in a `holdGcSafePoint → getGCSafePoint → release` round-trip flake against
a real cluster. Assert only invariants (learned in issue #499,
`tests/E2E/GcSafePointE2ETest.php`): (1) `updateServiceGCSafePoint()`
returns the min across all services, which can never exceed *our* held
point; (2) `getGCSafePoint()` (cluster GC safe point) is capped by the min
service safe point, so while held at a fresh TSO it must be ≤ that TSO;
(3) the GC safe point is monotonic — release must not move it backwards.
Also: wrap the release in `try`/`finally` — a leaked registration with a
600 s TTL keeps holding back GC on the test cluster after the run.

## The commit-point guard for rollback() must be on the status, not commitTs (TXN-10)

Issue #215's suggested fix guards `TwoPhaseCommitter::rollback()` on
`$state->getCommitTs() !== null`, but `commitTs` is set in `commit()` *before*
the primary region is committed — a failed primary commit leaves a transaction
that is not committed in TiKV and is legitimately still rollback-able. Guard on
`$state->getStatus() === TransactionStatus::Committed` instead; the status is
set to Committed right after the primary commit returns (the commit point) and
secondary commit failures are logged and swallowed there. Related expiry: the
#217 test (`testCommitRetryReusesCommitTimestampAfterSecondaryFailure`) was
written when a secondary commit failure threw out of `commit()` and left the
status Active so a second `commit()` could reuse the timestamp — that premise
expired with #215, and the test now asserts the failure is swallowed and
exactly one timestamp is minted.

## A failed rollback is still terminal — finalise in a finally (issue #231, TXN-26)

`rollback()` used to set `RolledBack` and `close()` only after every RPC
succeeded. A permanent `KvBatchRollback`/`KVPessimisticRollback` failure then
left the transaction `Active`: `getStatus()` reported a dead transaction as
usable, and `__destruct()` repeated the same failing rollback and logged a
second error. The state finalisation now runs in a `finally` block around the
RPCs, so the write/read sets are cleared and the status becomes `RolledBack`
with the state closed on both paths, while the exception still propagates.
Do not "retry a failed rollback": the client-side transaction is terminal by
design, and any locks the failed RPC left behind are removed by their TTL (or
by a lock resolver). This does not weaken #559 — that fix keeps the failure
from being swallowed and reported as a confirmed rollback; it does not promise
the transaction stays reusable.

## The classifier contract is a RetryVerdict — return a decision, not a throw (issue #534)

The RetryExecutor's classifier chain is `handleNotLeader → classifier → ErrorClassifier`. A classifier returns a `RetryVerdict`: `RetryVerdict::retry($backoff)` retries, `RetryVerdict::fatal()` stops immediately, and `RetryVerdict::pass()` falls through to the default `ErrorClassifier::classify()`. Before issue #534 the contract was `?BackoffType`, so `null` meant "no opinion" and a classifier that wanted a fatal verdict had to throw from inside the executor's catch block — which skipped the executor's fatal path (`'Fatal error, not retrying'` log, region invalidation and `closeChannel()` cleanup). Issue #239's snippet (`if ($e instanceof GrpcException) { return null; }`) is still wrong for a different reason: `null` (now `pass()`) is not "do not retry", it defers to the built-in classifier, which retries every retryable `GrpcException` as `TiKvRpc`. `RawKvAtomic::compareAndSwap()` therefore returns `RetryVerdict::fatal()` for a `GrpcException` (#239/#534), and a fatal `UNAVAILABLE` now closes the broken channel. Do not reintroduce the throw-from-classifier trick.

## A rebase can leave stray conflict markers in docs — grep before finishing

All three of fix/216, fix/237 and fix/238 carried a leftover
`>>>>>>> <sha> (...)` line right after the new CHANGELOG.md bullet after
their rebase (and #238 also in `docs/helpers/faq.md`), silently committed
by the follow-up fix. A squash/fixup during a rebase can resurrect markers
from an earlier conflict that was "resolved" by keeping both sides. Before
every push, grep the whole diff for conflict markers:
`git diff master...HEAD | grep -n ">>>>>>>\|<<<<<<<"`. PHPCS/PHPStan do
not catch these in Markdown files.

## RegionCache overlap removal on put() — touching ranges are not overlapping

`RegionCache::put()` (issue #238, REG-07) removes every cached entry whose
`[startKey, endKey)` range overlaps the incoming range before inserting, and
recomputes the insert position afterwards. Boundaries: an empty endKey means
unbounded, and ranges that merely *touch* (`endKey` of one equals `startKey`
of the other) do NOT overlap — TiKV regions are half-open `[start, end)`, so
a split `[a,m)` + `[m,z)` over an old `[a,z)` keeps both halves. Two entries
genuinely sharing a start key cannot coexist: the newest put wins (the
overlap removal also deletes the equal-startKey stale entry that the
ordered treap would otherwise retain). Supersession is silent metrics-wise;
`invalidate()` remains the sole `regionInvalidated()` emission point.

Caveat: the overlap removal itself does not compare epochs; the stale-epoch
guard is a separate check earlier in `put()`. On the leader-known path, a
same-ID region whose `epochVersion` is lower — or equal with a lower
`epochConfVer` — is ignored before any removal, so an incoming *older-epoch*
region cannot evict a newer one (issue #249, REG-18, fixed). The leaderless
early return (`leaderStoreId === 0`) is not covered by that guard: it removes
the same-ID and overlapping entries before the epoch check runs, so a stale
leaderless answer can still evict a fresher entry. The guard is same-ID only:
a split or merge changes the region layout (a new ID, or the surviving ID
with a newer epoch), and the new range must still supersede the cached entries
it replaces.

When a unit test inspects the cache's private maps (`entriesById`, `lruOrder`)
by reflection, PHPStan level 9 needs `is_array`/`instanceof` asserts on the
`getValue()` results — they are `mixed`.

## A PdClientInterface mock auto-returns [] from scanRegions — grouping comes back empty (loud since #187)

`RegionResolver::batchResolveRegions()` falls back to
`$pdClient->scanRegions()` (typed `array` return) for every key the region
cache cannot answer. A PHPUnit mock without an explicit stub auto-returns the
type default — `[]` — so `RegionGrouper::groupKeysByRegionBatch()` returns
`[]`, **no gRPC call is ever made**, and `commit()`/`rollback()` "succeed"
doing nothing. A test that mocks only `getRegion`/`getStore` and asserts
`grpc->call()` behaviour can be silently vacuous: the existing
`TransactionTest::testCommitPessimisticWithKeys()` and
`testRollbackWithKeysCallsBatchRollback()` were passing without the grpc mock
ever being reached (discovered in issue #216). Always stub
`$pdClient->method('scanRegions')->willReturn([$region])` when a test must
actually reach the RPC layer — or, since #288, let the region cache answer:
a `getByKey()` stub that covers the batch's keys is now sufficient, because
`batchResolveRegions()` reads the cache before it ever asks PD. Related latent
bug: when a real `scanRegions()` returns nothing (or a key falls outside all
returned regions), `TwoPhaseCommitter::commit()` / `rollback()` complete
"successfully" without sending any RPC — no error is raised for keys that
could not be grouped. That one is closed: since #187 the resolver itself
throws for the first unresolvable key, so the empty answer is loud now.

## Adding a `TiKvException` subclass means updating `docs/error-handling.md` in the same commit

The doc enumerates the exception tree with hard counts ("All fifteen
`TiKvException` subclasses", "the sixteen classes above"). Every new subclass
shifts the counts and must be added to the tree — issue #216 added
`UndeterminedCommitException` and initially left the counts stale. This is the
proactive corollary of the #394 lesson (counts derived from source, not issue
text): when *writing* a subclass, update the enumeration in the same commit.

## gRPC status codes, not exception type, decide GrpcException retries — and detail text must not leak into classification

`ErrorClassifier` used to return `BackoffType::TiKvRpc` for every
`GrpcException`, so a permanent status (`UNAUTHENTICATED` after a bad TLS
rollout, `CANCELLED`, `INVALID_ARGUMENT`) burned ~30 retries / ~30 s per
request — a self-inflicted ~30x load multiplier exactly when everything was
failing. Since issue #240 the `GrpcException::$grpcStatusCode` field drives
the decision via `ErrorClassifier::classifyGrpcStatus()`: UNAVAILABLE,
ABORTED, INTERNAL, UNKNOWN, DEADLINE_EXCEEDED → TiKvRpc;
RESOURCE_EXHAUSTED → ServerBusy (its own budget); everything else
(including unknown codes, fail-closed) → null. Two implementation lessons:
(1) place the GrpcException branch BEFORE the message-text fallback in
`classify()` — gRPC `details` strings are free text and must never be able
to match `str_contains($message, 'NotLeader')`-style rules;
(2) the codes are wrapped in the int-backed enum
`GrpcStatusCode` (src/Client/Grpc/) declared locally, because the
`\Grpc\STATUS_*` constants only exist with the extension loaded and unit
tests run with `php -n` (no ext-grpc). Deadlines: DEADLINE_EXCEEDED stays
retryable because the outcome is indeterminate; the idempotency split is
REG-08's job, not the classifier's.


## Jittered backoff makes "exact retry count" budget tests flaky — assert the range that distinguishes the budget semantics

When all `BackoffType`s became jittered (issue #242, equal jitter `[expo/2, expo]`), unit
tests that asserted an **exact** retry/call count against a `maxBackoffMs` budget broke:
randomly halved sleeps can squeeze one extra attempt into the same budget
(`tests/Unit/RawKv/RetryBudgetSharedAcrossRegionsTest.php` used to assert always 6 calls,
then 6–8 under per-region budgets; since issue #223 the same file pins the shared budget
at 4–5 calls and the per-region alternative at 6–8). Fix pattern: assert the invariant the
test actually cares about — the bound that distinguishes the two semantics (`<= 5` for the
shared budget, `>= 6` for per-region) plus a derived counter-bound — not the exact count.
Anything comparing budget-exhaustion attempt counts must now tolerate ±1 attempt per
jittered exponential step. Also: `1 << $attempt` instead of `2 ** $attempt` keeps the
exponent math int-typed so Rector's `RecastingRemovalRector` doesn't strip a needed `(int)`
cast before `intdiv()`.

## Budget carry-over detection becomes probabilistic under jittered backoff

Follow-up to the #242 jitter entry: once every `BackoffType` is jittered, a
test that detects retry-budget carry-over between `execute()` calls by making
the second call cross a tight budget can no longer be made deterministic. The
budget must be ≥ the first call's *worst-case* spend (else the first call
fails) but < best-case spend + the second call's minimum retry (else the bug
is undetectable) — with equal jitter the best/worst-case gap is 2x, so these
constraints are unsatisfiable (`tests/Unit/Retry/RetryExecutorTest.php`
`testReusedExecutorRetriesNormallyOnSecondCallAfterFirstConsumesBudget`,
comment documents the math). Accept probabilistic detection: the
no-carry-over invariant ("second call succeeds") still holds deterministically.

## Issue duplication: a fix's refactor can silently close an older issue — grep the source before coding

Issue #243 (REG-12) reported per-executor retry-budget fields surviving across
`execute()` calls, exhausting a Transaction's budget permanently. The code fix
had already shipped in ee4c0f6 (issue #271), which moved `totalBackoffMs` /
`serverBusyBackoffMs` / `attempt` from instance fields to locals inside
`execute()` (also for reentrancy) — #243's remaining value was only the
missing regression tests (executor-level sequential-call budget reset, plus
two sequential `Transaction::get()` calls each getting a usable budget, per
the acceptance criteria). Lesson: read `git log <file>` for the issue's cited
lines before implementing; an audit finding can be a duplicate of a later
refactor that fixed it as a side effect. Also: when writing budget-reset
tests, remember `maxBackoffMs` is an *upper bound on the accumulated total* —
with RegionMiss backoff 2,4,8 a budget of N allows exactly ⌊N/2⌋-ish retries,
so compute the attempt count from the exponential sequence (2+4=6 ≤ 6 allows
two retries; 6+8=14 > 6 aborts the third), and an operation that "fails twice
then succeeds" needs a per-call failure counter (a shared `$calls % 3`
pattern silently gives the second execute() zero retries).

The same premise expiry closed issue #296 (audit PERF-09, jitter for
`NotLeader` / `RegionMiss` / `StaleCmd`): 54036f8 (issue #242) had already
made `BackoffType::equalJitter()` return `true` for every type, so the
deterministic 2, 4, 8, ... ms schedule the audit describes no longer existed,
and `BackoffTest` already asserted both the `[expo/2, expo]` range and
non-constant values for all types. The #296 change adds only a
NotLeader-specific pin and this note; no production code changed. Close such
an audit import as a duplicate instead of re-implementing the jitter.

The same happened to issue #320 (audit SEC-17, "pass the configured metrics
instance through `RawKvClient::create()`"): 6911928 (#368) had already added
`metrics: $bundle->metrics` to both `create()` methods and the region cache,
retry executors and transactions. The acceptance criterion still open was the
behavioural regression test — `getMetrics()` returning the injected instance
proves the client property but not that the collaborators and the transport
received the backend: a `GrpcClient` or resolver built with `NoOpMetrics`
still passes the identity assertions while every counter goes nowhere.
`MetricsWiringTest` drives one operation through each factory with
`allowInsecure: false`, which fails closed in `getChannel()` right after
`rpcStarted()`, and asserts the transport's `rpcStarted()` / `rpcCompleted()`
for both factories plus the client-side `regionCacheMiss` on the RawKV path.

The same premise expiry closed issue #259 (audit REG-28, "duplicated
`getAllStores()` docblock"): 0c50f7e added two identical
`/** @return Store[] */` blocks above `PdClient::getAllStores()`, and 6c7cbf2
(PR #612, issue #234, the PD `ResponseHeader.error` rewrite) deleted the first
block while it was already editing that docblock. Current `master` therefore has one block
and `phpcs` reports nothing, so no source or test change is needed;
`git log -S '@return Store[]' -- src/Client/Connection/PdClient.php` shows both
the introduction and the removal. A duplicate docblock of the same shape still
sits above `ApiV2GrpcClient::call()`
(`src/Client/Grpc/ApiV2GrpcClient.php:57-66`, added by a1415aa0) — a separate
finding, not part of this issue.

The same premise expiry closed issue #227 (audit TXN-22, "the `priority`
option is never written to the request `Context`"): the audit's line
references are stale. `TxnKvClient::begin()` has read `options['priority']`
since the option was introduced in 7404768 and passed it to `Transaction`;
`TwoPhaseCommitter` has received it since it was split out of `Transaction`
in 32f8948 (#173). The write path has set `Context.priority` since #441
(`fc3c7c1`); the read path followed in #336 (`739b1c1`), which added the
`priority` argument to `RegionContextFactory::fromRegionInfo()` and
`resolveTarget()` and made `TxnReader` pass it at all three read
context-building call sites. `begin(['priority' => 2])` therefore reaches
`KvGet`, `KvBatchGet`, `KvScan`, `KvPrewrite`, `KvCommit`,
`KvPessimisticLock`, `TxnHeartBeat` and both rollback RPCs; the
lock-resolution RPCs stay Normal by design, because they resolve other
transactions' locks. Pinned by
`TransactionTest::testPriorityIsCarriedOnGetPrewriteAndCommitContexts()`,
`::testPriorityIsCarriedOnBatchGetAndScanContexts()`,
`::testPriorityIsCarriedOnPessimisticLockContext()`,
`::testPriorityIsCarriedOnRollbackContexts()` and
`TxnKvClientTest::testBeginWithPriorityReachesTheRpcContext()`, so no source
or test change is needed. The user-facing behaviour is documented in
`docs/configuration.md#transaction-priority-txnkv`.

## A stray Markdown fence can become a legitimate closer — render the file before deleting it

Issue #381 (DOC-15) reported an orphan closing fence after the TLS "manual
construction" note in `docs/configuration.md`, which made everything from
`## Logging` to the end render as code. By the time the issue was picked the
premise had expired: c3af3eb (#304/#524) replaced that note with a paragraph
and a PHP example whose closing fence *was* the orphan, so the file has been
balanced since 2026-09-09 and renders correctly.
`tests/Unit/Docs/AtomicModeDocumentationGuardTest.php` already fails on an
unterminated fence in every `docs/**/*.md` file and in `README.md`, so the
acceptance criteria need no new guard. Lesson: `git log -S '<quoted phrase>'
-- <file>` and render the file (or compare the `^#` lines with the parsed
heading count) before deleting a fence an audit issue quotes — a later feature
can turn a stray fence into a legitimate closer.

## Equal-jitter randomness can collapse the separating boundary in budget assertions — assert `<=` over more iterations, never strict `<`

`Backoff::exponential()` with equal jitter returns `half + random_int(0, half)`
(inclusive), so a ServerBusy sleep is `1000–2000 ms` **inclusive of both ends**.
When a test distinguishes "fresh budget" (one sleep: 1000–2000) from
"carried-over budget" (sum of N sleeps: 2000–4000) via a threshold, the ranges
touch at exactly 2000 ms — a strict `<2000` assertion flakes whenever all
jitter draws are maximal (~1/1001 per draw, `random_int` is inclusive and not
mockable; `RetryExecutor` is `final readonly`, so it can't be subclassed
either). The robust pattern (used in `RetryExecutorTest::
testServerBusyBudgetResetsPerExecuteCall` for issue #243): assert
`assertLessThanOrEqual(2000)` across **three** sequential `execute()` calls —
a fresh budget can never exceed 2000 (zero false failures), while a
carried-over budget exceeds it unless *every* draw is maximal (~1e-9 false
passes, vanishing with more iterations). General rule: with inclusive random
ranges, prefer `<=` at the shared boundary plus more samples over a strict
inequality that can reject a legal value. Bonus: these tests never actually
sleep, because `RetryExecutor` checks the budget **before** `usleep()`
(issue #237) — an over-budget ServerBusy error throws without sleeping, so
budget-exhaustion tests are fast.

## An unresolvable key fails the whole call — do not "handle" the exception by writing the rest

This section used to be "`ingest()` silently drops keys that cannot be resolved
to a region" and it is obsolete since #187: every region-grouping loop now
fails closed through one accessor, `RegionGrouper::resolvedRegion()`, and
`batchPut()`/`batchDelete()`/`ingest()` throw a `TiKvException` naming the
redacted key rather than returning `void` with a subset written.
`batchGet()` no longer substitutes `null` for such a key either, so a
`null` in its result map once more means "the key is absent" and nothing else.

The trap when this throws: catching `TiKvException` and re-running with the
keys you believe are routable is a data-loss bug, not a workaround. The
resolver is the component that decided the key has no region, and a miss is
either a bug or a PD inconsistency — the same class of condition that made the
key unroutable in the first place is usually still true. There is no
per-key fallback on purpose: `batchResolveRegions()` already fails closed, so
a fallback would only convert one clear error into extra PD round trips that
end in the same error (and it would mask the half-open-`ScanRegions` window bug
that #244 fixed). Log the redacted key, report the failure, and let the caller
decide — do not re-derive routability in application code. `TwoPhaseCommitter`
is not affected: it groups through `RegionGrouper`, so it has failed closed
since #244.

Separately, `ingest()` retries each region group through the retry executor
(issue #197), but the import is not atomic across regions: a permanent failure
aborts the remaining groups, reports the applied region IDs through
`IngestPartialFailureException`, and the `finally` still switches all stores
back to normal mode. A killed process leaves the cluster in import mode — see
the [DOC-24] section in `docs/operations.md`.

## Doc enum/const lists drift — regenerate them from code, never hand-write

Hand-written doc lists of enum cases drift: the docs described invented
`BackoffType::Fast/Medium/Slow` cases while the real enum has its own,
growing case list (issue #375). When documenting an enum or constant table,
copy the cases and values straight from the source file (`baseMs()` /
`capMs()` values) and link to the file as the source of truth, rather than
paraphrasing. Related trap: `docs/configuration.md`'s custom-classifier
example used to return a non-existent `BackoffType::Custom` case and to
reference a `classifyError()` hook on `RawKvClient`; issue #719 replaced it
with a working `options['retryClassifier']` example. Doc examples must match
the real class signatures (`classifyError()` lives on `ErrorClassifier`, not
`RawKvClient`), and a `create()` snippet must pass the options array through
the named `options:` argument — the second positional parameter is the
logger.

## PHPUnit mock `willReturnCallback` closures on PHP 8.5 must use explicit `use` — implicit capture yields null

A callback passed to `willReturnCallback()` that relies on implicit
(auto-bound) variable capture can read captured variables as `null` on
PHP 8.5 with PHPUnit 11.5.56: `match ($method) { 'KvPrewrite' => $resp, … }`
silently returned `null` and surfaced as a baffling
"Return value must be of type object, null returned" TypeError pointing into
`ReturnCallback.php`, with the real value (`$resp`) non-null at the call
site. Explicit `use ($resp)` (by value) or `use (&$queue, &$index)` (by
reference) behaves correctly. Every existing test in this repo already
passes captured variables explicitly — keep that style; found while writing
the #419 one-phase/async-commit tests (see `OnePhaseAsyncCommitTest`).

## A constant named "capacity" used as a shift amount shifts away the whole timestamp — name bit counts explicitly

Adding the #420 batch TSO handout, `($physical << self::LOGICAL_CAPACITY)` with
`LOGICAL_CAPACITY = 1 << 18` shifted by **262144** bits instead of 18, silently
zeroing the physical part (`1715000000000 << 262144 === 0`) — and the whole
existing composed-timestamp test suite failed at once, which is the only reason
it was caught. Rule: constants feeding `<<`/`>>` must be named `*_SHIFT` (bit
count) or `*_CAPACITY` (value used with `&`/`+`), never interchangeably; when a
constant is used as a shift amount, prefer an arithmetic identity the tests
can check (`base = physical * capacity + logical` would have been shift-free).
A failed-by-zero composition looks like "PD returned physical=0" — hard to
attribute to the constant, easy to blame the mock.

## TSO batching / low-res cache semantics (#420)

Facts fixed by the implementation, worth not re-deriving:

- A `TsoResponse` grant of $count timestamps hands out as consecutive
  integers `base - ($count - 1) … base`, **not** `base … base + $count - 1`:
  PD's response timestamp is the *highest* of the granted range
  (client-rust's `allocate_timestamps`), so the oracle walks backwards by
  `$count - 1`. Plain integer arithmetic wraps the 18-bit logical counter
  into the next physical millisecond correctly (no manual wrap logic
  needed). PD may grant *fewer* than requested — never hand out beyond
  the grant (`TsoResponse.count`), and a missing count (0) is treated as
  a single-timestamp grant with a warning.
- `getLowResolutionTimestamp()` must treat a **negative clock age** as
  stale: a backwards clock jump otherwise serves a timestamp that is
  already older than the bound (the `ageMs >= 0` guard). `0` staleness
  only ever reuses a timestamp fetched in the same millisecond.
- `TimestampOracle` dropped `final readonly` → `final` because the
  low-res cache lazily mutates state; readonly properties cannot be
  reassigned after construction. Cache-carrying services can't be
  `readonly` classes.

## BatchPartialFailureException's array keys are call indices; use getFailedRegionIds() for region IDs

`BatchPartialFailureException::getRegionErrors()` is keyed by an internal
fan-out call index, not a region ID or a user key (`RawKvBatch` groups keys
per region and splits each region into ≤512-key/16 KB sub-batches before
dispatch, so the number of calls is larger than the region count). Since
issue #285 the exception also carries a `BatchCallId` per call:
`getFailedRegionIds()` returns the real TiKV region IDs (unique, ascending,
ready for `pd-ctl` and cluster metrics) and `getFailedCallIds()` maps each
failed call index to `{regionId, subBatchIndex}`, so several sub-batches of
one region are distinguishable and identifiers never collide. There is still
no public mapping from a failed call back to the user keys it contained: for
idempotent work retry the whole batch; for non-idempotent work re-read and
recompute, or use a transaction. (Documented in docs/operations.md, issue
#393; `BatchDeadlineExceededException` carries the same real region IDs under
`getContext()['dispatchedRegionIds']` / `['pendingRegionIds']`.)

## Capturing gRPC requests in a helper-scoped PHPUnit mock callback — closure must take `$requests` by reference

When a test helper builds the mocked `GrpcClientInterface` and returns the
captured requests array, two PHP semantics bite: destructuring `[$txn,
$requests] = helper()` copies the array at destructure time (before the RPCs
happen, so the copy is empty), and arrow functions (`fn () => $requests`)
capture by value. Return `[$txn, static function () use (&$requests): array {
return $requests; }]` and call the getter after the operation
(used in `CommitPrewriteKeyCoverageTest`, issue #329).

## Tests pinning a not-yet-merged contract — a temporary guard, now removed

When an audit issue's tests assert behavior another (open) PR implements, CI
must stay green without weakening the pin: probe the contract at runtime (call
the resolver with an unresolvable key; if it doesn't throw, the fix is absent)
and `trigger_error(..., E_USER_WARNING)` with a message naming the blocking PR
(NOT `markTestSkipped()`: the `unit-tests` CI job runs with
`--fail-on-skipped`, so a skip breaks the build; PHPUnit 11 has no add-warning
API, and an `E_USER_WARNING` during a test is recorded as a non-failing warning
that still names the pending contract). Verify once by temporarily replacing the
warning-early-return with `self::fail()`: the tests then fail against master if
the guard is removed.

This pattern was used by #329 to pin the fail-closed contract of then-unmerged
#244/PR #531. That contract has since merged and #682 replaced both probes with
a direct `expectException(TiKvException::class)` assertion, so no such guard
remains in the suite. The technique is still the fallback for a future
cross-PR pin, but delete it once the dependency merges rather than leaving a
dead branch behind.

## RawKvBatch dispatches through `callAsync()` — tests use a dead endpoint, not a dead channel (issue #273)

`RawKvBatch::execute*ForRegionAsync()` used to build `\Grpc\Call` on
`getChannel()` itself, so its calls were never counted as in-flight and an LRU
eviction could close the channel under them (#278). They now call
`GrpcClientInterface::callAsync()` only; `getChannel()` is not used by the
batch fan-out any more. `GrpcFuture` is `final`, so a mocked `callAsync()`
cannot return a double: tests that need a real future against a dead
endpoint use `Tests\Unit\Support\DeadEndpointGrpcFuture::callback()` as the
`willReturnCallback()` of `callAsync` (needs ext-grpc, so they stay in the
`Grpc` suite). A response-borne region error still cannot be delivered
end-to-end through `batchGet()` in unit tests. The current coverage:
`CheckedGrpcFutureRetryableDispatchTest` pins the retry/invalidate/
switchLeader/terminal behaviour with synthetic `fromCallable()` futures, and
`RawKvBatchTest::testBatch*WithRetryReResolvesRegionOnEveryAttempt` reaches
the real `RawKvBatch` dispatch path by invoking the private `*WithRetry`
methods via reflection against a dead `127.0.0.1:1` endpoint, asserting
`pdClient->getRegion` and `grpc->callAsync` are each called exactly twice
with `maxAttempts: 2`.

## Several legacy RawKvBatchTest TTL tests dispatch nothing (silently before #187)

`testBatchPutWithIntTtl` and friends mock `getByKey` but **not**
`scanRegions`, so every key the stub declines is left unresolved,
`regionCalls` is empty, `executeParallel([])` returns
immediately and the test passes without a single RPC. (Since #187 this no
longer fails silently — the resolver throws `TiKvException: PD could not
resolve the region for key …` — so the symptom today is a *failing* test, and
this entry records the historical shape.) Make one of the two answer for the
batch's keys: since #288 the cache alone is enough — stub `getByKey()` to
return the test region, and the scan is only consulted for what the cache
declines. If you instead want the PD path exercised, stub
`$this->pdClient->method('scanRegions')->willReturn([$this->defaultRegion()])`
as well, and note that a dispatch also needs
`$this->pdClient->method('getStore')->willReturn($this->defaultStore())`
(missing getStore makes dispatch fail early with "Store 1 not found in PD"
before `callAsync()` is reached).

## Unit tests can silently pass because batch grouping dropped every key — check for a missing scanRegions mock

Before #244, `batchResolveRegions()`/`RegionGrouper` silently skipped keys with no region, so a
unit test for a pessimistic commit/rollback/batch path could pass while **every** key was dropped
before any RPC was sent — the mock gRPC client was never called and no assertion noticed. Four
`TransactionTest` tests were in exactly that state: they never mocked
`PdClientInterface::scanRegions()`, and the "success" they asserted came from the silent-drop
path. Now that the resolver fails closed (#244/#187), an unresolvable key surfaces as
`TiKvException: PD could not resolve the region for key ...` — fix the test by making the cache
or `scanRegions` answer for all batch keys, not by weakening the contract. Since #288 there are
two ways to make it answer, and which one the test needs is a real design choice: stub
`regionCache->getByKey()` (or a `StubRegionCache`) and the batch is served with **no** PD call at
all, which is what a warm client does; stub `pdClient->scanRegions()` and only the keys the cache
declines are scanned. When writing a new batch-path test, assert the gRPC mock actually received
the request (call-count expectation), otherwise a silently-dropped key set remains invisible.

## PD `scanRegions(start, end)` is half-open — the maximum batch key needs an appended `\x00`

`PdClientInterface::scanRegions($start, $end)` stops before the first region whose `startKey >= $end`.
Passing a batch's maximum key verbatim as `$end` therefore excludes the region that begins exactly
at that key, and `findRegionForKey()` returns null for it — the classic boundary off-by-one fixed in
#244 by using `$maxKey . "\x00"` as the upper bound (smallest string strictly greater than `$maxKey`).
Any new caller of `scanRegions()` used for batch resolution must remember this; client-go resolves the
last key inclusively for the same reason. Note `TxnReader::scan()` is different: there `$endKey` is the
scan range's exclusive end by definition, and `RegionRangeClipper` handles the clipping.
Since #288 the bound is computed per **run of cache misses**
(`batchResolveRegions()` groups the keys the region cache cannot answer and
scans each run's `[firstKey, successor(lastKey))` envelope), and a run is as
often a single key — whose window collapses to the degenerate `[k, k."\x00")`.
The successor is therefore never optional on the miss path, and a warm cache
must not be allowed to hide its absence: the unit vector
(`testMissPathKeepsTheSuccessorWindowEvenWithAPartiallyWarmCache()`) warms only
the region *below* the boundary, and #188's E2E vector reads back through
freshly created, **cold** clients, one per read, because its own `batchPut()`
now warms the cache for every key of the batch and whichever read ran first
would warm it for the other one.
## Byte order for TiKV key ordering — never PHP's default `sort()` or loose `<`/`>=`

TiKV orders keys bytewise, but PHP's default `sort()` (`SORT_REGULAR`) compares
numeric strings numerically (`sort(["b","a","10","9"])` → `["9","10","a","b"]`)
and the loose `<` / `>=` operators do the same. Any place the client orders,
filters or clips key ranges must use `CrazyGoat\TiKV\Client\Util\KeyOrder`
(`cmp`/`lt`/`lte`/`gt`/`gte`/`eq`/`inRange`/`successor`, one comparison seam for
all of them) or, for a plain list, `sort($keys, SORT_STRING)`
(issue #331 fixed `TxnReader::finalizeScanResults()`: the merged scan output
sorted with plain `sort()` and the write-set in-range filter used `>=` / `<`;
both silently broke `scan()` pagination on the last returned key for numeric
keys). Every existing ordering helper already goes through `KeyOrder`
(`RegionRangeClipper` among them), and a PHPStan rule
(`KeyOrderComparisonRule`, identifier `tikv.keyOrder.relationOnStrings`) reports
any `<`/`<=`/`>`/`>=` between two key-like strings that bypasses it — see the
decision in [decisions.md](decisions.md#all-key-ordering-goes-through-clientutilkeyorder-enforced-by-a-phpstan-rule-issue-186).
Watch for the inverse bug when writing tests: a scan *range*
that is only valid numerically (`['9', '11')`) is invalid bytewise — `9` >
`11` — and `RegionRangeClipper` drops it, returning nothing; use ranges like
`['2', '3')` with key `19` to exercise "in range numerically, out bytewise".
A new key-ordering bug report starts in `tests/Unit/Support/BinaryKeyVectors.php`
(one shared fixture of the discriminating layouts, pairs and probe keys, plus the
`strcmp` reference) and `tests/Unit/Util/KeyOrderDifferentialTest.php` (the
cross-implementation differential: `KeyOrder`, `RegionCache::getByKey()`,
`RegionRangeClipper` and `ScanIterator` all measured against that reference, the
clipper through its no-gap/no-overlap tiling property) — add the boundary there and
every component is measured against it at once, rather than writing a new site-local
layout (issue #180). `RegionResolver` and `RawKvBatch::keyInRegion()` are *not* in
that sweep: both reduce to `KeyOrder::inRange()` / `batchResolveRegions()` over the
whole-layout sweep, and both already have site-pinned tests, so a differential
against them duplicated coverage without adding a detection.
Note also that `Transaction::__destruct()` fires a `KvBatchRollback` via the
gRPC mock when a test leaves a non-empty write set — `expects($this->once())`
on `call()` then fails with "called 2 times"; use `method()` without an
invocation count or expect one extra rollback call.
## Stubbing rollback tests: batchResolveRegions() reads the region cache first and throws on an unresolvable key since #187

When a `TransactionTest` mock stubs `regionCache->getByKey()` but NOT
`pdClient->scanRegions()`, `TwoPhaseCommitter::batchRollback()` /
`pessimisticRollbackAll()` group the write-set keys into **zero** regions:
`RegionResolver::batchResolveRegions()` calls `pdClient->scanRegions()` for
every key the cache cannot answer (a PHPUnit array-typed mock returns `[]`),
the keys stay unresolved, `RetryExecutor::execute()` never runs, no
`KvBatchRollback`/`KVPessimisticRollback` RPC is issued, and `rollback()`
returns `RolledBack` having done nothing — the test "passes" its status
assertion and fails only on the RPC-count assertion (issue #333 debugging).
**The rule changed with #288**: the resolver reads the cache first, so a
`getByKey()` stub that covers the batch's keys is now *sufficient* and
`scanRegions()` is only needed for the keys the cache declines. Since #187 the
failure is no longer silent either — it surfaces as `TiKvException: PD could
not resolve the region for key ...`. So: stub `getByKey()` for the keys the
test wants served from the cache, and `scanRegions()` for the rest.

Also: `LockResolver::resolveLock()` on a `CheckTxnStatusResponse` with
`commitVersion=0` runs CheckTxnStatus **twice** (it re-checks after the
lock-TTL wait, even with `lockTtl=0` and no actual sleep) before issuing
`KvResolveLock` — assert the full method sequence, not a single
CheckTxnStatus.

## `willReturnOnConsecutiveCalls()` on `getByKey()` is a bet on how many cache lookups the code performs (#288)

Four `TransactionTest` tests modelled the region cache as
`->method('getByKey')->willReturnOnConsecutiveCalls($stale, $stale, null,
$fresh, $fresh)` with a comment enumerating which call was which. That is not
a cache, it is a *call log*: it survives only while the number and order of
`getByKey()` calls is frozen. #288 broke all four the moment
`batchResolveRegions()` started reading the cache for every key before
contacting PD — the sequence ran out and the tests died with
`NoMoreReturnValuesConfiguredException` (and a test whose sequence happens to
be long enough keeps passing while describing a cache state the client never
had). #293 hit the same trap with `RawKvScannerTest`'s
`getRegionsInRange` sequences and answered it by adding a method to the
interface so the old tests' default answers stayed the same; #288 instead
replaced the call log with a state machine:
`tests/Unit/Support/StubRegionCache.php` is a stateful in-memory
`RegionCacheInterface` whose `getByKey()` answers from the regions the client
actually `put()` and which applies the client's own `invalidate()` and
`switchLeader()`, so the test states "the cache starts out holding the stale
region" instead of "lookups 1 and 2 answer stale and lookup 3 misses". Wire
it behind the mock when the test also wants call counts
(`->expects($this->once())->method('switchLeader')->willReturnCallback($cache->switchLeader(...))`).
Generalisation: when a test's comment has to explain *which call* answers
*what*, the mock is modelling an implementation detail — model the state.

## Bounding a fan-out: reuse executeParallelCapped() before building a new windowed executor

Issue #264 asked for a windowed dispatch loop inside `BatchAsyncExecutor`, but the
`executeParallelCapped()` windowed executor already existed since #295 — the actual gap was
that `RawKvBatch` (batchGet/batchPut/batchDelete) still called the unbounded
`executeParallel()` and was never wired to `RawKvClient`'s `options['maxConcurrency']`
(the #295 option covered only range ops/SstIngestor). Lesson: before implementing an
executor-level mechanism from an audit issue, grep for existing capped paths — wiring a
stray call site to the existing knob is the whole fix. When an audit issue also asks for
"reject batches above a documented key-count maximum", that is a separate, breaking API
decision (needs a chosen cap + semver note) — do not silently fold it into a concurrency fix.

Testing the cap through `RawKvBatch` (Grpc suite only — the wire path needs a real
`GrpcFuture`, which is `final`, so no ext-grpc = no test): mock `callAsync()` with
`DeadEndpointGrpcFuture::callback()` to count dispatches against a dead
endpoint (`127.0.0.1:1`); the sends succeed, the waits fail, and the test asserts the
peak in-flight count equals the window size while expecting
`BatchPartialFailureException` (which also proves partial-failure semantics survive
windowing). See `tests/Unit/RawKv/RawKvBatchConcurrencyCapTest.php`.
## Rector's PrivatizeFinalClassMethodRector also demotes private static test helpers to instance methods

While adding a private `static` helper to `ConnectionFactoryTest` (#304),
rector's dry run demanded `private function` (non-static) and
`$this->helper()` call sites — `PrivatizeFinalClassMethodRector` treats
private static methods in final classes as removable indirection. Match the
existing test-helper style (instance methods) instead of fighting rector.
Also remember `composer lint` = php-cs-fixer + phpstan + rector dry-run: a lint
failure in a test file can come from rector, not phpcs/phpstan.

## Pooling TSO timestamps: keep the low-res path off the pool, and bound the pool by our own clock (#292)

Issue #292 added a per-client timestamp pool to `TimestampOracle::getTimestamp()`
(one `Tso` request with `count = poolSize`, default 64, served consecutively).
Design points that are easy to get wrong on a later refactor:

- **Separate the raw request from the pool.** `getTimestampBatch()` (public)
  and `getLowResolutionTimestamp()` must not share the pooled stream: an
  explicit batch advances PD *beyond* the pooled range, so a later pooled
  value could be lower than one already returned (ordering break), and the
  low-res contract is a *fresh* fetch. The implementation therefore has a
  private pool-unaware `requestTimestampRange()`; `getTimestampBatch()`
  resets the pool then calls it, `getLowResolutionTimestamp()` calls it
  directly (so its existing "fresh fetch" tests still pass), and only
  `refillPool()` stores into the pool.
- **Bound the pool by the injected wall clock, not by the TSO physical.**
  A `now - poolFetchedAtMs > poolMaxAgeMs` (default 5 ms) check discards a
  pool that outlived its physical window; a *negative* age (clock jump
  backwards) is treated as uncertain and refills. Comparing the pooled
  `physical` against local `microtime()` instead would make pooling
  unusable under PD/local clock skew (PD is routinely ahead), so the age
  is measured locally from fetch time.
- **Fork guard = PID.** PHP-FPM is process-per-request, but a `pcntl_fork`
  child would otherwise inherit the pool and hand out timestamps the parent
  already used; the pool records `getmypid()` and is dropped when it changes.
- **Monotonic across refills is PD's job, not ours.** Each refill asks PD
  for a fresh grant at the front of the physical window; PD never
  re-allocates a value, so the new range starts above the last handed-out
  timestamp. Do not "fix" the sequence locally (e.g. `max(ts, last+1)`) —
  that would fabricate a timestamp outside PD's grant, exactly what the
  fail-closed rule forbids.

Test seam: `TimestampOracle`'s constructor takes optional `$poolSize`,
`$poolMaxAgeMs`, `$clock` and `$pid` closures; unit tests inject a mutable
`$pid`/`$clock` to prove the pool is discarded on fork/age change without
`pcntl_fork` or real sleeping. The `TransactionTest` spy for the `#292`
acceptance criterion counts `PdClientInterface::getTimestamp()` calls (not
`Tso` RPCs) so it pins the caller contract independently of the pool.

## Adding a method to `RegionCacheInterface` is how you keep old scan tests passing (#293)

The #293 fix makes `RawKvScanner` resolve a scan's region chain from the
region cache instead of calling `pdClient->scanRegions()` per page. The
tempting implementation — walk the chain with the existing
`RegionCacheInterface::getByKey()` — breaks the retry tests in
`RawKvScannerTest`, which pin exact `getByKey` call sequences with
`willReturnOnConsecutiveCalls($pre, $pre, null, null)`: an extra cache lookup
during enumeration shifts the sequence and the test fails. Adding
`getRegionsInRange(string $startKey, string $endKey): array` to the
interface solves both problems at once: PHPUnit's auto-generated mock
returns `[]` for an array-returning method, so every existing test's
`resolveScanRegions()` takes the PD fallback and behaves exactly as before,
while a real `RegionCache` (used by the new spy test) serves the chain
locally. The trade-off is a BC break for third-party cache implementations
(pre-1.0, noted in the CHANGELOG); the alternative was an
`instanceof`-checked sub-interface, rejected as more machinery for the same
effect.

`RegionCache::getRegionsInRange()` must return `[]` — not a partial prefix —
the moment the chain does not reach `$endKey` (gap, expired entry, or a
non-advancing end key), otherwise a caller would silently scan only part of
the requested range. Consequently the *first* page of a cold scan still
costs one `ScanRegions` (which caches every region in the range), and only
later pages are free. The unbounded fan-out (`scan(..., limit: 0)` over
multiple regions) routes through `BatchAsyncExecutor` with
`sendSubRangeScanAsync()`; that path does **not** run
`RegionErrorHandler::check()` (the send is awaited outside the per-region
retry loop), so the implementation inspects `getRegionError()` and falls
back to the sequential retrying loop on any error — reads are idempotent, so
discarding the partial page is safe.

## `executeScanForRegion()`'s `$limit <= 0` sentinel means "unbounded" — continuation callers must pass the real budget (#293)

`RawKvScanner::executeScanForRegion()` only calls
`RawScanRequest::setLimit()` when `$pending > 0`; a `0`/negative `$limit`
therefore omits the field and TiKV runs an *unbounded* scan of the whole
region. The fan-out's split-after-enumeration continuation used to call it
with `0`, so a bounded page could read the entire remainder over the wire
before `array_slice()` trimmed it. Any internal caller that already knows
the remaining page budget must pass it (and skip the call entirely when it
is `<= 0`); reserve `0` for a genuinely unbounded request. The same applies
to the batchScan waiter, which passes `$remaining` into the region-error
fallback.

## PHP arrow functions capture by value once — a `fn() => array_shift($seq)` stub replays the first element

An arrow function (`fn () => ...`) captures surrounding variables **by
value at definition time**, and mutations to those captured copies do not
persist between invocations. A sequence-mock such as
`$grpc->method('callAsync')->willReturnCallback(fn () => $this->okFuture(array_shift($responses)))`
therefore shifts the *same* original array on every call and returns the
first response every time — the test silently mis-modelled the sequence
(observed as `['k1','k1']` instead of `['k1','k2']` in the #293 continuation
test). Use a full closure with `use (&$responses)` for per-call mutable
state, exactly like the pre-existing fan-out tests. (PHPStan then types
`array_shift()` as nullable, so keep a `?? new RawScanResponse()` default.)

## The unbounded scan fan-out is windowed, and the batchScan sub-response region error is now guarded (#293)

`scanSegmentsInParallel()` processes regions in windows of at most
`options['maxConcurrency']` (default 16), dispatching each window with the
*remaining* page budget, trimming in region order, and stopping as soon as
the budget is spent. This bounds peak memory at `maxConcurrency × limit`
rows instead of the region count × limit; the previous implementation built
one callable per region (each with the full limit) and only trimmed after
`BatchAsyncExecutor` had awaited every window. Any non-final region that
shrinks after enumeration now falls back to the sequential retrying path
instead of dropping `[freshEnd, segmentEnd)`, and the `batchScan()` waiter
inspects `getRegionError()` on each sub-response and re-runs that sub-range
through `executeScanForRegion()` (the concurrent send is awaited outside the
per-range retry loop, so a region error there is neither retried nor
invalidated otherwise).

## `RawBatchScan` returns a flat kv list — per-range grouping needs disjoint ranges (#433)

`kvrpcpb.RawBatchScanResponse` carries only `region_error` and a flat `kvs`
list; unlike the client's `batchScan()` return shape it has no per-range
boundaries. TiKV concatenates each requested range's results in request
order and applies `each_limit` **per region and per range**, so the client
restores the per-range grouping by walking the clipped bounds of each entry
in the per-region request. That walk is unambiguous only when the requested
ranges are pairwise disjoint (the common case); an overlapping pair can
return the same key for both ranges, so `batchScan()` keeps the per-range
`RawScan` path for such a call. The same fallback covers a region error,
transport failure, missing store or an older TiKV that does not implement
`RawBatchScan` (gRPC `UNIMPLEMENTED`): reads are idempotent, so the whole
call is re-run through the retrying per-range path. Because TiKV's
`each_limit` is per region, a range spanning several regions can return up
to `eachLimit` rows from each; the client trims the merged ascending rows to
`eachLimit` before returning. A clipped range with an empty end key
(+infinity) must stay last in a per-region request: TiKV reads an empty end
key on a non-final range as "up to the next range's start". The client
therefore sorts each region's entries by start key.

The fallback starts its own retry budget and receives only the part of
`options['timeout']['batchDeadlineMs']` that the region path did not consume.
The deadline covers region enumeration too (it is checked before every
range's `resolveScanRegions()`), so a cold cache cannot spend an unbounded
number of PD round trips outside the budget. A PD failure during enumeration
is wrapped in `BatchPartialFailureException` — before #433 the enumeration ran
inside the per-range callables and the batch executor produced that type — so
the documented exception surface does not widen. The fallback is a deliberate
deviation from a strict regroup-and-retry: it re-reads every range instead of
regrouping only the failed regions, which is safe because reads are
idempotent.

## TxnKV region lookups must be MCE-encoded (GAP-01)

Validated empirically against TiKV v8.5.5 / PD v8.5.5 (V1 txn cluster) while
implementing issue #415:

1. **PD reports transactional region boundaries in an encoded form.** TiKV /
   PD store txn region boundaries using TiDB's `codec.EncodeBytes` (the
   memory-comparable encoding, MCE). The encoding walks the key in 8-byte
   groups: each full group is followed by marker `0xFF`; the final partial
   group is padded with `0x00` to 8 bytes and followed by marker
   `0xFF - padCount`, where `padCount = 8 - remaining`. The loop runs for
   `idx = 0; idx <= len; idx += 8`, so a key whose length is an exact multiple
   of 8 also gets a trailing all-zero group. Examples:
   `EncodeBytes("") = 0000000000000000f7`,
   `EncodeBytes("\x01\x00") = 0100000000000000f9`,
   `EncodeBytes("mrr") = 6d72720000000000fa`,
   `EncodeBytes("hello") = 68656c6c6f000000fc`.
   Querying `GetRegion(enc(user_key))` with the MCE encoding separates keys
   correctly across a split, while raw user keys misroute: the A/B test wrote
   binary + boundary keys across three regions — the MCE client
   committed/read everything, the raw client failed with
   `Key … is out of [region …]` (KeyNotInRegion-class).
2. **The first implementation used the wrong encoding.** It escaped `0x00` /
   `0xFF` and used a `0x00 0x00` terminator, which is not TiDB's
   `EncodeBytes`. Its `decode` was also lossy: it stopped at the first
   `0x00 0x00` pair inside the MCE bytes, so `0100000000000000f9` decoded to
   `\x01` instead of the true split key `\x01\x00`. That broke multi-region
   `scan()`: TiKV validates the range start against the region's lower bound
   and rejects `\x01` (`InvalidReqRange`, one byte below the bound), while the
   true key `\x01\x00` is accepted. `MemComparableCodec` now implements TiDB
   `EncodeBytes` / `DecodeBytes` faithfully, so `decode` is lossless and a
   decoded boundary is a valid txn scan start key. The GAP-01 E2E test
   (`TxnKvE2ETest::testTxnWorkloadAcrossPreSplitRegions`) drives writes, reads,
   `batchGet()` **and a forward `scan()`** across the split regions. The
   reverse direction is covered by `Transaction::reverseScan()` in
   `TxnKvE2ETest::testReverseScanAcrossPreSplitRegionsWithBufferedWrites`,
   which also asserts read-your-writes for a buffered `set()` / `delete()`.
3. Manual region pre-split for E2E is reliable on v8.5.5 via the raw gRPC
   call `tikvpb.Tikv/SplitRegion` (service string `tikvpb.Tikv`, method
   `SplitRegion`) with a `kvrpcpb.SplitRegionRequest` carrying
   `region_context` (region id + epoch + leader peer), a raw `split_key`
   (`is_raw_kv` defaults to false) and the store address from
   `PdClient::getStore()`. A fresh (empty-volume) V1 cluster reports 5
   pre-created namespace regions (raw keyspace 0 / 1, txn keyspace 0 / 1),
   so "region count" must be counted over the workload key range
   (`scanRegions("\x00", "\x72")`), not over the whole keyspace. Region
   discovery and `SplitRegion` targeting go through the same `Mode::Txn`
   codec as the production client; the `split_key` stays a raw user key.

## Prewrite `KeyError` handling must be exhaustive and fail-closed (TXN-09, issue #214)

`KeyError` is a flat protobuf message whose variant fields are independently
nullable (no `oneof` is involved). TiKV does **not** set at most one variant
field per response: newer releases co-set the compatibility `retryable`
string with `conflict` and with `txn_lock_not_found`, so the profiled
handlers pick exactly one winner through the shared `KeyErrorMapper` precedence tables
(issue #847) instead of re-implementing variant branching. An empty
`KeyError` payload renders as `unknown error during <operation>` via
`KeyErrorDescriber::describe($error, $operation)`. The optional `debug_info` field (100) is a `kvrpcpb.DebugInfo`
message that may accompany it. `getX() !== null` / `getX() !== ''` is how the
variant is identified. (In `kvrpcpb.proto` the only `oneof` is
`CompactError.error`; `CheckTxnStatusResponse.error` is a plain `KeyError`
field.) The
original `TwoPhaseCommitter::handlePrewriteErrors()` checked only `locked`,
`conflict`, `retryable` and `abort`, so a `deadlock` (reachable on pessimistic
prewrite) or `primary_mismatch`/`txn_not_found` payload fell off the end of the
loop and prewrite was treated as successful — `commit()` then ran `KvCommit`
against keys that held no lock. The handler now checks `deadlock` first (→
`DeadlockException` carrying key/hash/lockTs, mirroring the pessimistic-lock
path), maps `already_exist`/`assertion_failed`/`primary_mismatch`/
`txn_not_found`/`commit_ts_too_large` to `TransactionConflictException`, and
**ends each iteration with an unconditional `throw new TiKvException(...)`** —
so a future/unknown variant can never be treated as success. Reuse
`KeyErrorDescriber::describe()` for the fallback message, not
`serializeToJsonString()`: the describer names the variant without emitting the
raw lock key (redaction convention). Variants deliberately left to the
fail-closed fallback today: `commit_ts_expired`, `txn_lock_not_found`. Add a
regression test in `TransactionTest` that records the gRPC method sequence and
asserts `['KvPrewrite']` — no `KvCommit` — for both the deadlock and the
unrecognised-variant cases.

## Raw user keys must not appear in exception messages either — redact and expose via a typed accessor (GRPC-10)

Exception messages are a logging channel: Monolog/Sentry/Bugsnag index
`$e->getMessage()`, uncaught-exception handlers write it to stderr, and
framework error pages render it. So the same rule that already applied to
`LoggerInterface` contexts applies to every thrown message. Issue #269 found
four sites that redacted for the log but interpolated the raw key into the
exception thrown immediately afterwards (`RetryExecutor`'s attempt-cap and
deadline messages, `RegionErrorHandler`'s two per-pair messages). Always pass
keys through `KeyRedactor::redact()` in messages, and when code genuinely
needs the raw key, add a typed accessor on the exception instead of embedding
it in the message (`RetryBudgetExhaustedException::getRawKey()`) — callers
must never parse keys out of `getMessage()`. A guard test
(`tests/Unit/Security/ExceptionMessageRedactionGuardTest.php`) tokenises
`src/Client` and fails any `sprintf()` call whose format string carries a
key-bearing message (`for key`) but whose arguments lack a
redaction invocation (`KeyRedactor::redact()` or `redactKey()`), so the
pattern cannot silently return.

## `KeyRedactor::redact()` output is unquoted for non-empty keys — pass it to an unquoted `%s`, and anchor key-redaction guards to the `sprintf()` argument list

Two lessons from the #269 (GRPC-10) review, updated for the keyed-hash format
of #309 (SEC-06):

1. **Do not quote the redacted value a second time.** `KeyRedactor::redact()`
   returns `#<16 hex chars> (<n> bytes)` for a non-empty key
   (`#3c469e9d6c5875d3 (5 bytes)`) and `"" (0 bytes)` for an empty one. A
   template that quotes the placeholder (`for key "%s"`) renders
   `... for key "#3c469e9d6c5875d3 (5 bytes)"`; pass the redacted value to an
   *unquoted* `%s` (`for key %s`). Do not change `KeyRedactor`'s own output —
   log contexts store the value unwrapped and depend on the current shape.
   The user-facing description of the whole redaction contract (the keyed-hash
   format, the process-scoped salt, the places the redactor is applied, the
   one-shot `setRedactor()`/`setSalt()` setters and the fact that values are
   never logged at all) lives in
   [`configuration.md`](../configuration.md#log-redaction) (#400, #309).
2. **Guard tests must scan the `sprintf()` argument list, not raw text.** The
   first cut matched the raw form with a text regex keyed off a positional
   bare `$key`; it stayed green only because the raw key was passed as the
   named `rawKey: $key` argument, and a legal refactor to positional
   constructor arguments would have made it fail on the *correctly redacted*
   code. The final guard tokenises the file, locates each `sprintf()` call,
   and requires a redaction token (`KeyRedactor::redact()` or `redactKey()`)
inside that call, which is
   immune to quoting and to unrelated `$key` arguments on adjacent
   constructors. Any future source-scanning guard should follow the same
   "inspect the call, not the file text" rule.

The 16-byte salt floor added in #810 is a **length** check, not an entropy
guarantee: `setSalt()` rejects a shorter value, but a low-entropy 16-byte
string is still guessable. Use `KeyRedactor::generateSalt()` (32 random bytes
as 64 hex characters) or another high-entropy secret.

## The pessimistic-lock error loop is also exhaustive/fail-closed (TXN-25, issue #454)

`TwoPhaseCommitter::pessimisticLockBatch()` is the second `KeyError`
consumer (after `handlePrewriteErrors()`, TXN-09/#214) that must never treat
an unrecognised variant as success. It checked only `deadlock` (throw),
`locked` (resolve + set `$needRetry`) and `conflict` (throw), so
`retryable`, `abort`, `already_exist`, `assertion_failed`,
`primary_mismatch`, `txn_not_found`, `commit_ts_expired`,
`txn_lock_not_found` fell off the end of the per-region loop with
`$needRetry` still `false`; the post-loop guard then saw no region error and
`break`-ed, and `commit()` prewrote keys whose pessimistic lock was never
acquired. The fix mirrors #214: `retryable`/`abort` raise
`TransactionConflictException`, every other variant raises a base
`TiKvException` built with `KeyErrorDescriber::describe()`, and the throw
happens before the do-while condition so it escapes the retry loop instead
of being converted to `LockWaitTimeoutException`. Note the deliberate
asymmetry: `handleRollbackError()` maps `retryable` to `TxnRetryableException`
(a rollback can restart the whole txn), while the lock/prewrite paths map it
to `TransactionConflictException` — match the path, not the variant name.
The regression tests live in `TransactionTest` and use the shared
`stubPessimisticLockError()` helper (records the gRPC method sequence and
asserts `['KvPessimisticLock']`, i.e. no `KvPrewrite`/`KvCommit`); there is
also a first-variant-wins test for multi-error responses.

## Range-op retries: dispatch-phase re-resolve (#190) and response-borne retry (#566)

`RawKvRangeOps::deleteRange()/checksum()` fan their per-region sends out
through `callAsync()`. Since #190 the retry closure re-resolves
`getRegionInfo($startKey)` on every attempt, which covers errors raised during
*dispatch* (`callAsync()` itself or store-address resolution): the first
`callAsync()` throws a retryable `TiKvException('StaleCommand')`, the retry
re-resolves and sends to the new leader, and the test records the target
address of each attempt — e.g. `['tikv1:20160', 'tikv2:20160']` — with
`regionCache->getByKey()` stubbed
`willReturnOnConsecutiveCalls($stale, $stale, null)` so the retry models the
invalidation lookup before going to PD. No `\Grpc\Call` / resolved-future
machinery is required, so the test stays in the `Unit` suite under `php -n`.

Before #566 that dispatch-phase harness was the whole story: the wait happened
later inside `BatchAsyncExecutor`, outside `RetryExecutor::execute()`, so a
region error carried on the response surfaced at wait time and was not retried
per region at all (the documented #295 fan-out trade-off). Issue #566 moved
both wrappers onto `CheckedGrpcFuture::fromRetryableDispatch()` (the #183
pattern): the first attempt is still dispatched eagerly, so the #295 fan-out is
unchanged, while the wait phase runs the whole dispatch+await cycle under the
operation-scoped retry executor (`beginOperation()`, #223) and re-resolves the
region on every attempt. Response-borne coverage now lives in
`RawKvRangeOpsRetryTest`
(`testDeleteRangeRetriesResponseBorneNotLeaderAndSucceeds`,
`testChecksumRetriesResponseBorneEpochNotMatchAndSucceeds`); the
dispatch-phase harness above still covers #190.

The same dispatch-phase harness covers the fail-closed shrink guard: let the
post-invalidation `getRegion` return a smaller region (end key `k` for the
request `a..z`); `assertRegionCoversRange()` fires before the second send, so
expect exactly **one** `callAsync` and a `TiKvException` whose message
contains `shrank` (wrapped by the fan-out as `BatchPartialFailureException`).
Reference: `RetryBudgetSharedAcrossRegionsTest`.

## Batch region errors: eager first dispatch + retry in the waiter (#183)

`RawKvBatch` needs two things that look contradictory: the #295 fan-out
(every region's gRPC send issued during the dispatch phase, before any wait)
and per-region retry of response-borne region errors (which are only known
during the wait phase). Wrapping the dispatch closure in
`RetryExecutor::execute()` cannot do it: the closure returns an un-awaited
`CheckedGrpcFuture`, so `execute()` returns before the response exists and
never sees a `NotLeader`/`EpochNotMatch`; the error surfaces later in
`BatchAsyncExecutor`, outside the retry loop.

`CheckedGrpcFuture::fromRetryableDispatch($dispatch, $retryExecutor, $key)`
reconciles them: it calls `$dispatch()` once eagerly at construction (so the
executor's dispatch phase still stamps every region's send) and sets the
waiter to `$retryExecutor->execute($key, $operation)`. On its first
invocation `$operation` rethrows the captured eager-dispatch `TiKvException`
(or awaits the eager future); every later invocation calls `$dispatch()`
again, which re-resolves the region and issues a fresh send. Only
`TiKvException` is captured at construction — any other throwable propagates
unchanged. `inner()`/`hasInnerFuture` expose the first attempt's gRPC future
for best-effort cancellation; retries after the first are not cancellable.
PHPStan L9 correlates the try/catch: at the rethrow check it already knows
`$first` is non-null whenever `$eagerError` is null, so an
`if ($first instanceof self)` guard is dead code (`instanceof.alwaysTrue` /
`deadCode.unreachable`) — call `$first->waitForExecutor()` directly.

Test seam: drive the composition directly with `fromCallable()` futures (no
`\Grpc\Call` mocks, no ext-grpc) and a real `RetryExecutor` over a mocked
`RegionCacheInterface`; `NotLeader` with a hint must call `switchLeader`
(not `invalidate`), an `EpochNotMatch` with an empty payload must
`invalidate`, and a non-retryable error must propagate after exactly one
attempt.
`tests/Unit/Batch/CheckedGrpcFutureRetryableDispatchTest.php` is the
reference. When a test pins dispatch counts through a dead endpoint, pass
`maxAttempts: 1` (or a tiny `maxBackoffMs`) to stop the new wait-phase retry
from adding re-dispatches — `RawKvBatchConcurrencyCapTest` and the
`RawKvBatchTest` split/duplicate tests do this, otherwise a 30-attempt
`TiKvRpc` backoff against `127.0.0.1:1` makes the suite take minutes.

To observe *region re-resolution per attempt* specifically, do not count
`regionCache->getByKey()`: the executor also calls it once per retryable
failure for its own invalidation lookup, so the count is attempts + retries.
Force a cache miss (`getByKey` → null), stub `pdClient->getRegion`, and count
that (and/or `grpc->callAsync`, exactly one per dispatch): with
`maxAttempts: 2` both are exactly 2, while the old dispatch-only-retry code
resolved once. Reference:
`RawKvBatchTest::testBatchGetWithRetryReResolvesRegionOnEveryAttempt`.

## EpochNotMatch `current_regions` has no leader — seed it from the stale cached entry (issue #246)

`errorpb.EpochNotMatch.current_regions` is a `metapb.Region` list, and
`metapb.Region` has **no leader field** (only `peers`, `region_epoch`, …).
Mapping it through `RegionInfoMapper::fromProto($region, null, $codec)` yields
`leaderStoreId = 0`, which `RegionCache::put()` deliberately refuses to cache
(issue #576) — so the "avoid PD" path would silently do nothing. The leader
must come from the stale cached entry's leader store: if that store is still
one of the new region's peers, use the new peer on that store (same assumption
as client-go's `onRegionEpochNotMatch`; a replica read may have been sent to a
follower, but the cached leader is still the right seed). If the old leader
store is gone from the new peer set, treat the payload as unusable and fall
back to PD.

Two more traps in the same path:

- `RegionErrorHandler::check()` invalidates the TxnKV entry **before** the
  `RegionException` reaches `RetryExecutor`, so the stale leader is already
  gone from the cache. `check()` therefore captures `getById($regionId)` into
  `RegionException::$cachedRegion` before invalidating; RawKV check sites pass
  no cache, so the executor reads the entry with `getByKey($key)` instead.
- The payload is all-or-nothing and must be *newer*. A same-ID region whose
  epoch is not strictly newer is ignored by `RegionCache::put()` (issue #249),
  so accepting it would retry the same stale routing until the budget runs
  out; the executor rejects it and falls back to PD. A returned region that
  does not contain the key is also a fallback, not a reason to cache the
  partial payload. A successful executor-side refresh is a superseding
  `put()`, so it emits no `regionInvalidated()` metric of its own (issue
  #238); it is counted once as `regionCacheHit('epoch_not_match_refresh')`
  (#858), and the `check()` drop above is counted separately. The executor's
  fallback emits `retry_region_error:epoch_not_match` only where the stale
  entry is still cached (e.g. RawKV); at TxnKV sites `check()` already
  dropped it, so only `region_error:epoch_not_match` is emitted.

## A refreshed EpochNotMatch can leave a prewrite group spanning regions — re-group before retry (issue #246)

`prewriteWithRetry()` re-resolves only the group's first key. If a split
happened after `groupMutationsByRegion()` built the group, the refreshed cache
may now give a narrow left region while the group still contains keys at or
after its **exclusive** end. Replaying that group to the left region produces a
`KeyError.abort` with a message such as `Key 0100… is out of [region 14]
[, 0100…)`, not another `EpochNotMatch`, so the retry loop cannot recover.
The group must be re-grouped by resolving **every** mutation's key and sending
one prewrite per region. Keep the primary sub-group first in the normal path
and last for async commit; a split group cannot use 1PC. Unlike the
pessimistic-lock/rollback re-groups (#503/#505), this one is local to the
prewrite group, so the primary/secondary phase ordering is unchanged.
Reference: `TransactionTest::testCommitPrewriteRegroupsGroupAfterSplitAtExclusiveEnd`.

## `limit: 0` scans paginate and are guarded, not capped (RAW-06, issue #191)

`RawKvScanner::validateScanLimit()` used to normalise a `0` limit to
`MAX_SCAN_LIMIT` (10240), so `scan('a', 'z', 0)` silently returned at most
10240 rows. Since #191 `0` is preserved and `scan()`/`reverseScan()` page
internally — forward scans continue from `lastKey . "\x00"`, reverse scans
move the descending upper bound down to each page's lowest key — so the whole
range is returned. Because the result is buffered in one PHP array, a new
configurable guard throws the new `ScanLimitExceededException` when the
accumulated rows exceed `options['maxScanRows']` (default
`RawKvClient::DEFAULT_MAX_SCAN_ROWS` = 100000); it never truncates. The
per-page budget is the `RawKvScanner` constructor's `scanPageSize` (default
`MAX_SCAN_LIMIT`), a test seam so multi-page tests do not materialise
10240-row pages — `RawKvScannerTest::testScanLimitZeroPaginatesPastAPageBoundary`
is the reference. `ScanIterator` is unchanged (it always passed a bounded
`batchSize`). This supersedes the `0 → MAX_SCAN_LIMIT` note in the #332
negative-limit entry above.

## A scan cap that is *reached* is not a scan that was *truncated* — probe for one more row

The RawKV and the transactional scan paths do **not** share a cap, and they
must not share the rule for reaching it:

- `RawKvScanner::scan()` pages the range internally when `limit: 0`, so its
  `maxScanRows` guard fires only when the accumulated rows *exceed* the cap
  (`assertWithinScanLimit()` compares `> $maxScanRows`). "The cap was
  reached" and "rows are missing" are the same event there, because the scan
  keeps reading until the range ends.
- `Transaction::scan()` does not page: with `limit: 0` it reads the range up
  to `Transaction::MAX_SCAN_LIMIT` (10240) rows and stops. Deciding "the
  result is truncated" from the row count alone is wrong there — a range with
  *exactly* 10240 rows is complete, and refusing it would reject a complete
  read.

So the transactional scan probes: one `KvScan` for a single row starting at
`KeyOrder::successor()` of the last key it returned, and
`ScanLimitExceededException` only when that probe finds a row
(`TxnReader::assertRangeNotTruncated()`, issue #440). The probe costs one
extra RPC, and only in the boundary case. Lesson: when a cap is a *memory*
guard, compare with `>`; when it carries a *contract* ("this call returns the
whole range"), the difference between "the cap was reached" and "rows are
missing" has to be established, not assumed — and the second question cannot
be answered from the row count alone.

The same entry point also has a second, quieter truncation: the write-set
merge. `finalizeScanResults()` used to apply the scan limit to the *merged*
result, so a transaction whose write set held in-range keys could have them
dropped once the TiKV read had filled the budget. The unbounded path no
longer caps the merge — the cap bounds the TiKV read, and the transaction's
own writes must stay visible (read-your-writes).

## The optimistic prewrite primary region is always processed first — the heartbeat guard only bites for async commit (TXN-13, #218)

Issue #218 added a `$primaryLockWritten` guard before heartbeating the primary
during the prewrite loop. In the ordinary optimistic path the primary key is
`array_key_first($state->getWriteSet())` and `buildMutations()` preserves the
write-set insertion order, so the primary's region is always the first group
processed and the guard is already `true` at the first post-prewrite check.
The guard only has an observable effect when `commit()` deliberately reorders
the primary region LAST for multi-region async commit: it suppresses every
heartbeat on the secondary iterations before the primary exists, and at most
one heartbeat can fire on the primary's final iteration. Do not write a unit
test that expects the primary region to be processed second without async
commit — grouping follows mutation order
(`RegionGrouper::groupItemsByRegion()`), so the primary region comes first. For
deterministic heartbeat tests, inject the optional
`?\Closure $clock` constructor parameter on `TwoPhaseCommitter` (the clock is
read via `nowMs()`, so mutating a captured `$this->nowMs` from the mocked
gRPC callback simulates a slow prewrite without sleeping). Rector's
`FlipTypeControlToUseExclusiveTypeRector` rewrites a `$this->clock !== null`
check on a nullable `\Closure` property to `$this->clock instanceof \Closure`.

## TxnHeartBeat on a successfully one-phase-committed txn returns `TxnNotFound` — never heartbeat after `try_one_pc` (TXN-13 review)

TiKV's 1PC path (`handle_1pc_locks()` in `src/storage/txn/commands/prewrite.rs`,
v8.5.5) writes the commit record directly and never calls `put_lock`, so an
accepted `try_one_pc` prewrite leaves **no primary lock**. A subsequent
`TxnHeartBeat` for that primary hits `load_lock() == None` and returns
`KeyError.txn_not_found`, which `TwoPhaseCommitter::handleHeartbeatError()`
turns into a thrown `TiKvException`. This matters for the #218 prewrite-loop
heartbeat: when 1PC is accepted (single region) and the prewrite RPC alone took
at least half the computed TTL, the heartbeat fires *after* the transaction is
already committed, so `commit()` throws even though the data is durable. Guard
the prewrite heartbeat with `!$useOnePc` (1PC is single-region, so no later
region needs the lock kept alive). Same source confirms `TxnHeartBeat` only
ever **raises** a lock's TTL (`if lock.ttl < advise_ttl`), so an advise below
the current TTL — e.g. the optimistic ~10020 ms advise sent for a 30000 ms
pessimistic lock — can never shrink it.

## A feature-gap fix obligates a docs sweep of its own "currently only the first…" claims

Issue #416 (multi-endpoint PD failover) was implemented entirely in
`PdClient`/`TimestampOracle`/`ConnectionFactory`, but the codebase carried two
stale claims that no test can catch: `TxnKvClient::create()`'s docblock
("currently only the first is used") and `docs/configuration.md`'s
("Future versions will support failover"). Both were written when the
limitation was real, and both became false the moment the limitation was
fixed. When an issue removes a documented limitation, grep the repo for the
limitation's phrasing (`only the first`, `not supported`, `Future versions`)
before finishing — docblocks and `docs/*.md` drift independently of tests.

## `unlink()` needs write permission on the **parent directory**, not on the file

Issue #355 assumed that a `chmod 0000` fixture was what broke the temp-directory
cleanup of `TlsConfigBuilderTest`. It was not: on POSIX, deleting a file is
authorised by the **write permission of the directory that contains it**, not by
the permissions of the file itself. `unlink()` on a `chmod 0000` file inside a
writable directory succeeds. The real cause of the leak was a non-recursive
`glob($dir . '/*')` in `tearDown()`: a nested directory was passed to `unlink()`
(which fails with `EISDIR` / "Is a directory" on Linux and `EPERM` / "Operation
not permitted" on macOS and the BSDs — the wording is platform-specific) and the
following `rmdir()` then failed with "Directory not empty" (`ENOTEMPTY`).
Restoring the file mode alone would have silenced nothing. When a cleanup leaks a
directory, look at the **shape** of the tree (nested directories, symlinks)
before you look at file modes — and remove the tree recursively.

## PHPUnit counts a verified mock as one assertion — `expectNotToPerformAssertions()` asserts nothing and back-fires

`expects($this->never())->method('invalidate')` is verified after the test
method returns, and PHPUnit counts that verification as **one assertion per
mock object** (measured on PHPUnit 11.5.57: a test with one mock and no
`assert*()` call is not risky, and a test with two mocks reports two
assertions). Three consequences for the test suite:

1. `expectNotToPerformAssertions()` is a suppression, never an assertion — it
   cannot fail, so it catches no regression. It also back-fires whenever the
   test verifies a mock: the mock verification already counted as an
   assertion, so PHPUnit reports "This test is not expected to perform
   assertions but performed 1 assertion". The trigger is the **mock**, not the
   position of the call: a test without a mock is silenced by the call, a
   mock-only test is not.
2. On a mock-only test it back-fires: "This test is not expected to perform
   assertions but performed 1 assertion" — exactly the two risky tests the
   `Grpc` suite reports from `GrpcFutureTest`. Deleting the suppression is
   enough there; the mock expectation already is the assertion.
3. The shape that replaces it for a "nothing must happen" contract is the
   pair: the mock states the contract (`expects($this->never())->method('invalidate')`),
   a normal assertion states the observable outcome
   (`assertNull($response->getRegionError())`). Issue #354 applied that pair to
   every happy-path test of `RegionErrorHandlerTest`; injecting an
   unconditional `$cache->invalidate($regionId, 'region_error')` into
   `RegionErrorHandler::check()` makes all eight of them fail. Note that the
   negative assertion is only meaningful when the cache **and** a region ID
   are both passed to `check()` — with `$regionId === null` the handler cannot
   invalidate anything and the expectation would be vacuous.

Since #665 `phpunit.xml` sets `failOnRisky="true"`, so a risky test fails the
run instead of being reported and staying green. A runner that passes
`--do-not-fail-on-risky` overrides the attribute;
`TestSuiteSelectorGuardTest::testRiskyTestsFailTheRun()` fails when the
attribute disappears or a runner opts out (the mutation run in
`infection.json` is the deliberate exception).

`$this->fail()` in a `catch` block is **not** an assertion. It only runs when
the expected exception does not fire, so a test whose body is
`try { ... } catch (ClientClosedException) { /* expected */ }` passes with zero
assertions and is reported risky. The pattern that counts is to bind the
exception and assert something about it —
`catch (ClientClosedException $e) { $this->assertSame('Client is closed', $e->getMessage()); }`
— which is what #665 applied to
`RawKvE2ETest::testMultiplePostCloseOperationsAllThrow()` (after the
`failOnRisky` flag exposed it), mirroring the `TxnKvE2ETest` sibling.

## A TTL array shorter than the pair list breaks the `int[]` contract — the count check belongs in the public helper

`RawKvSplitter::splitPairsIntoBatches()` used to pad a short TTL array with
`null` (`Undefined array key` warning, `null` in the `int[]` result). That
breaks the declared `int[]` contract, and the `null` reaches the caller's
`RawBatchPutRequest::setTtls()`, which rejects it with a protobuf type error
(`Cannot convert '' to integer` with the C extension, `Expect integer.` with
the pure-PHP runtime the CI `unit-tests` job uses) — TiKV's own proto comment
says a `ttls`/`pairs` length mismatch "will return an error". The failure was
therefore loud but confusing, not silent data loss. The count check belongs in
the public static helper itself (it throws `InvalidArgumentException: TTL array
count (N) must match pair count (M)` since #345), not only in its one caller
(`RawKvBatch::batchPut()`), because the method is public and anybody can call
it. A test that asserted the defective behaviour ("3 ttls for 3 pairs, the
first one is 60") pinned the bug and had to be replaced, not kept.

PHPStan trap when writing the replacement guard: `assertIsInt($ttl)` on an
element of a PHPDoc-typed `int[]` is reported as
`staticMethod.alreadyNarrowedType` — the type is already `int`, so the
assertion "always evaluates to true". Assert the element type through a
`mixed`-typed helper (`@param mixed[] $ttls`), the pattern the repo already
uses in `RawKvBatchDeadlineTest::timeoutMs()`.

## A proto3 default is not serialized — an explicit `CommandPri::Normal` is wire-neutral

`kvrpcpb.Context.priority` is a proto3 enum field, so the value `0`
(`CommandPri::Normal`) is **omitted** from the serialized message: a context
built with `setPriority(0)` produces byte-identical wire bytes to one where
the setter was never called (verified against the generated PHP protobuf
runtime). That is why `RegionContextFactory` sets the priority
unconditionally — a request that never had a priority (every RawKV request)
keeps its original bytes, and no request accidentally acquires a non-default
value.

The corollary is the trap: a `Context` is built in **two** places inside
`RegionContextFactory` — the public `fromRegionInfo()` and the private
`buildContext()` that `resolveTarget()` uses for the replica-read targets —
so a new request path that builds its context by hand, or that forgets the
`priority:` argument, silently drops the transaction's priority again. The
transaction's *read* path was missing for a long time: the write path has
carried the priority since #441, the read path only since #336 (issue
#336). Pinned by `TransactionTest::testPriorityIsCarriedOnGetPrewriteAndCommitContexts()`
(the `KvGet`, `KvPrewrite` and `KvCommit` contexts),
`::testPriorityIsCarriedOnBatchGetAndScanContexts()` (the `KvBatchGet` and
`KvScan` contexts — the read path has three independent context-building
call sites, and pinning only one of them would leave the other two free to
drop the priority again) and
`::testDefaultPriorityIsNotSerializedOnTheWire()` (a transaction without a
priority produces byte-identical requests).

## A cached gRPC channel must never be closed while calls run on it — `maxChannels` is a soft cap (#278)

`Grpc\Channel::close()` drops this client's reference to the underlying
channel, not just the PHP-side handle: the channel itself is reference-counted
and stays alive while another holder (or the extension's own persistent table)
still has it. A call, however, dies with the PHP `Grpc\Channel` object it was
built on — `Call::startBatch()` then throws `RuntimeException("startBatch
Error. Channel is closed")` — so closing a channel that still carries
in-flight calls breaks them, whatever the channel's own reference count says
(see the ext-grpc entry above for the verified semantics). `GrpcClient`'s LRU
eviction used to close the least recently used channel whenever the cache was
at capacity, with no idea whether calls were still running on it — so a batch
that fanned out over more stores than `maxChannels` (default 64) holds closed
the channel of a store whose sub-request was still in flight, and the wait
phase then read the response against a destroyed channel. Rule (issue #278,
GRPC-19): every cache entry counts the calls dispatched on its channel, and
the LRU eviction, the idle eviction and `closeChannel()` skip busy channels.
`closeChannel()` (which `RetryExecutor` calls to force a reconnect) removes the
entry from the cache right away — the next call gets a fresh channel on a new
connection, because the replacement is built with `'force_new' => true` and
`'grpc.use_local_subchannel_pool' => 1` (both pools bypassed, issue #717) —
but defers the actual `close()` until the last in-flight call settles.
`maxChannels` is therefore a **soft** cap: when every cached channel is busy
the cache grows past it, and the overshoot is logged at warning level.

Two implementation traps:

- The in-flight counter is released by a settlement hook, and a future can
  settle twice (a failed `wait()` followed by a `cancel()`, or a `cancel()`
  followed by a `wait()`). `GrpcFuture` therefore fires its `onSettled` hook
  exactly once and the counter is clamped at zero — a double release would
  free a slot another call still occupies.
- The hook has to fire on **every** exit path of `wait()`, not only on the
  happy one. A path that does not settle keeps the channel busy for as long
  as the failed future is alive — the channel can then never be evicted, and
  the cache overshoots the soft cap on every new address. The paths that
  matter are the ones that fail *after* the response arrived: a status that
  cannot be read, a response that cannot be deserialized, a receive batch
  that throws, and a waiter that throws something that is not a
  `GrpcException`. Every one of them ends in the same `fail()` helper, which
  records the failure, completes the future and settles it.
- A busy channel that leaves the cache must be remembered somewhere, or it
  leaks (it is never closed). `GrpcClient` keeps those in a separate
  `$pendingCloses` list and compares the channels **by identity**, not by
  `spl_object_id()`: an object id is reused once the channel it belonged to is
  gone, and a late settle must not release a slot of a different channel.

Since #273 the V1 batch fan-out also goes through `callAsync()`, so every
unary call is counted. `callAsync()` also emits `rpcStarted()` and, when the
future settles (exactly once, also on cancellation), `rpcCompleted()`.

## A PD mock that ignores the `ScanRegions` limit breaks the batched region loader (issue #282)

Since #282 a scan loads its regions in bounded batches: it asks PD for at
most `RegionScanBatch::MAX_REGIONS` (32) regions and continues at the last
region's end key when the batch is consumed. A mocked
`PdClientInterface::scanRegions()` that answers with a **fixed** list —
`->method('scanRegions')->willReturn([$region1, $region2])` — therefore
answers *every* batch with the same regions. The loader stops on the first
short batch (fewer regions than requested) or when the cursor stops
advancing, so the mock does not loop forever, but it does change what the
test measures: the repeated regions lie **below** the batch cursor and are
dropped or clipped at the batch cursor
(`RegionScanBatch::dropFullyBelowCursor()` plus per-batch clipping,
issue #673), so their rows are not read twice — but the mock no longer
measures what the test thinks it measures.
Tests that exercise the batching must answer like PD does — the regions
intersecting the requested range, in ascending order, up to the requested
limit — which is what `tests/Unit/RawKv/RawKvScannerRegionBatchTest.php`
and `tests/Unit/TxnKv/TxnReaderRegionBatchTest.php` do.

## A scratch tree that symlinks `vendor/` silently runs the *branch's* sources

To check that a new regression test fails on `master`, the usual recipe is
a scratch tree: `git archive origin/master | tar -x -C /tmp/tree`, copy the
branch's test files over, patch the classes the branch introduced, and run
PHPUnit there. The recipe breaks when the scratch tree **symlinks** the
worktree's `vendor/`: Composer's autoloader resolves the project's own
namespaces from `dirname(dirname(__DIR__))` of the vendor directory
(`vendor/composer/autoload_psr4.php`), so the symlink resolves to the
*worktree* and the scratch tree loads the **branch's** `src/Client/`. Every
test then passes, and the check proves nothing — the exact opposite of its
purpose.

The scratch tree needs its own **copy** of `vendor/` (`cp -cR` on APFS,
`cp -RL` for hard links — both are cheap). Verify the setup before trusting
the result:

```bash
php -r 'require "vendor/autoload.php";
echo (new ReflectionClass("CrazyGoat\\TiKV\\Client\\RawKv\\RawKvScanner"))->getFileName(), PHP_EOL;'
```

The printed path must point into the scratch tree. A test that fails on
`master` for the right reason names the behaviour, not a missing class:
"Failed asserting that 0 is greater than 0" (the unbounded `ScanRegions`
request) is a regression guard; "Class … not found" is a broken scratch
tree.

## Counting gRPC cancellations in a test: `GrpcFuture::__destruct()` always cancels, so keep your own reference

`GrpcFuture::__destruct()` calls `cancel()` unconditionally, and `cancel()`
sets `completed = true` before it invokes the canceller — so a future that
was never cancelled by the code under test is still cancelled once, when it
is garbage collected. A test that counts cancellations therefore sees the
same number whether the executor cancelled the future or the destructor
did, **unless the test reads the counter while the future is still alive**:
keep the future in a local variable of the test method, or return the
counter as a snapshot (PHP copies the array on `return`) before the future
is released. Reading the counter after the future has been dropped counts
the destructor's cancellation too. The same trap applies to a `Call` mock
with `expects($this->once())->method('cancel')` — the executor's local
`$futures` array is freed while the exception unwinds, so the destructor
fires *before* the mock is verified and the expectation passes even though
nothing cancelled the call. Use `GrpcFuture::fromWaiter($waiter, $canceller)`
with a counter array and keep the future in a local variable.

## The batch executor cancels on a deadline breach and on an unexpected throwable — not on a `TiKvException`

`BatchAsyncExecutor::executeParallel()` accumulates a `TiKvException` and
**keeps awaiting** the other regions, so that the resulting
`BatchPartialFailureException` can report every success; the futures that
were still in flight are awaited, not cancelled. The two paths that cancel
the un-awaited futures are the deadline breach (dispatch or wait phase) and
an **unexpected throwable** escaping the wait phase (anything that is not a
`TiKvException`, e.g. a `\RuntimeException`). A test that wants to observe
"the un-awaited futures are cancelled after a batch failure" must therefore
drive one of those two paths — the deadline, or a non-`TiKvException` from a
region's wait — and not a plain region error. Note that the batch deadline
was off by default until #275 (`TimeoutConfig::$batchDeadlineMs` is now 60000), so on
older code the throwable-escape path was the only one a default client could reach.

## An audit issue's premise can expire: the slow-log wrapper has kept the inner future since #183

Issue #340 ([TEST-20]) described `RawKvBatch::wrapWithLogging()` as
rebuilding the decorated future with `CheckedGrpcFuture::fromCallable()`
"without an inner future", which would make `CheckedGrpcFuture::inner()`
return `null` and let the slow log disable the batch cancellation. That was
true of the code the audit was written against; PR #565 (#183) had already
fixed it — `fromCallable()` takes an optional `?GrpcFuture $inner`, and
`wrapWithLogging()` passes `$inner->inner()` so the decorated future stays
cancellable. The same audit issue also assumed the executor cancels the
remaining futures on the first region failure, which #183 changed on
purpose (see the entry above). Both halves of the premise had expired, so
the deliverable was the missing **test**, not a production fix: the test
pins the current contract and fails when the inner future is dropped again
(verified by reverting `wrapWithLogging()` to pass `null`). When an audit
issue names line numbers and a mechanism, check both against the current
source before implementing the suggested fix — the same trap as the
"error-handling docs must be derived from source" entry above.

## Documenting a deprecated option key: guard the quoted form, check the premise, and describe the code as it is

Issue #384 [DOC-18] asked the docs to stop recommending the deprecated TLS
option keys `caCert` / `clientCert` / `clientKey` — and the tree had already
moved on: the explicit `*File` / `*Pem` keys had been documented since #305
(SEC-02), so the issue's snippets and line numbers no longer existed. What was
still missing was narrower: the `*BaseDir` guards had no security purpose in
prose, and the legacy keys were listed as "recognised" without a deprecation
label. Four lessons:

1. **Grep the tree before writing the change an audit issue asks for.** Same
   trap as #394 [DOC-28]: an audit issue's premise expires when a later PR
   changes the code or the docs it describes. The *behaviour* of the
   deprecated keys had expired too — `TlsConfigBuilder::resolveWithGuess()`
   now throws for a path that does not exist (it used to reinterpret it as
   inline PEM), so the issue's "silently reinterpreted" claim was stale.
2. **A doc guard for a deprecated option key has to match the option-key
   form, not the bare name.**
   `tests/Unit/Docs/TlsOptionKeysDocumentationGuardTest.php` matches the
   deprecated key in its quoted option-key form (a quoted name followed by
   `=>` inside an options array) and the whole-word name in prose, but skips
   fenced code blocks and a `$`-prefixed name — `$caCert` as a PHP variable
   holding PEM content is not the deprecated option. The deprecation label is
   checked per *paragraph*, not per line, because the docs wrap their
   sentences and a label at the end of a wrapped sentence still covers the
   whole paragraph.
3. **A doc sentence has to describe the check the code implements, not the
   property you wish it had.** The `*BaseDir` guard is a plain
   `str_starts_with($resolved, $resolvedBase)` prefix comparison
   (`src/Client/Tls/TlsConfigBuilder.php`), so the honest wording is "the
   canonicalized path has to start with the canonicalized base directory", not
   "a file that resolves outside the base directory is rejected" — the second
   one promises a containment check the code does not make (a sibling
   directory whose name starts with the base directory's name passes it).
   Overstating a guard in the docs is a docs bug of the same kind as
   understating it.
4. **A deprecated API can behave differently per call shape.** `withCaCert()`
   guesses per value, but `withClientCert()` requires both values in the same
   form: it compares the two guesses and rejects a mixed pair (inline PEM
   certificate with a file key, or the other way round) with one message,
   `TLS client certificate and key must be given in the same form, both file
   paths or both inline PEM`, whether or not the path half exists (issue #688).
   Copying the single-value description to the pair is wrong — read the whole
   method, not its helper.

## An audit issue's "this loop is sequential" premise expires — read the tree before re-implementing

Issue #431 (GAP-17) was filed against a `TwoPhaseCommitter` that prewrote and
committed region by region; by the time it was picked up, #291 (PERF-04) had
already fanned both phases out with `BatchAsyncExecutor::executeParallel()`,
and the file had grown from ~700 to ~2000 lines — the issue's line numbers
(113-118, 350-360, 520) pointed at unrelated code. Same trap as "Error-handling
docs must be derived from source, not from the issue text": an audit issue's
premise is stale by default. Before implementing, grep the tree for the
mechanism the issue proposes reusing (`BatchAsyncExecutor::executeParallel()`)
and check the cited line numbers against the current file; then decide what is
*actually* missing — here it was the benchmark and the coverage of the
partial-failure path, not the fan-out itself.

## A region layout built from variable-width keys ("k1", "k10") makes the regions overlap — the cache then drops one of them

`RegionCache::put()` removes every cached entry whose range overlaps the
incoming one (issue #238). A layout that gives region *i* the range
`["k{i}", "k{i}\xff")` is not a layout once *i* reaches 10: `"k10"` sorts
INSIDE region 1's range `["k1", "k1\xff")` (byte 2 is `'0'` against `'\xff'`),
so putting region 10 removes region 1 from the cache. The symptom is silent —
the client resolves the keys to the surviving regions, the RPC count drops (a
20-region transaction sends 30 RPCs instead of 40) and nothing fails. Zero-pad
the key to a fixed width (`sprintf('key%03d', $i)`), which makes the ranges
disjoint by construction, and print the RPC count in a benchmark or test that
builds such a layout — it is the cheapest possible check that the layout is a
layout. This bit `benchmarks/TxnCommitLatencyBenchmark.php` while it was being
written (issue #431).

## The `slowLog` option is RawKV-only

`options['slowLog']` (shipped in #31, documented in #396) is parsed by
`ConnectionFactory::buildSlowLogConfig()` for **both** clients, but only the
RawKV path is instrumented: nothing under `src/Client/TxnKv/` takes a
`SlowLogConfig`. Accepting the option there and emitting nothing was the
bug (issue #700), so `TxnKvClient::create()` now **rejects** it with an
`InvalidArgumentException` instead of silently ignoring it — the same
fail-closed rule the rest of the option groups follow. An absent key and an
explicit `null` still mean "not configured". There is also no threshold for
SST ingest:
`ingest()` is not measured and has no `SlowLogOperation` case.

The warning itself (`Slow TiKV operation`, context `operation`, `key`,
`duration_ms`, `threshold_ms`) used to be written out **five times** — four
identical `measure()` copies (`RawKvCrud`, `RawKvAtomic`, `RawKvScanner`,
`RawKvRangeOps`) plus one `wrapWithLogging()` (`RawKvBatch`). Issue #701
consolidated it into `Grpc\SlowLog`: `measure()` owns the `hrtime()` pair and
the threshold check, `threshold()` and `warning()` serve the batch wait path,
and `SlowLog::MESSAGE` is the one copy of the documented message. The
operation vocabulary is the `Grpc\SlowLogOperation` enum, and
`SlowLogConfig::getThreshold()` matches over its cases with **no `default`
arm**, so a new case fails PHPStan until it is classified. The unreferenced
`RawKvClient::OP_*` constants were removed with it; `OP_INGEST` went too
because ingest is not measured.

The `key` in the context is the operation's anchor key: the key itself for a
single-key read or write, the **first key of the batch** for a batch
operation, and the range anchor otherwise (the scan cursor, the exclusive
upper bound of a reverse scan, the per-region sub-range start of a range
operation).

A threshold of `0` disables that operation type. A *negative* threshold is a
configuration error (`InvalidArgumentException`), and so is an unknown key or
a non-int value inside `options['slowLog']` (issue #272) — a non-array
`slowLog` value fails closed too, like `options['tls']`. The guard itself is
`SlowLog::threshold()`, which returns `null` for anything `<= 0`, so the
negative case would have disabled the warning silently; the constructor now
rejects it first.

## Infection forces `stopOnDefect="true"` — one PHP warning truncates the whole mutation score

Infection builds its own PHPUnit configuration for the initial (coverage) run
and always writes `stopOnDefect="true"` into it
(`XmlConfigurationManipulator::setStopOnFailureOrDefect()`), overriding whatever
`phpunit.xml` says — there is no CLI flag to turn it off. `stopOnDefect`
stops the run at the first *defect*, and a PHP warning is a defect even when
`failOnWarning` is off.

Consequence: if the test suite triggers a PHP warning, the initial run stops
there, the coverage report covers only the tests that ran before it, and the
measured mutation score becomes a function of where the random test order
happened to stop. The same scope measured 308, 554, 689, 1059, 1621 and 1721
mutants on six consecutive runs of `src/Client/TxnKv/` + `src/Client/Region/`.
`--do-not-fail-on-warning` does not help: it keeps the *exit code* at 0, so
Infection does not abort — it silently continues with the truncated coverage
and reports a much lower score.

Two ways out, in order of preference:

1. Make the suite warning-free. The warning is usually a real bug:
   `src/Client/Tls/TlsConfigBuilder.php:174` calls `file_get_contents()` on a
   file it has not checked for readability.
2. Exclude the warning-triggering test class from the mutation run with a
   negative `--filter` (PHPUnit's `--filter` takes a regex, so a negative
   lookahead works). `infection.json` does this for `TlsConfigBuilderTest`;
   it covers `src/Client/Tls/`, which is outside the mutation scope, so the
   measured score is unchanged (verified: the covered lines of every mutated
   file are identical with and without the filter).

The same mechanism applies to a *failing* test: `stopOnDefect` stops the run
at the first failure too, and a truncated run does not fail — it reports a
lower score. So a flaky test makes the mutation score unstable in exactly the
same way. `tests/Unit/TxnKv/TxnKvFanoutTest.php` used to assert a wall-clock
bound (`assertLessThan(12, $elapsedMs)`) and failed intermittently on a loaded
machine; that is a test-suite defect to fix on its own, not something the
mutation configuration can absorb. It now compares the batched path with a
sequential control measured in the same run (issue #676) — see the next entry
for the warmup that comparison needs.

## A relative timing control in a unit test needs a warmup, or protobuf autoload lands in the first measured phase

`tests/Unit/TxnKv/TxnKvFanoutTest.php` proves the batchGet fan-out by timing a
batched call against a sequential control on the same fake, with the same
latency, in the same test (issue #676). The first version of that control
measured ~345 ms for three 20 ms calls, so the batched path (correctly fanned
out) looked fast by comparison and the test would have passed even with the
fan-out removed.

The cause is one-time class loading: the first `new BatchGetRequest()` /
`BatchGetResponse()` pulls in the generated protobuf classes and their
`GPBMetadata`, which costs hundreds of milliseconds on a cold process. Whichever
phase runs first absorbs it, and with a fake latency of a few tens of
milliseconds the autoload cost dominates that phase's measurement.

Warm the code path before measuring either phase — one throwaway `batchGet()`
on a separate fake with `latencyMs: 0.0` is enough — so both measurements pay
only the fake latency and the comparison stays a true ratio. Do not "fix" it by
measuring the batched path first: that moves the autoload cost into the phase
under test and makes a correct implementation fail.

## A token-scanning guard test must recognise how `token_get_all()` spells a property, an operator and a keyword

The guard tests of this repo (e.g. `ExceptionMessageRedactionGuardTest`,
`RegionCacheDebugGuardTest`) read the source with `token_get_all()` instead
of a regex, and three spellings of that API cost an afternoon if you do not
know them:

- **A property name is a `T_STRING`, not a `T_VARIABLE`.** `$this->debugEnabled`
  tokenises as `T_VARIABLE('$this')`, `T_OBJECT_OPERATOR`, `T_STRING('debugEnabled')`.
  A guard that looks for `T_VARIABLE` with the value `'$debugEnabled'` never
  matches and reports every call site as unguarded — or, worse, matches
  nothing and passes vacuously.
- **`T_OBJECT_OPERATOR` is an *array* token.** The single-character tokens
  (`(`, `)`, `{`, `}`) come back as plain strings, but `->` has its own token
  id and comes back as `[T_OBJECT_OPERATOR, '->', line]`. Comparing it with
  the `T_OBJECT_OPERATOR` **constant** (an `int`) is therefore always false;
  compare `$token[0] === T_OBJECT_OPERATOR` on the array element.
- **A keyword is matched by its token id, not by its text.** `T_IF` is the
  only reliable way to find a statement; searching for the text `if` also
  matches the `if` of a comment or of a string literal.

The second trap is the dangerous one: a guard that finds *no* call sites
passes. Give such a test a witness assertion (the repo's
`NoInfiniteDeadlineGuardTest` carries an `assertSame(2, …)` for exactly this
reason) or check that it fails when a guard is removed from the source.

## A PHPCS exclude pattern of `*.cache` silently excludes every path that contains "cache"

`phpcs.xml.dist` excludes `*.cache` (meant for the `.phpunit.cache`
directory), but PHPCS turns an exclude pattern into a **case-insensitive,
unanchored** regular expression — `*` becomes `.*`, the pattern is wrapped
in backticks and gets the `i` flag (`Filters/Filter::shouldIgnorePath()`).
`*.cache` therefore matches every path that contains "cache" *anywhere*, and
the `tests/Unit/Cache/` directory matches through its own name: **none of
the files of that directory is linted**, although they sit inside the
`<file>tests</file>` entry.

`RegionCacheTest.php` (1 violation) and `StoreCacheTest.php` (23) carry
pre-existing PSR-1 violations ("Each class must be in a file by itself") that
the lint run never sees, and a new test file under `tests/Unit/Cache/` can
violate PSR-12 without anybody noticing.

What to do:

- Keep the test doubles in `tests/Unit/Support/` (one class per file — the
  repo convention) instead of next to the test that uses them, so the file
  stays PSR-1 clean even while the linter does not look at it.
- To see what the linter would say about an excluded directory, copy
  `phpcs.xml.dist` with the pattern changed to something that cannot match
  (`*.cacheX`) and run PHPCS with that ruleset:
  `vendor/bin/phpcs --standard=/tmp/phpcs-test.xml tests/Unit/Cache`.
- Narrowing the pattern (e.g. `*.phpunit.cache`) uncovers the violations
  above and is a change of its own — it touches files that have nothing to
  do with the issue at hand.

## A `NullLogger` subclass may record: deciding from `log()` alone silences it

`Psr\Log\NullLogger` is **not** `final`, and psr/log's `NullLogger` extends
`AbstractLogger`, whose `debug()` routes to `log()`. A subclass that
overrides `log()` therefore receives the debug records, and a subclass that
overrides `debug()` records them directly while its `log()` still discards.
Deciding "does this logger discard everything?" from the `log()` method
alone therefore silences the second shape: the client stops calling
`debug()`, and the records that subclass used to get are gone.

The rule that keeps such an optimisation honest is the strict one: **a
logger counts as discarding only when it is known to discard every
record**. For `NullLogger` that means the logger keeps psr/log's own `log()`
*and* `debug()` implementations; a subclass that overrides either one is
treated as a logger that handles the debug level. The client then builds a
context it may not need, but no record is ever lost.

`ReflectionMethod::getDeclaringClass()` tells you *which* class declares a
method, so "is this still psr/log's implementation?" is answered by "is
`NullLogger` an instance of that declaring class?" —
`is_a(NullLogger::class, $declaringClass->getName(), true)`. A class that
is neither `NullLogger` nor one of its parents is a user class that
overrode the method. Checking one method and not the other is the trap:
psr/log's `debug()` is inherited from `AbstractLogger`, not from
`NullLogger`.

## A guard that asks the logger once freezes the answer

An optimisation that asks a logger a question ("do you handle the debug
level?") and caches the answer takes the answer **once**, at construction —
that is the whole point, since the question must not be asked on the hot
path. The consequence is that the answer goes stale when the *logger* is
reconfigured: a Monolog handler whose level is lowered to `DEBUG` after the
client was built is not noticed (the client stays quiet), and a logger at
`DEBUG` whose handler is raised to `INFO` keeps building a context that is
discarded. The logger object itself cannot be swapped — it is `readonly` —
but its level can.

Say so where the behaviour is documented (`docs/configuration.md`), and say
what the user has to do: configure the logger's level and handlers before
the client is built, and build a new client after changing them. A
limitation that is only described in the commit message is a limitation
that the next integrator re-discovers the hard way.

## `0` means "disabled" in one knob and "invalid" in another — the knob decides

`0` is overloaded across the configuration surface, and the two meanings
contradict each other:

- **A gRPC timeout** (`TimeoutConfig`, `options['timeout']`) — `0` is a
  configuration error and throws `InvalidArgumentException`. It used to mean
  "no deadline at all", but that is exactly what an unset environment
  variable coerces to: `(int) getenv('TIKV_READ_TIMEOUT_MS')` yields `0` when
  the variable is missing, so the "opt-out" turned a typo into a call that
  never expires (issue #276, GRPC-17).
- **`batchDeadlineMs`** — `0` disables the overall wall-clock budget of the
  batch fan-out. It is not a gRPC deadline: it bounds the dispatch and the
  wait, and it never reaches `Timeval`.
- **The slow-log thresholds** — `0` disables the warning for that operation
  type. A *negative* value is a configuration error.

So the rule is not "0 is never allowed" and not "0 always disables": each
config class states and enforces its own contract, and the error message
names the offending field or option key. When you read a `0` in a
configuration file, ask which knob it belongs to before assuming what it
does — and prefer a large finite value for anything that bounds a call.

## An `options['timeout']` / `options['slowLog']` entry the client cannot apply is a startup error, not a no-op

A configuration key the client does not know used to be **silently
dropped**: the option had no effect, the built-in default applied, and
nothing said so. The worst case is a key that is nearly right —
`options['timeout'] => ['ingestTimeout' => 300000]` instead of
`ingestTimeoutMs` — where the operator believes a five-minute SST ingest
deadline was configured and the client runs with the 60-second default.

Both groups are now mapped from the config class's own constructor
(`TimeoutConfig`, `SlowLogConfig`), so a field is configurable under its own
name as soon as it exists, and an unknown key — or a value of the wrong type
— is reported with an `InvalidArgumentException` naming the key instead of
being ignored. The same fail-closed rule the TLS options have always had.

The general rule: **an option that cannot be applied must not be silently
ignored.** Either it is applied, or the client refuses to start. Two things
count as "absent" and keep the default: the option group is not there at all,
or it is explicitly `null`. Everything else — an unknown key, a value of the
wrong type, a group that is a string instead of a map — is an error.

## MCE marker for a key is 0xFF - pad, not a fixed value (issue #252)

The issue text quotes `6162630000000000f9` for `abc`. That is wrong: `abc`
has 3 bytes, pad = 5, so the marker is `fa`. `f9` is the marker of a
2-byte key. `MemComparableCodec` already follows TiDB `EncodeBytes`
(since #415). Compute a vector from `0xFF - pad`, do not copy it from an
issue.

## A test double for `PdClient::getRegion()` must contain the key (#253)

`RegionResolver::getRegionInfo()` rejects a PD answer whose range does
not contain the requested key. It throws a retryable `RegionException`
with `ErrorKind::RegionNotFound` and does not cache the region. A test
that mocks `getRegion()` with an arbitrary region now fails with
`RetryBudgetExhaustedException` after 30 attempts.

To simulate a split in a committer test (for example "region no longer
covers the whole key group"), return a region that contains the first
key but not the others. Use a group of at least two keys.

## GrpcClient: every RPC must be metered through `startRpc()` / `completeRpc()`, never `rpcStarted()` / `rpcCompleted()` directly

`call()`, `callStreaming()` and `callAsync()` call `rpcStarted()` and then
must call `rpcCompleted()` exactly once on every path (issue #274). The
`try`/`finally` opens right after `rpcStarted()`, so channel acquisition,
`new Call()` and the send phase are covered. Record the start through
`GrpcClient::startRpc()` and the end through `GrpcClient::completeRpc()`:
both swallow (and log) a throwing metrics backend, because a throw from
the emission would replace the transport exception — from `finally` for the
completion, and before the call for the start (issue #759). A backend that
throws from `rpcStarted()` alone breaks the
`rpcStarted == rpcSucceeded + rpcFailed` invariant: its own counters are not
trustworthy in that case.
A protobuf message cannot be mocked or subclassed in a test (the
descriptor lookup fails), so to fail a call early use
`new GrpcClient(allowInsecure: false)`: `getChannel()` throws right after
`rpcStarted()`.

## Why does `composer update` not install the newest packages? (#311)

`composer.json` pins `config.platform.php` to `8.2.0`, so Composer
resolves for the lowest supported PHP, whatever PHP the host runs.
Commit the changed `composer.lock` with the change that needs it. Use
`composer update <package>` to move one package. Run `composer audit`
after each update.

## Why is the `PdClient` store cache not nullable? (#298)

`PdClient` used to accept `?StoreCacheInterface $storeCache = null`. A
`PdClient` built with three arguments then sent one `GetStore` RPC to PD
for every store lookup. The parameter is now `StoreCacheInterface` with
the default `new StoreCache()` (PHP 8.2 allows `new` in an initializer).
`PdClient::close()` always clears the cache. A test that needs "no cache"
must pass a mock of `StoreCacheInterface` whose `get()` returns `null`.

## The idle sweep of `GrpcClient` must run on the cache-hit path too, and tests age channels with the injected clock (#277)

`GrpcClient::evictIdleChannels()` used to run only on a cache **miss**, just
before a new channel was created. A long-lived client that only reuses cached
channels never reached it, so the handle of a store that left the cluster
stayed in the cache for ever. `getChannel()` now also sweeps on a cache hit,
at most once per interval (`idleTtlMs / 10`, clamped to 1 s .. `idleTtlMs`),
because the sweep walks every cached channel. The hit path touches `lastUsed`
of the returned channel **before** it sweeps, so the returned channel is never
reaped. The sweep already skips channels with in-flight calls.
`reapIdleChannels()` runs the same sweep on demand (a no-op after `close()`).

The sweep drops the cached **handle** and frees the cache slot. It does not
promise that the connection closes: `Channel::close()` is a reference-count
decrement and the ext-grpc persistent channel can outlive the handle (see the
entry "ext-grpc's persistent channels are shared and reference-counted
(#283)").

Test pitfalls:

- Do not `sleep()` to age a channel. Pass the `clock` closure to the
  `GrpcClient` constructor and advance your own variable
  (`tests/Unit/Grpc/GrpcClientIdleSweepTest.php`). Add the file to the `Grpc`
  suite and to the `Unit` exclude list in `phpunit.xml`.
- ext-grpc shares one channel per target in the whole process. An address that
  another test used for a failed RPC reports `TRANSIENT_FAILURE`, so
  `getChannel()` reconnects and takes the cache-**miss** path, which hides the
  cache-hit path under test. Use a unique, unused port per channel-cache test.

Open limitation (#658): the experimental BatchCommands transport
(`GrpcBatchCommandsTransport::forClient()`, flag `batchCommands`, off by
default) gets its channel once and never marks it in flight or touches
`lastUsed`. The idle sweep, like the LRU eviction, can drop that channel while
its stream is open. The pool discards the broken stream and the caller falls
back to the unary path, so the failure heals itself.

## The batch deadline is finite by default, and checked only between waits (#275)

`TimeoutConfig::$batchDeadlineMs` defaults to 60000. An explicit `0` still disables it.
The constructor rejects a deadline below any per-call timeout of a batch fan-out, because a
deadline below one call cannot cut that call short.

`BatchAsyncExecutor` checks the deadline before each dispatch and before each wait. It never
interrupts one blocking wait. Most fan-out callables use
`CheckedGrpcFuture::fromRetryableDispatch()`, and its wait runs the whole `RetryExecutor` loop of
one region (up to `RetryExecutor::DEFAULT_RETRY_DEADLINE_MS`, 30000 ms). The worst case is
therefore `batchDeadlineMs` plus one region's full retry loop, not plus one per-call timeout.
The constructor check does not use `readTimeoutMs`: only synchronous point reads use it.

Before #275, `executeParallelCapped()` gave the full deadline to every window, so N windows
could run N times longer than the deadline. All windows now share one budget. A test of this
must make the pre-window check the only way to fail: a test that trips inside one window's
wait does not prove the shared budget.

The experimental BatchCommands multiplex path (`RawKvBatch::tryMultiplex`) shares the operation's
batch deadline since issue #855: the budget is anchored at operation entry, re-checked between
store round trips, and each round trip is capped at the remaining budget (and at the per-call
timeout). A multiplexed batch that exhausts the budget raises `BatchDeadlineExceededException`;

## Destructors log best-effort and skip rollback during shutdown (#287)

PHP runs `register_shutdown_function()` callbacks before it destroys the
remaining objects, so `Util\ShutdownState` flips a process-wide flag from one
of them and the destructors that do network I/O consult it. `TxnKvClient` and
`Transaction` register the callback when they are constructed. During
shutdown `Transaction::__destruct()` and `TxnKvClient::close()` skip the
rollback RPC — ext-grpc may already be in or past module shutdown — and the
transaction's locks expire with the lock TTL. An explicit `close()` before
shutdown still rolls the live transactions back.

Every record on a close or destructor path goes through
`Observability\SafeLogging::log()`, which swallows any `Throwable` from the
logger. Do not add a direct `$this->logger->...()` call to `close()`,
`closeChannel()`, `closeChannelObject()` or `Transaction::__destruct()`: a
Monolog `StreamHandler` whose stream is already closed throws on `write()`,
and that throw would escape the destructor as a fatal error and hide the real
failure. The regression tests use `tests/Unit/Support/ThrowingLogger.php`.
