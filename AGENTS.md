# AGENTS.md

Project commands and specifics for tikv-php, a PHP client for TiKV (RawKV and TxnKV) over gRPC.
The development process (issue, worktree, review, PR, merge) is in
[docs/workflow.md](docs/workflow.md), the release process in
[docs/release-workflow.md](docs/release-workflow.md). The default branch is `master`.

Everything is written in English (code, comments, docs, commits, issues).

## Layout

| Path | Content |
|---|---|
| `src/Client/` | Library, namespace `CrazyGoat\TiKV\Client\` (`RawKv`, `TxnKv`, `Region`, `Cache`, `Retry`, `Connection`, `Grpc`, `Batch`, `Codec`, `Tls`, `Observability`, `Exception`, `Util`) |
| `src/Proto/` | Generated protobuf and gRPC classes (namespace `CrazyGoat\Proto\`); excluded from lint |
| `proto/` | Proto sources (git submodule, see `.gitmodules`) |
| `tests/Unit/` | Unit suites `Unit` and `Grpc` (`Grpc` needs `ext-grpc`) |
| `tests/Integration/` | `Integration` suite, no cluster needed |
| `tests/E2E/` | End-to-end suites, need a TiKV cluster (Docker) |
| `phpstan/` | Custom PHPStan rules |
| `scripts/` | `test-e2e.sh`, `test-e2e-apiv2.sh`, `test-e2e-suite.sh`, `generate-proto.sh`, `test.sh` |
| `bin/` | `lint.sh`, `pick-issue.sh`, `check-coverage.php`, `worktree*.sh` |
| `docs/` | User and developer docs, `docs/helpers/` knowledge base (FAQ, decisions), process docs |
| `benchmarks/`, `examples/` | Benchmarks and runnable examples |

Read `docs/helpers/faq.md` and `docs/helpers/decisions.md` before changing behavior: they record
recurring pitfalls and project decisions. Add a short entry when you learn something non-obvious;
it goes directly below the index at the top of the file (newest first), never at the end.

## Commands

PHP 8.2+ (CI runs 8.2, 8.3 and 8.4) with `ext-grpc` for the `Grpc` suite and the linters.

```bash
composer install

# Lint: PHP-CS-Fixer + Rector (dry run) + PHPStan level 9 + shellcheck + hadolint (needs both installed)
bin/lint.sh                # check only; runs every step; `composer lint` calls it
# (php-cs-fixer supports PHP syntax up to 8.5; run lint locally on PHP 8.2-8.5 — CI uses 8.2-8.4)
bin/lint.sh --fix          # Rector + php-cs-fixer first, then the checks; `composer lint:fix`
composer cs | cs-fix | phpstan | rector | rector:fix   # single tools

# Tests (the composer test scripts and CI raise memory_limit: 512M for plain runs, -1 for coverage)
composer test:unit         # Unit suite, no cluster, no ext-grpc
composer test:grpc         # Grpc suite, needs ext-grpc, skips are failures
vendor/bin/phpunit --testsuite Integration
composer test:coverage     # Unit+Grpc under a coverage driver, then the coverage floor

# E2E (Docker, see below)
make test-e2e              # RawKV on the V1TTL cluster, then TxnKV on the V1 cluster
composer test:e2e          # the same run, through composer
composer test:e2e:raw      # RawKV suite only, needs a running V1TTL cluster
composer test:e2e:txn      # TxnKV suite only, needs a running V1 cluster
composer test:e2e:apiv2    # API V2 suite only, needs an API V2 cluster
make test-e2e-apiv2        # API V2 suite on its own cluster

# Mutation testing (Infection, needs a coverage driver: PCOV or Xdebug)
composer mutation          # run the analysis and enforce the MSI floor
composer mutation:show     # same, but print the surviving mutants

make help                  # all make targets (install, up, down, clean, shell, example, proto-generate)
```

The Makefile and the runner scripts use the Compose v2 plugin (`docker compose`) and fall
back to the v1 binary (`docker-compose`) when the plugin is missing: the Makefile resolves the
command once into `$(COMPOSE)`, and the scripts share the detection in `scripts/lib/compose.sh`
(with `compose_running_services()` for the v1-compatible readiness check). CI uses
`docker compose`.

The mutation scope is `src/Client/TxnKv/` and `src/Client/Region/` (see `infection.json` and
`docs/development.md`); its CI job runs nightly and on demand, not on every pull request.

The per-mode scripts (`composer test:e2e:raw`, `test:e2e:txn`, `test:e2e:apiv2`) run
PHPUnit on the **host**, against a cluster that is already up. They reach PD through
`PD_ENDPOINTS`; the default `pd:2379` is a compose service name and resolves only inside
the compose network, so on the host use the published port
(`PD_ENDPOINTS=localhost:${PD_PORT:-2379}`). The API V2 lane additionally needs
`TIKV_ALT_KEYSPACE` (a second keyspace that must exist in the cluster) and sets
`TIKV_API_VERSION=2` itself, so it cannot skip its whole suite and report a green run
that tested nothing.

## Docker Compose

Three files, one project name:

| Files | Cluster | Used for |
|---|---|---|
| `docker-compose.yml` | PD + 3 TiKV, `tikv.toml` (V1TTL, `enable-ttl`) | RawKV E2E, `make up` |
| `docker-compose.yml` + `docker-compose.txnkv.yml` | `tikv-v1.toml` (V1, no TTL) | TxnKV E2E |
| `docker-compose.yml` + `docker-compose.apiv2.yml` | `tikv-apiv2.toml` (API V2) | API V2 E2E (`scripts/test-e2e-apiv2.sh`) |

The clusters are mutually exclusive in time: tear one down (`docker compose down -v`) before
starting the next, because TiKV cannot switch API mode on an existing volume.

The E2E tests run **inside the compose network** (service `php-client` or `php-test`) and reach PD
at `pd:2379` through the `PD_ENDPOINTS` environment variable. They never dial the published host
ports. TiKV and PD advertise their compose service names (`tikv1:20160`, `pd:2379`), which only
resolve inside the network, so the published host ports are for manual use of PD only (HTTP API,
`curl`, gRPC to PD).

Every published port is bound to `127.0.0.1`, never to `0.0.0.0`: the development cluster has no
authentication and no transport security, so it must not be reachable from other hosts. A workflow
that dials it from another machine needs an SSH tunnel or an explicit local override — do not drop
the loopback prefix. `tests/Unit/Ci/DockerComposePortBindingTest.php` fails the build if a
`docker-compose*.yml` publishes a port without it (issue #318, SEC-15).

Host ports are variables: `PD_PORT` (2379), `TIKV1_PORT` (20160), `TIKV2_PORT` (20161),
`TIKV3_PORT` (20162). `bin/worktree.sh` writes free ports and a unique `COMPOSE_PROJECT_NAME` to
`.env.worktree` in each worktree. Load it before running compose or the E2E scripts:

```bash
set -a && . ./.env.worktree && set +a
make test-e2e
```

Because the project name is unique per worktree and the tests run in the compose network, E2E runs
of several worktrees do not collide. `bin/worktree-teardown.sh` stops the stacks of all three file
combinations (and the `test` profile); `bin/worktree-done.sh` calls it.

The `php-client` and `php-test` images run as an unprivileged `app` user, and Compose builds that
user with the host owner's `HOST_UID`/`HOST_GID` (default `1000`). The IDs matter because `.:/app`
is a bind mount: Composer and PHPUnit must be able to write `vendor/` and `.phpunit.cache/` in the
checkout. The `Makefile` and the E2E runner scripts export both from `id -u`/`id -g`, so `make` and
`composer test:e2e` need no setup; a direct `docker compose` call needs them in the environment
(`HOST_UID=$(id -u) HOST_GID=$(id -g) docker compose ...`), and changing them needs `make build`
because they are build args. A host GID that collides with an Alpine system group falls back to a
free GID for `app` (the bind mount is governed by the owner UID), a host UID that already exists is
reused numerically, and `APP_UID=0` is refused. The base image is pinned by digest, and
`.dockerignore` keeps local credentials (`**/*.pem`, `**/*.crt`, `**/*.key`, `**/*.p12`, …) and
`**/.env*` files out of every layer. Existing checkouts whose `vendor/` and `.phpunit.cache/` were
created by the old root container need a one-time `sudo chown -R "$(id -u):$(id -g)" vendor
.phpunit.cache` (see `docs/helpers/faq.md`).

## CI

`.github/workflows/ci.yml` runs on pull requests to `master` and on pushes to `master`. The
`changes` job detects documentation-only changes and the `docs` job checks them fast. `lint`,
the unit matrix, `grpc-unit-tests`, `integration-tests`, `e2e-tests` and `e2e-tests-apiv2` run only
for code changes. None of them has a path filter of its own: a pull request that touches only
`tests/Unit/**` still runs both E2E jobs, and `tests/Unit/Ci/CiWorkflowGateTest.php` fails when a
narrower gate, a `paths` trigger filter (block or flow style) or a weakened `ci-ok` aggregation is
reintroduced (issue #365). `ci-ok` aggregates the
results and is the check to require. The `lint` job does
the setup (PHP, Composer, hadolint), runs `composer audit --locked` and then `bin/lint.sh`. Workflow runs of external
contributors need maintainer approval (repository setting); there is no custom actor gate.
The `lint` job also fetches `standard/pick-issue.sh` from `crazy-goat/.github` main and
fails when `bin/pick-issue.sh` differs. The mutable fetch is intentional drift detection
(issue #1091). Sync by copying the upstream file over `bin/pick-issue.sh` exactly in the
pull request; see `docs/workflow.md` ("Shared standard files"). If the check fails with
`pick-issue.sh fetch failed`, retry the job instead; do not sync `bin/pick-issue.sh`.

The `grpc-unit-tests` job runs the `Unit` and `Grpc` suites together under PCOV, uploads the Clover
report as the `coverage-clover` artifact and enforces the coverage floor with
`bin/check-coverage.php`. The floor is a ratchet: it lives in `DEFAULT_COVERAGE_FLOOR` in that
script and only moves up. `composer test:coverage` reproduces the same run and the same check
locally (it needs `ext-grpc` and a coverage driver: PCOV, or Xdebug in `coverage` mode).

## Conventions

- `declare(strict_types=1)` in every file, PSR-12 via `.php-cs-fixer.dist.php` (`@PER-CS2x0`), PHPStan level 9,
  Rector for PHP 8.2. All key ordering goes through `Client\Util\KeyOrder` (enforced by a PHPStan rule).
- Commit style: `type: subject (#N)` (`feat`, `fix`, `perf`, `test`, `docs`, `chore`, `ci`).
  Branches and worktrees follow `docs/workflow.md`.
- New code gets tests: unit tests in `tests/Unit/` mirroring `src/Client/`. Tests that need
  `ext-grpc` are listed in the `Grpc` suite in `phpunit.xml`, not in `Unit`.
- Update `CHANGELOG.md` under `## [Unreleased]` in every user-visible change.
- `composer.lock` is committed and CI installs from it. `config.platform.php` pins resolution to
  PHP 8.2.0, the lowest supported version. Update with `composer update <package>`. Do not run a
  bare `composer update` without reviewing the lock diff. See `docs/helpers/decisions.md`.
