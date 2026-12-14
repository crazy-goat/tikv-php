#!/bin/bash
#
# API V2 E2E lane.
#
# Runs the E2E-ApiV2 suite against a cluster whose TiKV nodes run with
# storage.api-version = 2, which the default docker-compose.yml cluster does
# not. Kept separate from scripts/test-e2e.sh so the V1 suites keep running
# against a V1 cluster.
set -euo pipefail

COMPOSE_FILES=(-f docker-compose.yml -f docker-compose.apiv2.yml)

# Docker Compose v2 ships as a `docker` plugin; the v1 binary is the
# fallback for installations that still have it.
# shellcheck source=scripts/lib/compose.sh
. "$(dirname "$0")/lib/compose.sh"
# Shared readiness gate (issue #905): services running, every store Up and
# the region layout settled — the same gate the V1 lane uses.
# shellcheck source=scripts/lib/wait-for-cluster.sh
. "$(dirname "$0")/lib/wait-for-cluster.sh"

# A second, non-default keyspace: the suite proves that identical user keys
# stay isolated once the keyspace ID becomes part of the encoded key.
PRIMARY_KEYSPACE="${TIKV_KEYSPACE:-php-e2e-primary}"
ALT_KEYSPACE="${TIKV_ALT_KEYSPACE:-php-e2e-alt}"

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

compose() {
    "${COMPOSE[@]}" "${COMPOSE_FILES[@]}" --profile test "$@"
}

# shellcheck disable=SC2329 # invoked by the EXIT trap
cleanup() {
    echo ""
    echo -e "${YELLOW}Cleaning up...${NC}"
    compose down -v --remove-orphans 2>/dev/null || true
}

create_keyspace() {
    # PD exposes keyspace creation over HTTP only; LoadKeyspace (the gRPC
    # call the client uses) only reads an existing keyspace. PD answers 500
    # when it cannot split regions for the new keyspace, which in practice
    # means not all stores are up yet — so let the body reach the log.
    compose exec -T pd wget -qO- \
        --header='Content-Type: application/json' \
        --post-data="{\"name\":\"$1\"}" \
        http://127.0.0.1:2379/pd/api/v2/keyspaces
}

trap cleanup EXIT

echo -e "${YELLOW}Step 1: Starting API V2 TiKV cluster...${NC}"
compose up -d pd tikv1 tikv2 tikv3

echo ""
echo -e "${YELLOW}Step 2: Waiting for cluster to be ready...${NC}"
if ! wait_for_cluster "cluster"; then
    compose ps
    compose logs --tail=50
    exit 1
fi

echo ""
echo -e "${YELLOW}Step 3: Installing dependencies...${NC}"
compose run --rm --no-deps php-client composer install --no-interaction --prefer-dist --no-progress

echo ""
echo -e "${YELLOW}Step 4: Creating keyspaces '${PRIMARY_KEYSPACE}' and '${ALT_KEYSPACE}'...${NC}"
create_keyspace "$PRIMARY_KEYSPACE"
create_keyspace "$ALT_KEYSPACE"

echo ""
echo -e "${YELLOW}Step 5: Running API V2 E2E tests...${NC}"
TEST_EXIT_CODE=0
# --fail-on-skipped: the environment above leaves the suite without a
# legitimate skip, so a skipped test means the lane did not test what it
# claims to test (issue #361).
compose run --rm --no-deps \
    -e PD_ENDPOINTS=pd:2379 \
    -e TIKV_API_VERSION=2 \
    -e TIKV_KEYSPACE="$PRIMARY_KEYSPACE" \
    -e TIKV_ALT_KEYSPACE="$ALT_KEYSPACE" \
    php-test vendor/bin/phpunit --testsuite E2E-ApiV2 --testdox --fail-on-skipped \
    --fail-on-empty-test-suite --no-coverage ||
    TEST_EXIT_CODE=$?

echo ""
if [ "$TEST_EXIT_CODE" -eq 0 ]; then
    echo -e "${GREEN}==========================================${NC}"
    echo -e "${GREEN}All API V2 E2E tests passed!${NC}"
    echo -e "${GREEN}==========================================${NC}"
else
    echo "Some API V2 E2E tests failed!"
fi

exit "$TEST_EXIT_CODE"
