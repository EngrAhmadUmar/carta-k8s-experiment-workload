#!/usr/bin/env bash
# Experiment 3: scalability ladder (5 → 30 users) or single resource-profile run.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

source "${ROOT}/scripts/lib/common.sh"
load_env

LADDER="${LADDER:-5,10,15,20,30}"
TEST_CLI_TIMEOUT_MS="${TEST_CLI_TIMEOUT_MS:-21600000}"

IFS=',' read -r -a USERS <<< "$LADDER"
for users in "${USERS[@]}"; do
  users="$(echo "$users" | xargs)"
  export CONCURRENT_USERS="$users"
  export REPLICATE_ID=1
  export EXPERIMENT_RUN_LABEL="exp3-scalability-${users}users"
  echo "━━━ Experiment 3: ${users} concurrent users ━━━"
  node "${ROOT}/node_modules/react-scripts/scripts/test.js" \
    --env=node --maxWorkers=1 --verbose --no-cache --watchAll=false --forceExit \
    --testPathPattern=experiment-3-resource-optimization \
    --testTimeout="${TEST_CLI_TIMEOUT_MS}"
  sleep "${COOLDOWN_SECONDS:-60}"
done

echo "Done. Results: ${ROOT}/multi-node-results/experiment-3/"
