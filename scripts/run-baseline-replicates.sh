#!/usr/bin/env bash
# Baseline connection-storm experiment (10 users × 3 replicates).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

source "${ROOT}/scripts/lib/common.sh"
load_env

REPLICATES="${REPLICATES:-3}"
TEST_CLI_TIMEOUT_MS="${TEST_CLI_TIMEOUT_MS:-3600000}"

for ((r = 1; r <= REPLICATES; r++)); do
  export REPLICATE_ID="$r"
  export EXPERIMENT_RUN_LABEL="baseline-r${r}"
  echo "━━━ Baseline replicate ${r} ━━━"
  node "${ROOT}/node_modules/react-scripts/scripts/test.js" \
    --env=node --maxWorkers=1 --verbose --no-cache --watchAll=false --forceExit \
    --testPathPattern=baseline-experiment \
    --testTimeout="${TEST_CLI_TIMEOUT_MS}"
  sleep "${COOLDOWN_SECONDS:-60}"
done

echo "Done. Results: ${ROOT}/multi-node-results/baseline/ (or experiment-results depending on test version)"
