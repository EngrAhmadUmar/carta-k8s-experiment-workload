#!/usr/bin/env bash
# Experiment 4: failure and recovery (3 scenarios × 3 replicates).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

source "${ROOT}/scripts/lib/common.sh"
load_env

REPLICATES="${REPLICATES:-3}"
SCENARIOS="${SCENARIOS:-INGRESS_POD,BACKEND_POD,CONTROLLER_POD}"
TEST_CLI_TIMEOUT_MS="${TEST_CLI_TIMEOUT_MS:-5400000}"

IFS=',' read -r -a SCENARIO_ARRAY <<< "$SCENARIOS"
for scenario in "${SCENARIO_ARRAY[@]}"; do
  scenario="$(echo "$scenario" | xargs)"
  for ((r = 1; r <= REPLICATES; r++)); do
    export FAILURE_SCENARIO="$scenario"
    export REPLICATE_ID="$r"
    export EXPERIMENT_RUN_LABEL="exp4-${scenario}-r${r}"
    echo "━━━ Experiment 4: ${scenario} replicate ${r} ━━━"
    node "${ROOT}/node_modules/react-scripts/scripts/test.js" \
      --env=node --maxWorkers=1 --verbose --no-cache --watchAll=false --forceExit \
      --testPathPattern=experiment-4-failure-recovery \
      --testTimeout="${TEST_CLI_TIMEOUT_MS}"
    sleep "${COOLDOWN_SECONDS:-120}"
  done
done

echo "Done. Results: ${ROOT}/multi-node-results/experiment-4/"
