#!/usr/bin/env bash
#
# Experiment 2 replication matrix: ingress controller × failover mode × replicates.
# Same orchestration as run-experiment-1-replicates.sh; output under multi-node-results/experiment-2/.
#
# Usage:
#   ./run-experiment-2-replicates.sh
#   REPLICATES=2 ./run-experiment-2-replicates.sh
#   CONTROLLERS=nginx STEADY_ONLY=1 ./run-experiment-2-replicates.sh
#
# Before affinity vs no-affinity comparisons: reconfigure the cluster ingress to match,
# then set SESSION_AFFINITY=true or SESSION_AFFINITY=false (declared in JSON).
#
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

REPLICATES="${REPLICATES:-3}"
CONCURRENT_USERS="${CONCURRENT_USERS:-10}"
COOLDOWN_SECONDS="${COOLDOWN_SECONDS:-120}"
INCLUDE_STEADY="${INCLUDE_STEADY:-1}"
FAILOVER_ONLY="${FAILOVER_ONLY:-0}"
STEADY_ONLY="${STEADY_ONLY:-0}"
CONTROLLERS="${CONTROLLERS:-traefik,nginx}"
SESSION_AFFINITY="${SESSION_AFFINITY:-true}"
FAILOVER_DELAY_PERCENT="${FAILOVER_DELAY_PERCENT:-50}"
DATASET_FILE="${DATASET_FILE:-HD163296_CO_2_1.fits}"
DATASET_DIRECTORY="${DATASET_DIRECTORY:-\$BASE/performance}"
KUBECONFIG="${KUBECONFIG:-${HOME}/idia-carta-k8s/kubeconfig-new}"
export KUBECONFIG
export CI=true
export EXPERIMENT_STRICT_ASSERTIONS=false

LOG_DIR="${ROOT}/multi-node-results/experiment-2/logs"
mkdir -p "$LOG_DIR"

TEST_CLI_TIMEOUT_MS="${TEST_CLI_TIMEOUT_MS:-10800000}"

run_one() {
  local controller="$1"
  local failover="$2"
  local rep="$3"

  local server_url auth_url
  if [[ "$controller" == "traefik" ]]; then
    server_url="${SERVER_BASE_URL_TRAEFIK:-ws://carta-traefik.local}"
    auth_url="${AUTH_BASE_URL_TRAEFIK:-http://carta-traefik.local}"
  elif [[ "$controller" == "nginx" ]]; then
    server_url="${SERVER_BASE_URL_NGINX:-ws://carta-nginx.local:32076}"
    auth_url="${AUTH_BASE_URL_NGINX:-http://carta-nginx.local:32076}"
  else
    echo "Unknown controller: $controller (use traefik or nginx)" >&2
    return 2
  fi

  export INGRESS_CONTROLLER="$controller"
  export SERVER_BASE_URL="$server_url"
  export AUTH_BASE_URL="$auth_url"
  export ENABLE_FAILOVER="$failover"
  export CONCURRENT_USERS
  export SESSION_AFFINITY
  export FAILOVER_DELAY_PERCENT
  export DATASET_FILE
  export DATASET_DIRECTORY
  export REPLICATE_ID="$rep"
  export EXPERIMENT_RUN_LABEL="exp2-${controller}-fo${failover}-r${rep}"

  local slug="exp2-${controller}-fo${failover}-r${rep}-$(date -u +%Y%m%dT%H%M%SZ)"
  local logfile="${LOG_DIR}/${slug}.log"

  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "Run: controller=${controller} ENABLE_FAILOVER=${failover} replicate=${rep}"
  echo "  SERVER_BASE_URL=${server_url}"
  echo "  AUTH_BASE_URL=${auth_url}"
  echo "  Log: ${logfile}"
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

  set +e
  node "${ROOT}/node_modules/react-scripts/scripts/test.js" \
    --env=node \
    --maxWorkers=1 \
    --verbose \
    --no-cache \
    --watchAll=false \
    --forceExit \
    --testPathPattern=experiment-2-enhanced-workload \
    --testTimeout="${TEST_CLI_TIMEOUT_MS}" \
    >"$logfile" 2>&1 </dev/null
  local code=$?
  set -e

  if [[ "$code" -ne 0 ]]; then
    echo "Run failed (exit ${code}). Tail of log:"
    tail -n 40 "$logfile" || true
    return "$code"
  fi
  echo "Completed replicate ${rep} (${controller}, failover=${failover})"
  return 0
}

IFS=',' read -r -a CTRL_ARRAY <<< "$CONTROLLERS"

for controller in "${CTRL_ARRAY[@]}"; do
  controller="$(echo "$controller" | xargs)"
  [[ -z "$controller" ]] && continue

  if [[ "$STEADY_ONLY" == "1" ]]; then
    modes=(false)
  elif [[ "$FAILOVER_ONLY" == "1" ]]; then
    modes=(true)
  else
    modes=(true)
    if [[ "$INCLUDE_STEADY" == "1" ]]; then
      modes+=(false)
    fi
  fi

  for failover in "${modes[@]}"; do
    for ((r = 1; r <= REPLICATES; r++)); do
      run_one "$controller" "$failover" "$r"
      if (( COOLDOWN_SECONDS > 0 )); then
        echo "Cooldown ${COOLDOWN_SECONDS}s..."
        sleep "$COOLDOWN_SECONDS"
      fi
    done
  done
done

echo ""
echo "All scheduled Experiment 2 runs finished. JSON: ${ROOT}/multi-node-results/experiment-2/"
echo "Logs: ${LOG_DIR}/"
