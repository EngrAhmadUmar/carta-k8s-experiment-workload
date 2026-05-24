#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
source "${ROOT}/scripts/lib/common.sh"
load_env

require_cmd kubectl
require_cmd node

echo "Kubeconfig: ${KUBECONFIG}"
kubectl --kubeconfig="${KUBECONFIG}" cluster-info >/dev/null
kubectl --kubeconfig="${KUBECONFIG}" get nodes
kubectl --kubeconfig="${KUBECONFIG}" -n "${K8S_NAMESPACE}" get pods
kubectl --kubeconfig="${KUBECONFIG}" -n "${K8S_NAMESPACE}" get deployment carta-controller

if ! kubectl --kubeconfig="${KUBECONFIG}" top nodes >/dev/null 2>&1; then
  echo "WARN: metrics-server not available (Experiment 3 CPU sampling may be limited)"
fi

echo "Cluster verification passed."
