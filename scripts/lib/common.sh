#!/usr/bin/env bash
set -euo pipefail

load_env() {
  if [[ -f .env ]]; then
    set -a
    # shellcheck disable=SC1091
    source .env
    set +a
  fi
  export CI="${CI:-true}"
  export KUBECONFIG="${KUBECONFIG:-${HOME}/.kube/config}"
  export K8S_NAMESPACE="${K8S_NAMESPACE:-carta-app}"
  export EXPERIMENT_STRICT_ASSERTIONS="${EXPERIMENT_STRICT_ASSERTIONS:-false}"
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || { echo "Missing required command: $1" >&2; exit 1; }
}
