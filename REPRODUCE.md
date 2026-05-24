# Reproducing the CARTA-on-Kubernetes Experiments

This document describes how to reproduce the four experiment families reported in the dissertation using three public artifacts.

## Overview

```
┌─────────────────────────────────────┐
│ 1. Infrastructure repo              │
│    Terraform + k3s + K8s manifests  │
│    Deploy CARTA controller/backend  │
└──────────────┬──────────────────────┘
               │
               ▼
┌─────────────────────────────────────┐
│ 2. Workload repo (this repository)  │
│    Jest tests simulate N users      │
│    Export JSON/CSV metrics          │
└──────────────┬──────────────────────┘
               │
               ▼
┌─────────────────────────────────────┐
│ 3. Results repo                     │
│    Compare your output to published │
│    dissertation-selected replicates │
└─────────────────────────────────────┘
```

## Prerequisites

1. **Cluster** — Multi-node k3s (1 control-plane + 2 workers) or equivalent; see [infrastructure repo](https://github.com/EngrAhmadUmar/carta-experimental-setup-infrastructure).
2. **Images** — Pull `mrahmadumar/carta-controller:working` and `mrahmadumar/carta-backend:latest`.
3. **Tools** — Node 18+, npm, kubectl, metrics-server (for Exp 3 resource sampling).
4. **Network** — Resolve ingress hostnames (e.g. `carta-traefik.local`, `carta-nginx.local:32076`).
5. **Data** — FITS/HDF5 test datasets on the `carta-data-pvc` volume.

## Step 1 — Deploy the testbed

Follow the infrastructure repository README to:

- Provision nodes (Terraform / OpenStack)
- Install k3s v1.34.x
- Deploy MongoDB, LDAP, controller (3 replicas), ingress (Traefik and/or NGINX)
- Mount datasets under `$BASE/performance` and `$BASE/baseline`

Record your kubeconfig path.

## Step 2 — Configure this workload repo

```bash
cp .env.example .env
```

Minimum variables:

```bash
KUBECONFIG=/path/to/kubeconfig
AUTH_BASE_URL=http://carta-traefik.local
SERVER_BASE_URL=ws://carta-traefik.local
DATASET_FILE=HD163296_CO_2_1.fits
DATASET_DIRECTORY=$BASE/performance
```

Install and verify:

```bash
npm install
npm run verify:cluster
```

## Step 3 — Run experiments

### Baseline (§6.1)

10 concurrent users, connection storm, 3 replicates:

```bash
./scripts/run-baseline-replicates.sh
```

Expected: ~25 s mean session establishment, 100% success across 30 sessions.

### Experiment 1 — Ingress (§6.2)

20 users, 30 min, NGINX vs Traefik, steady + failover:

```bash
CONCURRENT_USERS=20 ./scripts/run-experiment-1-replicates.sh
```

Failover injects ingress pod deletion mid-test (`ENABLE_FAILOVER=true`).

Key env vars: `INGRESS_CONTROLLER`, `ENABLE_FAILOVER`, `SESSION_AFFINITY`.

### Experiment 2 — Resource profiles (§6.3)

5 users, grid search across CPU/memory profiles:

1. Set backend deployment resources via infrastructure manifests **or** `kubectl set resources`.
2. Run with fixed concurrency:

```bash
CONCURRENT_USERS=5 RESOURCE_PROFILE=moderate-200m-600m \
  npm run test:exp2
```

Repeat for each of the six profiles in the dissertation Table 5.

### Experiment 3 — Scalability (§6.4)

Predefined ladder 5 → 30 users:

```bash
./scripts/run-experiment-3-scalability.sh
```

Uses moderate backend profile. Primary signal: **connection admission rate** at 30 users.

### Experiment 4 — Failure recovery (§6.5)

15 users, 20 min, failure at 5 min, 3 replicates × 3 scenarios:

```bash
./scripts/run-experiment-4-replicates.sh
```

Failure injection: `kubectl delete pod --force --grace-period=0`

| Scenario | Target |
|----------|--------|
| `INGRESS_POD` | One Traefik pod in `kube-system` |
| `BACKEND_POD` | Two `carta-backend` pods |
| `CONTROLLER_POD` | One `carta-controller` replica |

## Step 4 — Validate and compare

```bash
./scripts/validate-result.sh multi-node-results/experiment-1/experiment-1-*.json
```

Download the published dataset from [carta-k8s-experiment-results](https://github.com/EngrAhmadUmar/carta-k8s-experiment-results) and compare:

- Success rate, P50/P99 latency
- Ingress downtime (Exp 1 failover)
- Connection admission (Exp 3)
- Recovery time and session continuity (Exp 4)

Exact files used in the dissertation are listed in `manifest/final-results-manifest.csv` in the results repo.

## Failure injection specification

All Experiment 4 injections use immediate termination:

```bash
kubectl delete pod <name> -n <namespace> --force --grace-period=0
```

This matches §5.4.4 of the dissertation methodology.

## Known limitations

- Tests require a **live cluster**; there is no local mock mode.
- Absolute latency values depend on hardware, storage, and network.
- Auth credentials are test users provisioned on the cluster LDAP/backend.
- Experiment 2 resource profile changes may require manual manifest updates between runs.

## Troubleshooting

| Symptom | Check |
|---------|-------|
| Connect timeout | Backend pods starting; increase `CONNECT_RETRY_ATTEMPTS` |
| Zero-action users | Admission failure; see validate script |
| Exp 3 CPU util empty | metrics-server installed? |
| Failover not injected | `KUBECONFIG` reachable; ingress pod name resolves |

## Version pin

Tag `v1.0-dissertation` matches the dissertation submission (May 2026).
