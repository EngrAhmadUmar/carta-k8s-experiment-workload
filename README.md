# CARTA Kubernetes Experiment Workload

Instrumented workload generator for the MSc dissertation:

**Optimizing Kubernetes Ingress and Load Balancing for Scientific Visualization: A Case Study on CARTA**

This repository contains the Jest/TypeScript test suite used to simulate concurrent CARTA users, collect application-level performance metrics, inject controlled failures, and export structured JSON/CSV results.

## Reproducibility triangle

| Artifact | Repository |
|----------|------------|
| Cluster + CARTA deployment | [carta-experimental-setup-infrastructure](https://github.com/EngrAhmadUmar/carta-experimental-setup-infrastructure) |
| **Workload generator (this repo)** | `carta-k8s-experiment-workload` |
| Published experiment results | [carta-k8s-experiment-results](https://github.com/EngrAhmadUmar/carta-k8s-experiment-results) |

## Container images (dissertation Appendix)

| Component | Image |
|-----------|-------|
| Controller | `mrahmadumar/carta-controller:working` |
| Backend | `mrahmadumar/carta-backend:latest` |

## Quick start

```bash
git clone https://github.com/EngrAhmadUmar/carta-k8s-experiment-workload.git
cd carta-k8s-experiment-workload
cp .env.example .env   # edit KUBECONFIG, URLs, datasets
npm install            # also builds protobuf
npm run verify:cluster
```

Run a single experiment:

```bash
# Experiment 1 — Ingress comparison (matrix script)
./scripts/run-experiment-1-replicates.sh

# Experiment 3 — scalability ladder
./scripts/run-experiment-3-scalability.sh

# Experiment 4 — failure recovery
./scripts/run-experiment-4-replicates.sh
```

Results are written to `multi-node-results/experiment-{N}/`.

See **[REPRODUCE.md](REPRODUCE.md)** for the full end-to-end procedure.

## Experiments

| Test file | Dissertation | Description |
|-----------|--------------|-------------|
| `baseline-experiment.test.ts` | §6.1 | Connection storm — session establishment baseline |
| `experiment-1-enhanced-workload.test.ts` | Exp 1 / §6.2 | Ingress (NGINX vs Traefik), steady + failover |
| `experiment-2-enhanced-workload.test.ts` | Exp 2 / §6.3 | Backend resource profile grid search |
| `experiment-3-resource-optimization.test.ts` | Exp 3 / §6.4 | Scalability ladder + resource efficiency |
| `experiment-4-failure-recovery.test.ts` | Exp 4 / §6.5 | Ingress / backend / controller pod failure |

## Requirements

- Node.js ≥ 18
- `kubectl` configured for your cluster
- Running CARTA stack (see infrastructure repo)
- Test datasets on cluster PVC (`HD163296_CO_2_1.fits`, etc.)
- DNS or `/etc/hosts` entries for ingress URLs

## Output layout

```
multi-node-results/
├── experiment-1/   # experiment-1-*.json
├── experiment-2/   # experiment-2-*.json
├── experiment-3/   # experiment-3-*.json + CSV sidecars
├── experiment-4/   # experiment-4-*.json + CSV sidecars
└── baseline/       # baseline-experiment-*.json
```

Validate a result file:

```bash
./scripts/validate-result.sh multi-node-results/experiment-4/experiment-4-failure-recovery-*.json
```

## Docker (optional)

```bash
docker build -t carta-experiment-workload:1.0 .
docker run --rm \
  -v "$KUBECONFIG:/kube/config:ro" \
  -e KUBECONFIG=/kube/config \
  -e SERVER_BASE_URL=ws://carta-traefik.local \
  -v "$(pwd)/multi-node-results:/app/multi-node-results" \
  carta-experiment-workload:1.0 npm run test:exp4
```

## Citation

If you use this workload generator, please cite the dissertation and the companion results dataset (`carta-k8s-experiment-results`).
