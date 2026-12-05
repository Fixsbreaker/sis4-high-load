#!/usr/bin/env bash
# Creates the kind cluster (if needed) and deploys everything: metrics-server, PostgreSQL,
# Redis, Kafka, the API with its HPA, the worker, Prometheus. Idempotent.
# Needs Docker (8 GB for the VM), kubectl, kind (go install sigs.k8s.io/kind@v0.30.0) and Go.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$PATH:$(go env GOPATH)/bin"
if ! kind get clusters 2>/dev/null | grep -qx polls; then
  kind create cluster --config k8s/kind-config.yaml --image kindest/node:v1.34.0
fi
kubectl config use-context kind-polls >/dev/null
# Public images are pulled by the nodes themselves; only the service image is loaded.
scripts/k8s_build.sh
kubectl apply -k k8s/metrics-server >/dev/null
kubectl kustomize --load-restrictor=LoadRestrictionsNone k8s/app | kubectl apply -f - >/dev/null
kubectl apply -f k8s/observability/prometheus.yaml >/dev/null
kubectl -n polls rollout status statefulset/postgres --timeout=300s
kubectl -n polls rollout status statefulset/redis --timeout=300s
kubectl -n polls rollout status statefulset/kafka --timeout=300s
kubectl -n polls rollout restart deployment/polls-api deployment/polls-worker >/dev/null # pick up a rebuilt image
kubectl -n polls rollout status deployment/polls-api --timeout=300s
kubectl -n polls rollout status deployment/polls-worker --timeout=300s
kubectl -n polls rollout status deployment/prometheus --timeout=300s
kubectl -n kube-system rollout status deployment/metrics-server --timeout=300s
kubectl -n polls get pods -o wide
