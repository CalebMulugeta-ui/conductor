#!/usr/bin/env bash
# Installs the Helm chart on a local kind cluster and runs the in-cluster smoke test (SPEC §9, M8):
# the demo workflow (draft -> human approval -> publish -> notify) end to end, through the engine Service.
#
#   deploy/kind/smoke-test.sh            # from the repo root (Git Bash on Windows, any shell on Linux/macOS)
#
# Needs Docker, kind, helm and kubectl. Free: everything runs in local containers. Re-runnable: it reuses
# the cluster if it exists and upgrades the release. Delete it with `kind delete cluster --name conductor`.
set -euo pipefail

CLUSTER="${CLUSTER:-conductor}"
RELEASE="${RELEASE:-conductor}"
TAG="${TAG:-dev}"
CONTEXT="kind-${CLUSTER}"
CHART="deploy/helm/conductor"

cd "$(dirname "$0")/../.."

if ! kind get clusters | grep -qx "$CLUSTER"; then
  kind create cluster --name "$CLUSTER" --config deploy/kind/cluster.yaml --wait 120s
fi

if [ "${SKIP_BUILD:-}" != "1" ]; then
  docker build -q -f deploy/engine.Dockerfile -t "conductor-engine:${TAG}" .
  docker build -q -f deploy/worker.Dockerfile -t "conductor-worker:${TAG}" .
fi
# kind nodes have their own image store: copy the local images in, so no registry is needed.
kind load docker-image --name "$CLUSTER" "conductor-engine:${TAG}" "conductor-worker:${TAG}"

# Any extra arguments go to helm (e.g. --set engine.replicas=3).
helm upgrade --install "$RELEASE" "$CHART" --kube-context "$CONTEXT" \
  --set engine.image.tag="$TAG" --set worker.image.tag="$TAG" \
  --wait --timeout 5m "$@"

# A freshly loaded image with an unchanged tag doesn't change the pod spec, so restart to pick it up.
kubectl --context "$CONTEXT" rollout restart deployment -l "app.kubernetes.io/instance=${RELEASE}"
kubectl --context "$CONTEXT" rollout status deployment -l "app.kubernetes.io/instance=${RELEASE}" --timeout 5m

helm test "$RELEASE" --kube-context "$CONTEXT" --logs --timeout 5m
