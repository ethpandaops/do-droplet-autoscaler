#!/usr/bin/env bash
set -euo pipefail

KWOK_VERSION=v0.8.0
CRANE_VERSION=v0.22.1
CLUSTER_AUTOSCALER_IMAGE=registry.k8s.io/autoscaling/cluster-autoscaler:v1.36.2
CLUSTER=do-droplet-autoscaler-e2e
TOOLS="$PWD/build/tools"

mkdir -p "$TOOLS"
export PATH="$TOOLS:$PATH"

if [[ ! -x "$TOOLS/kwokctl" ]]; then
  for bin in kwokctl kwok; do
    curl -fsSL -o "$TOOLS/$bin" "https://github.com/kubernetes-sigs/kwok/releases/download/$KWOK_VERSION/$bin-linux-amd64"
    chmod +x "$TOOLS/$bin"
  done
fi
if [[ ! -x "$TOOLS/cluster-autoscaler" ]]; then
  curl -fsSL "https://github.com/google/go-containerregistry/releases/download/$CRANE_VERSION/go-containerregistry_Linux_x86_64.tar.gz" | tar -xz -C "$TOOLS" crane
  crane export --platform linux/amd64 "$CLUSTER_AUTOSCALER_IMAGE" - | tar -x -C "$TOOLS" cluster-autoscaler
fi

kwokctl delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
kwokctl create cluster --name "$CLUSTER" --runtime binary --wait 5m \
  --kubeconfig "$TOOLS/kubeconfig" --extra-args kube-apiserver=advertise-address=127.0.0.1
trap 'kwokctl delete cluster --name "$CLUSTER" --kubeconfig "$TOOLS/kubeconfig"' EXIT

E2E_KUBECONFIG="$TOOLS/kubeconfig" \
E2E_CLUSTER_AUTOSCALER="$TOOLS/cluster-autoscaler" \
E2E_LOG_DIR="${E2E_LOG_DIR:-$PWD/build/e2e-logs}" \
  go test -tags e2e -count=1 -timeout 20m -v ./test/e2e/
