#!/usr/bin/env bash
# Creates the kind cluster if needed, builds the images, loads them into the cluster and deploys everything.
#   IMAGE_REGISTRY, IMAGE_TAG  the images to deploy, as sbt builds them (default ghcr.io/azhulinski, dev)
#   SKIP_BUILD=1               use images already built
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=resale-market
REGISTRY="${IMAGE_REGISTRY:-ghcr.io/azhulinski}"
TAG="${IMAGE_TAG:-dev}"
SERVICES=(listings orders payments-mock feed)
kc() { kubectl --context "kind-$CLUSTER" -n resale-market "$@"; }

kind get clusters | grep -qx "$CLUSTER" || kind create cluster --config k8s/kind-cluster.yaml
[[ "${SKIP_BUILD:-}" == 1 ]] || IMAGE_REGISTRY="$REGISTRY" IMAGE_TAG="$TAG" sbt -batch Docker/publishLocal
for s in "${SERVICES[@]}"; do
  kind load docker-image --name "$CLUSTER" "$REGISTRY/resale-market-$s:$TAG"
done

kubectl kustomize k8s |
  sed -E "s#ghcr.io/azhulinski/(resale-market-[a-z-]+):dev#$REGISTRY/\1:$TAG#" |
  kubectl --context "kind-$CLUSTER" apply -f -

kc wait --for=condition=complete job/kafka-topics --timeout=5m
for s in "${SERVICES[@]}"; do kc rollout status "deployment/$s" --timeout=5m; done
kc get pods
