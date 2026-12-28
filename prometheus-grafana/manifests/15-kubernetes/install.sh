#!/usr/bin/env bash
# kind 클러스터(kind-learn) 에 Prometheus Operator v0.96.0 을 설치한다 (CRD + operator Deployment, 네임스페이스 prometheus-operator).
# 공식 bundle.yaml 은 default 네임스페이스에 설치하므로 네임스페이스만 바꾼다. 이미지는 호스트 docker 로 받아 kind 노드에 넣는다 (노드의 pull 시간/실패 회피).
set -euo pipefail
CTX=${LEARN_KUBE_CONTEXT:-kind-learn}
KIND_NAME=${CTX#kind-}
VER=v0.96.0
PROM_IMAGE=prom/prometheus:v3.17.0
cd "$(dirname "$0")"
for img in quay.io/prometheus-operator/prometheus-operator:$VER quay.io/prometheus-operator/prometheus-config-reloader:$VER $PROM_IMAGE python:3.12-alpine; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull "$img"
  kind load docker-image "$img" --name "$KIND_NAME"
done
[ -f bundle-$VER.yaml ] || curl -fsSL -o bundle-$VER.yaml https://github.com/prometheus-operator/prometheus-operator/releases/download/$VER/bundle.yaml
kubectl --context "$CTX" create ns prometheus-operator --dry-run=client -o yaml | kubectl --context "$CTX" apply -f -
sed 's/namespace: default/namespace: prometheus-operator/' bundle-$VER.yaml | kubectl --context "$CTX" apply --server-side -f -
kubectl --context "$CTX" -n prometheus-operator rollout status deploy/prometheus-operator --timeout=180s
kubectl --context "$CTX" get crd | grep monitoring.coreos.com
