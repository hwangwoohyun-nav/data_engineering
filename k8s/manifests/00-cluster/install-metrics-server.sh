#!/usr/bin/env bash
# metrics-server 설치 (kubectl top, HPA 에 필요)
# kind 노드의 kubelet 은 자체 서명 인증서라서 --kubelet-insecure-tls 를 붙여야 한다 (학습용. 운영에서는 금지)
set -euo pipefail
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
kubectl patch -n kube-system deploy metrics-server --type=json \
  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
kubectl rollout status -n kube-system deploy/metrics-server --timeout=180s
until kubectl top nodes >/dev/null 2>&1; do sleep 3; done
echo "metrics-server ready"; kubectl top nodes
