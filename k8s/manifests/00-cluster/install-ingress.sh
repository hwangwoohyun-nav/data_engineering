#!/usr/bin/env bash
# ingress-nginx 설치 + control-plane 노드(포트 매핑 18080/18443이 걸린 노드)에 고정
set -euo pipefail
kubectl apply -f https://kind.sigs.k8s.io/examples/ingress/deploy-ingress-nginx.yaml
kubectl patch deploy -n ingress-nginx ingress-nginx-controller --type=merge -p '{"spec":{"template":{"spec":{"nodeSelector":{"ingress-ready":"true","kubernetes.io/os":"linux"}}}}}'
kubectl rollout status deploy -n ingress-nginx ingress-nginx-controller --timeout=180s
# admission webhook 이 뜰 때까지 대기 (너무 빨리 Ingress 만들면 "connection refused" 로 거부됨)
kubectl wait -n ingress-nginx --for=condition=complete job/ingress-nginx-admission-patch --timeout=120s
until kubectl get endpointslice -n ingress-nginx -l kubernetes.io/service-name=ingress-nginx-controller-admission -o jsonpath='{.items[0].endpoints[0].addresses[0]}' 2>/dev/null | grep -q .; do sleep 2; done
echo "ingress-nginx ready on $(kubectl get pod -n ingress-nginx -l app.kubernetes.io/component=controller -o jsonpath='{.items[0].spec.nodeName}')"
