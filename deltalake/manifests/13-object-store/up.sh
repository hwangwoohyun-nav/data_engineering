#!/usr/bin/env bash
# 수동 실습용: kind-learn 의 learn-deltalake 네임스페이스에 RustFS 를 띄우고 localhost:19000 으로 포워딩한다.
set -euo pipefail
cd "$(dirname "$0")/../.."
NS=learn-deltalake; CTX=${LEARN_KUBE_CONTEXT:-kind-learn}
kubectl --context "$CTX" create ns "$NS" --dry-run=client -o yaml | kubectl --context "$CTX" apply -f -
kubectl --context "$CTX" -n "$NS" create secret generic s3-creds --from-env-file=.env --dry-run=client -o yaml | kubectl --context "$CTX" apply -f -
kubectl --context "$CTX" -n "$NS" apply -f manifests/13-object-store/rustfs.yaml
kubectl --context "$CTX" -n "$NS" rollout status deploy/rustfs --timeout=300s
echo "kubectl --context $CTX -n $NS port-forward svc/rustfs 19000:9000   # 그 뒤 LEARN_S3_ENDPOINT=http://localhost:19000"
