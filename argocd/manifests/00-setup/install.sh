#!/usr/bin/env bash
# Argo CD + 학습용 Gitea 를 kind 클러스터(컨텍스트 kind-learn) 에 설치한다. 여러 번 실행해도 된다.
#   ARGOCD_VERSION  설치할 Argo CD 버전 (기본 v3.6.7; argocd CLI 와 같은 버전을 쓴다)
#   LEARN_KUBE_CONTEXT  대상 컨텍스트 (기본 kind-learn)
#   LEARN_GITEA_PASSWORD  Gitea 관리자(learn) 비밀번호 (기본 learn-gitea-pw0; 로컬 학습용)
set -euo pipefail
cd "$(dirname "$0")"
CTX="${LEARN_KUBE_CONTEXT:-kind-learn}"
VER="${ARGOCD_VERSION:-v3.6.7}"
GITEA_USER=learn
GITEA_PASSWORD="${LEARN_GITEA_PASSWORD:-learn-gitea-pw0}"
k() { kubectl --context "$CTX" "$@"; }

echo "== Argo CD $VER → namespace argocd"
k get ns argocd >/dev/null 2>&1 || k create ns argocd
# CRD 가 커서 client-side apply 의 annotation 한도(256KiB)에 걸릴 수 있으므로 server-side apply
k apply -n argocd --server-side --force-conflicts \
  -f "https://raw.githubusercontent.com/argoproj/argo-cd/${VER}/manifests/install.yaml"
k -n argocd rollout status deploy/argocd-server --timeout=300s
k -n argocd rollout status deploy/argocd-repo-server --timeout=300s
k -n argocd rollout status sts/argocd-application-controller --timeout=300s
# applicationset-controller 는 argocd-server 가 server.secretkey 를 만들기 전에 뜨면 webhook 핸들러(:7000) 없이 돈다 → 한 번 재시작 (12장)
k -n argocd rollout restart deploy/argocd-applicationset-controller
k -n argocd rollout status deploy/argocd-applicationset-controller --timeout=300s

echo "== Gitea → namespace gitea"
k apply -f gitea.yaml
k -n gitea rollout status deploy/gitea --timeout=300s
# 관리자 계정 (이미 있으면 그대로 둔다)
if ! k -n gitea exec deploy/gitea -- gitea admin user list 2>/dev/null | awk '{print $2}' | grep -qx "$GITEA_USER"; then
  k -n gitea exec deploy/gitea -- gitea admin user create --admin \
    --username "$GITEA_USER" --password "$GITEA_PASSWORD" --email "$GITEA_USER@example.com" \
    --must-change-password=false
fi

echo "== 완료"
echo "Argo CD admin 초기 비밀번호: kubectl --context $CTX -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d"
echo "Gitea: kubectl --context $CTX -n gitea port-forward svc/gitea 13000:3000  (사용자 $GITEA_USER)"
