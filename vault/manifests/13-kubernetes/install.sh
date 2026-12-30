#!/usr/bin/env bash
# kind 클러스터(kind-learn) 에 Vault(Helm 차트 0.35.0, dev 모드 + Agent Injector) 와 Vault Secrets Operator(2.0.0) 를 설치한다.
#   네임스페이스 vault: vault-0(dev, 루트 토큰 learn-k8s-root, 서비스 vault:8200), vault-agent-injector
#   네임스페이스 vault-secrets-operator-system: VSO (기본 VaultConnection → http://vault.vault.svc:8200)
# 이미지는 호스트 docker 로 받아 kind 노드에 넣는다. 제거: helm -n vault uninstall vault; helm -n vault-secrets-operator-system uninstall vso
set -euo pipefail
CTX=${LEARN_KUBE_CONTEXT:-kind-learn}
KIND_NAME=${CTX#kind-}
VAULT_TAG=2.2.3; INJECTOR_TAG=1.8.0; VSO_TAG=2.0.0
for img in hashicorp/vault:$VAULT_TAG hashicorp/vault-k8s:$INJECTOR_TAG hashicorp/vault-secrets-operator:$VSO_TAG busybox:1.36; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull "$img"
  kind load docker-image "$img" --name "$KIND_NAME"
done
helm repo add hashicorp https://helm.releases.hashicorp.com >/dev/null 2>&1 || true
helm repo update hashicorp >/dev/null
helm --kube-context "$CTX" upgrade --install vault hashicorp/vault --version 0.35.0 -n vault --create-namespace \
  --set server.dev.enabled=true --set server.dev.devRootToken=learn-k8s-root \
  --set server.image.tag=$VAULT_TAG --set server.logLevel=info \
  --set injector.enabled=true --set injector.image.tag=$INJECTOR_TAG --set injector.agentImage.tag=$VAULT_TAG \
  --set injector.logLevel=debug \
  --wait --timeout 300s
helm --kube-context "$CTX" upgrade --install vso hashicorp/vault-secrets-operator --version $VSO_TAG -n vault-secrets-operator-system --create-namespace \
  --set defaultVaultConnection.enabled=true --set defaultVaultConnection.address=http://vault.vault.svc:8200 \
  --set controller.manager.image.tag=$VSO_TAG \
  --wait --timeout 300s
kubectl --context "$CTX" -n vault wait pod/vault-0 --for=condition=Ready --timeout=180s   # dev 모드 StatefulSet 은 OnDelete 전략이라 rollout status 불가
kubectl --context "$CTX" -n vault get pods
kubectl --context "$CTX" -n vault-secrets-operator-system get pods
