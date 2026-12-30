# 13 Kubernetes 연계

한 줄 요약: **파드는 자기 ServiceAccount 의 JWT(projected token) 로 Vault 에 로그인하고, Vault 는 그 JWT 를 API 서버 TokenReview 로 검증한 뒤 role 에 바인딩된 SA 이름/네임스페이스(/audience) 와 맞춰 토큰을 준다.** 앱이 Vault 를 몰라도 되게 하는 방법은 둘: Agent Injector(웹훅이 init+사이드카를 붙여 `/vault/secrets/` 에 파일 렌더·갱신) 와 Vault Secrets Operator(`VaultStaticSecret` 이 k8s Secret 으로 동기화).

대응 테스트: [tests/test_13_kubernetes.py](../tests/test_13_kubernetes.py) (5개; kind `kind-learn` 에 [manifests/13-kubernetes/install.sh](../manifests/13-kubernetes/install.sh) 로 Vault Helm 차트 0.35.0(dev 모드, 루트 토큰 `learn-k8s-root`) + Injector 1.8.0 + VSO 2.0.0, 네임스페이스 `learn-vault-13`, 매니페스트 `app-injected.yaml`/`app-init-only.yaml`/`vso.yaml`)

## 핵심 개념

### kubernetes 인증 메서드
- `auth/<path>/config` 에 `kubernetes_host=https://kubernetes.default.svc:443` 만 주면 Vault 파드 자신의 SA 토큰과 CA 로 TokenReview 를 부른다(차트가 `system:auth-delegator` 를 바인딩). 외부 Vault 라면 `token_reviewer_jwt`/`kubernetes_ca_cert` 가 필요.
- role: `bound_service_account_names`, `bound_service_account_namespaces`, `audience`, `policies`, `ttl`. 로그인 응답 `metadata` 에 `service_account_name/namespace/uid`, `role`. 엔터티 alias 이름은 **SA UID**(`alias_name_source` 기본 `serviceaccount_uid`) → SA 를 지우고 같은 이름으로 다시 만들면 다른 엔터티.
- JWT 는 1회용이 아니다(매번 TokenReview). SA 를 지우면 API 서버가 `serviceaccounts "x" not found` 로 거부하지만 인증 캐시 때문에 수 초 걸릴 수 있다.
- 거부: 다른 SA `service account name not authorized`, 다른 네임스페이스 `namespace not authorized`, 없는 role `invalid role name "nope"`(400), 서명 변조 403.
- **audience**: `kubectl create token` 과 파드 기본 마운트 토큰의 aud 는 API 서버(`https://kubernetes.default.svc.cluster.local`). role 에 `audience=vault` 를 걸면 `--audience=vault` 로 발급한 projected 토큰만 받고 기본 토큰은 `invalid audience (aud) claim`. **role 에 audience 가 없으면 어떤 aud 의 토큰도 받는다**(Vault 가 JWT 의 aud 를 TokenReview 에 그대로 넘긴다) → Vault 전용 audience 를 거는 게 권장이지만, 그러면 Injector 는 `auth-config-token_path` 로 projected 볼륨 토큰을, VSO 는 `audiences` 를 맞춰 줘야 한다. 이 장은 Injector/VSO 가 기본 토큰을 쓰므로 `app` role 엔 audience 를 두지 않았다.

### Agent Injector (뮤테이팅 웹훅)
애노테이션 `vault.hashicorp.com/agent-inject: "true"`, `role`, `auth-path`, `agent-inject-secret-<파일>: <경로>`, `agent-inject-template-<파일>`(consul-template), `template-static-secret-render-interval`, `agent-inject-perms-<파일>`.
- 파드에 **init 컨테이너 `vault-agent-init`**(첫 렌더가 끝나야 앱이 뜬다) + **사이드카 `vault-agent`**(갱신) 가 붙고, `vault-secrets` 볼륨은 `emptyDir medium: Memory`(디스크에 안 남는다). 앱 컨테이너엔 토큰이 없고 사이드카만 `/home/vault/.vault-token` 을 가진다(그 토큰의 `path` 는 `auth/<path>/login`, meta 에 SA).
- KV 가 바뀌면 render interval 안에 파일이 갱신된다(사이드카가 재렌더). 애노테이션 블록 스칼라(`|`) 끝의 개행이 파일에 붙는다.
- `agent-pre-populate-only: "true"`: init 컨테이너만, 사이드카 없음 → 이후 비밀이 바뀌어도 파일은 그대로(배치 잡). 바인딩 안 된 SA 로 띄우면 init 컨테이너가 로그인 실패를 반복해 파드가 `Pending`(Init:0/1) 에 머문다.

### Vault Secrets Operator
`VaultConnection`(차트 `defaultVaultConnection` → `vault-secrets-operator-system/default`) → `VaultAuth`(method kubernetes, mount, role, serviceAccount) → `VaultStaticSecret`(mount/type kv-v2/path, `refreshAfter`, `destination.create`, labels).
- 결과 k8s Secret 에 KV 의 키들 + **`_raw`**(Vault 응답 전체 JSON). `ownerReferences` 가 VaultStaticSecret → VSS 를 지우면 Secret 도 삭제. Secret 을 손으로 지우면 다시 만든다. `refreshAfter`(5s) 마다 동기화하고 `status.secretMAC`(hmacSecretData) 로 변경 감지. `VaultAuth.status.valid`.
- VSO 는 자기 토큰을 Vault 에서 받아(`app` SA) 읽기만 하고, 파드는 평범한 k8s Secret 을 쓰므로 앱 변경 없음. 대신 Secret 은 etcd 에 있으니 k8s RBAC/암호화가 비밀의 경계가 된다(Injector 는 메모리 볼륨).

## 헷갈렸던 점 / 함정
- dev 모드 StatefulSet 은 `OnDelete` 전략이라 `rollout status` 가 안 된다 → `kubectl wait pod/vault-0 --for=condition=Ready`.
- Helm 차트 기본 이미지 태그(2.2.2) 와 로컬 2.2.3 이 달라 `server.image.tag`/`injector.agentImage.tag` 를 맞추고 `kind load` 했다. Injector 의 기본 `AGENT_INJECT_VAULT_ADDR` 는 `http://vault.vault.svc:8200`(tlsDisable).
- 테스트는 `kubectl port-forward svc/vault` 로 hvac 를 붙이고 모듈 끝에 네임스페이스·마운트를 지운다. 사이드카가 어떤 메서드로 로그인했는지는 info 로그에 안 나오므로 사이드카 토큰을 꺼내 `lookup-self` 로 확인했다.

## 오해 → 실제
- 오해: role 에 `audience=vault` 를 걸어도 파드의 기본 SA 토큰으로 로그인된다. → 실제: 기본 토큰 aud 는 API 서버라 `invalid audience (aud) claim`. Injector/VSO 는 기본 토큰을 쓰므로 role 에 audience 를 빼거나 projected 토큰을 설정해야 한다.
- 오해: role 에 audience 가 없으면 Vault 가 API 서버 audience 로 검증해 다른 aud 토큰을 거부한다. → 실제: 어떤 aud 든 통과한다.
- 오해: SA 를 지우면 그 JWT 는 즉시 거부된다. → 실제: 거부되지만 인증 캐시로 수 초 걸릴 수 있다(wait_for).
- 오해: 렌더 파일은 템플릿 그대로다. → 실제: 애노테이션 `|` 의 끝 개행이 붙는다(`strip()`).

(SA JWT/TokenReview 로그인, 다른 SA·네임스페이스 403, init+사이드카, `/vault/secrets` 갱신, pre-populate-only, VSO Secret 생성·갱신·owner 삭제는 예측대로.)

## 참고
- kubernetes 인증: https://developer.hashicorp.com/vault/docs/auth/kubernetes , API: https://developer.hashicorp.com/vault/api-docs/auth/kubernetes
- Helm 차트: https://developer.hashicorp.com/vault/docs/platform/k8s/helm , Agent Injector 애노테이션: https://developer.hashicorp.com/vault/docs/platform/k8s/injector/annotations
- Vault Secrets Operator: https://developer.hashicorp.com/vault/docs/platform/k8s/vso , CRD(VaultStaticSecret/VaultAuth): https://developer.hashicorp.com/vault/docs/platform/k8s/vso/api-reference
- Kubernetes TokenReview / projected token: https://kubernetes.io/docs/reference/access-authn-authz/service-accounts-admin/
