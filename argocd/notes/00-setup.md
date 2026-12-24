# 00. 설치와 구성 요소

**한 줄 요약**: Argo CD 는 "Git 의 매니페스트(desired) 와 클러스터 상태(live) 를 비교해 맞추는 컨트롤러" 이고, 설치 직후에는 API 서버·컨트롤러·repo-server·redis 등 7개 워크로드와 3개 CRD, 모든 것을 허용하는 `default` 프로젝트가 생긴다.

## 핵심 개념
- **GitOps 의 두 상태**: *desired state* 는 Git 에 있는 매니페스트, *live state* 는 클러스터의 실제 리소스. Argo CD 의 일은 둘을 비교(diff)해 `Synced`/`OutOfSync` 를 판정하고(필요하면 `kubectl apply` 에 해당하는 sync 로 맞추고), 리소스의 건강(`Healthy`/`Progressing`/`Degraded`) 을 알려 주는 것이다.
- **구성 요소** (`kubectl -n argocd get deploy,sts`):
  | 워크로드 | 종류 | 역할 |
  |---|---|---|
  | `argocd-server` | Deployment | API(gRPC/REST) + Web UI. CLI 와 UI 가 여기에 붙는다. 상태를 갖지 않는다 |
  | `argocd-application-controller` | **StatefulSet** | 핵심 컨트롤러. 클러스터를 watch 하고 Git 결과와 비교, sync 수행. 샤딩 때 순번(ordinal) 이 필요해 StatefulSet |
  | `argocd-repo-server` | Deployment | Git clone + 매니페스트 생성(helm template / kustomize build / 디렉터리). Git 을 보는 유일한 컴포넌트 |
  | `argocd-redis` | Deployment | 생성된 매니페스트·클러스터 캐시 (휘발성, 지워져도 다시 채운다) |
  | `argocd-dex-server` | Deployment | SSO(OIDC/LDAP 등) 연동용. 로컬 계정만 쓰면 사실상 안 쓴다 |
  | `argocd-applicationset-controller` | Deployment | ApplicationSet CRD → Application 들을 찍어 낸다 (07장) |
  | `argocd-notifications-controller` | Deployment | 알림(Slack/webhook 등) (12장) |
- **CRD 3개** (`argoproj.io/v1alpha1`): `Application`(약어 `app`), `AppProject`, `ApplicationSet`. Application 하나 = "이 Git 경로를 이 클러스터의 이 네임스페이스에".
- **설정은 ConfigMap/Secret 으로**: `argocd-cm`(일반 설정·커스텀 health/diff), `argocd-rbac-cm`(권한), `argocd-cmd-params-cm`(컴포넌트 플래그), `argocd-notifications-cm`, `argocd-secret`(admin 비밀번호 해시, 서버 서명 키). 대부분 수정하면 바로(핫리로드) 반영되고 `cmd-params` 만 재시작이 필요하다 (13장).
- **in-cluster 목적지**: 설치되자마자 자기 자신이 `https://kubernetes.default.svc` 라는 이름으로 등록돼 있다 (`argocd cluster list`). 외부 클러스터는 `argocd cluster add` 로 Secret 을 추가한다 (11장).
- **CLI 접속 방식**: `argocd login <주소>` 가 기본이지만 Ingress 없이 쓸 때는 `--port-forward --port-forward-namespace argocd` 가 호출마다 argocd-server 로 port-forward 를 열어 준다. 서버는 기본이 자체 서명 TLS 라 `--insecure` 가 필요하다. `--core` 모드는 API 서버를 거치지 않고 k8s API 로 직접 가는 방식(로그인 불필요, RBAC 없음).
- **설치 파일**: `manifests/install.yaml`(공식 릴리스 고정 URL, 클러스터 전역 권한) 와 `namespace-install.yaml`(한 네임스페이스만 관리) 두 종류. Helm 차트(argo-helm) 는 커뮤니티 관리이며 값 이름이 다르다. CRD 가 커서 `kubectl apply --server-side` 가 안전하다.

## 이 레포의 실습 구성
- Git 서버가 필요하므로 클러스터 안에 **Gitea** 를 띄웠다 (`manifests/00-setup/gitea.yaml`, sqlite + PVC). Argo CD 는 클러스터 DNS `http://gitea.gitea.svc.cluster.local:3000/learn/<repo>.git` 으로 읽고, 호스트는 `kubectl port-forward svc/gitea` 로 push 한다.
- Gitea 28 은 webhook 대상 호스트 제한 설정이 `[security] ALLOWED_HOST_LIST` 로 옮겨졌고 `*` 를 거부한다 (`private,loopback,*.svc.cluster.local` 로 설정). 환경 변수 → `app.ini` 변환은 덧쓰기라, 예전 키를 지우려면 `app.ini` 를 직접 고쳐야 했다.

## 헷갈렸던 점 / 함정
- `argocd login --port-forward --plaintext` 는 영원히 멈춘다 (TLS 포트에 평문으로 붙어서). 자체 서명 인증서는 `--insecure` 다.
- port-forward 모드는 stderr 에 `Error copying from remote stream` 같은 JSON 로그를 뿌린다. 무해하며 stdout 만 파싱하면 된다.
- 초기 admin 비밀번호 Secret `argocd-initial-admin-secret` 은 "읽고 나서 지우라" 는 용도다. 실제 인증에 쓰이는 것은 `argocd-secret` 의 `admin.password`(bcrypt) 다. 이 레포는 학습용이라 남겨 두고 세션마다 거기서 읽어 로그인한다.
- `argocd version` 의 서버 쪽 Helm/Kustomize 버전이 중요하다: 매니페스트는 내 PC 의 helm 이 아니라 **repo-server 에 내장된** 도구로 렌더링된다 (v3.6.7: Kustomize 5.8, Helm 4.3).

## 오해 → 실제
- **오해**: 설치 직후 `argocd-cm` 은 `data` 가 없는 빈 ConfigMap 이다 (설정은 전부 사용자가 넣는 것).
  **실제**: `resource.customizations.ignoreResourceUpdates.*`(status, HPA/ReplicaSet 의 replicas 애노테이션 등 잡음 갱신 무시) 와 `resource.exclusions`(Endpoints/EndpointSlice/Lease/TokenReview 등 watch 제외) 기본값이 이미 들어 있다. 비어 있는 것은 `argocd-rbac-cm`, `argocd-cmd-params-cm`, `argocd-notifications-cm`, `argocd-tls-certs-cm`. (`test_config_maps_mostly_empty`)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py) — 워크로드 종류/준비 상태, CRD, 서버·CLI 버전 일치, admin 로그인, default 프로젝트, ConfigMap 기본값, in-cluster 등록, Gitea push 왕복과 repo-server 파드에서의 `git ls-remote`.

## 참고
- 아키텍처: https://argo-cd.readthedocs.io/en/stable/operator-manual/architecture/
- 설치(getting started): https://argo-cd.readthedocs.io/en/stable/getting_started/
- 설치 옵션(install.yaml 종류): https://argo-cd.readthedocs.io/en/stable/operator-manual/installation/
- CLI 설치: https://argo-cd.readthedocs.io/en/stable/cli_installation/
- 선언적 설정(ConfigMap 들): https://argo-cd.readthedocs.io/en/stable/operator-manual/declarative-setup/
- 핵심 개념 용어: https://argo-cd.readthedocs.io/en/stable/core_concepts/
