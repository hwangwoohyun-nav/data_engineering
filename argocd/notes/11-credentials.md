# 11. 저장소 / 클러스터 자격 증명

**한 줄 요약**: Argo CD 는 저장소·자격 증명 템플릿·클러스터를 모두 `argocd` 네임스페이스의 **라벨 붙은 Secret** 으로 저장한다 (`argocd.argoproj.io/secret-type: repository | repo-creds | cluster`). CLI 든 선언이든 결과물은 같은 Secret 이고, `project` 필드로 한 프로젝트에만 묶을 수 있다.

## 핵심 개념
- **비공개 저장소와 자격 증명 없는 앱**: `argocd app create` 는 저장소 접근을 먼저 검증해 거부하지만 kubectl 로는 만들어진다. 컨트롤러는 `ComparisonError: ... authentication required` 조건을 붙이고 sync 상태 `Unknown`.
- **저장소 Secret** (`secret-type: repository`): `type: git`, `url`, `username`/`password`(또는 `sshPrivateKey`, GitHub App, TLS 클라이언트 인증서 등). `argocd repo add URL --username --password` 는 연결을 먼저 테스트하고(`unable to ls-remote HEAD ... authentication required`) 성공하면 `repo-<해시>` 이름의 Secret 을 만든다. 같은 URL 을 다른 스펙으로 다시 add 하면 `existing repository spec is different; use upsert flag`. `repo list` 의 STATUS 는 마지막 연결 확인 결과, `repo rm` 은 Secret 삭제.
- **자격 증명 템플릿** (`secret-type: repo-creds`): `url` 이 **접두사** 다. 접두사가 맞는 모든 저장소에 적용되므로 저장소마다 Secret 을 만들 필요가 없다 (`argocd repocreds add`). 템플릿은 `repo list` 에 나오지 않고 `repocreds list` 에 나온다. 매칭은 "정확히 일치하는 저장소 Secret → 가장 긴 접두사의 템플릿" 순.
- **프로젝트 스코프 저장소**: Secret 의 `project: <이름>`(CLI `--project`). 그 프로젝트의 앱만 이 자격 증명을 쓴다. 다른 프로젝트 앱은 자격 증명이 없는 것처럼 인증 오류. `repo list` 의 PROJECT 열에 보인다. 프로젝트 역할(06장) 에 `repositories` 권한을 주면 팀이 자기 프로젝트의 저장소를 직접 등록할 수 있다.
- **클러스터 Secret** (`secret-type: cluster`): `name`, `server`, `config`(JSON: `bearerToken` 또는 `username/password`, `tlsClientConfig.caData`(PEM 의 base64)/`certData`/`keyData`/`insecure`, `awsAuthConfig`, `execProviderConfig`), 선택 `namespaces`(쉼표 구분, 이 네임스페이스만 감시·관리), `clusterResources`, `project`. `argocd cluster add <kubecontext>` 는 kubeconfig 의 컨텍스트로 대상 클러스터에 `argocd-manager` SA + cluster-admin 바인딩을 만들고 그 토큰으로 이 Secret 을 만든다 (여기선 kind API 서버가 호스트 주소라 pod 에서 못 가므로 같은 API 서버를 `https://kubernetes.default.svc.cluster.local:443` 로 **직접 선언**했다. 네임스페이스 한정 Role 을 가진 SA 토큰이면 충분하다).
- **연결 상태**: `cluster list`/`cluster get` 의 `connectionState` 는 컨트롤러가 클러스터 캐시를 만들 때 채워진다. 앱이 하나도 없으면 비어 있고("Cluster has no applications and is not being monitored"), 앱이 붙으면 `Successful` + `serverVersion`, `applicationsCount`. 한 번 캐시가 만들어진 서버 URL 은 Secret 을 지웠다 다시 만들어도 Successful 로 바로 보인다.
- **프로젝트 스코프 클러스터는 "추가 허용"** 이다: 프로젝트 `destinations` 에 적지 않아도 그 클러스터의 `namespaces` 가 암묵적으로 목적지에 들어간다 (가상 프로젝트에 합쳐짐). 다른 네임스페이스는 `do not match any of the allowed destinations`. 하지만 **다른 프로젝트를 막지는 않는다**: `default` 프로젝트는 목적지가 `*/*` 라 그 클러스터도 그냥 쓴다. 독점하려면 프로젝트에 `permitOnlyProjectScopedClusters: true` 를 주면 패턴이 맞아도 자기 스코프 클러스터가 아니면(in-cluster 포함) 거부한다.

## 헷갈렸던 점 / 함정
- 자격 증명을 바꾼 뒤 일반 refresh 로는 결과가 안 바뀔 수 있다 (repo-server 가 리비전별 매니페스트를 캐시). 테스트는 `argocd.argoproj.io/refresh=hard` 애노테이션으로 **hard refresh** 하고 애노테이션이 사라질 때까지 기다린다.
- `repo add` 의 중복 검사는 연결 테스트 **뒤** 에 한다. 다른 사용자명으로 중복을 만들려 하면 "spec is different" 가 아니라 인증 오류가 먼저 난다.
- `cluster list` 의 SERVER 열에 `(1 namespaces)` 처럼 네임스페이스 수가 붙는다. 첫 열만 자르면 URL 뒤의 괄호를 조심.
- 클러스터 SA 에 `*` Role 을 준 이유: Argo CD 는 네임스페이스의 모든 API 리소스 종류를 list/watch 하려 하므로 좁은 Role 이면 캐시 동기화가 실패한다 (`resource.respectRBAC` 설정으로 완화 가능, 문서).

## 오해 → 실제
- **오해**: 프로젝트 스코프 클러스터는 다른 프로젝트 앱이 쓰면 `InvalidSpecError` 가 난다.
  **실제**: `default` 프로젝트 앱은 목적지 `*/*` 에 걸려 정상 비교(OutOfSync) 됐다. 스코프는 그 프로젝트에 목적지를 추가해 줄 뿐이고, 막으려면 `permitOnlyProjectScopedClusters` 가 필요하다 (`IsDestinationPermitted` 소스 확인). (`test_project_scope_does_not_block_other_projects`)
- **오해**: 새로 등록한 클러스터의 연결 상태는 앱이 붙기 전까지 비어 있다.
  **실제**: 처음엔 그렇지만, 컨트롤러가 같은 서버 URL 의 캐시를 이미 갖고 있으면(이전 실행) Secret 을 다시 만들어도 즉시 Successful 이다. (`test_declarative_cluster_with_service_account`)

## 대응 테스트
- [tests/test_11_credentials.py](../tests/test_11_credentials.py) — 자격 증명 없는 비공개 저장소, `repo add`(실패/성공/중복/삭제), 선언적 Secret, repo-creds 템플릿, 프로젝트 스코프 저장소, SA 토큰 클러스터 Secret 과 암묵적 목적지, 다른 프로젝트와 `permitOnlyProjectScopedClusters`.
- 실습 파일: [manifests/11-credentials](../manifests/11-credentials)

## 참고
- 선언적 설정(저장소/템플릿/클러스터 Secret): https://argo-cd.readthedocs.io/en/stable/operator-manual/declarative-setup/
- 비공개 저장소: https://argo-cd.readthedocs.io/en/stable/user-guide/private-repositories/
- 프로젝트 스코프 저장소/클러스터: https://argo-cd.readthedocs.io/en/stable/user-guide/projects/#project-scoped-repositories-and-clusters
