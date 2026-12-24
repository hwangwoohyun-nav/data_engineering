# 06. AppProject: 소스/목적지/리소스 제한, 역할, sync window

**한 줄 요약**: AppProject 는 "이 팀의 앱은 어느 저장소에서, 어느 클러스터·네임스페이스로, 어떤 종류의 리소스까지" 를 정하는 울타리이고, 프로젝트 역할의 JWT 토큰과 sync window 로 "누가·언제" 까지 통제한다. `default` 프로젝트는 전부 허용이라 운영에서는 쓰지 않는 게 보통이다.

## 핵심 개념
- **세 가지 제한** (`spec`):
  - `sourceRepos`: 허용 저장소 URL(글롭 가능, `!` 로 제외). 밖이면 `application repo ... is not permitted in project`.
  - `destinations[{server|name, namespace}]`: 허용 목적지. 밖이면 `destination server ... and namespace ... do not match any of the allowed destinations in project`.
  - `clusterResourceWhitelist` / `clusterResourceBlacklist`, `namespaceResourceWhitelist` / `namespaceResourceBlacklist`: 리소스 종류(group/kind) 제한. **새 프로젝트는 whitelist 가 비어 있어 클러스터 스코프 리소스를 만들 수 없다** (`ClusterRole is not permitted in project`). CLI `argocd proj allow-cluster-resource <proj> <group> <kind>`, `allow-namespace-resource`(블랙리스트 제거).
- **검증 시점이 둘**: CLI/API 로 만들면 서버가 먼저 검증해 거부한다. kubectl 로 직접 만들면 생성은 되지만 컨트롤러가 `InvalidSpecError` 조건을 붙이고 sync 상태 `Unknown`/health `Unknown` 으로 아무것도 하지 않는다 (자동 sync 가 켜져 있어도). 리소스 종류 제한은 sync 시점에 리소스별로 걸린다 (operation `Failed`).
- **프로젝트 역할** (`spec.roles[]`): 이름 + Casbin 정책(`p, proj:<proj>:<role>, applications, get, <proj>/*, allow`) + (선택) SSO 그룹. `argocd proj role create-token <proj> <role> -e 10m --token-only` 로 JWT 를 발급하면 `status.jwtTokensByRole` 에 `iat` 가 기록되고 `delete-token <proj> <role> <iat>` 로 폐기한다. 토큰으로 접속하면 사용자명이 `proj:learn-06:reader` 이고, 정책에 있는 `get` 만 되고 `sync` 는 `PermissionDenied`, 다른 프로젝트(`proj get default`) 도 거부, `app list` 는 자기 프로젝트 앱만 보인다. CI 파이프라인에 주기 좋은 최소 권한 토큰.
- **sync window** (`spec.syncWindows[]`): `kind: allow|deny`, cron `schedule` + `duration`, 대상(`applications`/`namespaces`/`clusters`, 글롭), `manualSync`, `timeZone`(기본 UTC). 활성 deny 가 있으면 수동 sync 도 `blocked by sync window` 로 거부되고 `argocd app get` 의 `SyncWindow:` 가 `Sync Denied` 다. `argocd proj windows enable-manual-sync <proj> <id>` 로 `manualSync: true` 를 주면 `Manual Allowed`(자동만 차단). allow 윈도우가 하나라도 있으면 그 시간 밖은 전부 거부. 배포 동결(freeze) 구현 수단.
- **고아 리소스 경고** (`orphanedResources.warn: true`): 앱의 목적지 네임스페이스에 Argo CD 가 추적하지 않는 최상위 리소스가 있으면 앱에 `OrphanedResourceWarning`("Application has 1 orphaned resources") 조건이 붙는다. 상태(Synced/Healthy) 는 그대로. 수동 생성 리소스를 찾아내는 용도.
- **삭제 보호**: 앱이 남아 있는 프로젝트는 `argocd proj delete` 가 `project is referenced by N applications` 로 거부한다 (kubectl 로 지우면 앱이 고아가 되니 주의).
- 그 밖의 필드(문서): `sourceNamespaces`(앱을 argocd 외 네임스페이스에 두기), 프로젝트 스코프 저장소/클러스터(11장), `destinationServiceAccounts`(impersonation), 글로벌 프로젝트.

## 헷갈렸던 점 / 함정
- 역할 정책의 object 는 `<프로젝트>/<앱>` 형식이다. `--object '*'` 를 주면 CLI 가 `learn-06/*` 로 바꿔 저장한다.
- CLI 의 에러는 JSON 한 줄(`{"level":"fatal","msg":"rpc error: code = PermissionDenied ..."}`) 로 나온다. port-forward 의 `broken pipe` 로그와 섞이므로 그 줄만 걸러야 한다 (처음엔 `{` 로 시작하는 줄을 모두 버려 에러 메시지까지 삼켰다).
- `argocd proj windows update` 에는 `--manual-sync` 가 없다. `enable-manual-sync`/`disable-manual-sync` 가 따로 있다.
- 고아 경고 메시지는 개수만 말한다. 어떤 리소스인지는 UI 의 "Show Orphaned" 나 리소스 트리 API 로 본다.

## 오해 → 실제
- **오해**: 프로젝트 제한 밖의 앱을 kubectl 로 만들면 적어도 비교(OutOfSync) 는 해 준다.
  **실제**: `InvalidSpecError` 조건만 붙고 sync/health 모두 `Unknown` 이다. 비교조차 하지 않는다. (`test_source_and_destination_restrictions`)
- **오해**: sync window 는 `{kind, schedule, duration, applications}` 그대로 저장된다.
  **실제**: `timeZone: UTC` 가 기본값으로 함께 저장된다. (`test_sync_window_deny_blocks_sync`)

## 대응 테스트
- [tests/test_06_project.py](../tests/test_06_project.py) — 프로젝트 스펙/허용 앱, 소스·목적지 거부(CLI vs kubectl), 클러스터 리소스 whitelist, 네임스페이스 블랙리스트, 역할 토큰 권한, deny 윈도우/manualSync, 고아 리소스 경고, 앱 있는 프로젝트 삭제 거부.
- 실습 파일: [manifests/06-project](../manifests/06-project)

## 참고
- 프로젝트: https://argo-cd.readthedocs.io/en/stable/user-guide/projects/
- sync window: https://argo-cd.readthedocs.io/en/stable/user-guide/sync_windows/
- 고아 리소스: https://argo-cd.readthedocs.io/en/stable/user-guide/orphaned-resources/
- RBAC 정책 문법(10장에서 계속): https://argo-cd.readthedocs.io/en/stable/operator-manual/rbac/
