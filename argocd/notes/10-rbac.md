# 10. 사용자와 RBAC: 로컬 계정, policy.csv, 토큰

**한 줄 요약**: 인증(누구인가) 은 `argocd-cm` 의 로컬 계정(또는 SSO), 인가(무엇을 할 수 있나) 는 `argocd-rbac-cm` 의 Casbin 정책이며, **정책이 없으면 인증된 사용자도 아무것도 못 한다**. 둘 다 ConfigMap 이라 재시작 없이 바로 반영된다.

## 핵심 개념
- **로컬 계정** (`argocd-cm`): `accounts.<이름>: apiKey, login`. `login` 은 UI/CLI 로그인, `apiKey` 는 토큰 발급 능력. `accounts.<이름>.enabled: "false"` 로 비활성화. 비밀번호는 `argocd account update-password --account <이름> --current-password <admin 비밀번호> --new-password ...` 로 admin 이 정하고 `argocd-secret` 의 `accounts.<이름>.password`(bcrypt) 에 저장된다. 토큰은 같은 Secret 의 `accounts.<이름>.tokens`. 문서는 로컬 계정 대신 SSO(Dex/OIDC) 를 권한다 (그룹, 로그인 이력 등 없음).
- **정책** (`argocd-rbac-cm`):
  - `p, <역할|사용자|그룹>, <리소스>, <행동>, <대상>, allow|deny` — 리소스 `applications/applicationsets/projects/repositories/clusters/accounts/logs/exec/...`, 행동 `get/create/update/delete/sync/rollback/action/override/invoke`, 대상은 `<프로젝트>/<앱>`(glob, `policy.matchMode` 기본 glob).
  - `g, <사용자|그룹>, <역할>` 로 역할을 부여. 내장 역할 `role:admin`, `role:readonly`.
  - `policy.default` 는 정책에 없는 인증 사용자가 받는 역할. 설치 기본은 비어 있어 **권한 없음**: `app list` 는 에러 대신 빈 목록, `app get` 은 `PermissionDenied`. `role:readonly` 를 주면 모두 읽기 가능.
  - **명시적 `deny` 가 glob `allow` 보다 우선** (`sync default/learn-10-*` allow + `default/learn-10-frozen` deny → frozen 은 거부).
  - 목록 계열(`app list`, `proj list`) 은 허용된 것만 걸러서 보여 주고, 단건(`get`/`sync`/`delete`) 은 거부한다.
- **`argocd account can-i <행동> <리소스> <대상>`** 으로 자기 권한을 `yes/no` 로 확인. 서버 없이도 `argocd admin settings rbac validate --policy-file` 과 `rbac can <주체> <행동> <리소스> <대상> --policy-file [--default-role]` 로 정책 파일을 검사할 수 있다 (CI 에서 PR 검증용).
- **override 권한**: 앱의 targetRevision 과 다른 리비전으로 `app sync --revision` 하는 것은 `argocd-cm` 의 `application.sync.requireOverridePrivilegeForRevisionSync: "true"` 를 켰을 때만 `override` 권한을 요구한다 (기본 false 면 `sync` 만으로 됨). 로컬 매니페스트(`--local`) sync 는 항상 override.
- **토큰**: `argocd account generate-token --account <이름> --id <id> -e 1h` → JWT. `apiKey` 능력이 없으면 `does not have apiKey capability`. `--auth-token` 으로 쓰고 `account get` 에 id/발급·만료 시각이 보인다. `delete-token` 하면 즉시 무효(`token not found`/Unauthenticated). 같은 id 로 두 번 발급은 거부(`already has token with id`).
- **비활성화**: `enabled: "false"` 면 로그인도, 기존 토큰도 `account dev is disabled` 로 거부된다 (세션 토큰이 유효해도 계정 상태를 매 요청마다 본다).

## 헷갈렸던 점 / 함정
- `argocd-secret` 의 `accounts.*.tokens` 는 계정을 `argocd-cm` 에서 지워도 남는다. 테스트 재실행 시 같은 token id 가 `already has token` 으로 막혔다. 계정을 지울 때 Secret 의 `password`/`passwordMtime`/`tokens` 키도 지운다.
- `kubectl patch --type=json` 의 remove 는 경로 하나라도 없으면 전체가 실패한다. 키 존재를 확인하고 하나씩 지운다.
- 정책 대상의 앱 이름은 `<프로젝트>/<앱>` 이다. 프로젝트를 빼고 쓰면 아무것도 안 맞는다.
- `app list -o name` 은 `argocd/<앱>` 형식(네임스페이스 포함) 으로 나온다.

## 오해 → 실제
- **오해**: `app sync --revision <sha>` 는 기본적으로 `override` 권한이 필요하다 (RBAC 문서의 "passing a revision ... is also considered as an override").
  **실제**: `application.sync.requireOverridePrivilegeForRevisionSync` 가 기본 false 라 `sync` 권한만으로 통과했다. 켜야 override 를 요구한다. (`test_override_permission_for_sync_to_revision`)
- **오해**: 권한 없는 사용자의 `proj list` 는 PermissionDenied.
  **실제**: list 류는 허용된 항목만 돌려준다 (`default` 만). (`test_policy_csv_hot_reload_and_deny_wins`)

## 대응 테스트
- [tests/test_10_rbac.py](../tests/test_10_rbac.py) — 계정 생성/비밀번호/로그인, 정책 없는 사용자, policy.csv 핫리로드와 deny 우선, override 설정, policy.default, 토큰 발급/사용/폐기, 계정 비활성화, 오프라인 정책 검사.
- 실습 파일: [manifests/10-rbac](../manifests/10-rbac)

## 참고
- RBAC: https://argo-cd.readthedocs.io/en/stable/operator-manual/rbac/
- 사용자 관리(로컬 계정/SSO): https://argo-cd.readthedocs.io/en/stable/operator-manual/user-management/
- argocd-cm 전체 키(`application.sync.requireOverridePrivilegeForRevisionSync`): https://argo-cd.readthedocs.io/en/stable/operator-manual/argocd-cm-yaml/
- 내장 정책: https://github.com/argoproj/argo-cd/blob/v3.6.7/assets/builtin-policy.csv
