# 10. Grafana 설정, 프로비저닝, 인증/권한

한 줄 요약: Grafana 는 `grafana.ini` 를 **`GF_<SECTION>_<KEY>` 환경 변수** 로 덮어쓰고, 데이터소스/대시보드/알림은 **프로비저닝 파일** 로 코드처럼 관리한다(프로비저닝된 것은 API/UI 에서 수정·삭제 불가). 인증은 basic / 서비스 계정 토큰(`glsa_…`) 이고, 권한은 조직 → 역할(Viewer/Editor/Admin) → 폴더·대시보드 권한(역할/팀/사용자) 으로 겹치며, **권한 캐시 때문에 변경이 최대 30초쯤 늦게 반영** 된다.

## 핵심 개념

### 설정
- `GF_SECURITY_ADMIN_PASSWORD`, `GF_USERS_ALLOW_SIGN_UP=false`, `GF_DASHBOARDS_MIN_REFRESH_INTERVAL=1s`, `GF_UNIFIED_ALERTING_MIN_INTERVAL=10s`, `GF_ANALYTICS_REPORTING_ENABLED=false` 처럼 `GF_` + 섹션 + 키. 적용된 값은 `GET /api/admin/settings`(서버 관리자) 로 전부 확인하고 비밀은 `*********` 로 가려진다. `/api/health`(인증 없음, 버전·DB 상태) 와 `/metrics`(익명 허용) 는 모니터링용. 프런트엔드가 쓰는 공개 설정은 `/api/frontend/settings`(`defaultDatasource`, `datasources`, `disableUserSignUp`, `minRefreshInterval`, `buildInfo`).
- 기본값으로 기억할 것: `auto_assign_org=true`, 새 사용자는 Main Org 의 **Viewer**, `rbac.permission_cache=true`, 대시보드 버전 20개 보관.

### 인증
| 방식 | 사용 | 비고 |
|---|---|---|
| basic auth | `admin:<pw>` | 사람/스크립트. 틀리면 401 `invalid username or password` |
| 서비스 계정 토큰 | `POST /api/serviceaccounts {name, role}` → `POST /api/serviceaccounts/<id>/tokens` → `Authorization: Bearer glsa_…` | 옛 API key 의 후신. 키는 생성 응답에서만 보인다. 토큰 삭제 → 즉시 401 |
| 익명 | `/api/health`, `/metrics` 만 | `auth.anonymous` 는 꺼져 있다(대시보드 조회 401 `Unauthorized`) |
- 서비스 계정의 역할을 `PATCH` 로 바꾸면 토큰 재발급 없이 적용되지만 **직후 몇 초~수십 초는 옛 역할로 평가** 된다(아래 캐시).

### 프로비저닝 (`/etc/grafana/provisioning/`)
- **datasources/*.yml**: `apiVersion: 1, datasources: [{name, uid, type, url, access: proxy, isDefault, jsonData: {timeInterval, httpMethod, exemplarTraceIdDestinations}, editable: false}]`. 결과는 `readOnly: true` 라 `PUT/DELETE /api/datasources/uid/<uid>` 가 403 `… read-only`. API 로 만든 데이터소스는 `readOnly: false`. `GET /api/datasources/uid/<uid>/health` 가 백엔드에서 실제 연결을 검사한다(`status: OK`).
- **dashboards/*.yml**: provider(`name, folder, folderUid, type: file, allowUiUpdates: false, updateIntervalSeconds: 5, options.path`). 대시보드 JSON 파일을 폴더에 두면 `meta.provisioned: true, provisionedExternalId: <파일명>` 으로 올라오고, API 저장은 400 `Cannot save provisioned dashboard`, 삭제는 400 `provisioned dashboard cannot be deleted`. **파일을 고치면 5초 안에 반영** 되고 `version` 이 올라간다 (파일이 원본, GitOps). `allowUiUpdates: true` 로 하면 UI 에서 고칠 수 있지만 파일과 어긋난다.
- 프로비저닝은 `orgId`(기본 1) 단위다. 새 조직엔 데이터소스도 대시보드도 없다.

### 조직 / 사용자 / 팀 / 폴더 권한
- 조직(org) 은 완전히 분리된 공간(데이터소스·대시보드·사용자 역할). `X-Grafana-Org-Id` 헤더로 다른 조직을 본다. 사용자 생성은 `POST /api/admin/users`(서버 관리자), 조직 역할 변경은 `PATCH /api/org/users/<id> {role}`.
- 역할: Viewer(조회), Editor(대시보드 생성/수정), Admin(조직 설정) + 서버 관리자(`isGrafanaAdmin`). Viewer 가 대시보드를 만들면 403 `Permissions needed: any of dashboards:create, dashboards:write`.
- 새 폴더의 기본 권한: `Viewer: View`, `Editor: Edit`, **만든 사용자: Admin**. `POST /api/folders/<uid>/permissions {items: [...]}` 로 **통째로 교체** 한다(permission 1=View, 2=Edit, 4=Admin; `role`/`teamId`/`userId`). Admin 역할만 남기면 Viewer 는 403 이고 `/api/search` 에서도 사라진다. 팀(`POST /api/teams`, `/members`) 에 View 를 주면 팀원이 다시 본다.
- 같은 폴더를 레거시 `/api/folders/<uid>` 와 새 k8s 스타일 `/apis/folder.grafana.app/v1beta1/namespaces/default/folders/<uid>` 두 경로로 읽을 수 있고, 둘은 **권한 캐시가 따로** 라 반영 시점이 다르다(한쪽은 즉시, 다른 쪽은 최대 ~30초).

## 헷갈렸던 점 / 함정
- 권한/역할을 바꾼 직후 403 이 나와도 설정이 틀린 게 아닐 수 있다. 30초 기다리거나 테스트는 `wait_for` 로. `GET /api/access-control/user/permissions?reloadcache=true` 는 호출한 사용자의 RBAC 캐시만 비우고 대시보드 생성 권한엔 효과가 없었다.
- 프로비저닝된 대시보드는 UI 에서 "Save" 가 막힌다. 수정하려면 파일을 고치거나 JSON 을 내보내 다른 uid 로 저장.
- 데이터소스 `uid` 를 프로비저닝에서 고정해야 대시보드 JSON 의 `datasource.uid` 참조가 환경 간에 깨지지 않는다.
- 폴더 권한 `POST` 는 추가가 아니라 교체다. 기존 항목을 빼먹으면 권한이 사라진다.

## 오해 → 실제
- **오해**: `/api/frontend/settings` 에 `allowUserSignUp` 이 있다.
  **실제**: `disableUserSignUp: true` 다 (`test_health_settings_and_env_config`).
- **오해**: 서비스 계정 역할을 Editor 로 `PATCH` 하면 다음 요청부터 바로 쓸 수 있다.
  **실제**: 권한 캐시 때문에 5~35초 동안 403 이 이어진다 (`test_authentication_modes`).
- **오해**: 프로비저닝 대시보드 저장 거부 응답에 `status: provisioned-dashboard-not-allowed` 가 있다.
  **실제**: `{"message": "Cannot save provisioned dashboard"}` 뿐 (`test_dashboard_provisioning_and_file_reload`).
- **오해**: 새 폴더는 기본 권한이 역할 세 개(Viewer/Editor/Admin) 다.
  **실제**: Viewer/Editor 역할 + **만든 사용자** 에게 Admin. 그리고 Viewer 가 레거시 API 로 보는 데 14초, k8s API 는 즉시 — 권한 캐시가 경로마다 다르다 (`test_orgs_users_teams_and_folder_permissions`).

## 대응 테스트
- [tests/test_10_grafana_setup.py](../tests/test_10_grafana_setup.py)

## 참고
- 설정(환경 변수 덮어쓰기): https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/
- 프로비저닝: https://grafana.com/docs/grafana/latest/administration/provisioning/
- 서비스 계정: https://grafana.com/docs/grafana/latest/administration/service-accounts/
- 역할과 권한: https://grafana.com/docs/grafana/latest/administration/roles-and-permissions/
- HTTP API(폴더 권한, 조직, 사용자, 데이터소스): https://grafana.com/docs/grafana/latest/developers/http_api/
- RBAC 설정(`permission_cache`): https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#rbac
