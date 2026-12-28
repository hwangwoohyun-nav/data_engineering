# 11. 대시보드 JSON 모델

한 줄 요약: 대시보드는 **JSON 문서 하나**(`uid`, `title`, `panels[]`, `templating`, `time`, `links`, `annotations`) 이고, 패널은 `type` + `gridPos`(24열 격자) + `datasource` + `targets[]`(쿼리, `refId`) + `fieldConfig`(`defaults`/`overrides`) + `options` 로 구성된다. 서버는 JSON 을 **해석하지 않고 통째로 저장**(버전마다 전체 사본) 하며, `POST /api/dashboards/db` 는 `version` 낙관적 잠금 또는 `overwrite: true` 로 덮어쓴다. 폴더(중첩), 라이브러리 패널(참조), 애노테이션은 별도 API 이고, 같은 대시보드를 k8s 스타일 `/apis/dashboard.grafana.app` 로도 읽을 수 있다.

## 핵심 개념

### JSON 구조 (핵심만)
```json
{"uid": "learn-overview", "title": "…", "tags": [], "time": {"from": "now-15m", "to": "now"}, "refresh": "5s",
 "templating": {"list": [{"name": "job", "type": "query", "query": {"query": "label_values(up, job)"}, "includeAll": true, "multi": true}]},
 "links": [{"title": "Prometheus", "type": "link", "url": "…", "targetBlank": true}],
 "panels": [{"id": 1, "type": "stat", "title": "Up", "gridPos": {"x": 0, "y": 0, "w": 6, "h": 4},
             "datasource": {"type": "prometheus", "uid": "prom-main"},
             "targets": [{"refId": "A", "expr": "sum(up)", "instant": true}],
             "fieldConfig": {"defaults": {"unit": "s", "thresholds": {"mode": "absolute", "steps": [{"color": "red", "value": null}, {"color": "green", "value": 1}]}},
                             "overrides": [{"matcher": {"id": "byName", "options": "foo"}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}]}]},
             "options": {}}]}
```
- `gridPos`: 폭 24 격자, `w=40` 같은 값도 서버는 **검증하지 않는다**(프런트가 그릴 때 잘린다). `title` 이 없으면 400 `Dashboard spec is missing required title property`.
- `schemaVersion` 은 프런트엔드가 로드할 때 마이그레이션하며 올린다. API 로 저장한 JSON 에 없으면 그대로 없다. 데이터소스는 `{type, uid}` 로 참조하므로 프로비저닝에서 uid 를 고정해야 환경 간 이식이 된다.
- `GET /api/dashboards/uid/<uid>` 는 `{dashboard, meta}`. `meta` 에 `folderUid`, `slug`, `url(/d/<uid>/<slug>)`, `version`, `created/updated/By`, `provisioned`, `canSave/canEdit/canAdmin/canDelete`.

### 저장 의미론 (`POST /api/dashboards/db {dashboard, folderUid, overwrite, message}`)
| 보낸 것 | 결과 |
|---|---|
| 새 uid | 201/200, `version: 1` |
| 기존 uid, `version` 없음 | **409** `Dashboard already exists. Use overwrite flag to update.` |
| 기존 uid, `version` = 현재 | 저장, version+1 (낙관적 잠금) |
| 기존 uid, 낡은 `version` | 409 |
| `overwrite: true` | version 과 무관하게 덮어씀 (배포 스크립트용) |
- **부분 갱신이 아니다**: `panels` 를 빼고 보내면 패널이 사라진다. 항상 전체 JSON 을 보낸다.
- 같은 제목의 다른 uid 는 같은 폴더에서도 허용된다(옛 `name-exists` 412 는 없다). `folderUid` 를 바꾸면 이동이고, 이동도 새 버전이다.

### 버전 이력
- `GET /api/dashboards/uid/<uid>/versions` → `versions[]`(최신부터) 각 `version`, `parentVersion`, `restoredFrom`, `message`, `createdBy`, `created`; `…/versions/<n>` 에 그 버전의 **JSON 전체** `data`. 첫 저장의 message 는 `Initial save` 로 고정.
- `POST …/restore {version: n}` 은 옛 JSON 을 **새 버전으로** 저장한다(`restoredFrom: n`). 이력은 `versions_to_keep`(기본 20) 까지.

### 폴더
- `POST /api/folders {title, parentUid}` 로 중첩. 응답 `parentUid`, `parents[]`. 검색은 `/api/search?folderUIDs=…&type=dash-db|dash-folder`, `tag=`, `query=`. 폴더 삭제는 안의 대시보드/자식 폴더까지 지운다.

### 라이브러리 패널
- `POST /api/library-elements {folderUid, name, kind: 1, model: <패널 JSON>}`. 대시보드엔 `{"id", "gridPos", "libraryPanel": {"uid", "name"}}` **참조만** 저장되고 본문은 라이브러리에 있다 → `PATCH /api/library-elements/<uid> {model, version, …}` 로 고치면 모든 대시보드에 반영. `…/connections` 로 어디서 쓰는지 보고, 연결이 남아 있으면 삭제가 403 `the library element has connections`.

### 애노테이션
- `POST /api/annotations {dashboardUID?, panelId?, time, timeEnd?, tags[], text}`. `timeEnd` 가 없으면 점(`timeEnd == time`), 있으면 구간. `dashboardUID` 없이 보내면 조직 전체 애노테이션(태그로 대시보드에 끌어온다). 조회 `GET /api/annotations?dashboardUID=|tags=&matchAny=&from=&to=&type=annotation|alert`. 구간은 시간 범위와 **겹치기만 하면** 포함. `PATCH`/`DELETE /api/annotations/<id>`.

### k8s 스타일 API (`/apis/dashboard.grafana.app/v1beta1/namespaces/default/dashboards`)
- `GET …/<uid>` → `{kind: Dashboard, metadata: {name: <uid>, generation(=version), annotations: {grafana.app/folder, grafana.app/createdBy}, labels: {grafana.app/deprecatedInternalID}}, spec: <JSON, version 없음>}`. `…/<uid>/dto` 는 `DashboardWithAccessInfo`(+`access.canSave…`). 목록은 `labelSelector` 로 필터. 레거시 API 로 지우면 여기서도 404 — 같은 저장소다.

## 헷갈렸던 점 / 함정
- 배포 스크립트는 `overwrite: true` 가 편하지만 사람이 UI 에서 고친 것을 조용히 덮는다. 사람 편집을 보호하려면 `version` 낙관적 잠금 + 충돌 시 409 처리.
- `panels[].id` 는 대시보드 안에서만 유일하면 된다. 라이브러리 패널 참조도 `id` 가 필요하다.
- 시각 단위는 밀리초(애노테이션 `time`), 대시보드 `time.from` 은 상대식 문자열(`now-15m`).
- `meta.url` 의 slug 는 제목에서 만들어지고 제목이 바뀌면 바뀐다. 링크는 `/d/<uid>` 까지만 써도 된다.

## 오해 → 실제
- **오해**: 기존 uid 에 `version` 없이 POST 하면 412 `version-mismatch` 다.
  **실제**: **409** `Dashboard already exists. Use overwrite flag to update.` (`test_save_semantics_overwrite_version_and_409`).
- **오해**: 같은 폴더에 같은 제목의 다른 대시보드는 412 `name-exists` 다.
  **실제**: 허용된다.
- **오해**: 첫 저장의 `message` 가 버전 이력에 남는다.
  **실제**: 첫 버전은 항상 `Initial save` (`test_versions_and_restore`).
- **오해**: 구간 애노테이션의 `panelId` 는 0 으로 돌아온다.
  **실제**: 키 자체가 없다. 그리고 `from/to` 필터는 구간이 겹치면 포함 (`test_annotations_api`).
- 나머지(gridPos 미검증, 복원은 새 버전, 라이브러리 패널은 참조·연결 중 삭제 403, 중첩 폴더 parentUid, k8s generation=version) 는 예측대로였다.

## 대응 테스트
- [tests/test_11_dashboard_json.py](../tests/test_11_dashboard_json.py)

## 참고
- 대시보드 JSON 모델: https://grafana.com/docs/grafana/latest/dashboards/build-dashboards/view-dashboard-json-model/
- Dashboard HTTP API: https://grafana.com/docs/grafana/latest/developers/http_api/dashboard/
- 버전: https://grafana.com/docs/grafana/latest/developers/http_api/dashboard_versions/
- 폴더: https://grafana.com/docs/grafana/latest/developers/http_api/folder/
- 라이브러리 패널: https://grafana.com/docs/grafana/latest/developers/http_api/library_element/
- 애노테이션: https://grafana.com/docs/grafana/latest/developers/http_api/annotations/
- 대시보드 k8s API: https://grafana.com/docs/grafana/latest/developers/http_api/dashboard/#dashboard-api-v1
