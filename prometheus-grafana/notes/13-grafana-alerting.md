# 13. Grafana Unified Alerting

한 줄 요약: Grafana 관리 알림 규칙은 **쿼리 A → reduce B → threshold C** 체인(12장 표현식) 을 평가 그룹 간격(10s 배수) 마다 돌리고, `for` 동안 Pending 을 거쳐 Alerting 이 되면 **내장 Alertmanager** 로 보낸다. 라우팅/contact point/mute timing/silence 는 Alertmanager(07장) 와 같은 개념이지만 설정은 `/api/v1/provisioning/*` 로 하고, 저장된 설정은 **60초 폴링** 으로 내장 AM 에 적용된다. 데이터가 없거나 쿼리가 실패하면 `noDataState`/`execErrState` 에 따라 `DatasourceNoData`/`DatasourceError` 알림이 된다.

## 핵심 개념

### 규칙 (provisioning API)
```json
POST /api/v1/provisioning/alert-rules
{"title": "...", "ruleGroup": "learn-13", "folderUID": "...", "condition": "C", "for": "10s",
 "noDataState": "NoData", "execErrState": "Error", "labels": {"learn": "..."},
 "annotations": {"summary": "B={{ $values.B }} job={{ $labels.job }}"},
 "data": [{"refId": "A", "relativeTimeRange": {"from": 300, "to": 0}, "datasourceUid": "prom-main", "model": {"expr": "up{job=\"prometheus\"}", "instant": true}},
          {"refId": "B", "datasourceUid": "__expr__", "model": {"type": "reduce", "expression": "A", "reducer": "last"}},
          {"refId": "C", "datasourceUid": "__expr__", "model": {"type": "threshold", "expression": "B", "conditions": [{"evaluator": {"type": "gt", "params": [0]}}]}}]}
```
- 응답에 `uid`, `provenance: api`(UI 에서 수정 불가). 그룹 간격은 `PUT …/folder/<uid>/rule-groups/<group> {interval}` — 새 그룹 기본 60s, **`scheduler_tick_interval`(= `min_interval` 10s) 의 배수** 만 허용(`interval (5s) should be … divided exactly by scheduler interval: 10`). `GET …/alert-rules/<uid>/export?format=yaml` 로 프로비저닝 파일 형식으로 내보낸다.
- 상태 조회는 Prometheus 호환 `GET /api/prometheus/grafana/api/v1/rules|alerts`: 규칙 `state`(inactive/pending/firing), `health`(ok/nodata/error), `duration`(= for), `alerts[]`(쿼리 결과 레이블 + `alertname`/`grafana_folder`/규칙 레이블, `state: Alerting`, `value: "1e+00"`, 렌더된 annotations).
- 타이밍: 첫 참 평가에 **pending**, `for` 가 지난 다음 평가에 **firing** (Prometheus 와 같다). `isPaused: true` 로 바꾸면 평가가 멈추고 알림 인스턴스는 **사라진다**(Normal, AM 에서도 해소).

### 통지
- contact point: `POST /api/v1/provisioning/contact-points {name, type: webhook, settings: {url, httpMethod}}`. 정책 트리: `PUT /api/v1/provisioning/policies {receiver, group_by, routes: [{receiver, object_matchers: [["learn","=","x"]], group_wait, group_interval, repeat_interval, mute_time_intervals}]}`. mute timing: `POST …/mute-timings {name, time_intervals: [{times: [{start_time, end_time}]}]}`.
- **적용은 비동기**: `alertmanager_config_poll_interval=60s` 마다 내장 AM 에 반영된다. 반영 전에 발생한 알림은 옛 트리(루트 `empty`) 로 라우팅된다. 적용 여부는 `GET /api/alertmanager/grafana/api/v2/status` 의 `config` 로 확인한다.
- webhook payload(Grafana 포맷, `version: "1"`): `receiver, status, orgId, title("[FIRING:1] …"), message, state("alerting"), groupLabels, commonLabels, alerts[{status, labels, annotations, startsAt, endsAt(firing 은 0001-01-01), values{A,B,C}, valueString("[ var='A' labels={…} type='query' value=1 ], [ var='B' …"), fingerprint, generatorURL, silenceURL(root_url 미설정이면 localhost:3000), dashboardURL, panelURL}]`. 해소되면 `[RESOLVED]` 와 실제 `endsAt`.
- 내장 AM API 는 Alertmanager v2 와 같다: `/api/alertmanager/grafana/api/v2/alerts|silences|status`. silence 를 걸면 `status.state: suppressed, silencedBy: [id]` 이고 규칙 상태는 firing 그대로. mute timing 중에는 통지만 없고 `status` 는 `active` 로 보인다(`mutedBy` 없음).

### NoData / Error
| 설정 | health | alerts[].state | AM 의 alertname |
|---|---|---|---|
| `noDataState: NoData` | `nodata` | `Pending (NoData)` → `NoData` | `DatasourceNoData` (+ `rulename`, `datasource_uid`, `ref_id`, 규칙 레이블) |
| `noDataState: OK` | `ok` | `Normal (NoData)` | 통지 없음 |
| `execErrState: Error` | `error`(+`lastError`) | `Pending (Error)` → `Error` | `DatasourceError` (annotation `Error`) |
- 규칙 `state` 는 `inactive` 로 남는다(firing 이 아니다). `for` 를 똑같이 기다린다. 규칙 레이블이 유지되므로 같은 라우트로 통지된다. Error 규칙은 3회 재시도라 평가가 느리다. 템플릿은 `B=[no value]`.

### 이력과 데이터소스 관리 규칙
- `GET /api/v1/rules/history?ruleUID=…&from&to`(annotations 백엔드는 **ruleUID 필수**, 전체 조회는 Loki 필요) → data frame `{schema.fields: time,text,prev,next,data; data.values}` 로 `Normal→Pending→Alerting→Normal` 전이.
- Prometheus 규칙은 `GET /api/prometheus/prom-main/api/v1/rules` 로 **읽기만** 된다(ruler API 없음 → `/api/ruler/prom-main/...` 500). 외부 AM 데이터소스(`am-main`) 의 알림은 `/api/alertmanager/am-main/api/v2/alerts`.

## 헷갈렸던 점 / 함정
- 정책을 바꾼 직후 1분은 옛 라우트다. 자동화에선 status API 로 적용을 확인한 뒤 알림을 만든다.
- 규칙 API 의 `value` 는 `"1e+00"` 문자열, webhook 의 `values` 는 refId 별 숫자(A 포함).
- 알림 인스턴스가 없으면 규칙 JSON 에 `alerts` 키 자체가 없다.
- Grafana 의 `up{job="prometheus"}` 결과 레이블(`__name__`, `instance`, `job`) 이 알림 레이블로 합쳐지므로 `group_by` 와 라우팅 매처 설계에 반영한다.

## 오해 → 실제
- **오해**: 평가 간격은 `min_interval` 이상이면 된다. **실제**: 10s 의 **배수** 여야 한다 (`test_provisioning_api_and_group_interval`).
- **오해**: 정책 PUT 은 즉시 적용된다. **실제**: 60s 폴링. 그 전에 난 알림은 `empty` 로 갔다 (`setup` 픽스처).
- **오해**: NoData/Error 는 `for` 없이 바로 Alerting 이다. **실제**: `Pending (NoData)`/`Pending (Error)` 를 거친다 (`test_nodata_and_error_states`).
- **오해**: mute timing 은 `status.mutedBy` 로 보인다. **실제**: `active` 로 보이고 통지만 막힌다 (`test_pause_and_mute_timing`).
- **오해**: 이력 응답은 `data.schema/data.data`. **실제**: 최상위 `schema/data`, 필드 `prev/next`. `silenceURL` 은 `127.0.0.1:13000` 이 아니라 `root_url` 기본 `localhost:3000`.

## 대응 테스트
- [tests/test_13_grafana_alerting.py](../tests/test_13_grafana_alerting.py)

## 참고
- Alerting 개요/상태: https://grafana.com/docs/grafana/latest/alerting/fundamentals/alert-rules/state-and-health/
- Provisioning API: https://grafana.com/docs/grafana/latest/developers/http_api/alerting_provisioning/
- 통지 정책/mute timing: https://grafana.com/docs/grafana/latest/alerting/configure-notifications/create-notification-policy/
- webhook 페이로드: https://grafana.com/docs/grafana/latest/alerting/configure-notifications/manage-contact-points/integrations/webhook-notifier/
- 템플릿(`$values`, `$labels`): https://grafana.com/docs/grafana/latest/alerting/configure-notifications/template-notifications/
- 설정 키(`min_interval`, `alertmanager_config_poll_interval`): https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#unified_alerting
