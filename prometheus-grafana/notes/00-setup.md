# 00. 환경: 서버, 설정, HTTP API

한 줄 요약: Prometheus 는 **설정 파일(`prometheus.yml`, reload 가능) 과 플래그(재시작 필요)** 두 층으로 움직이고, 모든 상태는 `/api/v1/*` 로 본다. 설정을 바꾸면 `POST /-/reload` 면 되고(`--web.enable-lifecycle`), 3.x 에서는 보존 기간(retention)마저 설정 파일 `storage.tsdb.retention` 으로 reload 된다. `/api/v1/status/config` 가 돌려주는 것은 내가 쓴 파일이 아니라 **기본값이 채워진 유효 설정** 이다.

## 핵심 개념

### 스택 구성 (docker-compose.yml)
- Prometheus 3 개(main `:19090`, remote_write 수신용 `:19095`, agent 모드 `:19096`), Alertmanager `:19093`, Pushgateway `:19091`, node_exporter `:19100`, blackbox_exporter `:19115`, Grafana `:13000`. 모두 `127.0.0.1` 에만 바인딩.
- 컨테이너가 호스트를 볼 때는 `host.docker.internal` → docker bridge 게이트웨이 `172.17.0.1`. 호스트의 `127.0.0.1:포트` 로만 열린 서비스(예: clickhouse 주제의 `:19363`)는 컨테이너에서 **보이지 않는다**. 테스트가 띄우는 `/metrics` 앱과 webhook 수신기는 `172.17.0.1` 에만 바인딩한다.
- Prometheus 설정은 `config/prometheus/prometheus.yml` 하나를 `:ro` 로 마운트. 테스트는 이 파일을 고치지 않고 **file_sd 디렉터리(`targets/*.json`) 와 규칙 디렉터리(`rules/learn-*.yml`)** 로 상태를 넣고 뺀다.

### prometheus.yml 의 뼈대
```yaml
global:            # scrape_interval(기본 1m), scrape_timeout(10s), evaluation_interval(1m), external_labels
rule_files:        # glob. 레코딩/알림 규칙 (06장)
alerting:          # alertmanagers 목록 (07장)
remote_write:      # 다른 저장소로 보내기 (14장)
scrape_configs:    # job_name 마다 어디서(static/file_sd/kubernetes_sd…) 어떻게(path/params/relabel) 긁을지 (02장)
storage:           # 3.x: tsdb.retention.time/size, exemplars.max_exemplars — reload 가능
runtime:           # 3.x: gogc, log_level — reload 가능
```
- `external_labels`(`cluster=learn, replica=main`) 는 **이 서버 밖으로 나갈 때**(federation, remote_write, Alertmanager 로 보내는 알림) 붙는다. 로컬 쿼리 결과의 `up{job="prometheus"}` 에는 `job`/`instance` 만 있다.

### 플래그 vs 설정
- 플래그(`--config.file`, `--storage.tsdb.path`, `--web.enable-lifecycle`, `--web.enable-admin-api`, `--enable-feature=…`): 재시작해야 바뀐다. `/api/v1/status/flags` 로 본다.
- 설정 파일: `POST /-/reload`(또는 SIGHUP) 로 다시 읽는다. GET 은 405. 성공하면 200, 실패하면 500 + `failed to reload config`. **실패해도 기존 설정으로 계속 서비스** 하고 `prometheus_config_last_reload_successful` 이 0, `runtimeinfo.reloadConfigSuccess` 가 false 가 된다.
- `rule_files` 는 glob 이라 파일을 새로 놓아도 reload 전엔 모른다 (파일 시스템 감시 없음). file_sd 는 반대로 감시한다(02장).
- retention: 3.x 에서는 `storage.tsdb.retention.time` 을 **설정 파일에 쓸 수 있고 플래그보다 우선** 하며 reload 로 바뀐다 (문서: 플래그 `--storage.tsdb.retention.time` 은 deprecated). 진실은 `/api/v1/status/runtimeinfo.storageRetention`. `/api/v1/status/flags` 는 **시작 시점** 값(설정 파일이 덮었다면 그 값) 에 머물고 reload 를 따라오지 않는다.

### HTTP API 의 모양
- `GET|POST /api/v1/query?query=…&time=…` : 응답은 항상 `{"status": "success"|"error", "data": {"resultType": "vector"|"scalar"|"string"|"matrix", "result": …}}`.
  - vector: `[{"metric": {...}, "value": [ts, "1"]}]`. **값은 항상 문자열** (NaN/±Inf 를 JSON 으로 보내기 위해).
  - scalar(`1 + 1`, `time()`): `[ts, "2"]`. string: `[ts, "hello"]`.
  - `time=` 은 unix 초(소수 가능) 또는 RFC3339. 결과의 타임스탬프는 **요청한 평가 시각** 이지 샘플 시각이 아니다. 데이터가 없는 시각은 오류가 아니라 빈 `result`.
  - 비교 연산자는 필터다: `up == 1` 은 거짓인 시계열을 **없앤다**. 0/1 이 필요하면 `== bool 1`.
- 오류: 문법 오류/잘못된 파라미터 → `400 bad_data`; 파싱은 되지만 실행 중 실패(`up + on() up` 의 다대다 매칭) → `422 execution`; 없는 경로 404.
- 보조 엔드포인트: `/api/v1/format_query`(정규화된 PromQL 문자열), `/api/v1/parse_query`(AST JSON: `matrixSelector.range` 는 ms), `/api/v1/status/{buildinfo,runtimeinfo,flags,config}`, `/api/v1/targets`, `/api/v1/alertmanagers`, `/-/healthy`, `/-/ready`, 자기 자신의 `/metrics`.

## 헷갈렸던 점 / 함정
- `/api/v1/status/config` 는 유효 설정이다. 내가 안 쓴 `honor_timestamps: true`, `scrape_protocols: [OpenMetricsText1.0.0, …]`, `metric_name_validation_scheme: utf8`, `runtime: {gogc: 75, log_level: info}` 같은 기본값이 다 들어 있다. 3.x 기본값을 확인할 때 이 출력이 제일 정확하다.
- 메트릭으로 상태를 확인할 땐 **다음 스크레이프까지 기다려야** 한다. reload 직후 `prometheus_config_last_reload_success_timestamp_seconds` 를 읽으면 5초 전 값이 나온다. API(`runtimeinfo`) 는 즉시다.
- 같은 이름의 메트릭이 여러 타깃에서 온다 (`prometheus_config_last_reload_successful` 은 main/remote/agent 세 개). 단일 값을 기대하면 `{job="prometheus"}` 를 붙인다.
- GET `/-/reload` 는 405. lifecycle 플래그가 없으면 POST 도 403 이다.

## 오해 → 실제
- **오해**: 보존 기간은 `--storage.tsdb.retention.time` 플래그라 설정 파일에 없고 reload 로 못 바꾼다.
  **실제**: 3.17 의 `/api/v1/status/config` 에 `storage.tsdb.retention.time: 2d` 가 들어 있고, 일회용 서버에서 파일의 `3d` 가 플래그 `1d` 를 이겼으며(`runtimeinfo.storageRetention == 3d`), 파일을 `12h` 로 고치고 reload 하자 재시작 없이 `12h` 가 됐다. 단 `/api/v1/status/flags` 는 `3d` 에 머물렀다 (`test_retention_is_reloadable_from_config_file`).
- **오해**: `/api/v1/status/config` 는 로드한 파일 내용 그대로라 기본값은 안 보인다.
  **실제**: 기본값이 채워진 유효 설정이 온다 (`test_config_endpoint_is_the_effective_config`).
- **오해**: reload 직후 메트릭 `prometheus_config_last_reload_success_timestamp_seconds` 가 바로 커진다.
  **실제**: 자기 자신도 5초마다 스크레이프하므로 다음 스크레이프 뒤에야 바뀐다 (`test_reload_picks_up_rule_files_only_after_post`).

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 설정 파일: https://prometheus.io/docs/prometheus/latest/configuration/configuration/
- 저장소/retention: https://prometheus.io/docs/prometheus/latest/storage/
- HTTP API: https://prometheus.io/docs/prometheus/latest/querying/api/
- 관리 API(/-/reload, /-/healthy, /-/ready): https://prometheus.io/docs/prometheus/latest/management_api/
- docker 이미지: https://hub.docker.com/r/prom/prometheus
