# 14. 확장: federation, remote write, agent, OTLP

한 줄 요약: Prometheus 하나를 넘어서는 길은 넷이다. **federation** 은 다른 Prometheus 의 `/federate` 를 *스크레이프* 하는 것(`match[]` + `honor_labels`), **remote_write** 는 WAL 을 따라가며 샘플을 protobuf+snappy 로 *밀어 보내는* 것(`write_relabel_configs`, 보낼 때만 `external_labels` 를 붙인다, stale marker 도 간다), **agent 모드** 는 TSDB/쿼리/규칙을 뗀 "스크레이프 → remote_write 전용" 프로세스, **OTLP 수신** 은 `/api/v1/otlp/v1/metrics` 로 OpenTelemetry 메트릭을 받아 이름·단위를 Prometheus 식(`_total`, `_seconds`) 으로 바꾸고 리소스 속성을 `target_info` 에 넣는 것이다.

## 핵심 개념

### federation (`/federate`)
- `GET /federate?match[]=<selector>&match[]=...` → 텍스트 포맷. 각 샘플에 **원래 ms 타임스탬프** 가 붙고 모든 `# TYPE` 은 `untyped` 가 된다. 응답에만 `external_labels`(`cluster="learn"`, `replica="main"`) 가 저장된 레이블 **뒤에** 덧붙는다(저장된 시계열엔 없다). 시계열에 이미 같은 레이블이 있으면 덮어쓰지 않는다. `instance` 가 없는 집계 규칙(`job:up:sum`) 은 `instance=""` 로 **명시** 되어 나간다 → 받는 쪽이 `honor_labels` 로 빈 instance 를 지우게 하려는 것. `match[]` 가 없으면 400 이 아니라 **200 + 빈 본문**, POST 는 405.
- 받는 쪽은 그냥 스크레이프 잡이다:
```yaml
- job_name: federate
  honor_labels: true                      # 없으면 job/instance 가 exported_job/exported_instance 로 밀리고 instance 는 federate 서버 주소가 된다
  metrics_path: /federate
  params: {"match[]": ['prometheus_build_info{job="prometheus", replica=""}']}
  static_configs: [{targets: ["prometheus-remote:9090"]}]
```
  → main 에 `prometheus_build_info{job="prometheus", instance="localhost:9090", cluster="learn", replica="remote"}` 가 생기고, 스크레이프 자체의 건강은 `up{job="federate", instance="prometheus-remote:9090"}` 로 따로 있다. (`up` 을 가져오면 main 의 `up{job="prometheus"}` 가 두 시계열이 되어 다른 장의 테스트가 깨졌다 — federation 은 **원본과 같은 이름 공간에 섞인다** 는 뜻이다.) 계층 federation 은 보통 `{__name__=~"job:.*"}` 처럼 **집계 규칙만** 가져온다 (원본 전부를 federate 하면 카디널리티와 지연이 그대로 옮겨 온다).
- **되먹임 함정**: main 이 `up` 을 remote 로 remote_write 하면 remote 의 `/federate` 는 그렇게 받은 `up{replica="main"}` 도 돌려주고, 그걸 다시 federate 하면 main 에 자기 복사본(`cluster`/`replica` 가 저장된) 이 생긴다(실제로 겪었다). `match[]` 에 `replica=""` 를 넣어 remote 가 **직접 긁은 것만** 가져오게 한다.

### remote_write (보내는 쪽, main → prometheus-remote)
```yaml
remote_write:
  - url: http://prometheus-remote:9090/api/v1/write
    name: to-remote
    write_relabel_configs:
      - {source_labels: [__name__], regex: "learn_.*|up", action: keep}
```
- WAL 을 읽어 **샤드 큐** 로 보낸다. 큐 기본값은 `/api/v1/status/config` 가 보여 준다 (파일에 없어도 **기본값이 채워진 유효 설정** 을 돌려준다): `batch_send_deadline: 5s`, `max_samples_per_send: 2000`, `capacity`, `max_shards` 등. 그래서 remote 에 보이기까지 수 초 걸린다.
- 보낼 때 `external_labels` 를 붙인다(이미 있는 레이블은 유지). 로컬 `learn_rw_gauge` 엔 `cluster` 가 없고 remote 엔 `cluster="learn", replica="main"` 이 있다. `write_relabel_configs` 에 걸린 것은 `prometheus_remote_storage_samples_dropped_total{reason="dropped_series"}` 로 센다.
- 지켜볼 지표: `prometheus_remote_storage_samples_total`/`_failed_total`/`_retried_total`, `_shards`, 지연 = `prometheus_remote_storage_highest_timestamp_in_seconds - prometheus_remote_storage_queue_highest_sent_timestamp_seconds`.
- 타깃이 사라져 생기는 **stale marker 도 전달** 되어 remote 의 instant 쿼리에서도 시계열이 사라진다(과거 구간엔 남는다). 이 테스트에선 agent 도 같은 앱을 긁어 relabel 없이 보내므로 remote 에 `other_rw_gauge{replica="agent"}` 는 있고 `{replica="main"}` 은 없다.

### remote write 수신기 (`--web.enable-remote-write-receiver`, `POST /api/v1/write`)
- 본문 = `prompb.WriteRequest` protobuf 를 **snappy 블록 포맷** 으로 압축. 테스트는 라이브러리 없이 varint/length-delimited 필드와 snappy literal 청크를 직접 만든다 (`timeseries()`, `snappy_block()`). 헤더 `Content-Encoding: snappy`, `Content-Type: application/x-protobuf`, `X-Prometheus-Remote-Write-Version: 0.1.0`. 성공은 **204**.
- 거부(400) 규칙은 스크레이프와 같은 head append 규칙이다: 같은 시계열의 더 오래된 샘플 → `out of order sample`, 같은 ts 다른 값 → `duplicate sample for timestamp …; overrides not allowed`, 같은 ts 같은 값 → 204, 새 시계열이라도 head 범위 밖(몇 시간 전) → `out of bounds`, 10분 넘는 미래 → `out of bounds: timestamp is too far in the future`. 비압축/빈 본문 → `s2: corrupt input`(디코더가 s2 라이브러리). 받아들인 샘플은 보통 샘플이라 main 의 remote_write 로 다시 remote 까지 간다.
- 2.0 함정: `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request` 를 붙이고 1.0 본문을 보내면 **204 + `X-Prometheus-Remote-Write-Samples-Written: 0`** — 조용히 아무것도 안 쓴다. Content-Type 이 비어 있으면 1.0 으로 본다.
- Prometheus 3 은 UTF-8 이름을 받는다: `learn_x.dotted name` 도 204, 쿼리는 `{"learn_x.dotted name"}` 따옴표 문법.

### agent 모드 (`--agent`, `--storage.agent.path`)
- 쿼리/시리즈/레이블/규칙/알림/TSDB 상태 API 가 모두 **422 `unavailable with Prometheus Agent`**, `/federate` 는 500. `/-/ready`, `/-/reload`, `/api/v1/targets`, `/api/v1/status/{flags,buildinfo,config}` 는 된다 (`flags.agent == "true"`). `/metrics` 엔 `prometheus_tsdb_head_series` 대신 `prometheus_agent_active_series`, `prometheus_agent_*` 가 있다.
- 설정에 `rule_files`/`alerting` 이 있으면 기동 거부: `promtool check config --agent` → `field rule_files is not allowed in agent mode` (서버 모드 검사는 통과). WAL 만 두고(`--storage.agent.retention.{min,max}-time` 5m/4h) 보낸 뒤 지운다.
- 같은 file_sd(`app-*.json`) 를 보므로 테스트 앱은 main 과 agent 가 둘 다 긁고, remote 엔 `up{job="learn-app", replica="main"}` 과 `replica="agent"` 두 시계열이 쌓인다 (external_labels 가 없으면 서로 덮어쓰는 out-of-order 충돌이 난다 — HA 쌍은 반드시 `replica` 를 다르게).

### OTLP 수신 (`--web.enable-otlp-receiver`, `POST /api/v1/otlp/v1/metrics`)
- `application/x-protobuf` 와 `application/json` 둘 다 받는다(Content-Type 없으면 400). OpenTelemetry SDK 는 `OTLPMetricExporter(endpoint=…/api/v1/otlp/v1/metrics)` 그대로.
- 기본 `translation_strategy: UnderscoreEscapingWithSuffixes`: `.` → `_`, counter 에 `_total`, 단위 접미사(`s` → `_seconds`, `By` → `_bytes`, `Cel` → `_celsius`, `ms` → `_milliseconds`), `1` 과 `{request}` 같은 애노테이션 단위는 접미사 없음, 이미 `_total` 로 끝나면 중복 안 붙임. 속성 키도 `http.method` → `http_method`. 히스토그램은 고전 `_bucket/_sum/_count` (SDK 기본 경계 0,5,10,25,… 가 **단위 그대로** 라 초 단위면 쓸모없다 → View 로 경계를 준다).
- `job` = `service.namespace/service.name`(namespace 없으면 name 만), `instance` = `service.instance.id`. 나머지 리소스 속성(`host.name`, `telemetry.sdk.*`, …) 은 **`target_info` 에만** 들어가고 메트릭 레이블엔 없다 → `metric * on (job, instance) group_left (host_name) target_info` 로 조인하거나 `otlp.promote_resource_attributes: [deployment.environment.name]` 로 승격한다(이 스택 설정). 스코프 이름은 기본적으로 레이블에 안 붙는다. `/api/v1/metadata` 에는 OTLP 메트릭 TYPE 이 없다(스크레이프 메타데이터만).
- **delta temporality 는 버려진다**: 응답은 2xx, `prometheus_api_otlp_translation_warnings_total{category="invalid_temporality"}` 만 오르고 로그에 `invalid temporality and type combination`. 누적으로 보내거나 `--enable-feature=otlp-deltatocumulative` 를 켠다.

### 장기 저장소 (개요, 테스트 없음)
Thanos/Cortex/Mimir/VictoriaMetrics 는 모두 이 remote_write 수신기(또는 Thanos sidecar 의 블록 업로드) 로 받아 오브젝트 스토리지에 쌓고 전역 쿼리를 준다. 이 장의 prometheus-remote 가 그 자리다. HA 쌍의 중복 제거는 `replica` external label 을 보고 한다.

## 헷갈렸던 점 / 함정
- `external_labels` 는 **저장되지 않고** federation 응답, remote_write, Alertmanager 로 나갈 때만 붙는다. 로컬 쿼리에서 `cluster="learn"` 을 걸면 아무것도 안 나온다.
- 설정 파일을 `sed -i` 로 고치면 새 inode 가 되어 **컨테이너의 단일 파일 바인드 마운트는 옛 내용을 본다** (`/-/reload` 200 이지만 변화 없음). 제자리 쓰기(열어서 덮어쓰기) 를 하거나 컨테이너를 재생성한다.
- 컨테이너를 재생성하면 사라진 타깃의 stale marker 가 안 써져 5분 staleness 동안 옛 시계열이 instant 쿼리에 남는다.
- OTLP 메트릭에 리소스 속성이 안 보인다고 exporter 설정을 뒤질 필요 없다. `target_info` 를 보고 조인/승격을 결정한다.

## 오해 → 실제
- **오해**: agent 의 `/api/v1/query` 는 404.
  **실제**: 422 `unavailable with Prometheus Agent` (`test_agent_mode_has_no_query_or_rules`).
- **오해**: OTLP 의 `job` 은 `service.name` 그대로.
  **실제**: `service.namespace/service.name` = `learn/learn-otlp` (`test_otlp_names_units_job_and_target_info`).
- **오해**: `otel_scope_name` 레이블이 기본으로 붙고, `/api/v1/metadata` 에 counter 타입이 보인다.
  **실제**: 둘 다 아니다 (같은 테스트).
- **오해**: delta counter 는 마지막 delta 값이 그대로 저장된다.
  **실제**: 2xx 를 돌려주지만 버리고 번역 경고 카운터만 오른다 (`test_otlp_delta_counter_and_json`).
- **오해**: 잘못된 메트릭 이름(`learn-bad name`) 은 400, 2.0 Content-Type 에 1.0 본문은 400, 압축 오류 메시지는 `snappy: …`.
  **실제**: UTF-8 이름이라 204, 2.0 헤더는 204 + Samples-Written 0, 메시지는 `s2: corrupt input` (`test_remote_write_receiver_accepts_and_rejects`).
- **오해**: `/federate` 에 `match[]` 가 없으면 400, `/api/v1/status/config` 는 파일 원문.
  **실제**: 200 빈 본문, 기본값이 채워진 유효 설정 (`test_federate_adds_external_labels_and_needs_match`, `test_remote_write_relabel_external_labels_and_queue_metrics`).
- **오해**: remote 에 `other_rw_gauge` 가 전혀 없다.
  **실제**: agent 가 relabel 없이 보낸 `replica="agent"` 복사본이 있다. main 쪽(`replica="main"`) 만 없다.
- 나머지(external_labels 는 보낼 때만, stale marker 전달, honor_labels 유무의 `exported_*`, promtool `--agent` 의 rule_files 거부, 이름/단위 변환, `target_info`/승격, OTLP/JSON 수신, out of order/duplicate/out of bounds 400) 는 예측대로였다.

## 대응 테스트
- [tests/test_14_federation_remote_write.py](../tests/test_14_federation_remote_write.py)

## 참고
- Federation: https://prometheus.io/docs/prometheus/latest/federation/
- remote_write 설정과 튜닝: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#remote_write , https://prometheus.io/docs/practices/remote_write/
- Remote-Write 스펙 1.0/2.0: https://prometheus.io/docs/specs/prw/remote_write_spec/ , https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/
- Agent 모드: https://prometheus.io/docs/prometheus/latest/feature_flags/ (agent) , https://prometheus.io/blog/2021/11/16/agent/
- OTLP 수신과 변환: https://prometheus.io/docs/guides/opentelemetry/ , `otlp` 설정: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#otlp , delta: https://prometheus.io/docs/prometheus/latest/feature_flags/#otlp-delta-conversion
- UTF-8 이름: https://prometheus.io/docs/guides/utf8/
- 장기 저장소 통합 목록: https://prometheus.io/docs/operating/integrations/#remote-endpoints-and-storage
