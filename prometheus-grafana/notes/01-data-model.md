# 01. 데이터 모델과 노출 포맷

한 줄 요약: Prometheus 의 시계열은 **메트릭 이름 + 레이블 집합** 으로 식별되고 샘플은 **float64 값 + ms 타임스탬프** 다. 네 가지 타입(Counter/Gauge/Histogram/Summary) 은 저장소에겐 모두 "float 시계열" 이고, 타입은 노출 포맷의 `# TYPE` 과 **이름 접미사 관례**(`_total`, `_bucket/_sum/_count`, `_created`) 로만 전달된다. 레이블 값 하나가 늘면 시계열이 하나 는다 (카디널리티).

## 핵심 개념

### 타입과 클라이언트가 붙이는 접미사 (prometheus_client 0.27)
| 타입 | 선언 | 노출되는 샘플 | 비고 |
|---|---|---|---|
| Counter | `Counter("learn_requests", …)` | `learn_requests_total`, `learn_requests_created` | 이름에 `_total` 이 없으면 붙인다 (있으면 두 번 안 붙음). `inc(-1)` 은 ValueError |
| Gauge | `Gauge("learn_temp_celsius", …)` | `learn_temp_celsius` | `set/inc/dec/set_to_current_time` |
| Histogram | `Histogram("learn_latency_seconds", buckets=(0.1, 0.5, 1))` | `_bucket{le="0.1"}…{le="+Inf"}`, `_sum`, `_count`, `_created` | 버킷은 **누적**, `+Inf` 버킷 == `_count`. 기본 버킷 14개(.005~10)+Inf. `le` 레이블 예약 |
| Summary | `Summary("learn_req_size_bytes", …)` | `_count`, `_sum`, `_created` | Python 클라이언트는 **분위수를 계산하지 않는다**. `quantile` 레이블 예약 |
| Info | `Info("learn_build", …).info({...})` | `learn_build_info{version=…} 1` | 값 1 인 게이지. `* on(job, instance) group_left(version) learn_build_info` 조인 패턴 |
| Enum | `Enum("learn_state", states=[…])` | `learn_state{learn_state="running"} 1`, 나머지 0 | OpenMetrics 타입 `stateset` |
- `unit="bytes"` 를 주면 이름이 `learn_sent_bytes_total` 이 되고 OpenMetrics 에 `# UNIT learn_sent_bytes bytes` 가 붙는다. 단위는 base unit(seconds, bytes) 을 이름에 넣는 것이 관례.
- `_created` 는 카운터/히스토그램/서머리가 "언제 0 에서 시작했는지"(unix 초) 를 알리는 게이지. Prometheus 는 기본적으로 **별도 시계열로 저장** 한다 (`created-timestamp-zero-ingestion` 기능 플래그를 켜면 대신 0 샘플을 넣는다).

### 두 노출 포맷과 협상
- 같은 `/metrics` 가 `Accept` 에 따라 `text/plain; version=0.0.4`(옛 텍스트) 또는 `application/openmetrics-text; version=1.0.0` 으로 나온다. Prometheus 3.x 의 기본 `scrape_protocols` 순서는 OpenMetrics 1.0.0 → 0.0.1 → 텍스트 1.0.0 → 0.0.4 라 **클라이언트가 지원하면 OpenMetrics 로 긁는다**.
- 차이: OpenMetrics 는 `# EOF` 필수, `# TYPE learn_requests counter`(**패밀리 이름**, 접미사 없음), `# UNIT`, `info`/`stateset` 타입, exemplar. 옛 텍스트는 `# TYPE learn_requests_total counter` 처럼 샘플 이름으로 쓰고 `_created` 는 **별도 gauge 패밀리** 다. 파서도 둘이다: `prometheus_client.parser`(텍스트) 는 `learn_requests` 패밀리에 `_total` 만 넣고 `learn_requests_created` 를 따로 내지만, `prometheus_client.openmetrics.parser` 는 한 카운터 패밀리에 `_total`/`_created` 를 묶는다.
- 그래서 `/api/v1/metadata` 의 키는 **패밀리 이름** (`learn_requests`) 이다. `metric=learn_requests_total` 로 물으면 빈 결과. 메타데이터는 활성 타깃에서만 유지되므로 타깃이 사라지면 함께 사라진다 (`/api/v1/targets/metadata` 로 타깃별 조회).

### 레이블과 카디널리티
- 레이블이 선언된 메트릭은 `.labels(...)` 로 자식을 만들기 전엔 **샘플 줄이 없다** (HELP/TYPE 만). rate 가 "0 부터" 보이게 하려면 미리 `.labels("GET", "404")` 로 0 을 만들어 둔다.
- 노출 시 레이블은 이름순 정렬(`{code="200",method="GET"}`). 레이블 수가 안 맞으면 ValueError, `__` 로 시작하는 레이블 이름은 예약(ValueError).
- 레이블 값 50개 → 시계열 50개 (`count(learn_card)` == 50). Prometheus 는 스크레이프마다 자동 시계열 `scrape_series_added` 로 "이번에 새로 생긴 시계열 수" 를 알려 준다 (카디널리티 폭발 감시용, 08장).

### 샘플 값과 타임스탬프
- 값은 float64. `2**53 + 1` 을 넣으면 `9007199254740992` 로 저장된다. 큰 정수 ID 를 값으로 쓰지 말 것.
- 타임스탬프는 보통 **스크레이프 시각** 이지만 노출 줄에 ms 타임스탬프를 붙이면(`learn_fixed_ts 7.0 1798447062000`) `honor_timestamps: true`(기본) 로 그 시각에 저장된다 (`timestamp(learn_fixed_ts)` == 준 값). 이런 시계열은 `track_timestamps_staleness: false`(기본) 때문에 타깃이 사라져도 **staleness 마커가 안 찍혀** 5분 lookback 동안 남는다 (02장).
- 3.x 는 UTF-8 메트릭/레이블 이름(`learn.dotted/name`, `label.with.dots`) 을 허용한다. 노출은 `escaping=allow-utf-8` 일 때 `{"learn.dotted/name","label.with.dots"="v"} 1.0` 따옴표 표기, 옛 포맷 요청엔 `learn_dotted_name` 으로 치환해 준다. PromQL 도 `{"learn.dotted/name", job="learn-app"}` 로 쓴다. 그래서 0.27 클라이언트는 `learn_bad-name` 같은 이름도 **거부하지 않는다**.

## 헷갈렸던 점 / 함정
- "Counter 이름은 `_total` 로 끝나야 한다" 는 Prometheus 서버 규칙이 아니라 클라이언트/OpenMetrics 관례다. 서버는 어떤 이름이든 float 로 저장한다.
- 메타데이터·파서·TYPE 줄이 "패밀리 이름" 기준인지 "샘플 이름" 기준인지가 포맷마다 다르다. 디버깅할 땐 `curl -H 'Accept: application/openmetrics-text; version=1.0.0'` 로 Prometheus 가 실제로 보는 것을 본다.
- 테스트 간 상태: 같은 job 으로 이전 실행이 남긴 시계열이 5분 안에 남아 있을 수 있다. 단일 값 쿼리는 `instance=` 로 좁힌다.

## 오해 → 실제
- **오해**: `/api/v1/metadata?metric=learn_requests_total` 로 카운터의 HELP/TYPE 을 볼 수 있다.
  **실제**: 빈 `{}`. 키는 OpenMetrics 패밀리 이름 `learn_requests` 다 (`test_counter_name_gets_total_suffix`).
- **오해**: 텍스트 포맷 파서 `text_string_to_metric_families` 는 `learn_requests` 패밀리에 `_total` 과 `_created` 샘플을 함께 넣는다.
  **실제**: 텍스트 포맷에선 `_created` 가 별도 gauge 패밀리라 따로 나온다. OpenMetrics 파서를 써야 묶인다 (같은 테스트, Summary 도 동일).
- **오해**: `Counter("learn_bad-name")` 은 이름 규칙 위반으로 ValueError 다.
  **실제**: 0.27 은 UTF-8 이름을 허용해 만들어지고, 옛 포맷으로는 `learn_bad_name_total` 로 노출된다 (`test_unit_suffix_and_openmetrics_unit_line`).
- **오해**: 타깃을 지우면 그 타깃의 시계열은 모두 바로 사라진다.
  **실제**: 노출 타임스탬프가 붙은 시계열은 staleness 마커가 안 찍혀 이전 실행의 `learn_fixed_ts` 가 남아 있었다 (`test_exposed_timestamps_are_honored` 를 instance 로 좁혀야 했다).

## 대응 테스트
- [tests/test_01_data_model.py](../tests/test_01_data_model.py)

## 참고
- 데이터 모델: https://prometheus.io/docs/concepts/data_model/
- 메트릭 타입: https://prometheus.io/docs/concepts/metric_types/
- 노출 포맷: https://prometheus.io/docs/instrumenting/exposition_formats/
- OpenMetrics 명세: https://github.com/prometheus/OpenMetrics/blob/main/specification/OpenMetrics.md
- client_python: https://prometheus.github.io/client_python/instrumenting/
- 이름 짓기 관례: https://prometheus.io/docs/practices/naming/
- UTF-8 이름: https://prometheus.io/docs/guides/utf8/
