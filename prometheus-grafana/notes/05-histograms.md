# 05. 히스토그램, 분위수, exemplar

한 줄 요약: 고전 히스토그램은 **누적 버킷 카운터**(`_bucket{le=…}`) 의 묶음이고 `histogram_quantile` 은 그 버킷 안에서 **선형 보간** 한 **추정치** 다 — 정확도는 버킷 경계가 정한다. 여러 인스턴스는 **버킷을 먼저 합치고**(`sum by (le)`) 분위수를 구한다(분위수의 평균은 틀린 값). Prometheus 3.x 는 스크레이프 때 고전 버킷을 **네이티브 히스토그램(NHCB)** 하나로 바꿔 저장할 수 있고, exemplar 는 OpenMetrics 로만 노출되어 `/api/v1/query_exemplars` 로 본다.

## 핵심 개념

### histogram_quantile 의 보간 (버킷 0.25/0.5/1/+Inf 에 1/3/3/4 누적)
| φ | rank = φ×count | 떨어지는 버킷 | 결과 |
|---|---|---|---|
| 0.5 | 2 | (0.25,0.5], 누적 1→3 의 절반 | **0.375** |
| 0.1 | 0.4 | 첫 버킷 (0,0.25]: 하한을 0 으로 가정 | 0.1 |
| 0.75 | 3 | 정확히 0.5 버킷의 끝 | 0.5 (다음 버킷 아님) |
| 0.99 | 3.96 | +Inf 버킷 | **1** = 마지막 유한 상한 (실제 관측은 2.0) |
| 1.5 / −1 | | | +Inf / −Inf |
- 꼬리 분위수가 마지막 유한 버킷 밖에 있으면 답은 그냥 그 경계다. **p99 가 궁금하면 p99 근처에 버킷 경계를 둬야** 한다. 평균은 `_sum / _count` 로 정확하다.
- `+Inf` 버킷이 없으면 **NaN**, `le` 레이블이 아예 없으면(집계에서 빼먹음) **빈 결과 + API `warnings`** (`sum(h_bucket)` 대신 `sum by (le) (h_bucket)`).

### 집계 규칙
- 인스턴스 a(10개 모두 ≤0.1), b(90개 모두 >1): 각각의 p50 은 0.05/1 이고 `avg(histogram_quantile(...))` 은 0.525 — 아무 의미 없는 수. `histogram_quantile(0.5, sum by (le) (h_bucket))` 은 1 — 전체 100개의 올바른 중앙값.
- Summary 의 분위수(`{quantile="0.99"}`) 는 클라이언트가 계산한 값이라 **합칠 방법이 없다**. 서비스 전체 p99 가 필요하면 히스토그램.
- 대시보드 관용구: `histogram_quantile(0.9, sum by (le) (rate(h_bucket[5m])))`. 창 안에 관측이 없으면(증가 0) NaN 이고, 최근 관측이 전부 (0.5,1] 버킷이면 p90 도 그 사이.

### 네이티브 히스토그램 (NHCB: custom buckets)
- 3.17 에서 scrape_config 에 `scrape_native_histograms: true` + `convert_classic_histograms_to_nhcb: true` 를 주면 (기능 플래그 없이, reload 로) 고전 `_bucket/_sum/_count` 를 **시계열 하나** `learn_nh_seconds` 로 저장한다. `always_scrape_classic_histograms: false`(기본) 라 고전 시계열은 **저장되지 않는다**.
- 쿼리 결과 모양이 다르다: `"value"` 대신 `"histogram": [ts, {"count": "4", "sum": "2.65", "buckets": [[규칙, 하한, 상한, 개수], …]}]`. 버킷은 **구간별(비누적)** 개수이고 빈 버킷은 생략, 첫 버킷 하한은 `-Inf` (`le` 는 "그 이하 전부").
- 전용 함수: `histogram_count/sum/avg/fraction(lo, hi, h)/quantile(φ, h)`. 보간은 고전과 같다(0.3). `sum(h)` 처럼 **`le` 없이 그냥 합쳐진다** — 레이블 하나짜리라 카디널리티도 버킷 수와 무관.
- 지수 버킷(진짜 네이티브) 은 클라이언트가 protobuf/OM2 로 노출해야 한다. Python 클라이언트 0.27 은 custom collector 의 `NativeHistogram` 샘플만 지원하고 기본 `Histogram` 은 고전이다.

### exemplar
- `h.observe(0.3, exemplar={"trace_id": "abc123"})`, `c.inc(exemplar={...})`. **OpenMetrics 출력에만** `learn_ex_seconds_bucket{le="0.5"} 1.0 # {trace_id="abc123"} 0.3 <ts>` 로 붙는다. 텍스트 포맷엔 없다. 레이블 길이 합 128자 제한(ValueError).
- Prometheus 는 `--enable-feature=exemplar-storage`(아직 기능 플래그) 로 메모리 원형 버퍼(`storage.exemplars.max_exemplars`, 기본 10만) 에 저장. `/api/v1/query_exemplars?query=<셀렉터>&start&end` → `[{"seriesLabels": {...}, "exemplars": [{"labels": {"trace_id": …}, "value": "0.3", "timestamp": …}]}]`. Grafana 가 이걸 점으로 찍고 트레이스로 링크한다(10장 `exemplarTraceIdDestinations`).

## 헷갈렸던 점 / 함정
- `histogram_quantile` 결과가 버킷 경계값(0.5, 1.0…) 에 자꾸 붙으면 데이터가 아니라 버킷 해상도 문제다.
- `sum(rate(h_bucket[5m]))` 처럼 `le` 를 날리면 조용히 빈 그래프가 된다. 3.x 는 `warnings` 로 알려주지만 Grafana 패널에선 작은 경고 아이콘뿐.
- NHCB 로 바꾸면 `_bucket` 을 쓰던 기존 대시보드/알림이 전부 빈 결과가 된다. 전환기엔 `always_scrape_classic_histograms: true` 로 둘 다 저장.
- promtool 로 분위수를 단정할 땐 2진 분수 경계(0.25/0.5) 를 쓴다 (0.1/0.5 는 `0.30000000000000004`).

## 오해 → 실제
- **오해**: `+Inf` 버킷이 없으면 `le` 가 없을 때처럼 빈 결과다.
  **실제**: NaN 샘플이 남는다. `le` 가 아예 없을 때만 빈 결과 + 경고 (`test_histogram_quantile_interpolates_linearly`).
- **오해**: rank 가 정확히 버킷 누적값에 떨어지면(p75 = 3) 다음 버킷 상한(1) 이다.
  **실제**: 그 버킷의 상한 0.5 (같은 테스트).
- **오해**: NHCB 의 첫 버킷 하한은 0 이다.
  **실제**: `-Inf` (`test_nhcb_native_histogram_from_classic`).
- **오해**: 8개 관측(≤0.1 이 5개) 의 p50 은 0.075 다.
  **실제**: rank 4 → 첫 버킷의 4/5 지점 = 0.08 (`test_live_classic_histogram_and_summary`). 계산은 "rank/버킷 개수" 비율이다.

## 대응 테스트
- [tests/test_05_histograms.py](../tests/test_05_histograms.py)

## 참고
- 히스토그램과 서머리: https://prometheus.io/docs/practices/histograms/
- histogram_quantile / histogram_* 함수: https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile
- 네이티브 히스토그램: https://prometheus.io/docs/specs/native_histograms/ , scrape_config 의 `convert_classic_histograms_to_nhcb`: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#scrape_config
- exemplar: https://prometheus.io/docs/prometheus/latest/feature_flags/#exemplars-storage , API: https://prometheus.io/docs/prometheus/latest/querying/api/#querying-exemplars
- client_python exemplar: https://prometheus.github.io/client_python/instrumenting/exemplars/
