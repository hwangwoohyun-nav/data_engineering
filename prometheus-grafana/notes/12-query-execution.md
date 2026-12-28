# 12. 쿼리 실행: /api/ds/query, 매크로, 서버측 표현식

한 줄 요약: 패널은 모두 **`POST /api/ds/query {from, to, queries[]}`** 를 부르고, Grafana 백엔드의 데이터소스 플러그인이 Prometheus 를 호출해 **data frame**(열 지향 `schema.fields` + `data.values`) 으로 돌려준다. step 은 `max(intervalMs, 범위/maxDataPoints)` 를 "보기 좋은 값" 으로 올린 것이고, `$__interval`/`$__rate_interval`/`$__range` 는 **서버에서** 그 step 과 데이터소스 scrape interval 로 치환된다(`meta.executedQueryString` 에 최종 식이 남는다). `__expr__` 데이터소스는 쿼리 결과에 math/reduce/threshold/resample 을 서버에서 적용한다(Unified Alerting 의 재료).

## 핵심 개념

### 요청과 data frame
```json
{"from": "now-1h", "to": "now",
 "queries": [{"refId": "A", "datasource": {"type": "prometheus", "uid": "prom-main"},
              "expr": "up{job=\"prometheus\"}", "range": true, "instant": false,
              "intervalMs": 15000, "maxDataPoints": 240, "interval": "1m"}]}
```
→ `results.A.frames[]`: 시계열마다 frame 하나(`meta.type: timeseries-multi`, `custom.resultType: matrix`).
- `schema.fields`: `Time`(type time, `config.interval` = step ms) 와 값 필드(`name` = 메트릭 이름, `labels` = 레이블, `config.displayNameFromDS`). `data.values` 는 **열 지향** `[[t0,t1,…],[v0,v1,…]]`, 시각은 ms. 1h/15s 범위면 241 점.
- `meta.executedQueryString` = `Expr: <치환된 식>\nStep: 15s`. 디버깅의 첫 단추(Query inspector 가 이걸 보여 준다).
- `instant: true, range: false` → `resultType: vector`, 시각 하나(`to`). 둘 다 켜면 frame 이 둘(순서 비보장).
- 한 요청에 다른 데이터소스(`prom-remote`) 와 `__expr__` 를 섞을 수 있다.

### step 계산 (서버)
| intervalMs | maxDataPoints | 범위 | Step |
|---|---|---|---|
| 15000 | 240 | 1h | 15s (= 3600/240) |
| 1000 | 240 | 1h | 15s — maxDataPoints 가 막는다 |
| 1000 | 100000 | 5m | **1s** — 데이터소스 `timeInterval`(5s) 은 서버 하한이 아니다 |
| 60000 | 240 | 1h | 1m |
| 15000 | 10 | 1h | 5m (360s 를 올림) |
| 15000 | 240 | 7d | 30m (42m 을 내림) |
| `interval: "1m"` | 240 | 1h | 1m (쿼리의 Min step 은 하한) |
- 즉 step = round_nice(max(intervalMs, 범위/maxDataPoints, interval)). 프런트엔드는 패널 폭으로 `maxDataPoints` 를, 데이터소스 `timeInterval` 과 패널 Min step 으로 `intervalMs` 를 계산해 보낸다. API 를 직접 부를 때는 이 둘을 직접 주어야 한다.

### 매크로 (서버 치환)
| 매크로 | 값 | 예 |
|---|---|---|
| `$__interval` / `$__interval_ms` | step | `1m` / `60000` |
| `$__rate_interval` | `max(4 × scrape_interval, step + scrape_interval)` (scrape_interval = 데이터소스 `timeInterval` 5s) | step 15s → `20s`, step 1m → `1m5s` |
| `$__range` / `$__range_s` / `$__range_ms` | 전체 범위 | `3600s` / `3600` / `3600000` |
- `rate(x[$__rate_interval])` 은 그래서 step 이 커지면 창도 같이 커져 빈 구간이 안 생긴다. `rate(x[$__interval])` 은 step < 2 × scrape 이면 빈 결과가 난다. 대시보드 변수(`$job`) 는 **프런트** 가 치환하므로 API 직접 호출엔 없다.

### 오류
- PromQL 오류: HTTP 400, `results.A = {status: 400, error: "bad_data: … parse error …", errorSource: "downstream", frames: [빈 frame + executedQueryString]}`. 여러 쿼리 중 하나만 틀려도 전체 응답은 400 이지만 다른 refId 는 200 과 데이터를 담는다.
- 없는 데이터소스 uid → 404. `hide: true` 는 **프런트엔드 규약** 이라 서버는 그대로 실행한다(패널에서 숨긴 쿼리도 표현식의 입력으로 쓰인다는 뜻).

### 서버측 표현식 (`datasource: {type: "__expr__", uid: "__expr__"}`)
| type | 필드 | 결과 |
|---|---|---|
| `math` | `expression: "$A * 100"`, `"$A + $Z"` | 시계열마다 적용. 두 refId 는 **레이블이 같은 시계열끼리** 결합되고 짝이 없으면 빠진다 |
| `reduce` | `expression: "B", reducer: last/mean/min/max/sum/count`, `settings.mode: dropNN/replaceNN` | 시계열 → 숫자 하나 (`numeric-multi`) |
| `threshold` | `expression: "C", conditions[0].evaluator: {type: gt/lt/within_range/outside_range, params}` | 0/1 |
| `resample` | `window: "1m", downsampler: mean, upsampler: pad` | 다른 간격으로 재표본 (수가 줄어든다) |
| `classic_conditions` | 옛 알림 조건 | — |
- Unified Alerting 의 규칙이 정확히 이 체인(A 쿼리 → B reduce → C threshold) 이다(13장).

### 리소스 API 와 프록시
- `GET /api/datasources/uid/<uid>/resources/api/v1/label/job/values`, `POST …/resources/api/v1/series`(`match[]`), `…/metadata`: 플러그인의 리소스 핸들러가 Prometheus API 로 넘긴다. 대시보드 변수 `label_values(up, job)` 가 쓰는 길.
- `/api/datasources/proxy/uid/<uid>/<Prometheus 경로>`: 옛 프록시. Grafana 가 자격 증명을 붙여 전달하므로 브라우저가 Prometheus 에 직접 못 붙어도 된다. 메서드는 그대로 전달된다(`GET /-/reload` → 405).

## 헷갈렸던 점 / 함정
- API 로 `intervalMs`/`maxDataPoints` 를 안 주면 기본값으로 step 이 정해져 UI 와 다른 결과가 나온다. 패널과 같은 결과를 재현하려면 Query inspector 의 요청 본문을 그대로 쓴다.
- 데이터소스 `timeInterval` 을 scrape interval 과 맞춰야 `$__rate_interval` 이 옳다. 기본(15s) 로 두면 5s 스크레이프에서 창이 쓸데없이 크고, 반대로 작게 두면 빈 구간이 난다.
- `$__range` 는 `3600s` 처럼 초 단위 문자열이라 `x[$__range]` 는 되지만 산술에는 `$__range_s` 를 쓴다.
- 표현식 math 의 `$A + $Z` 는 레이블 완전 일치 조인이다. PromQL 의 `on()`/`ignoring()` 같은 건 없다 → 조인은 PromQL 에서 끝내고 표현식은 reduce/threshold 에 쓴다.

## 오해 → 실제
- **오해**: 데이터소스 `timeInterval: 5s` 가 서버 step 의 하한이다.
  **실제**: 서버는 `intervalMs` 가 1s 면 1s step 으로 질의한다. `timeInterval` 은 프런트의 intervalMs 계산과 `$__rate_interval` 의 scrape interval 에만 쓰인다 (`test_step_calculation`).
- **오해**: 없는 데이터소스는 400 이다. **실제**: 404.
- **오해**: `range`+`instant` 의 frame 순서는 matrix, vector 다. **실제**: 동시에 실행되어 순서가 뒤바뀐다 (`test_instant_query`).
- **오해**: prom-remote 의 `count(up{job="prometheus"})` 는 1 이다. **실제**: 2 — remote write 로 받은 main 의 `up` 과 remote 자신의 스크레이프가 레이블(`replica`) 로 구분되어 둘 다 있다 (14장).
- 나머지(열 지향 frame, step 표, rate_interval 공식, hide 무시, 표현식 결과, 부분 오류 400) 는 예측대로였다.

## 대응 테스트
- [tests/test_12_query_execution.py](../tests/test_12_query_execution.py)

## 참고
- Data source HTTP API(`/api/ds/query`): https://grafana.com/docs/grafana/latest/developers/http_api/data_source/#query-a-data-source
- data frame: https://grafana.com/docs/grafana/latest/developers/plugins/introduction-to-plugin-development/data-frames/
- Prometheus 데이터소스 템플릿 변수/매크로: https://grafana.com/docs/grafana/latest/datasources/prometheus/template-variables/
- `$__rate_interval`: https://grafana.com/blog/2020/09/28/new-in-grafana-7.2-__rate_interval-for-prometheus-rate-queries-that-just-work/
- 서버측 표현식: https://grafana.com/docs/grafana/latest/panels-visualizations/query-transform-data/expression-queries/
