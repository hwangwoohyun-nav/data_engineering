# 04. PromQL 시간 함수: rate, increase, *_over_time

한 줄 요약: `rate/increase/delta` 는 창 안의 **첫 샘플~마지막 샘플 사이의 변화량** 을 재서 **창 전체로 외삽** 한다. 그래서 정수 카운터의 `increase` 가 소수가 되고 실제 증가보다 커 보인다. 카운터 함수(`rate/increase/irate/resets`) 는 **값이 내려가면 리셋** 으로 보고, 게이지 함수(`delta/deriv/predict_linear`) 는 그냥 뺀다. 창에 샘플이 2개 미만이면 결과가 없으므로 창은 스크레이프 간격의 4배쯤 잡는다.

## 핵심 개념

### 외삽 규칙 (15초 간격 카운터 `0 10 20 30 40`, 60s 에 평가)
| 식 | 창 안 샘플 | 원시 변화량 / 구간 | 결과 |
|---|---|---|---|
| `increase(c[60s])` | (0,60] → 10,20,30,40 | 30 / 45s | **40** (×60/45) |
| `increase(c[50s])` | (10,60] → 같은 4개 | 30 / 45s | **33.33** (×50/45) |
| `increase(c[1m1ms])` | 0..40 5개 | 40 / 60s | 40 |
| `rate(c[60s])` | | | 40/60 = 0.667/s |
- 알고리즘: 창 시작/끝까지의 공백이 **평균 샘플 간격 × 1.1 미만** 이면 공백을 전부 외삽하고, 그 이상이면 **간격의 절반** 만 외삽한다. (`100 110 120 130 140` 에 `increase(c[120s])` → 앞 공백 60s ≥ 16.5s → 7.5s 만 → 45.)
- **0 시작 휴리스틱**: 첫 샘플이 0 이면 "카운터가 막 시작" 한 것이므로 뒤로 외삽하지 않는다. 같은 식을 `0 10 20 30 40` 에 쓰면 40. 첫 값이 양수면 "0 이 되는 시점" 까지만 뒤로 외삽한다 (`10 20 30`, `increase(c[60s])` @30s → 25; `0 10 20` → 20).
- `delta` 도 **같은 외삽** 을 한다 (`0 1 2 3 4` 분 단위에 `delta(g[5m])` @4m → 5, `[6m]` → 4.5). 다만 리셋 처리와 0 휴리스틱이 없다.

### 리셋
- `resets(c[…])` 는 값이 내려간 횟수. `increase/rate` 는 내려간 샘플을 "0 에서 다시 센 것" 으로 더한다: `0 5 10 2 7` 전체 → 5+5+2+5 = 17 (창 외삽은 별도).
- `irate` 는 **마지막 두 샘플** 만 쓴다: 10→2 구간은 리셋이라 2/15s, 2→7 은 5/15s. 스파이크에 민감하고 외삽이 없다.
- `delta` 는 리셋을 모른다 (`7 − 0`). 게이지에 `rate/increase` 를 쓰면 내려갈 때마다 리셋으로 보여 `10 8 6 4 2` 의 `increase` 가 25 가 된다 — 오류 없이 조용히 틀린다.

### 샘플 수 조건과 창 크기
- `rate(c[15s])` 를 15s 간격 시계열에 쓰면 (45,60] 에 샘플이 하나뿐 → **빈 결과**. `[16s]` 부터 2개.
- 스크레이프 하나가 빠져도(`0 10 _ 30 40`) `[60s]` 에는 3개가 남아 계산된다. 그래서 창 ≥ 간격 × 4 (Grafana 의 `$__rate_interval` 이 이 규칙을 자동화한다, 12장).

### 게이지 함수와 *_over_time
- `deriv(g[…])` 는 단순 선형 회귀 기울기(초당), `predict_linear(g[…], 120)` 는 그 직선으로 120초 뒤 값. `idelta` 는 마지막 두 샘플 차.
- `avg/min/max/sum/count/quantile/stddev/stdvar/last/present/changes_over_time`. 결과에서 이름이 빠지고 `last_over_time` 만 유지. `timestamp(g)` 는 샘플 시각(초).

### 서브쿼리 `expr[range:step]`
- `max_over_time(rate(c[30s])[60s:15s])` 처럼 **결과가 instant vector 인 식** 을 step 마다 평가해 range vector 로 만든다. step 생략 시 `evaluation_interval`.
- 격자는 **절대 시각 0 기준** 으로 정렬된다: 60s 에 `[45s:30s]` → (15,60] 의 격자점 30, 60 두 개. 50s 에 평가하면 (5,50] 의 30 하나. 평가 시각 기준이 아니다.
- `offset` 도 붙는다: `max_over_time(c[30s:15s] offset 15s)`.

### promtool 로 검증할 때
- 비교는 **부동소수까지 정확** 하다 (`6` vs `6.000000000000001` 실패, `√6` 도 안 됨). 딱 떨어지는 창/값을 고르거나(`[75s]`, 분산) 식을 조정한다. `[4m1ms]` 같은 창은 1ms 만큼 외삽돼 `4.0000166…` 이 된다.
- 실제 서버: 0.1초마다 1 씩 올리는 카운터를 1초 스크레이프로 보면 `rate(c[10s])` ≈ 10, `rate(c[1s])` 는 빈 결과.

## 헷갈렸던 점 / 함정
- "increase 가 실제 증가보다 크다" 는 버그가 아니라 창 경계 외삽이다. 정확한 증가량이 필요하면 `[창]` 을 간격 배수 + 1ms 로 열어 첫 샘플을 포함시키거나, 카운터 값 자체를 두 시점에서 뺀다.
- 그래프에서 `rate` 가 간헐적으로 끊기면 창이 간격의 2배 미만일 가능성이 크다.
- 서브쿼리 격자 정렬 때문에 같은 `[45s:30s]` 라도 평가 시각에 따라 점 개수가 다르다.

## 오해 → 실제
- **오해**: `increase(c[120s])` 를 `0 10 20 30 40` 에 쓰면 앞쪽 공백에 간격 절반(7.5s) 을 외삽해 45 다.
  **실제**: 첫 샘플이 0 이라 0 시작 휴리스틱으로 뒤로 외삽하지 않아 40. 100 부터 시작하는 시계열이어야 45 (`test_increase_extrapolates_to_the_window`).
- **오해**: 외삽은 항상 "간격의 절반" 까지다.
  **실제**: 공백이 평균 간격 × 1.1 미만이면 공백을 전부 외삽한다. `delta(c[75s])` 는 7×67.5/60 이 아니라 7×75/60 = 8.75 (`test_counter_resets`), `delta(g[5m])` 는 5 (`test_gauge_functions`).
- **오해**: `delta` 는 외삽 없이 마지막 − 처음이다.
  **실제**: `delta(c[1m1ms])` 가 7.000116… 으로 1ms 만큼 외삽됐다. delta 도 같은 외삽 함수를 쓴다 (리셋만 다름).
- **오해**: 서브쿼리 `[45s:30s]` 를 65s 에 평가하면 격자점은 60 하나다.
  **실제**: 격자는 0 기준이라 (20,65] 에 30 과 60 두 점 (`test_subqueries`).
- **오해**: 실제 카운터의 `increase` 는 거의 항상 소수다.
  **실제**: 0.1초 틱 × 1초 스크레이프에선 정확히 100.0 이 나오기도 한다. 소수 여부로 단정하지 않는다 (`test_live_rate_of_real_counter`).

## 대응 테스트
- [tests/test_04_promql_time.py](../tests/test_04_promql_time.py)

## 참고
- 함수(rate/increase/irate/delta/deriv/predict_linear/*_over_time): https://prometheus.io/docs/prometheus/latest/querying/functions/
- 서브쿼리: https://prometheus.io/docs/prometheus/latest/querying/basics/#subquery
- 외삽 구현(extrapolatedRate): https://github.com/prometheus/prometheus/blob/main/promql/functions.go
- 단위 테스트: https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/
