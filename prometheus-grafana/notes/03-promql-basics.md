# 03. PromQL 기초: 셀렉터, 연산자, 집계

한 줄 요약: PromQL 의 값은 **instant vector / range vector / scalar / string** 넷뿐이고, 벡터끼리의 연산은 **레이블 집합이 같은 쌍끼리** 만 짝지어진다 (`on/ignoring` 으로 기준을 바꾸고, 다대일은 `group_left/right` 를 명시). 산술/함수는 메트릭 이름을 **버리고**, 비교 연산은 **필터** 다(`bool` 을 붙여야 0/1). 3.x 의 range selector `[2m]` 은 **왼쪽이 열린 구간** `(t-2m, t]` 이다. 결정적 검증은 `promtool test rules` 로 한다.

## 핵심 개념

### promtool 단위 테스트로 PromQL 검증하기
```yaml
evaluation_interval: 1m
tests:
  - interval: 1m
    input_series:
      - series: 'a{k="x"}'
        values: "1 2 3 4 5"        # 0m,1m,2m,3m,4m. "0+1x10" 같은 등차 표기도 된다
    promql_expr_test:
      - expr: sum by (k) (a)
        eval_time: 2m
        exp_samples:
          - labels: '{k="x"}'
            value: 3
```
- `docker run --entrypoint promtool prom/prometheus:v3.17.0 test rules /t/case.yml` (이 레포 `conftest.promql_test`/`expect`). 실패하면 종료 코드 1 과 **stderr** 에 `exp:`/`got:`.
- 한계 1: **가상 시계**. `eval_time` 까지의 샘플만 존재한다. `a @ 240` 을 3m 에 평가하면 4 (3m 값) 이고 `a offset -1m` 도 마지막 값으로 잘린다. 미래를 보는 식은 실제 서버로 확인한다.
- 한계 2: **NaN 을 단정할 수 없다** (`exp: {} NaN / got: {} NaN` 인데도 실패 — NaN != NaN). NaN 은 서버 JSON(`"NaN"`) 으로 본다.

### 셀렉터
- matcher 4 종 `=`, `!=`, `=~`, `!~`. 정규식은 전체 일치(`k=~"x"` 는 `xy` 와 안 맞음). `{__name__=~"a|b"}` 로 여러 메트릭. 이름 없이 `{k="x"}` 도 된다(모든 메트릭).
- `k=""` 는 "레이블 k 가 없다" 와 같다 (`a{path=""}` 는 path 없는 a 전부). `k!=""` 는 "k 가 있다".
- lookback: 평가 시각에서 5분 안의 마지막 샘플. 마지막 샘플이 4m 이면 9m 까지 보이고 9m1s 부터 빈 결과.
- `offset 2m` 은 과거, `offset -1m` 은 미래(3.x 기본 허용). `@ <unix초>` 는 절대 시각 고정. 둘을 같이 쓰면 순서와 무관하게 "**@ 시각에서 offset 만큼 더 과거**" (`up @ t offset 30s` == `up offset 30s @ t`, `timestamp()` 로 확인).

### 이항 연산과 벡터 매칭
- 산술(`+ - * / % ^`) 결과엔 `__name__` 이 없다 (`a * 2` → `{k="x"}`). 비교 필터(`a > 5`) 는 이름을 **유지** 한다. `bool` 을 붙이면 이름이 빠지고 0/1.
- 벡터 vs 벡터: 레이블 집합이 **완전히 같은** 쌍만 짝. `a{k=x,y} + b{k=x,z}` → `{k="x"}` 하나.
- `ignoring(k)` / `on(...)`: 매칭 기준 레이블을 줄인다/고른다. 1:1 이면 결과에서 무시한 레이블이 빠진다 (`a{k="x"} + ignoring(k) b{k="z"}` → `{}`). 양쪽에 여러 개가 남으면 `many-to-many matching not allowed` 오류.
- 다대일: `req * on(k) group_left(owner) info` — "많은 쪽" 을 `group_left` 로 가리키고 괄호에 적은 레이블을 "하나 쪽" 에서 복사한다. 안 적으면 `group_left/group_right` 오류. 비율 계산 `sum by (k)(a) / on(k) group_left sum by (k)(b)`.
- 집합: `and`(오른쪽에 같은 레이블이 있는 왼쪽), `unless`(없는 왼쪽), `or`(합집합, 겹치면 왼쪽). 레이블 기준은 역시 `on/ignoring`.
- 스칼라: `2 * 3 ^ 2 = 18`, `^` 는 우결합(`2^3^2 = 512`), `%`, `atan2`. **스칼라끼리 필터 비교는 문법 오류** (`comparisons between scalars must use BOOL modifier`).

### 집계
- `sum/avg/min/max/count/group/stddev/stdvar/topk/bottomk/count_values/quantile` + `by (…)` 또는 `without (…)`.
- `topk/bottomk` 는 원소를 고르는 것이라 **이름과 레이블을 유지** 한다. `count_values("val", b)` 는 값을 레이블로 올려 센다. `quantile(0.5, b)` 는 원소들 사이를 선형 보간(7 과 100 의 중앙값 53.5). `group()` 은 존재 여부만 1 로.

### 함수 (이 장 범위)
- `label_replace(v, dst, "$1", src, regex)`: 안 맞으면 그대로 둔다. `label_join(v, dst, sep, l1, l2…)`.
- `absent(x)` 는 없을 때 `{} 1`; 셀렉터에 **등호 matcher** 가 있으면 그 레이블을 결과에 붙인다 (`absent(nothing{job="api", k=~"x"})` → `{job="api"} 1`). 알림 "메트릭이 안 들어온다" 의 재료.
- `vector(1)`, `scalar(v)`(시계열이 둘 이상이면 NaN), `sort/sort_desc`, `clamp/clamp_min/clamp_max`, `round(v, 0.5)`, `time()`, `timestamp(v)`.
- `*_over_time(x[range])`: 결과에서 이름이 빠진다. **`last_over_time` 만 이름을 유지** 한다.

### 3.x range selector 와 query_range
- `a[2m]` 를 2m 에 평가하면 `(0m, 2m]` → 1m, 2m 두 샘플(2.x 는 세 개). `[2m1ms]` 로 열면 세 개. `sum_over_time(a[5m])` 를 4m 에 평가하면 `(-1m, 4m]` 라 0m 도 들어가 15.
- `query_range(start, end, step)`: 결과 타임스탬프는 **`start + i*step` 격자** 뿐이다. `end` 가 격자에 없으면 안 나온다. 각 격자점은 lookback 으로 **직전 샘플을 반복** 하며 보간은 없다. 시계열이 생기기 전 격자점은 빠지고, 격자점이 모두 생기기 전 시각이면 빈 결과.
- JSON 표기: `"NaN"`, `"+Inf"`, `"-Inf"`. `resultType` 은 `up[10s]` 같은 range 는 `matrix`.

## 헷갈렸던 점 / 함정
- `a + ignoring(k) b` 가 "k 만 무시" 로 읽히지만, 양쪽에 여러 시계열이 남으면 오류다. 다대다는 PromQL 에 없다.
- 비교 연산 결과로 그래프를 그리면 거짓인 구간이 "사라져" 끊긴 선이 된다. 0/1 이 필요하면 `bool`.
- NaN 과의 비교는 항상 거짓. `(0/0) == bool (0/0)` 은 0.
- `@ t offset -30s` 처럼 **@ 와 음수 offset 을 함께** 쓰면 3.17 에서 @ 시각 이후 샘플이 보이지 않았다 (@ 시각이 데이터 상한으로 잡히는 듯). 미래를 보려면 `@ (t+30)` 으로 직접 쓴다.

## 오해 → 실제
- **오해**: promtool 단위 테스트는 입력 시계열 전체를 넣어 두므로 `a @ 240` 을 0m 에 평가해도 4m 값이 나온다.
  **실제**: eval_time 까지만 존재하는 가상 시계라 1 (0m 값) 이 나왔고 `offset -1m` 도 잘렸다 (`test_offset_and_at_modifiers`).
- **오해**: `(0/0) == (0/0)` 은 빈 결과다.
  **실제**: 스칼라끼리의 필터 비교는 파싱 단계에서 `must use BOOL modifier` 오류다 (`test_nan_inf_and_empty_results`).
- **오해**: `sum_over_time(a[5m])` 를 4m 에 평가하면 1m~4m 의 네 샘플이다.
  **실제**: `(-1m, 4m]` 이라 0m 샘플까지 다섯 개, 15 (`test_range_selector_is_left_open_in_v3`). 왼쪽 열림은 "정확히 range 만큼 전" 샘플만 뺀다.
- **오해**: `query_range` 는 `end` 시각을 항상 포함한다.
  **실제**: `start + i*step` 격자에 있을 때만. 시계열이 막 생겼으면 격자점에 샘플이 없어 빈 결과가 된다 (`test_live_api_shapes`).
- **오해**: `up @ t offset -30s` 는 t+30 시각의 샘플을 준다.
  **실제**: t 이하의 마지막 샘플이 왔다 (같은 테스트, "관찰" 로 기록).

## 대응 테스트
- [tests/test_03_promql_basics.py](../tests/test_03_promql_basics.py)

## 참고
- PromQL 기초: https://prometheus.io/docs/prometheus/latest/querying/basics/
- 연산자/벡터 매칭: https://prometheus.io/docs/prometheus/latest/querying/operators/
- 함수: https://prometheus.io/docs/prometheus/latest/querying/functions/
- promtool 단위 테스트: https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/
- 3.0 마이그레이션(range selector 왼쪽 열림 등): https://prometheus.io/docs/prometheus/latest/migration/
- HTTP API(query_range): https://prometheus.io/docs/prometheus/latest/querying/api/#range-queries
