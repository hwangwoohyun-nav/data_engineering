# 05. 윈도우: tumbling/sliding/session/count, reduce·aggregate·process, allowed lateness, SQL window TVF

**한 줄 요약**: 윈도우는 "키별로 원소를 시간 구간에 배정하고, 워터마크가 구간 끝을 지나면 발화" 한다. 발화 뒤 온 원소는 기본으로 버려지며, `allowed_lateness` 안이면 같은 윈도우를 다시 발화하고 그마저 넘기면 `side_output_late_data` 로만 건질 수 있다.

## 핵심 개념
- **assigner**: `TumblingEventTimeWindows.of(size[, offset])`, `SlidingEventTimeWindows.of(size, slide)`, `EventTimeSessionWindows.with_gap(gap)`, `count_window(n)`, `...ProcessingTimeWindows`. 경계는 epoch 기준 정렬(`[0,5000)`, `[5000,10000)`), `offset` 으로 민다. sliding 은 첫 윈도우가 음수 start(`-2000`)부터. session 의 end 는 **마지막 원소 ts + gap**.
- **윈도우 함수 세 가지**:
  - `reduce(f)`: 입력 타입 그대로 증분 합산. 윈도우 메타 없음. 출력은 "마지막으로 reduce 된 튜플" 이라 ts 자리에는 reduce 가 고른 값이 남는다.
  - `aggregate(AggregateFunction, accumulator_type, output_type)`: `create_accumulator/add/get_result/merge`. 출력은 집계값만 (`[4, 6, 10, 20]`).
  - `process(ProcessWindowFunction)`: 발화 때 윈도우 원소 **전부** 와 `ctx.window().start/end`, `ctx.current_watermark()` 를 받는다. 원소를 다 버퍼링하니 비싸다.
  - 조합: `aggregate(agg, window_function=ProcessWindowFunction)` — 증분 집계 결과 하나만 `elements` 로 받아 윈도우 메타를 붙인다. 보통 이게 정답.
- **발화와 지각**: 윈도우는 `wm ≥ end − 1` 일 때 발화. 그 뒤 도착한 원소는 (1) 기본: 버림, (2) `allowed_lateness(ms)`: `wm < end + lateness` 동안 윈도우 상태를 유지하고 지각 원소마다 **다시 발화**(이전 결과를 덮어쓰는 형태의 갱신이 아니라 새 출력이 하나 더 나온다), (3) `side_output_late_data(tag)`: 그마저 넘긴 원소를 side output 으로.
- **처리 시간 윈도우는 입력 끝에 발화하지 않는다**: MAX 워터마크는 이벤트 시간 전용. 10초 윈도우에 1초짜리 잡을 돌리면 출력이 `[]`. 테스트에서 처리 시간 윈도우를 검증하려면 잡이 윈도우보다 오래 살아야 한다.
- **SQL window TVF**: `TABLE(TUMBLE(TABLE t, DESCRIPTOR(rowtime), INTERVAL '5' SECOND))` 가 `window_start, window_end, window_time` 컬럼을 붙인 행을 돌려주고, `GROUP BY window_start, window_end` 로 집계한다. `HOP(slide, size)`, `CUMULATE(step, max)`(같은 start, 커지는 end), `SESSION(TABLE t PARTITION BY k, DESCRIPTOR(rowtime), gap)`. 윈도우 집계는 **append-only(INSERT 만)** 라 03장의 `GROUP BY k` 와 달리 어떤 싱크에도 쓸 수 있다.

## 헷갈렸던 점 / 함정
- **SQL `HOP` 은 size 가 slide 의 정수배여야 한다** (`size must be an integral multiple of slide`). DataStream 의 `SlidingEventTimeWindows.of(5s, 2s)` 는 허용되는데 SQL 은 아니다. 슬라이스 기반 구현의 제약.
- **`OutputTag` 재사용 불가**: 한 파이프라인을 실행하면 태그의 Java 객체와 `Types.TUPLE` 중첩 타입의 Java 객체가 만들어지는데, `OutputTag.__getstate__` 는 최상위 `_j_typeinfo` 만 지우므로 다른 파이프라인에서 다시 pickle 하면 `cannot pickle '_thread.RLock' object`. 파이프라인마다 태그(와 타입)를 새로 만든다. 소스의 `type_info` 객체를 태그에 그대로 넘겨도 같은 에러.
- **소스 → 병렬 스테이지 → key_by 는 키 안 순서를 깨뜨린다**: `from_collection`(병렬도 1) 뒤에 병렬도 2 짜리 `assign_timestamps_and_watermarks` 가 끼면 같은 키의 원소가 두 subtask 를 거쳐 key_by 로 가므로 도착 순서가 섞인다. `count_window(2)` 처럼 순서에 민감한 테스트는 병렬도 1 로. 이벤트 시간 윈도우는 ts 로 배정하니 영향이 없다.
- `execute().collect()` 는 한 번만 돌 수 있는 iterator 다. 두 번 쓰려면 `list()` 로 받아 둔다.
- `aggregate(..., window_function=...)` 의 `output_type` 을 튜플로 선언하기 번거로우면 `Types.PICKLED_BYTE_ARRAY()` 로 둔다 (02장).

## 오해 → 실제
- **오해**: 처리 시간 윈도우도 입력이 끝나면 남은 윈도우가 발화한다.
  **실제**: 발화하지 않고 `[]`. 입력 끝의 MAX 워터마크는 이벤트 시간만 민다. (`test_processing_time_window_never_fires_if_the_job_ends_first`)
- **오해**: `allowed_lateness` 안의 지각 원소는 이미 나간 결과를 수정한다.
  **실제**: 같은 윈도우 `[0,5000)` 의 출력이 `[1,2]` 다음에 `[1,2,4]` 로 **한 번 더** 나온다. 하류가 덮어쓰기(upsert)를 하거나 둘 다 받아들일 수 있어야 한다. (`test_late_elements_are_dropped_unless_allowed_lateness_or_side_output`)
- **오해**: SQL `HOP` 도 DataStream sliding 처럼 size/slide 를 자유롭게 준다.
  **실제**: 정수배가 아니면 `TableException`. (`test_sql_window_tvfs`)
- **오해**: 병렬도 2 로 돌려도 같은 키의 원소는 입력 순서대로 `count_window` 에 들어간다.
  **실제**: 소스와 key_by 사이의 병렬 스테이지에서 섞여 실행마다 다른 결과가 나온다. (`test_parallel_stage_before_key_by_breaks_per_key_order`)
- **오해**: `OutputTag` 는 한 번 만들어 여러 파이프라인에서 써도 된다.
  **실제**: 첫 실행 뒤 pickle 불가. (`test_output_tag_cannot_be_reused_after_its_java_object_is_created`)

## 스스로 답해볼 질문
1. sliding 윈도우 `size=1h, slide=1m` 이면 원소 하나가 몇 개 윈도우에 들어가고 상태는 어떻게 커지나? SQL 의 슬라이스 구현은 이를 어떻게 피하나?
2. `allowed_lateness` 를 크게 잡으면 어떤 비용이 생기나? 지각 원소가 "다시 발화" 시키는 출력은 어떤 싱크로 받아야 안전한가?
3. session 윈도우는 왜 `merge` 가 필요한가? `AggregateFunction.merge` 를 구현하지 않으면 어디서 터지나?

## 대응 테스트
- [tests/test_05_window.py](../tests/test_05_window.py)

## 참고
- 윈도우 (assigner, 함수, lateness, side output): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/windows/
- PyFlink 윈도우 API: https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/reference/pyflink.datastream/window.html
- SQL window TVF (TUMBLE/HOP/CUMULATE/SESSION): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sql/queries/window-tvf/
- SQL 윈도우 집계: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sql/queries/window-agg/
