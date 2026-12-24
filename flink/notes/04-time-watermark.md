# 04. 시간과 워터마크: event time vs processing time, WatermarkStrategy, 지각 이벤트, idle source

**한 줄 요약**: 워터마크는 "이 시각까지의 이벤트는 다 왔다" 는 선언이고, 연산자는 이걸로 이벤트 시간 타이머·윈도우를 발화한다. 워터마크보다 과거인 이벤트가 지각(late) 이고, 여러 입력의 워터마크는 **최소값** 으로 합쳐진다.

## 핵심 개념
- **두 시간**: processing time 은 벽시계(`ctx.timer_service().current_processing_time()`), 언제나 있다. event time 은 레코드에 붙은 timestamp 로, `assign_timestamps_and_watermarks(strategy)` 로 붙이기 전에는 `ctx.timestamp()` 가 `Long.MIN` (None 이 아니다).
- **WatermarkStrategy**: `for_monotonous_timestamps()`(wm = 최대 ts − 1), `for_bounded_out_of_orderness(Duration)`(wm = 최대 ts − bound − 1), `no_watermarks()`. 타임스탬프 추출은 `.with_timestamp_assigner(TimestampAssigner)`. `.with_idleness(Duration)` 은 일정 시간 이벤트가 없는 입력을 idle 로 표시해 min 계산에서 뺀다.
- **주기 생성**: 워터마크는 원소마다가 아니라 `pipeline.auto-watermark-interval`(기본 200ms) 주기의 처리 시간 타이머로 내보낸다. 이벤트가 빨리 지나가면 중간 워터마크를 못 볼 수 있다 (테스트에서 10ms 로 줄이고 원소 사이에 sleep 을 넣었다).
- **지각(late)**: 원소의 ts < 현재 워터마크. `KeyedProcessFunction` 에서는 `ctx.timestamp() < ctx.timer_service().current_watermark()` 로 직접 판단한다. 윈도우 연산자는 기본으로 지각 원소를 버린다 (05장 allowed lateness / side output).
- **타이머**: `register_event_time_timer(ts)` 는 워터마크가 ts 를 넘을 때 `on_timer` 가 불린다. 같은 키의 여러 타이머는 **ts 순서** 로 발화한다. 과거 시각에 건 타이머는 다음 워터마크에 바로 발화.
- **입력 끝 = MAX 워터마크**: 유한 소스가 끝나면 `Long.MAX` 워터마크를 보내 남은 타이머·윈도우가 전부 발화한다. 그래서 `from_collection` 테스트는 전략 없이도 "결국" 결과가 나온다.
- **다중 입력은 min**: `union`/`connect`/key_by 뒤 연산자의 워터마크는 모든 입력 채널 워터마크의 최소. 한 소스가 느리거나 멈추면 전체가 멈춘다 → `with_idleness` 로 푼다. idle 이던 소스가 다시 이벤트를 내면 그 이벤트는 대개 지각이다.
- **SQL**: DDL 에서 `WATERMARK FOR et AS et - INTERVAL '1' SECOND` 로 선언하면 `et` 가 `*ROWTIME*` 속성이 된다. `CURRENT_WATERMARK(et)` 로 조회 가능 (아직 안 나왔으면 NULL). DataStream 의 타임스탬프/워터마크를 Table 로 넘기려면 `Schema` 에 `column_by_metadata("rowtime", TIMESTAMP_LTZ(3))` + `watermark("rowtime", "SOURCE_WATERMARK()")`.

## 헷갈렸던 점 / 함정
- **소스와 체이닝되면 워터마크 타이머가 굶는다**: `from_collection` 은 레거시 SourceFunction 이라 태스크 스레드를 `run()` 루프가 잡고 있어, 같은 태스크에 체이닝된 `assign_timestamps_and_watermarks` 의 주기 타이머가 소스가 끝날 때까지 못 돈다. 모든 원소가 `wm = MIN` 을 보고, 타이머는 마지막에 몰아서 발화한다. `disable_chaining()` 으로 워터마크 연산자를 별도 태스크로 떼면 정상. 실제 Kafka 소스(FLIP-27 Source) 는 이런 문제가 없다.
- **Python 연산자의 번들**: Python 함수는 `python.fn-execution.bundle.size`(기본 100000)/`bundle.time`(기본 1000ms) 단위로 묶여 돌고, 워터마크는 번들 사이에만 반영된다. 테스트에서 `bundle.size=1` 로 줄였다. `python.execution-mode=thread` 로 바꿔도 같은 현상.
- `CAST(rowtime AS STRING)` 은 세션 타임존(`table.local-time-zone`, 기본 로컬=Asia/Seoul)을 따른다. 테스트는 UTC 로 고정했다.
- 워터마크 테스트는 벽시계에 의존한다. 단정은 "정확한 값" 보다 "앞뒤 관계" 로, 소스 간 타이밍은 수백 ms 여유를 두었다.

## 오해 → 실제
- **오해**: 타임스탬프를 안 붙이면 `ctx.timestamp()` 는 `None`.
  **실제**: `Long.MIN(-9223372036854775808)`. (`test_without_assigner_timestamp_is_long_min_not_none`)
- **오해**: `for_bounded_out_of_orderness(1s)` 에서 원소가 올 때마다 워터마크가 바로 갱신되어 두 번째 원소(2000) 는 `wm = 999` 를 본다.
  **실제**: 워터마크는 이전 원소까지의 최대 ts 로 주기 생성된다. 2000 은 `wm = -1`(=1000−1000−1), 1500 은 `wm = 999`. 5000 이 wm 을 3999 로 올린 뒤 온 3000 이 지각. (`test_bounded_out_of_orderness_watermark_lags_by_the_bound`)
- **오해**: 테스트처럼 작은 데이터면 워터마크가 원소 사이에 꼬박꼬박 전달된다.
  **실제**: 소스와 체이닝된 상태에서는 전부 `MIN` 이고 끝에서 `MAX` 만 온다. 체인을 끊어야 보인다. (`test_watermark_timer_starves_when_chained_to_a_blocking_source`)
- **오해**: 한 소스가 느려도 다른 소스의 이벤트는 자기 소스 워터마크로 처리된다.
  **실제**: union 뒤 워터마크는 min 이라 빠른 소스의 이벤트도 `MIN`/`99` 를 본다. `with_idleness` 를 걸어야 빠른 소스 wm 으로 진행하고, 깨어난 느린 소스 이벤트는 지각 처리된다. (`test_union_takes_the_minimum_watermark_and_idleness_unblocks_it`)
- **오해**: 전략 없이 돌리면 타이머가 영영 안 울린다.
  **실제**: 입력이 끝나면 `MAX` 워터마크가 와서 모든 타이머가 ts 순으로 발화한다. (`test_end_of_input_emits_max_watermark_so_every_timer_fires`)

## 스스로 답해볼 질문
1. Kafka 파티션 하나가 비어 있으면 어떤 일이 생기고 `with_idleness` 가 왜 필요한가? idle 로 빠진 파티션에 뒤늦게 온 이벤트는 어떻게 되나?
2. `for_bounded_out_of_orderness` 의 bound 를 키우면 무엇을 얻고 무엇을 잃나?
3. 처리 시간 타이머와 이벤트 시간 타이머는 재시작(07장) 후 어떻게 다르게 동작하나?

## 대응 테스트
- [tests/test_04_time_watermark.py](../tests/test_04_time_watermark.py)

## 참고
- 시간 개념 (event/processing time, watermark): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/concepts/time/
- 워터마크 생성 (strategy, idleness, 주기): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/event-time/generating_watermarks/
- 내장 WatermarkGenerator: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/event-time/built_in/
- ProcessFunction 타이머: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/process_function/#timers
- SQL 시간 속성 / WATERMARK DDL: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/concepts/time_attributes/
- PyFlink 설정 (bundle size/time, execution-mode): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/python_config/
