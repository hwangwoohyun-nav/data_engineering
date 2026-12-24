# 06. 상태(State): keyed state 종류, TTL, 타이머와 함께 쓰기, broadcast state

**한 줄 요약**: Flink 의 상태는 "현재 키" 에 묶인 변수다. `key_by` 뒤 함수에서만 쓸 수 있고, 같은 키의 모든 이벤트가 같은 subtask 로 오기 때문에(02장) 키마다 독립된 값을 로컬에서 안전하게 읽고 쓸 수 있다. 상태는 체크포인트(07장)로 보호된다.

## 핵심 개념
- **keyed state 종류** (`RuntimeContext` 에서 descriptor 로 얻는다, `open()` 에서):
  - `ValueState` (`get_state(ValueStateDescriptor)`): `value()/update()/clear()`. 처음은 `None`.
  - `ListState` (`get_list_state`): `add/get/update/clear`. 처음은 빈 iterable.
  - `MapState` (`get_map_state`): `put/get/contains/keys/items/remove`.
  - `ReducingState`/`AggregatingState`: `add()` 할 때마다 합쳐 두고 `get()` 은 결과 하나. 윈도우 없이 누적할 때 작고 빠르다.
- **키 스코프**: 같은 descriptor 라도 `process_element` 가 처리 중인 키의 값만 보인다. 키 a 의 카운터와 b 의 카운터는 별개. `key_by` 없는 `ProcessFunction` 에서 `get_state` 하면 `This state is only accessible by functions executed on a KeyedStream.`
- **TTL**: `descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.milliseconds(n)).set_update_type(...).set_state_visibility(...).build())`. **처리 시간** 기준이며 마지막 쓰기(`OnCreateAndWrite`, 기본) 또는 읽기/쓰기(`OnReadAndWrite`)로부터 n ms 지나면 만료. 만료된 값은 `NeverReturnExpired` 면 `None` 으로 보인다. 키가 한동안 안 오면 상태가 저절로 사라지므로 "키가 무한히 늘어나는" 상태 폭발의 기본 방어선.
- **타이머 + 상태**: "마지막 이벤트 뒤 N 동안 조용하면 결과를 내고 상태를 비운다" 패턴. 타이머 시각을 상태에 저장해 두고 새 이벤트가 오면 `delete_event_time_timer(old)` 후 다시 건다. `on_timer` 에서 `clear()`. 이벤트 시간 타이머는 워터마크로 발화하므로 입력이 끝나면(MAX) 전부 발화한다 (04장).
- **broadcast state**: 설정/규칙처럼 "모든 병렬 인스턴스가 똑같이 들고 있어야 하는" 작은 상태. `rules.broadcast(MapStateDescriptor)` 로 만든 BroadcastStream 을 데이터 스트림과 `connect` 하고 `KeyedBroadcastProcessFunction`(키가 있을 때) / `BroadcastProcessFunction`. `process_broadcast_element` 에서만 쓸 수 있고 `process_element` 쪽은 읽기 전용(`SynchronousReadOnlyBroadcastRuntimeState`, `put` 없음). 병렬도 2 의 두 subtask 모두 규칙을 본다.

## 헷갈렸던 점 / 함정
- broadcast 쪽과 데이터 쪽의 **도착 순서는 보장되지 않는다**. 테스트에서는 데이터 쪽에 sleep 을 넣어 규칙이 먼저 오게 했다. 실전에서는 규칙이 없을 때 데이터를 버퍼링(상태에 저장)했다가 규칙이 오면 처리하는 코드가 필요하다.
- 출력 튜플에 `None` 이 들어갈 수 있으면(`규칙 없음`) `output_type=Types.TUPLE([..., Types.INT()])` 가 `TypeError: an integer is required` 로 터진다. pickle 출력으로 두거나 `None` 대신 기본값을 넣는다.
- TTL 은 처리 시간이라 테스트가 벽시계에 의존한다. 500ms TTL 에 1.2s 간격으로 만료, 5s TTL 에 비만료를 확인했다. 이벤트 시간 기반 정리는 타이머로 직접 짠다.
- `OnCreateAndWrite` 와 `OnReadAndWrite` 는 읽기만 하는 접근이 있을 때 차이가 난다. 이 테스트의 카운터는 매번 쓰므로 둘이 같았다.
- Python 의 state 접근은 매번 Java 로 가는 RPC 가 아니라 Python worker 쪽 캐시(`python.state.cache-size`)를 거친다. 번들이 끝날 때 동기화되므로 아주 큰 MapState 는 느릴 수 있다 (10장에서 Python worker 구조).

## 오해 → 실제
- **오해**: `ValueState` 의 초기값은 descriptor 타입의 기본값(0, 빈 문자열 등)이다.
  **실제**: `None`. `ListState.get()` 은 빈 iterable. `clear()` 뒤에도 `None`. (`test_state_starts_empty_and_clear_resets_it`)
- **오해**: TTL 은 상태가 만들어진 시점부터 센다.
  **실제**: 기본 `OnCreateAndWrite` 는 **마지막 쓰기** 부터 다시 센다. 0.3s 마다 갱신된 b 는 500ms TTL 에도 살아남고, 1.2s 만에 돌아온 a 만 만료됐다. (`test_state_ttl_is_processing_time_since_last_write`)
- **오해**: broadcast state 는 어느 쪽 함수에서든 쓸 수 있다.
  **실제**: 데이터 쪽(`process_element`)의 핸들은 읽기 전용이라 `put` 이 없다. 모든 인스턴스가 같은 내용을 갖도록 broadcast 쪽에서만 바꾼다. (`test_broadcast_state_reaches_every_parallel_instance_and_is_read_only_on_the_data_side`)
- **오해**: 타이머를 여러 번 걸면 `on_timer` 가 여러 번 불린다.
  **실제**: 이전 타이머를 지우고 다시 걸면 한 번만. 같은 시각에 두 번 걸어도 한 번. (`test_timer_and_state_together_make_a_session_counter`)

## 스스로 답해볼 질문
1. 상태가 키마다 독립이면 "전체 이벤트 수" 는 어떻게 세야 하나? 키를 상수로 두면 무슨 문제가 생기나?
2. TTL 이 처리 시간 기준인 이유는? 이벤트 시간 TTL 이 어렵다면 어떤 대안이 있나?
3. broadcast state 를 큰 참조 테이블에 쓰면 왜 안 되나? 그럴 땐 무엇을 쓰나? (08장 lookup join)

## 대응 테스트
- [tests/test_06_state.py](../tests/test_06_state.py)

## 참고
- Working with State (keyed state, TTL): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/fault-tolerance/state/
- Broadcast State 패턴: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/fault-tolerance/broadcast_state/
- PyFlink state API: https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/reference/pyflink.datastream/state.html
- PyFlink 상태 설정 (cache-size 등): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/python_config/
- ProcessFunction 과 타이머: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/process_function/
