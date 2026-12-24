# 08. 조인: regular join 의 상태 누적과 retract, interval join, temporal join, DataStream 은 connect 뿐

**한 줄 요약**: 스트림 조인은 "양쪽을 얼마나 오래 기억하느냐" 의 문제다. regular join 은 영원히 기억하고(상태 무한 증가, left join 은 retract 발생), interval join 은 시간 범위만 기억하며(append-only), temporal join 은 버전 테이블의 "그 시점 값" 을 찾는다. PyFlink DataStream 에는 join API 가 없어 `connect` + 상태로 직접 짠다.

## 핵심 개념
- **regular join** (`JOIN … ON`): 양쪽 입력을 전부 상태에 쌓고 새 행이 올 때마다 반대쪽 전체와 맞춘다. 시간 조건이 없으니 `ts=1000` 주문과 `ts=9000` 클릭도 조인된다. 실행 계획 노드는 `Join`. 상태 상한은 `table.exec.state.ttl` 로만 걸 수 있다(기본 없음).
  - inner: INSERT 만.
  - left/right/full: 짝이 없으면 `(o1, null)` 을 **먼저 내보내고**, 나중에 짝이 오면 `DELETE (o1, null)` + `INSERT (o1, cart)`. 즉 결과가 changelog 라 `to_data_stream` 이 거부하고(`doesn't support consuming update and delete changes`) retract/upsert 싱크가 필요하다.
- **interval join**: `ON a.k = b.k AND b.rowtime BETWEEN a.rowtime - X AND a.rowtime + Y`. 양쪽 이벤트 시간이 범위 안일 때만 조인하고, 워터마크가 범위를 지나면 상태를 버린다. 노드는 `IntervalJoin`. left join 이어도 **retract 없이 INSERT 만** 낸다 — 범위가 닫힐 때까지 기다렸다가 null 행을 내기 때문. append-only 싱크에 바로 쓸 수 있다.
- **temporal join**: `LEFT JOIN tiers FOR SYSTEM_TIME AS OF o.rowtime AS t ON …`. 버전 테이블(기본키 + 이벤트 시간, 여기서는 `ROW_NUMBER() OVER (PARTITION BY key ORDER BY rowtime DESC) = 1` 중복제거 뷰)에서 **왼쪽 행의 시각에 유효했던 버전** 을 고른다. u1 이 2550 에 bronze→gold 로 바뀌면 1000 의 주문은 bronze, 2600 의 클릭은 gold. 환율·등급 같은 "느리게 바뀌는 차원" 조인의 정석.
- **배치**: 같은 SQL 이 배치 모드에선 `HashJoin`(물리 계획) → `AdaptiveJoin`(실행 계획, 런타임 통계로 broadcast/hash 를 고름). 상태 걱정이 없다.
- **DataStream (PyFlink)**: `DataStream.join / co_group`, `KeyedStream.interval_join` 이 **없다**. 있는 건 `connect` 뿐. `KeyedCoProcessFunction` 에서 양쪽을 `ListState` 에 쌓아 두고 맞춰 내보내는 수동 조인을 짠다. 정리(TTL/타이머)도 직접 해야 하며, 안 하면 regular join 처럼 상태가 무한히 큰다.
- **lookup join** (`FOR SYSTEM_TIME AS OF proc_time` + JDBC/HBase 등 LookupTableSource): 외부 DB 를 행마다 조회. 로컬에서 쓸 lookup 소스가 없어 테스트하지 않았다.

## 헷갈렸던 점 / 함정
- **두 소스의 도착 순서는 비결정적** 이라 left join 의 retract 가 보였다 안 보였다 한다. 테스트는 orders/clicks 를 한 소스에서 `WHERE f0='order'/'click'` 으로 갈라 같은 태스크에서 순서대로 흘렸다.
- 버전 테이블은 "기본키 + 이벤트 시간 속성" 이 있어야 한다. DataStream 에서 온 테이블엔 PK 가 없으니 중복제거 뷰(`ROW_NUMBER … = 1`)로 만든다 — 플래너가 이를 버전 테이블로 인식한다.
- `KeyedCoProcessFunction.on_timer` 도 generator 여야 한다. `yield` 없이 return 만 하면 `'NoneType' object is not iterable` 로 잡이 죽는다 (`yield from ()`).
- `explain()` 의 마지막 `Join(` 줄은 실행 계획이다. 배치에서는 `AdaptiveJoin` 으로 감싸져 나오므로 물리 계획(`HashJoin`)은 전체 문자열에서 찾는다.

## 오해 → 실제
- **오해**: streaming left join 은 짝이 올 때까지 기다렸다가 한 번만 낸다.
  **실제**: 먼저 `+I(o1,null)` 을 내고 짝이 오면 `-D(o1,null)`, `+I(o1,cart)`. 결과는 changelog. (`test_regular_join_keeps_everything_forever_and_left_join_retracts`)
- **오해**: interval left join 도 같은 retract 패턴이다.
  **실제**: INSERT 만 낸다. 범위가 닫힐 때까지 기다리므로 append-only. (`test_interval_join_bounds_the_state_by_time`)
- **오해**: PyFlink DataStream 에도 `join()`/`interval_join()` 이 있다.
  **실제**: 없다. `connect` + `KeyedCoProcessFunction` 으로 직접 짠다. (`test_datastream_has_no_join_only_connect`)
- **오해**: temporal join 은 "현재" 등급을 붙인다.
  **실제**: 왼쪽 행의 이벤트 시각 기준 버전을 붙인다. 같은 사용자라도 1000 의 주문은 bronze, 2600 의 클릭은 gold. (`test_temporal_join_picks_the_version_valid_at_event_time`)

## 스스로 답해볼 질문
1. regular join 에 `table.exec.state.ttl` 을 걸면 어떤 종류의 "틀린 결과" 가 생길 수 있나? interval join 과 비교하면?
2. 왜 interval left join 은 retract 가 없고 regular left join 은 있나? 워터마크가 어떤 역할을 하나?
3. lookup join 과 temporal join 은 둘 다 `FOR SYSTEM_TIME AS OF` 를 쓴다. 처리 시간 vs 이벤트 시간 외에 무엇이 다른가?

## 대응 테스트
- [tests/test_08_join.py](../tests/test_08_join.py)

## 참고
- SQL 조인 (regular/interval/temporal/lookup): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sql/queries/joins/
- 버전 테이블 (versioned table): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/concepts/versioned_tables/
- 중복 제거 (ROW_NUMBER): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sql/queries/deduplication/
- 스트리밍 SQL 의 상태와 TTL: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/concepts/overview/#idle-state-retention-time
- PyFlink ConnectedStreams API: https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/reference/pyflink.datastream/api/pyflink.datastream.ConnectedStreams.html
