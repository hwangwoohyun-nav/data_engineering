# 10. 전달 보장과 순서: 파티션, 트랜잭션 메타데이터, exactly-once

**한 줄 요약**: 순서는 **파티션 안에서만** 보장된다. Debezium 의 기본 키는 PK 라 같은 행의 변경은 같은 파티션에 커밋 순서대로 들어가지만, 행이 다르면(`message.key.columns` 로 키를 바꾸지 않는 한) 파티션이 갈려 삽입 순서가 섞인다. 한 트랜잭션이 여러 테이블(=토픽) 에 걸치면 `provide.transaction.metadata=true` 의 `<prefix>.transaction` BEGIN/END 와 이벤트의 `transaction{id,total_order,data_collection_order}` 로 재조립한다. 기본 워커는 at-least-once(재시작 시 중복 가능), `exactly.once.source.support=enabled` 워커 + `exactly.once.support=required` 커넥터면 데이터와 오프셋을 Kafka 트랜잭션으로 묶어 **read_committed 소비자에게 정확히 한 번**, abort 된 사본은 read_uncommitted 에만 보인다.

## 핵심 개념

### 파티션과 키
- 토픽 파티션 수는 `topic.creation.default.partitions`(자동 생성 시) 로 정한다. Connect 의 프로듀서는 DefaultPartitioner: `murmur2(키 바이트) % 파티션 수`. 키는 JSON(스키마 포함) 이라 같은 PK 면 같은 바이트 → 같은 파티션.
- 같은 키의 `new → paid → shipped → done` 은 한 파티션에서 LSN 오름차순. 다른 키(id 1..20) 는 4개 파티션에 흩어지고 소비자가 파티션을 번갈아 읽으므로 `[1..20]` 순서가 아니다. **한 파티션 안의 LSN 은 단조 증가** 한다.
- `message.key.columns=<schema>.<table>:customer` 로 키를 바꾸면 같은 고객의 주문이 한 파티션에 모여 "고객 단위 순서" 가 된다. PK 가 없는 테이블도 이걸로 키를 준다(06장). 키를 바꾸면 compaction 의미도 바뀐다(마지막 상태가 "고객별" 이 된다).
- 파티션을 1개로 두면 전역 순서는 얻지만 처리량 상한이 소비자 하나다.

### 트랜잭션 메타데이터
`provide.transaction.metadata=true` 면
- 토픽 `<topic.prefix>.transaction` 에 `BEGIN`/`END` 레코드(키 `{id}`): END 에 `event_count`(4), `data_collections: [{data_collection: "<schema>.<table>", event_count}]`, `ts_ms`.
- 각 데이터 이벤트에 `transaction: {id, total_order(트랜잭션 전체 순번), data_collection_order(그 테이블 안 순번)}`. orders(1) → items(1,2) → orders(2) 가 total_order 1..4 로 번호 붙는다.
- id 는 `"<txId>:<lsn>"` 인데 **BEGIN 과 END 의 lsn 이 다르다** (BEGIN 은 첫 변경의 LSN, END 는 커밋 LSN). 데이터 이벤트의 `transaction.id` 는 BEGIN 의 것. 짝짓기는 `txId`(콜론 앞) 로.
- 소비자는 END 의 event_count 만큼 각 토픽에서 모아 "트랜잭션 단위" 로 적용할 수 있다(아웃박스 없이 원자성을 흉내). 소비자가 복잡해지므로 보통은 테이블 하나짜리 토픽을 멱등하게 처리하거나(09장 JDBC sink), 아웃박스(13장) 를 쓴다.

### at-least-once (기본)
소스 태스크는 레코드를 프로듀서로 보내고, 주기(`offset.flush.interval.ms`) 마다 오프셋을 커밋한다. 데이터는 나갔는데 오프셋 커밋 전에 죽으면 재시작 뒤 같은 레코드를 다시 보낸다 → 중복. 프로듀서는 idempotent(기본) 라 네트워크 재시도 중복은 없지만, 태스크 재시작 중복은 막지 못한다. 소비자는 PK/LSN 으로 멱등 처리해야 한다.

### exactly-once source (KIP-618)
- 워커: `exactly.once.source.support=enabled`(이 스택의 `connect-eos`, 그룹 `learn-connect-eos`, 오프셋 토픽 `_learn_eos_offsets`). 커넥터: `exactly.once.support=required`(기본 `requested`). EOS 없는 워커에서 `required` 는 validate 가 `This worker does not have exactly-once source support enabled.` 로 거부한다.
- 태스크마다 transactional 프로듀서(id `connect-cluster-<group>-<connector>-<task>`). 데이터 레코드와 **오프셋 레코드를 같은 Kafka 트랜잭션** 에 쓴다. 트랜잭션 경계는 `transaction.boundary`: `poll`(기본, poll 배치마다) / `interval`(`transaction.boundary.interval.ms`) / `connector`(커넥터가 정함; Debezium 은 지원).
- 실험(`interval` 30초): 삽입 직후 read_uncommitted 는 2건을 보지만 read_committed 는 0건. 커밋 전에 워커를 `docker kill` → 트랜잭션 abort. 재시작 뒤 저장된(커밋된) 오프셋부터 다시 읽어 같은 2건을 새 트랜잭션으로 커밋. 결과: read_committed `[200, 201]` 정확히 한 번, read_uncommitted `[200, 201, 200, 201]` 두 번. 오프셋은 `0,1,(2=abort 마커),3,4` — 컨트롤 배치가 오프셋 하나를 차지한다.
- EOS 는 "Kafka 까지" 정확히 한 번이다. 소비자도 read_committed 여야 하고(이 레포의 `consume()` 기본), 소비자 → 외부 시스템 구간은 별개(싱크는 멱등 upsert 로).
- 비용: 트랜잭션 커밋 지연(interval 동안 소비자에게 안 보임), 트랜잭션 코디네이터 부하, 오프셋 토픽 읽기도 read_committed. 워커 전체가 EOS 모드라 그룹을 따로 두는 게 보통이다.

## 헷갈렸던 점 / 함정
- 소스 커넥터를 두 번째로 만들면(스냅샷) 앞선 커넥터가 본 UPDATE 들은 이미 반영된 상태라 행 20개만 온다. 테스트가 "이벤트 23개" 를 기대하면 안 된다.
- read_uncommitted 로 트랜잭션 토픽을 읽으면 abort 된 레코드도 보인다. 모니터링/디버깅 소비자가 중복을 "버그" 로 오해하지 않게 isolation 을 명시한다.
- `exactly.once.support=requested`(기본) 는 EOS 워커에서 알아서 켜지지만, 커넥터가 EOS 를 보장하지 못해도(예: 오프셋을 외부에 두는 커넥터) 조용히 at-least-once 가 된다. 보장이 필요하면 `required`.

## 오해 → 실제
- **오해**: `<prefix>.transaction` 의 BEGIN 과 END 는 같은 `id` 문자열이다. **실제**: `"<txId>:<lsn>"` 의 lsn 이 달라 문자열이 다르다. txId 로 짝짓는다 (`test_transaction_metadata_topic_and_block`).
- **오해**: validate 오류에 `exactly.once.source.support` 설정 이름이 들어간다. **실제**: 메시지는 "This worker does not have exactly-once source support enabled." (`test_default_worker_rejects_exactly_once_required`).
- 나머지(키별 파티션 고정·키 안 순서·파티션 간 순서 없음·파티션 안 LSN 단조, message.key.columns 로 고객 단위, END 의 event_count/data_collections, total_order/data_collection_order, EOS 의 read_committed 1회·read_uncommitted 2회·abort 마커 오프셋, EOS 오프셋은 `_learn_eos_offsets` 에만) 는 예측대로.

## 대응 테스트
- [tests/test_10_delivery_ordering.py](../tests/test_10_delivery_ordering.py) (약 1분 10초, EOS 워커 `docker compose --profile eos up -d connect-eos` 필요, 없으면 EOS 테스트만 skip)

## 참고
- Debezium 트랜잭션 메타데이터(PG): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-transaction-metadata , `message.key.columns`/`provide.transaction.metadata`: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-connector-properties
- KIP-618 Exactly-Once Support for Source Connectors: https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors , 워커/커넥터 설정: https://kafka.apache.org/documentation/#connect_exactlyonce
- Debezium 의 exactly-once 지원: https://debezium.io/documentation/reference/3.8/configuration/exactly-once.html
- Kafka 파티셔너/트랜잭션 격리: https://kafka.apache.org/documentation/#producerconfigs_partitioner.class , https://kafka.apache.org/documentation/#consumerconfigs_isolation.level
