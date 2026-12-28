# 13. Outbox 패턴과 EventRouter SMT

**한 줄 요약**: 서비스가 "DB 도 바꾸고 Kafka 에도 보내기"(dual write) 를 하면 둘 중 하나만 성공할 수 있다. Outbox 패턴은 비즈니스 테이블과 **outbox 테이블을 같은 DB 트랜잭션** 에 쓰고, Debezium 이 outbox 의 INSERT 를 CDC 로 읽어 `EventRouter` SMT 가 **aggregatetype 별 토픽**(`<schema>.events.Order`) 에 **aggregateid 를 키** 로 도메인 이벤트를 내보낸다. 롤백된 트랜잭션의 이벤트는 WAL 에 커밋되지 않으니 절대 나가지 않고, outbox 행은 같은 트랜잭션에서 바로 DELETE 해도 된다(테이블은 늘 비어 있다).

## 핵심 개념

### outbox 테이블과 기본 열 이름
```sql
CREATE TABLE outbox (
  id uuid PRIMARY KEY,            -- 이벤트 id → Kafka 헤더 `id` (소비자 중복 제거)
  aggregatetype text NOT NULL,    -- 라우팅 키 → 토픽 (${routedByValue})
  aggregateid text NOT NULL,      -- 레코드 키 → 같은 집합체의 이벤트는 같은 파티션(순서)
  type text NOT NULL,             -- 이벤트 종류 (헤더/필드로 옮겨 쓴다)
  payload jsonb,                  -- 이벤트 본문
  tracing_id text, created_at timestamptz DEFAULT now());
```
열 이름이 다르면 `table.field.event.id/key/type/payload` 와 `route.by.field` 로 지정한다. 기본 이름(`aggregatetype`…) 이 없으면 태스크가 FAILED 된다.

### EventRouter 설정
```
transforms=outbox
transforms.outbox.type=io.debezium.transforms.outbox.EventRouter
transforms.outbox.route.topic.replacement=<schema>.events.${routedByValue}   # 기본 outbox.event.${routedByValue}
transforms.outbox.table.field.event.key=aggregateid
transforms.outbox.table.fields.additional.placement=type:header:eventType,tracing_id:header,created_at:envelope:emitted_at
transforms.outbox.table.expand.json.payload=true                               # 문자열 JSON → 구조체
transforms.outbox.route.tombstone.on.empty.payload=true                        # payload NULL → tombstone
tombstones.on.delete=false                                                     # outbox 행 DELETE 의 tombstone 은 필요 없다
```
- 결과 레코드: 토픽 `<schema>.events.Order`, 키 `"1"`(aggregateid 문자열 그대로), 헤더 `id`(outbox 행 id), `eventType`, `tracing_id`. 값은 `payload` 를 펼친 구조체 — 단, **`envelope` placement 를 하나라도 쓰면 값이 `{payload: {...}, emitted_at: ...}` 로 한 단계 감싸진다** (없으면 payload 자체가 값).
- 원래 CDC 토픽 `<prefix>.<schema>.outbox` 는 생기지 않는다(전부 라우팅).
- 타입별 토픽 분리: `aggregatetype='Customer'` 행은 `<schema>.events.Customer` 로. 같은 aggregateid 의 `OrderCreated → OrderUpdated` 는 같은 파티션에서 순서대로.

### 무시되는 연산
EventRouter 는 outbox 의 `c`(와 스냅샷 `r`) 만 이벤트로 만든다. UPDATE 는 `table.op.invalid.behavior=warn`(기본) 이면 `Unexpected update message received ... and ignored` 경고 후 버리고(`error` 면 FAILED, `skip` 이면 조용히), DELETE 는 조용히 버린다. 그래서 애플리케이션이 outbox 행을 삽입 직후 지워도 된다 — WAL 엔 INSERT 가 남는다. payload 가 NULL 인 행은 키만 있는 tombstone 이 되어 compacted 토픽에서 "그 집합체 삭제" 를 뜻한다.

### 왜 원자적인가
롤백된 트랜잭션(비즈니스 행 3 + outbox 행) 은 WAL 에 COMMIT 이 없어 pgoutput 이 보내지 않는다 → 이벤트 없음, 행도 없음. 커밋된 것은 둘 다. 소비자 입장에선 "DB 에 있는 것만 이벤트로 온다" 가 보장된다. 전달은 at-least-once 이므로 헤더 `id` 로 멱등 처리한다.

### 설계 메모
- 10장 트랜잭션 메타데이터는 "테이블 변경을 그대로 노출" 하고 소비자가 재조립해야 하지만, outbox 는 **서비스가 의도한 계약(이벤트 스키마)** 만 노출하고 내부 테이블 구조를 숨긴다.
- outbox 테이블을 비워 두면(삽입+삭제) 스냅샷에 outbox 과거가 없어 재스냅샷 때 이벤트가 중복으로 재발행되지 않는다. 쌓아 두는 설계면 보존 기간과 재스냅샷 중복을 고려한다.
- Avro 를 쓰면 `payload` 가 타입마다 달라 스키마가 충돌한다 → `table.expand.json.payload` 대신 문자열로 두거나, 타입별 토픽에 이벤트 타입별 스키마(`route.by.field` + `${routedByValue}`) 로 나눈다.

## 헷갈렸던 점 / 함정
- `expand.json.payload=true` 는 JSON 이 **JSON 객체** 일 때만 구조체로 펼친다. 배열/스칼라는 문자열.
- `created_at`(timestamptz) 을 envelope 로 옮기면 ZonedTimestamp 문자열이 된다 (06장 매핑 그대로).
- outbox 테이블에 `REPLICA IDENTITY FULL` 을 주지 않으면 DELETE 이벤트의 before 가 키뿐인데, 어차피 SMT 가 버리므로 필수는 아니다.

## 오해 → 실제
- **오해**: envelope placement 를 써도 값은 `{orderId, customer, total, emitted_at}` 처럼 평평하다. **실제**: `{payload: {orderId,…}, emitted_at}` 로 감싸진다 (`test_outbox_row_becomes_domain_event_on_aggregate_topic`).
- 나머지(토픽/키/헤더 라우팅, 원래 토픽 없음, 타입별 토픽과 키 순서, u 경고·d 무시·빈 payload tombstone, 롤백 이벤트 없음, 열 이름 틀리면 FAILED) 는 예측대로.

## 대응 테스트
- [tests/test_13_outbox.py](../tests/test_13_outbox.py)

## 참고
- Debezium Outbox Event Router: https://debezium.io/documentation/reference/3.8/transformations/outbox-event-router.html (설정 옵션: `route.topic.replacement`, `table.fields.additional.placement`, `table.expand.json.payload`, `table.op.invalid.behavior`, `route.tombstone.on.empty.payload`)
- Reliable Microservices Data Exchange With the Outbox Pattern: https://debezium.io/blog/2019/02/19/reliable-microservices-data-exchange-with-the-outbox-pattern/
- Outbox 패턴 설명(microservices.io): https://microservices.io/patterns/data/transactional-outbox.html
