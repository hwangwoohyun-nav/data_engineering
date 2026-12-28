"""notes/13-outbox.md 의 증거. Outbox 패턴: 비즈니스 테이블과 outbox 테이블을 한 트랜잭션에 쓰고, Debezium EventRouter SMT 가 outbox 행을 도메인 이벤트로 라우팅한다.

모듈 공용: 원천 orders + outbox 테이블, EventRouter 를 건 커넥터 하나.
"""
import json
import uuid

import pytest

from conftest import consume, consume_all, payload, pg_connector, topics, wait_for


@pytest.fixture(scope="module")
def outbox(connectors, pg):
    pg.q(f"CREATE TABLE {pg.table('orders')} (id int PRIMARY KEY, customer text, total numeric(10,2))")
    pg.q(f"""CREATE TABLE {pg.table('outbox')} (
        id uuid PRIMARY KEY, aggregatetype text NOT NULL, aggregateid text NOT NULL, type text NOT NULL,
        payload jsonb, tracing_id text, created_at timestamptz DEFAULT now())""")
    pg.q(f"ALTER TABLE {pg.table('outbox')} REPLICA IDENTITY FULL")                                    # 삭제 이벤트(d) 에도 전체 행이 실리도록 (SMT 는 d 를 버리지만 안전)
    name = connectors.create(pg_connector(pg, tables=["outbox"], prefix=f"{pg.schema}_ob", slot=f"{pg.schema}_ob", publication=f"pub_{pg.schema}_ob", **{
        "tombstones.on.delete": "false",
        "transforms": "outbox",
        "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
        "transforms.outbox.route.topic.replacement": f"{pg.schema}.events.${{routedByValue}}",         # aggregatetype → 토픽
        "transforms.outbox.table.field.event.key": "aggregateid",                                     # 레코드 키
        "transforms.outbox.table.fields.additional.placement": "type:header:eventType,tracing_id:header,created_at:envelope:emitted_at",
        "transforms.outbox.table.expand.json.payload": "true",                                        # jsonb 문자열을 구조체로 펼친다
        "transforms.outbox.route.tombstone.on.empty.payload": "true"}))
    return name


def place_order(pg, oid, customer, total, event_type="OrderCreated", extra_payload=None):
    eid = str(uuid.uuid4())
    body = {"orderId": oid, "customer": customer, "total": float(total), **(extra_payload or {})}
    with pg.conn.transaction():                                                                        # 비즈니스 쓰기와 outbox 삽입이 한 트랜잭션
        pg.q(f"INSERT INTO {pg.table('orders')} VALUES (%s, %s, %s) ON CONFLICT (id) DO UPDATE SET total = EXCLUDED.total", (oid, customer, total))
        pg.q(f"INSERT INTO {pg.table('outbox')} (id, aggregatetype, aggregateid, type, payload, tracing_id) VALUES (%s, 'Order', %s, %s, %s, %s)",
             (eid, str(oid), event_type, json.dumps(body), f"trace-{oid}"))
        pg.q(f"DELETE FROM {pg.table('outbox')} WHERE id = %s", (eid,))                                # 바로 지워도 WAL 엔 INSERT 가 남는다 → 테이블은 항상 비어 있다
    return eid, body


def test_outbox_row_becomes_domain_event_on_aggregate_topic(pg, outbox):
    eid, body = place_order(pg, 1, "ann", "12.50")
    topic = f"{pg.schema}.events.Order"
    m = consume(topic, 1, messages=True)[0]
    assert payload(json.loads(m.key())) == "1"                                                         # 키 = aggregateid (문자열 그대로)
    v = payload(json.loads(m.value()))
    assert v["payload"] == {"orderId": 1, "customer": "ann", "total": 12.5}                            # expand.json.payload: JSON 문자열이 구조체로. envelope 추가 필드가 있으면 payload 가 한 단계 안으로 들어간다
    assert set(v) == {"payload", "emitted_at"} and v["emitted_at"].endswith("Z")                       # additional placement envelope → 값의 형제 필드 (created_at → emitted_at, ZonedTimestamp 문자열)
    h = {k: val.decode() for k, val in m.headers()}
    assert h["id"] == eid                                                                              # outbox 행 id 가 헤더 id 로 (소비자 중복 제거용)
    assert h["eventType"] == "OrderCreated" and h["tracing_id"] == "trace-1"                           # type:header:eventType, tracing_id:header
    assert pg.q1(f"SELECT count(*) FROM {pg.table('outbox')}") == 0                                    # outbox 테이블은 비어 있다
    assert f"{pg.schema}_ob.{pg.schema}.outbox" not in topics()                                        # 원래 CDC 토픽은 생기지 않는다 (라우팅 됨)


def test_different_aggregate_types_route_to_different_topics_and_order_is_per_aggregate(pg, outbox):
    place_order(pg, 2, "bob", "1.00")
    place_order(pg, 2, "bob", "2.00", event_type="OrderUpdated")
    with pg.conn.transaction():
        pg.q(f"INSERT INTO {pg.table('outbox')} (id, aggregatetype, aggregateid, type, payload) VALUES (%s, 'Customer', 'bob', 'CustomerRegistered', %s)",
             (str(uuid.uuid4()), json.dumps({"name": "bob"})))
    orders = consume(f"{pg.schema}.events.Order", 3, messages=True)
    assert [dict(m.headers())["eventType"].decode() for m in orders] == ["OrderCreated", "OrderCreated", "OrderUpdated"]
    assert [payload(json.loads(m.value()))["payload"]["total"] for m in orders[1:]] == [1.0, 2.0]      # 같은 aggregateid → 같은 키 → 같은 파티션 → 순서 보장
    cust = consume(f"{pg.schema}.events.Customer", 1, messages=True)[0]
    cv = payload(json.loads(cust.value()))
    assert payload(json.loads(cust.key())) == "bob" and cv["payload"] == {"name": "bob"} and set(cv) == {"payload", "emitted_at"}


def test_outbox_delete_and_update_are_ignored_and_empty_payload_is_tombstone(pg, outbox):
    """EventRouter 는 outbox 의 c(r) 만 이벤트로 만든다. UPDATE/DELETE 는 버린다(경고 로그). payload NULL 은 tombstone(키만) 으로."""
    eid = str(uuid.uuid4())
    pg.q(f"INSERT INTO {pg.table('outbox')} (id, aggregatetype, aggregateid, type, payload) VALUES (%s, 'Order', '9', 'OrderCancelled', NULL)", (eid,))
    pg.q(f"UPDATE {pg.table('outbox')} SET type = 'Changed' WHERE id = %s", (eid,))                      # u: 무시
    pg.q(f"DELETE FROM {pg.table('outbox')} WHERE id = %s", (eid,))                                      # d: 무시
    recs = consume_all(f"{pg.schema}.events.Order", quiet=4)
    assert len(recs) == 4
    k, v = recs[-1]
    assert payload(k) == "9" and v is None                                                             # 빈 payload → tombstone (compacted 토픽에서 "삭제" 의미)
    import conftest
    logs = conftest.connect_logs(tail=3000)
    assert "Unexpected update message received" in logs and "and ignored" in logs                      # table.op.invalid.behavior=warn(기본): u 는 경고 후 무시 (error 면 태스크 FAILED). d 는 조용히 버린다


def test_rollback_emits_nothing_and_event_with_business_row_is_atomic(pg, outbox):
    try:
        with pg.conn.transaction():
            pg.q(f"INSERT INTO {pg.table('orders')} VALUES (3, 'cat', 5)")
            pg.q(f"INSERT INTO {pg.table('outbox')} (id, aggregatetype, aggregateid, type, payload) VALUES (%s, 'Order', '3', 'OrderCreated', %s)", (str(uuid.uuid4()), json.dumps({"orderId": 3})))
            raise RuntimeError("business rule failed")
    except RuntimeError:
        pass
    place_order(pg, 4, "dan", "4.00")
    recs = consume_all(f"{pg.schema}.events.Order", quiet=4)
    ids = [payload(json.loads(m.key())) if False else payload(k) for k, _ in recs]
    assert ids == ["1", "2", "2", "9", "4"]                                                           # 3 은 없다: 롤백된 outbox 행은 WAL 에 커밋되지 않았다 (dual-write 문제의 해법)
    assert pg.q1(f"SELECT count(*) FROM {pg.table('orders')} WHERE id = 3") == 0


def test_event_router_requires_outbox_columns(connect, connectors, pg, outbox):
    pg.q(f"CREATE TABLE {pg.table('bad_outbox')} (id uuid PRIMARY KEY, kind text, payload text)")           # aggregatetype/aggregateid/type 열 이름이 다르다
    pg.q(f"INSERT INTO {pg.table('bad_outbox')} VALUES (%s, 'x', '{{}}')", (str(uuid.uuid4()),))
    name = connectors.create(pg_connector(pg, tables=["bad_outbox"], prefix=f"{pg.schema}_bad", slot=f"{pg.schema}_bad", publication=f"pub_{pg.schema}_bad", **{
        "transforms": "outbox", "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter"}), wait=False)
    s = connect.wait_state(name, connector="RUNNING", task="FAILED")
    assert "aggregatetype" in s["tasks"][0]["trace"] or "aggregateid" in s["tasks"][0]["trace"]          # 기본 열 이름(aggregatetype, aggregateid, type, payload) 을 table.field.* 로 바꿔 줄 수 있다
