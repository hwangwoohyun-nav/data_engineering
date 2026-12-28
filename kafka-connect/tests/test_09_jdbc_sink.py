"""notes/09-jdbc-sink.md 의 증거. Debezium JDBC sink 로 PG(원천) → Kafka → PG(싱크) 복제: upsert, 삭제, 스키마 진화, 테이블 이름, 소비자 그룹.

모듈 공용: 원천 pg.customers → 토픽 → 싱크 sink.customers. 소스 커넥터 하나 + 싱크 커넥터 하나.
"""
import time

import pytest

from conftest import admin, consume_all, jdbc_sink, payload, pg_connector, wait_for


@pytest.fixture(scope="module")
def src(connectors, pg):
    pg.q(f"CREATE TABLE {pg.table('customers')} (id int PRIMARY KEY, name text NOT NULL, email text, score numeric(6,2), joined date)")
    pg.q(f"INSERT INTO {pg.table('customers')} VALUES (1, 'ann', 'ann@x', 1.50, '2026-01-02'), (2, 'bob', NULL, 2.25, '2026-01-03')")
    pg.q(f"CREATE TABLE {pg.table('nopk')} (v text)")
    pg.q(f"INSERT INTO {pg.table('nopk')} VALUES ('x')")
    pg.q(f"CREATE TABLE {pg.table('big')} (id int PRIMARY KEY, blob text, n int)")
    pg.q(f"INSERT INTO {pg.table('big')} SELECT 1, string_agg(md5(g::text), ''), 0 FROM generate_series(1, 400) g")
    return connectors.create(pg_connector(pg, tables=["customers", "nopk", "big"], decimal__handling__mode="double"))


@pytest.fixture(scope="module")
def snk(connectors, pg, sink, src):
    return connectors.create(jdbc_sink(f"{pg.schema}.{pg.schema}.customers", sink.schema))


def rows(sink, table="customers"):
    return sink.q(f"SELECT * FROM {sink.table(table)} ORDER BY 1")


def test_sink_creates_table_from_schema_and_upserts_snapshot(pg, sink, snk):
    wait_for(lambda: sink.q1(f"SELECT count(*) FROM {sink.table('customers')}") == 2 if sink.q1("SELECT to_regclass(%s)", (sink.table("customers"),)) else False, timeout=90, what="sink rows")
    cols = sink.q(f"SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = %s AND table_name = 'customers' ORDER BY ordinal_position", (sink.schema,))
    assert cols == [("id", "integer", "NO"), ("name", "text", "NO"), ("email", "text", "YES"), ("score", "double precision", "YES"), ("joined", "date", "YES")]   # Connect 스키마 → PG DDL (Date 논리 타입 → date)
    assert sink.q1(f"SELECT count(*) FROM pg_constraint WHERE conrelid = %s::regclass AND contype = 'p'", (sink.table("customers"),)) == 1   # record_key → PK
    r = rows(sink)
    assert [(x[0], x[1], x[2], float(x[3]), str(x[4])) for x in r] == [(1, "ann", "ann@x", 1.5, "2026-01-02"), (2, "bob", None, 2.25, "2026-01-03")]


def test_updates_and_deletes_propagate(pg, sink, snk):
    c = pg.table("customers")
    pg.q(f"UPDATE {c} SET email = 'bob@x', score = 9.99 WHERE id = 2")
    pg.q(f"INSERT INTO {c} VALUES (3, 'cat', NULL, 0, '2026-01-04')")
    pg.q(f"DELETE FROM {c} WHERE id = 1")
    wait_for(lambda: [x[0] for x in rows(sink)] == [2, 3], timeout=60, what="sink rows [2,3]")
    assert [(x[0], x[2], float(x[3])) for x in rows(sink)] == [(2, "bob@x", 9.99), (3, None, 0.0)]


def test_same_name_resumes_from_group_offset_and_new_name_replays_idempotently(connect, connectors, pg, sink, snk):
    """싱크 커넥터의 소비자 그룹은 connect-<이름>. 같은 이름으로 다시 만들면 커밋된 오프셋에서 이어 가고(재생 없음),
    다른 이름이면 처음부터 다시 읽는다 — at-least-once 재생을 upsert/delete 가 멱등하게 만든다."""
    conf = jdbc_sink(f"{pg.schema}.{pg.schema}.customers", sink.schema)
    connect.remove(snk)
    before = rows(sink)
    sink.q(f"UPDATE {sink.table('customers')} SET name = 'tampered' WHERE id = 2")                       # 싱크를 손대 두고
    connect.create(snk, conf)
    connect.wait_running(snk)
    time.sleep(8)
    assert sink.q1(f"SELECT name FROM {sink.table('customers')} WHERE id = 2") == "tampered"             # 같은 이름 = 같은 그룹 → 이어 가므로 재생이 없다

    replay = connectors.create(conf)                                                                      # 새 이름 = 새 그룹 → 토픽 처음부터
    wait_for(lambda: rows(sink) == before, timeout=60, what="sink rows restored by replay")              # 재생이 덮어쓴다 (id=1 은 d 이벤트로 다시 삭제)
    connect.remove(replay)


def test_consumer_group_is_connect_prefixed_and_lag_is_visible(connect, pg, sink, snk):
    from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
    import conftest
    gid, topic = f"connect-{snk}", f"{pg.schema}.{pg.schema}.customers"
    a = admin()                                                                                           # future 동안 AdminClient 를 잡아 둔다
    groups = {g.group_id for g in a.list_consumer_groups().result(timeout=10).valid}
    assert gid in groups                                                                                 # 싱크 태스크는 일반 소비자 그룹 connect-<커넥터 이름>

    def lag():
        res = a.list_consumer_group_offsets([ConsumerGroupTopicPartitions(gid, [TopicPartition(topic, 0)])])
        off = list(res.values())[0].result(timeout=10).topic_partitions[0].offset
        c = Consumer({"bootstrap.servers": conftest.BOOTSTRAP, "group.id": conftest.unique("probe")})
        _, hi = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
        c.close()
        return hi - off, off, hi

    wait_for(lambda: lag()[0] == 0, timeout=30, what="lag 0")
    connect.pause(snk)
    connect.wait_state(snk, connector="PAUSED", task="PAUSED")
    pg.q(f"INSERT INTO {pg.table('customers')} VALUES (4, 'dan', NULL, 1, '2026-01-05')")
    wait_for(lambda: lag()[0] >= 1, timeout=30, what="lag grows while paused")                          # 멈춘 싱크 → 커밋 오프셋 정지, 끝 오프셋 전진 = lag
    assert [x[0] for x in rows(sink)] == [2, 3]
    connect.resume(snk)
    wait_for(lambda: [x[0] for x in rows(sink)] == [2, 3, 4], timeout=60, what="sink caught up")
    wait_for(lambda: lag()[0] == 0, timeout=30, what="lag 0 again")
    conftest.delete_groups("learn-probe-")


def test_schema_evolution_basic_adds_columns_but_never_drops(pg, sink, snk):
    c = pg.table("customers")
    pg.q(f"ALTER TABLE {c} ADD COLUMN tier text DEFAULT 'free'")
    pg.q(f"INSERT INTO {c} VALUES (5, 'eve', NULL, 1, '2026-01-06', 'gold')")
    wait_for(lambda: sink.q1("SELECT count(*) FROM information_schema.columns WHERE table_schema = %s AND table_name = 'customers' AND column_name = 'tier'", (sink.schema,)) == 1, timeout=60, what="tier column")
    wait_for(lambda: sink.q1(f"SELECT tier FROM {sink.table('customers')} WHERE id = 5") == "gold", timeout=30, what="row 5")
    assert sink.q1(f"SELECT tier FROM {sink.table('customers')} WHERE id = 2") == "free"                # 스키마의 default 가 ALTER TABLE ... DEFAULT 'free' 로 따라와 기존 행도 'free'
    assert sink.q1("SELECT column_default FROM information_schema.columns WHERE table_schema = %s AND table_name = 'customers' AND column_name = 'tier'", (sink.schema,)) == "'free'::text"
    pg.q(f"ALTER TABLE {c} DROP COLUMN joined")
    pg.q(f"UPDATE {c} SET score = 7 WHERE id = 5")
    wait_for(lambda: float(sink.q1(f"SELECT score FROM {sink.table('customers')} WHERE id = 5")) == 7.0, timeout=60, what="row 5 score 7")
    assert sink.q1("SELECT count(*) FROM information_schema.columns WHERE table_schema = %s AND table_name = 'customers' AND column_name = 'joined'", (sink.schema,)) == 1   # 열 삭제는 전파 안 됨(basic): 싱크엔 남는다
    assert str(sink.q1(f"SELECT joined FROM {sink.table('customers')} WHERE id = 5")) == "2026-01-06"      # 값도 그대로


def test_toast_placeholder_overwrites_sink_unless_identity_full_and_no_pk_table_cannot_upsert(connectors, connect, pg, sink, src):
    big = pg.table("big")
    name = connectors.create(jdbc_sink(f"{pg.schema}.{pg.schema}.big", sink.schema))
    wait_for(lambda: sink.q1("SELECT to_regclass(%s)", (sink.table("big"),)) and sink.q1(f"SELECT n FROM {sink.table('big')}") == 0, timeout=60, what="big row")
    blob = sink.q1(f"SELECT blob FROM {sink.table('big')}")
    pg.q(f"UPDATE {big} SET n = 1 WHERE id = 1")                                                         # blob 은 TOAST placeholder 로 온다
    wait_for(lambda: sink.q1(f"SELECT n FROM {sink.table('big')}") == 1, timeout=60, what="big n=1")
    assert sink.q1(f"SELECT blob FROM {sink.table('big')}") == "__debezium_unavailable_value"             # JDBC sink 는 placeholder 를 그대로 써 버린다! 싱크의 진짜 값이 사라졌다
    pg.q(f"ALTER TABLE {big} REPLICA IDENTITY FULL")
    pg.q(f"UPDATE {big} SET n = 2 WHERE id = 1")
    wait_for(lambda: sink.q1(f"SELECT n FROM {sink.table('big')}") == 2, timeout=60, what="big n=2")
    assert sink.q1(f"SELECT blob FROM {sink.table('big')}") == blob                                       # FULL 이면 old tuple 에서 채워져 진짜 값으로 복구된다 (06장)
    connect.remove(name)

    name = connectors.create(jdbc_sink(f"{pg.schema}.{pg.schema}.nopk", sink.schema), wait=False)
    s = connect.wait_state(name, connector="RUNNING", task="FAILED", timeout=90)
    assert "primary key" in s["tasks"][0]["trace"].lower() or "record_key" in s["tasks"][0]["trace"]    # 키가 없는 레코드는 record_key 모드에서 upsert 못 한다
    connect.remove(name)

    name = connectors.create(jdbc_sink(f"{pg.schema}.{pg.schema}.nopk", sink.schema, insert__mode="insert", primary__key__mode="none", delete__enabled="false"))
    wait_for(lambda: sink.q1("SELECT to_regclass(%s)", (sink.table("nopk"),)) and sink.q(f"SELECT v FROM {sink.table('nopk')}") == [("x",)], timeout=60, what="nopk row")   # insert + none 이면 된다 (append only)
