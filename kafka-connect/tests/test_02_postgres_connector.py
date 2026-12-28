"""notes/02-postgres-connector.md 의 증거. Debezium PostgreSQL 커넥터가 슬롯/publication 을 만들고 스냅샷 → 스트리밍으로 넘어가며 내는 엔벨로프.

모듈 공용: 스키마에 orders(추적) 와 untracked(미추적) 두 테이블. 커넥터는 orders 만 table.include.list 에 넣는다.
"""
import time

import pytest

from conftest import consume, events, pg_connector, topics, wait_for

PG_CLASS = "io.debezium.connector.postgresql.PostgresConnector"


@pytest.fixture(scope="module")
def tables(pg):
    pg.q(f"CREATE TABLE {pg.table('orders')} (id int PRIMARY KEY, customer text NOT NULL, amount numeric(10,2))")
    pg.q(f"CREATE TABLE {pg.table('untracked')} (id int PRIMARY KEY, note text)")
    pg.q(f"INSERT INTO {pg.table('orders')} VALUES (1, 'ann', 10.50), (2, 'bob', 20.00)")
    return pg.table("orders"), pg.table("untracked")


@pytest.fixture(scope="module")
def name(connectors, pg, tables):
    return connectors.create(pg_connector(pg, tables=["orders"], decimal__handling__mode="string"))   # numeric 을 문자열로 (기본 precise 는 06장)


@pytest.fixture(scope="module")
def topic(pg):
    return f"{pg.schema}.{pg.schema}.orders"


def test_connector_creates_logical_slot_and_filtered_publication(pg, name):
    slot = wait_for(lambda: pg.q("SELECT plugin, slot_type, database, active, temporary FROM pg_replication_slots WHERE slot_name = %s", (pg.schema,)), what="slot")
    assert slot == [("pgoutput", "logical", "inventory", True, False)]        # 내장 pgoutput 플러그인, 영구 슬롯, 스트리밍 중(active)
    pub = pg.q("SELECT puballtables, pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_publication WHERE pubname = %s", (f"pub_{pg.schema}",))
    assert pub == [(False, True, True, True, True)]                              # publication.autocreate.mode=filtered: 포함 테이블만
    assert pg.q("SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = %s", (f"pub_{pg.schema}",)) == [(pg.schema, "orders")]
    rep = pg.q("SELECT state, application_name FROM pg_stat_replication WHERE pid = (SELECT active_pid FROM pg_replication_slots WHERE slot_name = %s)", (pg.schema,))
    assert rep and rep[0][0] == "streaming"                                       # 워커 프로세스가 walsender 에 붙어 있다
    assert rep[0][1] == "Debezium Streaming"


def test_initial_snapshot_emits_read_events_with_snapshot_markers(pg, name, topic):
    evs = events(topic, 2)
    keys = [k for k, _ in evs]
    assert keys == [{"id": 1}, {"id": 2}]                                        # 키 = PK 열들
    vals = [v for _, v in evs]
    assert [v["op"] for v in vals] == ["r", "r"]                                  # r = read (스냅샷)
    assert [v["before"] for v in vals] == [None, None]
    assert vals[0]["after"] == {"id": 1, "customer": "ann", "amount": "10.50"}
    assert [v["source"]["snapshot"] for v in vals] == ["first", "last"]           # 스냅샷의 첫/마지막 레코드 표시 (중간은 "true")
    src = vals[0]["source"]
    assert (src["version"], src["connector"], src["name"], src["db"], src["schema"], src["table"]) == ("3.8.0.Final", "postgresql", pg.schema, "inventory", pg.schema, "orders")
    assert isinstance(src["lsn"], int) and isinstance(src["txId"], int)
    raw = consume(topic, 1)[0][1]
    assert raw["schema"]["name"] == f"{pg.schema}.{pg.schema}.orders.Envelope"    # JsonConverter(schemas.enable) 의 스키마 이름
    assert [f["field"] for f in raw["schema"]["fields"]][:4] == ["before", "after", "source", "transaction"]


def test_streaming_insert_update_delete_envelopes(pg, name, topic, tables):
    orders, _ = tables
    with pg.conn.transaction():
        pg.q(f"INSERT INTO {orders} VALUES (3, 'cat', 30.00)")
        xid = pg.q1("SELECT pg_current_xact_id()::text::bigint")
    pg.q(f"UPDATE {orders} SET amount = 31.00 WHERE id = 3")
    pg.q(f"DELETE FROM {orders} WHERE id = 3")
    evs = consume(topic, 2 + 4)                                                  # 스냅샷 2 + c, u, d, tombstone
    (_, c), (_, u), (kd, d), (kt, t) = [(k, v) for k, v in evs[2:]]
    from conftest import payload
    c, u, d = payload(c), payload(u), payload(d)
    assert c["op"] == "c" and c["before"] is None and c["after"]["customer"] == "cat"
    assert c["source"]["txId"] == xid and c["source"]["snapshot"] == "false"      # 스트리밍 레코드의 txId = 그 트랜잭션의 xid
    assert u["op"] == "u" and u["before"] is None                                  # REPLICA IDENTITY DEFAULT: UPDATE 의 before 는 없다 (06장 FULL)
    assert u["after"]["amount"] == "31.00"
    assert d["op"] == "d" and d["after"] is None
    assert d["before"] == {"id": 3, "customer": "", "amount": None}                # DELETE 의 before 는 키 열만 진짜 값. NOT NULL 열은 null 이 못 되니 빈 값("") 으로 채워진다
    assert payload(kd) == {"id": 3} and payload(kt) == {"id": 3} and t is None    # 그 뒤 tombstone(value=null): compaction 으로 키를 지우기 위해
    assert c["source"]["lsn"] < u["source"]["lsn"] < d["source"]["lsn"]
    assert {"ts_ms", "ts_us", "ts_ns"} <= set(c) and c["transaction"] is None


def test_rolled_back_transaction_and_untracked_table_emit_nothing(pg, name, topic, tables):
    orders, untracked = tables
    try:
        with pg.conn.transaction():
            pg.q(f"INSERT INTO {orders} VALUES (99, 'zed', 1.00)")
            raise RuntimeError("rollback")
    except RuntimeError:
        pass
    pg.q(f"INSERT INTO {untracked} VALUES (1, 'not published')")
    time.sleep(5)
    assert len(consume(topic, 6)) == 6                                            # 더 없다 (롤백은 디코딩되지 않는다)
    with pytest.raises(AssertionError):
        consume(topic, 7, timeout=5)
    assert f"{pg.schema}.{pg.schema}.untracked" not in topics()                    # publication 에 없으니 토픽도 없다


def test_multi_row_transaction_shares_txid_and_arrives_in_order(pg, name, topic, tables):
    orders, _ = tables
    with pg.conn.transaction():
        for i in (10, 11, 12):
            pg.q(f"INSERT INTO {orders} VALUES ({i}, 'tx', {i})")
    evs = events(topic, 9)[6:]
    assert [v["after"]["id"] for _, v in evs] == [10, 11, 12]
    assert len({v["source"]["txId"] for _, v in evs}) == 1                        # 한 트랜잭션 = 같은 txId
    assert [v["source"]["lsn"] for _, v in evs] == sorted(v["source"]["lsn"] for _, v in evs)
