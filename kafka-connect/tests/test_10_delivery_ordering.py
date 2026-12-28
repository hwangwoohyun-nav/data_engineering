"""notes/10-delivery-ordering.md 의 증거. 파티션/키와 순서, 트랜잭션 메타데이터, at-least-once 와 exactly-once(EOS 워커).

모듈 공용: 원천 테이블 orders/items. 기본 워커(:18083) 의 커넥터들 + EOS 워커(:18086, --profile eos) 의 커넥터.
"""
import json
import time
import uuid

import pytest

from confluent_kafka import Consumer, TopicPartition

import conftest
from conftest import (CONNECT_EOS_URL, Connect, _ConnectorRegistry, connect_available, consume, consume_all, docker, events, payload,
                      pg_connector, wait_for, wait_topic)


def _conf(pg, suffix, tables, **extra):
    tag = f"{pg.schema}_{suffix}"
    return pg_connector(pg, tables=tables, prefix=tag, slot=tag, publication=f"pub_{tag}", **extra)


def _topic(pg, suffix, table):
    return f"{pg.schema}_{suffix}.{pg.schema}.{table}"


def read(topic, isolation, quiet=4, timeout=60):
    """isolation 레벨을 골라 토픽 처음부터 끝까지 읽어 (partition, offset, key_id, op) 목록으로."""
    wait_topic(topic, timeout=timeout)
    c = Consumer({"bootstrap.servers": conftest.BOOTSTRAP, "group.id": conftest.unique("reader"), "auto.offset.reset": "earliest",
                  "enable.auto.commit": False, "isolation.level": isolation})
    c.subscribe([topic])
    out, last, deadline = [], time.monotonic(), time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and time.monotonic() - last < quiet:
            m = c.poll(0.5)
            if m is None:
                continue
            if m.error():
                raise RuntimeError(m.error())
            k = json.loads(m.key()) if m.key() else None
            v = json.loads(m.value()) if m.value() else None
            out.append((m.partition(), m.offset(), payload(k)["id"] if k else None, payload(v)["op"] if v else None))
            last = time.monotonic()
    finally:
        c.close()
    return out


@pytest.fixture(scope="module")
def tables(pg):
    pg.q(f"CREATE TABLE {pg.table('orders')} (id int PRIMARY KEY, customer int NOT NULL, status text)")
    pg.q(f"CREATE TABLE {pg.table('items')} (id int PRIMARY KEY, order_id int NOT NULL, sku text)")
    return True


def test_same_key_same_partition_and_order_within_key(connectors, pg, tables):
    connectors.create(_conf(pg, "part", ["orders"], topic__creation__default__partitions="4"))
    orders, topic = pg.table("orders"), _topic(pg, "part", "orders")
    for i in range(1, 21):
        pg.q(f"INSERT INTO {orders} VALUES ({i}, {i % 3}, 'new')")
    for step in ("paid", "shipped", "done"):
        pg.q(f"UPDATE {orders} SET status = '{step}' WHERE id = 7")
    msgs = consume(topic, 23, messages=True)
    by_part = {}
    for m in msgs:
        k = payload(json.loads(m.key()))["id"]
        by_part.setdefault(k, set()).add(m.partition())
    assert all(len(ps) == 1 for ps in by_part.values())                                                 # 같은 키(PK) → 같은 파티션 (DefaultPartitioner: murmur2(key) % 4)
    assert len({next(iter(ps)) for ps in by_part.values()}) > 1                                          # 키가 다르면 여러 파티션에 퍼진다
    seven = [payload(json.loads(m.value()))["after"]["status"] for m in msgs if payload(json.loads(m.key()))["id"] == 7]
    assert seven == ["new", "paid", "shipped", "done"]                                                   # 키 안에서는 커밋 순서 그대로
    ids_in_order = [payload(json.loads(m.key()))["id"] for m in msgs if payload(json.loads(m.value()))["op"] == "c"]
    assert ids_in_order != list(range(1, 21))                                                            # 파티션을 가로지르면 삽입 순서가 보장되지 않는다 (소비자가 파티션을 번갈아 읽는다)
    lsns = [payload(json.loads(m.value()))["source"]["lsn"] for m in msgs if m.partition() == msgs[0].partition()]
    assert lsns == sorted(lsns)                                                                          # 한 파티션 안에서는 LSN 오름차순


def test_message_key_columns_changes_partitioning(connectors, pg, tables):
    connectors.create(_conf(pg, "bycust", ["orders"], topic__creation__default__partitions="4",
                            **{"message.key.columns": f"{pg.table('orders')}:customer"}))
    msgs = consume(_topic(pg, "bycust", "orders"), 20, messages=True)                                     # 스냅샷 20행
    keys = {json.dumps(payload(json.loads(m.key()))) for m in msgs}
    assert all(set(json.loads(k)) == {"customer"} for k in keys)                                         # 키가 customer 열 하나
    parts = {}
    for m in msgs:
        parts.setdefault(payload(json.loads(m.key()))["customer"], set()).add(m.partition())
    assert all(len(p) == 1 for p in parts.values()) and len(parts) == 3                                  # 같은 customer 의 주문은 모두 같은 파티션 → 고객 단위 순서


def test_transaction_metadata_topic_and_block(connectors, pg, tables):
    connectors.create(_conf(pg, "tx", ["orders", "items"], provide__transaction__metadata="true", snapshot__mode="no_data"))
    orders, items = pg.table("orders"), pg.table("items")
    with pg.conn.transaction():
        pg.q(f"INSERT INTO {orders} VALUES (100, 9, 'new')")
        pg.q(f"INSERT INTO {items} VALUES (1, 100, 'a'), (2, 100, 'b')")
        pg.q(f"UPDATE {orders} SET status = 'paid' WHERE id = 100")
    txs = consume(f"{pg.schema}_tx.transaction", 2)
    begin, end = payload(txs[0][1]), payload(txs[1][1])
    assert (begin["status"], end["status"]) == ("BEGIN", "END")                                        # 토픽 <prefix>.transaction 에 BEGIN/END
    txid = begin["id"].split(":")[0]
    assert end["id"].split(":")[0] == txid and begin["id"] != end["id"]                                  # id = "<txId>:<lsn>" 인데 BEGIN 과 END 의 lsn 이 달라 문자열이 다르다! txId 로 짝짓는다
    assert payload(txs[0][0])["id"] == begin["id"]                                                       # 키 = 트랜잭션 id
    assert end["event_count"] == 4
    assert sorted((d["data_collection"], d["event_count"]) for d in end["data_collections"]) == [(f"{pg.schema}.items", 2), (f"{pg.schema}.orders", 2)]
    assert begin["ts_ms"] <= end["ts_ms"]
    o = [v for _, v in events(_topic(pg, "tx", "orders"), 2)]
    i = [v for _, v in events(_topic(pg, "tx", "items"), 2)]
    assert o[0]["transaction"] == {"id": begin["id"], "total_order": 1, "data_collection_order": 1}     # 데이터 이벤트의 transaction.id 는 BEGIN 의 id
    assert (i[0]["transaction"]["total_order"], i[0]["transaction"]["data_collection_order"]) == (2, 1)
    assert (i[1]["transaction"]["total_order"], i[1]["transaction"]["data_collection_order"]) == (3, 2)
    assert (o[1]["transaction"]["total_order"], o[1]["transaction"]["data_collection_order"]) == (4, 2)   # total_order 는 트랜잭션 전체, data_collection_order 는 테이블별
    assert txid == str(o[0]["source"]["txId"])


def test_default_worker_rejects_exactly_once_required(connect, pg, tables):
    conf = _conf(pg, "eosx", ["orders"], exactly__once__support="required")
    conf["name"] = "learn-10-eos-validate"
    r = connect.put("/connector-plugins/io.debezium.connector.postgresql.PostgresConnector/config/validate", conf)
    errs = {c["value"]["name"]: c["value"]["errors"] for c in r["configs"] if c["value"]["errors"]}
    assert errs == {"exactly.once.support": ["This worker does not have exactly-once source support enabled."]}   # 워커가 EOS 를 안 켰으면 required 거부


@pytest.fixture(scope="module")
def eos(pg):
    if not connect_available(CONNECT_EOS_URL):
        pytest.skip(f"EOS 워커가 {CONNECT_EOS_URL} 에 없다: docker compose --profile eos up -d connect-eos")
    reg = _ConnectorRegistry(Connect(CONNECT_EOS_URL), "10")
    yield reg
    reg.cleanup()


def test_eos_worker_writes_in_transactions_and_abort_hides_from_read_committed(eos, pg, tables):
    """transaction.boundary=interval 30초: 트랜잭션이 열린 동안 read_uncommitted 만 보고, 워커를 죽이면 abort 되어 read_committed 엔 영영 안 보인다.
    재시작 뒤 같은 행이 다시 나가 read_committed 엔 정확히 한 번, read_uncommitted 엔 두 번."""
    name = eos.create(_conf(pg, "eos", ["orders"], snapshot__mode="no_data", exactly__once__support="required",
                            transaction__boundary="interval", transaction__boundary__interval__ms="30000"), timeout=120)
    orders, topic = pg.table("orders"), _topic(pg, "eos", "orders")
    pg.q(f"INSERT INTO {orders} VALUES (200, 1, 'eos'), (201, 1, 'eos')")
    wait_for(lambda: len(read(topic, "read_uncommitted", quiet=2, timeout=30)) >= 2, timeout=60, what="uncommitted records visible")
    assert read(topic, "read_committed", quiet=2) == []                                                  # 트랜잭션이 아직 열려 있다 → read_committed 는 못 본다
    docker("kill", "-s", "KILL", "learn-kc-connect-eos")                                                 # 커밋 전에 워커 사망 → 트랜잭션 abort
    time.sleep(3)
    docker("start", "learn-kc-connect-eos")
    wait_for(lambda: connect_available(CONNECT_EOS_URL), timeout=180, what="eos worker back")
    eos.connect.wait_running(name, timeout=180)
    wait_for(lambda: len(read(topic, "read_committed", quiet=2, timeout=30)) >= 2, timeout=120, what="committed records after restart")   # 다음 interval 에 커밋
    committed = read(topic, "read_committed", quiet=3)
    uncommitted = read(topic, "read_uncommitted", quiet=3)
    assert [k for _, _, k, _ in committed] == [200, 201]                                                # 정확히 한 번
    assert [k for _, _, k, _ in uncommitted] == [200, 201, 200, 201]                                    # abort 된 사본 + 커밋된 사본 (at-least-once 소비자가 보는 세상)
    assert [o for _, o, _, _ in uncommitted] == [0, 1, 3, 4]                                            # 오프셋 2 는 abort 마커(컨트롤 배치) 가 차지한다
    assert [o for _, o, _, _ in committed] == [3, 4]


def test_eos_offsets_live_in_worker_offsets_topic_under_read_committed(eos, pg):
    """EOS 모드의 오프셋은 데이터와 같은 트랜잭션으로 워커 오프셋 토픽(_learn_eos_offsets) 에 기록된다."""
    import conftest as c
    offs = [(k, v) for k, v in c.consume_all("_learn_eos_offsets", quiet=3) if k and f"{pg.schema}_eos" in json.dumps(k)]
    assert offs and offs[-1][1]["lsn"] > 0
    assert not [k for k, _ in c.consume_all("_learn_connect_offsets", quiet=2) if k and f"{pg.schema}_eos" in json.dumps(k)]   # 기본 워커의 오프셋 토픽엔 없다 (워커 그룹마다 따로)
