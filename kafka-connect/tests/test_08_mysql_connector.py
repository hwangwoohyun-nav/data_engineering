"""notes/08-mysql-connector.md 의 증거. MySQL 커넥터의 binlog/GTID 오프셋, schema history 토픽과 DDL, 타입 차이, PG 와 다른 점.

모듈 공용: MySQL DB learn_08_<uuid> 에 products/types 테이블. 커넥터 하나(main) + 비교용.
"""
import datetime
import json
import time

import pytest

from conftest import consume, consume_all, events, mysql_connector, payload, topics, wait_for, wait_topic


@pytest.fixture(scope="module")
def tables(mysql):
    mysql.q(f"CREATE TABLE {mysql.table('products')} (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(100) NOT NULL, price DECIMAL(10,2), qty INT UNSIGNED)")
    mysql.q(f"INSERT INTO {mysql.table('products')} (name, price, qty) VALUES ('scooter', 3.14, 5), ('drill', 8.10, 0)")
    mysql.q(f"""CREATE TABLE {mysql.table('types')} (id INT PRIMARY KEY, b TINYINT(1), ti TINYINT, dt DATETIME(6), ts TIMESTAMP(6),
                d DATE, js JSON, e ENUM('a','b'), s SET('x','y'), bi BIGINT UNSIGNED, bits BIT(3))""")
    mysql.q(f"SET time_zone = '+09:00'")
    mysql.q(f"""INSERT INTO {mysql.table('types')} VALUES (1, 1, 100, '2026-12-28 13:45:30.123456', '2026-12-28 13:45:30.123456',
                '2026-12-28', '{{"a": 1}}', 'b', 'x,y', 18446744073709551615, b'101')""")
    return True


@pytest.fixture(scope="module")
def main(connectors, mysql, tables):
    return connectors.create(mysql_connector(mysql, tables=["products", "types"]), timeout=120)


def test_snapshot_offsets_and_topics_have_no_schema_layer(connect, mysql, main):
    topic = f"{mysql.db}.{mysql.db}.products"                                          # <prefix>.<database>.<table> — PG 의 schema 자리에 database
    evs = events(topic, 2)
    assert [v["op"] for _, v in evs] == ["r", "r"]
    src = evs[0][1]["source"]
    assert (src["connector"], src["db"], src["table"]) == ("mysql", mysql.db, "products")
    assert src["file"].startswith("mysql-bin.") and isinstance(src["pos"], int) and src["gtid"] is None   # 스냅샷 레코드엔 gtid 없음
    off = wait_for(lambda: connect.offsets(main)["offsets"], what="offsets")[0]
    assert off["partition"] == {"server": mysql.db}
    assert {"file", "pos", "gtids"} <= set(off["offset"])                               # 오프셋 = binlog 파일/위치 + 실행된 GTID 집합
    assert ":" in off["offset"]["gtids"]                                                # 'uuid:1-N'
    assert "ts_sec" in off["offset"]


def test_streaming_events_carry_gtid_and_full_before_image(mysql, main):
    topic, products = f"{mysql.db}.{mysql.db}.products", mysql.table("products")
    mysql.q(f"UPDATE {products} SET qty = qty + 1 WHERE id = 1")
    mysql.q(f"DELETE FROM {products} WHERE id = 2")
    evs = events(topic, 2 + 3)
    _, u = evs[2]
    _, d = evs[3]
    assert u["op"] == "u" and u["before"] == {"id": 1, "name": "scooter", "price": u["before"]["price"], "qty": 5} and u["after"]["qty"] == 6   # binlog_row_image=FULL: before 가 항상 전체 (PG 의 REPLICA IDENTITY FULL 과 같은 효과)
    assert d["op"] == "d" and d["before"]["name"] == "drill" and evs[4][1] is None
    assert u["source"]["gtid"] and ":" in u["source"]["gtid"]                           # 스트리밍 레코드엔 그 트랜잭션의 GTID
    assert u["source"]["file"].startswith("mysql-bin.") and u["source"]["row"] == 0
    assert isinstance(u["source"]["ts_ms"], int)


def test_schema_history_topic_stores_ddl_and_schema_change_topic_publishes_it(connect, mysql, main):
    history = f"{mysql.db}.history"
    recs = consume_all(history, quiet=3, timeout=60)
    assert len(recs) >= 2
    ddls = [v["ddl"] for _, v in recs]
    assert any(d.startswith("CREATE TABLE") and "products" in d for d in ddls)         # 스냅샷 때 테이블 DDL 을 기록 (SHOW CREATE TABLE)
    assert all(v["source"]["server"] == mysql.db for _, v in recs)
    assert all(k is None for k, _ in recs)                                              # 키 없음, 파티션 1개: 순서가 전부
    import conftest
    from confluent_kafka.admin import ConfigResource
    a = conftest.admin()                                                                # future 를 기다리는 동안 AdminClient 가 GC 되지 않게 잡아 둔다
    md = a.list_topics(topic=history, timeout=10).topics[history]
    assert len(md.partitions) == 1
    cfg = list(a.describe_configs([ConfigResource(ConfigResource.Type.TOPIC, history)]).values())[0].result(timeout=10)
    assert cfg["retention.ms"].value == str(2**63 - 1) and cfg["retention.bytes"].value == "-1" and cfg["cleanup.policy"].value == "delete"   # 사실상 무한 보존(Long.MAX), compact 금지 (전 역사가 필요)

    products = mysql.table("products")
    mysql.q(f"ALTER TABLE {products} ADD COLUMN color VARCHAR(20) DEFAULT 'red'")
    mysql.q(f"INSERT INTO {products} (name, price, qty) VALUES ('bike', 99.00, 1)")
    change = wait_for(lambda: [v for _, v in consume_all(mysql.db, quiet=2) if payload(v)["ddl"] and "color" in payload(v)["ddl"]], timeout=60, what="schema change event")[0]
    change = payload(change)
    assert change["ddl"].startswith(f"ALTER TABLE {products}") or change["ddl"].startswith("ALTER TABLE")   # 스키마 변경 토픽(<prefix>) 에 DDL 원문
    assert change["databaseName"] == mysql.db
    assert change["tableChanges"][0]["type"] == "ALTER"
    assert [c["name"] for c in change["tableChanges"][0]["table"]["columns"]] == ["id", "name", "price", "qty", "color"]
    hist = [v["ddl"] for _, v in consume_all(history, quiet=2)]
    assert any("color" in d for d in hist)                                              # history 토픽에도 같은 DDL
    ev = events(f"{mysql.db}.{mysql.db}.products", 6)[-1][1]
    assert ev["after"]["color"] == "red" and ev["after"]["name"] == "bike"


def test_restart_replays_schema_history_instead_of_reading_information_schema(connect, mysql, main):
    """재시작하면 DB 가 아니라 history 토픽을 재생해 테이블 구조를 복원한다. history 토픽이 사라지면 뜨지 못한다."""
    connect.restart(main, include_tasks=True)
    connect.wait_running(main, timeout=120)
    products = mysql.table("products")
    mysql.q(f"INSERT INTO {products} (name, price, qty) VALUES ('after-restart', 1.00, 1)")
    ev = events(f"{mysql.db}.{mysql.db}.products", 7)[-1][1]
    assert ev["after"]["name"] == "after-restart" and ev["after"]["color"] == "red"


def test_mysql_type_mapping_differences(mysql, main):
    raw = consume(f"{mysql.db}.{mysql.db}.types", 1)[0][1]
    f = {x["field"]: x for x in next(x for x in raw["schema"]["fields"] if x["field"] == "after")["fields"]}
    after = raw["payload"]["after"]
    assert (f["b"]["type"], after["b"]) == ("int8", 1)                                  # TINYINT(1) 은 기본 int8 (boolean 으로 보려면 TinyIntOneToBooleanConverter)
    assert (f["ti"]["type"], after["ti"]) == ("int8", 100)                              # TINYINT → int8 (PG 엔 없는 타입)
    assert (f["dt"]["name"], f["dt"]["type"]) == ("io.debezium.time.MicroTimestamp", "int64")       # DATETIME: TZ 없음 → epoch µs 로 그대로
    assert after["dt"] == int((datetime.datetime(2026, 12, 28, 13, 45, 30, 123456, tzinfo=datetime.timezone.utc) - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)).total_seconds() * 1_000_000)
    assert (f["ts"]["name"], after["ts"]) == ("io.debezium.time.ZonedTimestamp", "2026-12-28T04:45:30.123456Z")   # TIMESTAMP: 세션 TZ(+09) 로 넣은 값이 UTC 로
    assert (f["d"]["name"], after["d"]) == ("io.debezium.time.Date", 20815)
    assert f["js"]["name"] == "io.debezium.data.Json" and json.loads(after["js"]) == {"a": 1}
    assert (f["e"]["name"], f["e"]["parameters"]["allowed"], after["e"]) == ("io.debezium.data.Enum", "a,b", "b")
    assert (f["s"]["name"], after["s"]) == ("io.debezium.data.EnumSet", "x,y")
    assert (f["bi"]["type"], after["bi"]) == ("int64", -1)                              # BIGINT UNSIGNED 최대값이 int64 로 감겨 -1! (bigint.unsigned.handling.mode=long 기본; precise 면 Decimal)
    assert (f["bits"]["name"], f["bits"]["parameters"]["length"], after["bits"]) == ("io.debezium.data.Bits", "3", "BQ==")   # BIT(3) b'101' = 0x05 base64


def test_database_server_id_must_be_unique_and_history_topic_is_required(connect, connectors, mysql, tables):
    conf = mysql_connector(mysql, tables=["products"], prefix=f"{mysql.db}_nohist")
    del conf["schema.history.internal.kafka.topic"]
    conf["name"] = "learn-08-validate"
    r = connect.put("/connector-plugins/io.debezium.connector.mysql.MySqlConnector/config/validate", conf)
    errs = {c["value"]["name"]: c["value"]["errors"] for c in r["configs"] if c["value"]["errors"]}
    assert errs == {}                                                                   # validate 는 통과하지만...
    del conf["name"]
    name = connectors.create(conf, wait=False)
    s = connect.wait_state(name, connector="RUNNING", task="FAILED", timeout=120)      # ...태스크 시작 때 실패한다
    assert "Error configuring an instance of KafkaSchemaHistory" in s["tasks"][0]["trace"]   # 로그엔 "schema.history.internal.kafka.topic ... required"
    names = {c["definition"]["name"] for c in r["configs"]}
    assert {"database.server.id", "snapshot.locking.mode", "include.schema.changes", "gtid.source.includes"} <= names   # PG 엔 없는 것들
    assert "slot.name" not in names
