"""notes/04-snapshots.md 의 증거. snapshot.mode 별 동작, 슬롯의 exported snapshot 과 중복, signal 테이블을 통한 증분 스냅샷.

모듈 공용: big(200행), late(나중에 포함), dbz_signal(신호 테이블). 커넥터는 접미어별로 prefix/slot/publication 을 따로 쓴다.
"""
import json
import time
import uuid

import pytest

from conftest import consume, consume_all, events, payload, pg_connector, topics, wait_for, wait_topic


def _conf(pg, suffix, tables, **extra):
    tag = f"{pg.schema}_{suffix}"
    return pg_connector(pg, tables=tables, prefix=tag, slot=tag, publication=f"pub_{tag}", **extra)


def _topic(pg, suffix, table):
    return f"{pg.schema}_{suffix}.{pg.schema}.{table}"


@pytest.fixture(scope="module")
def tables(pg):
    pg.q(f"CREATE TABLE {pg.table('big')} (id int PRIMARY KEY, v text)")
    pg.q(f"INSERT INTO {pg.table('big')} SELECT g, 'row' || g FROM generate_series(1, 200) g")
    pg.q(f"CREATE TABLE {pg.table('late')} (id int PRIMARY KEY, v text)")
    pg.q(f"INSERT INTO {pg.table('late')} VALUES (1, 'late-1'), (2, 'late-2')")
    pg.q(f"CREATE TABLE {pg.table('dbz_signal')} (id varchar(42) PRIMARY KEY, type varchar(32) NOT NULL, data varchar(2048))")
    pg.q(f"CREATE TABLE {pg.table('small')} (id int PRIMARY KEY, v text)")
    pg.q(f"INSERT INTO {pg.table('small')} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    return True


def test_no_data_mode_skips_snapshot_and_streams_only_new_changes(connectors, pg, tables):
    connectors.create(_conf(pg, "nodata", ["small"], snapshot__mode="no_data"))
    topic = _topic(pg, "nodata", "small")
    time.sleep(3)
    assert topic not in topics()                                       # 스냅샷이 없으니 첫 변경 전까지 토픽도 없다
    pg.q(f"INSERT INTO {pg.table('small')} VALUES (4, 'd')")
    (k, v), = events(topic, 1)
    assert v["op"] == "c" and v["after"]["id"] == 4                     # 기존 1~3 행은 영영 안 나온다 (필요하면 증분 스냅샷으로)
    assert v["source"]["snapshot"] == "false"


def test_new_slot_exports_snapshot_so_rows_inserted_after_slot_creation_come_once(connectors, pg, tables):
    """snapshot.delay.ms 로 '슬롯 생성 → (여기서 INSERT) → 스냅샷' 순서를 만든다. 스냅샷은 슬롯이 export 한 시점을 읽으므로 그 행은 스트리밍(c) 으로만 온다."""
    pg.q(f"CREATE TABLE {pg.table('delay')} (id int PRIMARY KEY, v text)")
    pg.q(f"INSERT INTO {pg.table('delay')} VALUES (1, 'before-slot')")
    name = connectors.create(_conf(pg, "delay", ["delay"], snapshot__delay__ms="6000"), wait=False)
    slot = f"{pg.schema}_delay"
    wait_for(lambda: pg.q1("SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", (slot,)) == 1, timeout=60, what="slot created")
    pg.q(f"INSERT INTO {pg.table('delay')} VALUES (2, 'after-slot-before-snapshot')")
    connectors.connect.wait_running(name)
    evs = consume_all(_topic(pg, "delay", "delay"), quiet=8, timeout=90)
    ops = [(payload(v)["after"]["id"], payload(v)["op"]) for _, v in evs]
    assert ops == [(1, "r"), (2, "c")]                                  # 2 는 스냅샷에 안 보이고(exported snapshot) 스트리밍으로 한 번만


def test_preexisting_slot_streams_from_snapshot_position_not_slot_position(connectors, pg, tables):
    """슬롯을 미리 만들어 두면 스냅샷은 '지금' 을 읽고, 스트리밍도 슬롯 생성 시점이 아니라 스냅샷 시작 LSN 부터 → 그 사이 행은 r 로 한 번만."""
    pg.q(f"CREATE TABLE {pg.table('dup')} (id int PRIMARY KEY, v text)")
    slot = f"{pg.schema}_dup"
    pg.q("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (slot,))
    pg.q(f"INSERT INTO {pg.table('dup')} VALUES (1, 'after-slot')")
    connectors.create(_conf(pg, "dup", ["dup"]))
    evs = consume_all(_topic(pg, "dup", "dup"), quiet=8, timeout=90)
    ops = [(payload(v)["after"]["id"], payload(v)["op"]) for _, v in evs]
    assert ops == [(1, "r")]                                            # 슬롯 생성~스냅샷 사이의 1 은 스트리밍으로 다시 오지 않는다
    assert pg.q1("SELECT plugin FROM pg_replication_slots WHERE slot_name = %s", (slot,)) == "pgoutput"   # 기존 슬롯을 그대로 썼다
    pg.q(f"INSERT INTO {pg.table('dup')} VALUES (2, 'after-snapshot')")
    assert events(_topic(pg, "dup", "dup"), 2)[1][1]["op"] == "c"


def test_always_mode_snapshots_again_on_every_restart(connectors, pg, tables):
    name = connectors.create(_conf(pg, "always", ["small"], snapshot__mode="always"))
    topic = _topic(pg, "always", "small")
    assert [v["op"] for _, v in events(topic, 4)] == ["r"] * 4
    connectors.connect.restart(name, include_tasks=True)
    connectors.connect.wait_running(name)
    evs = events(topic, 8, timeout=90)
    assert [v["op"] for _, v in evs] == ["r"] * 8                        # 재시작마다 전체를 다시 읽는다 (오프셋이 있어도)
    assert [v["source"]["snapshot"] for _, v in evs[4:]] == ["first", "true", "true", "last"]


def test_initial_only_mode_stops_after_snapshot(connectors, pg, tables):
    name = connectors.create(_conf(pg, "ionly", ["small"], snapshot__mode="initial_only"))
    topic = _topic(pg, "ionly", "small")
    assert len(events(topic, 4)) == 4
    pg.q(f"INSERT INTO {pg.table('small')} VALUES (5, 'e')")
    time.sleep(5)
    with pytest.raises(AssertionError):
        consume(topic, 5, timeout=5)                                    # 스트리밍을 하지 않는다
    s = connectors.connect.status(name)
    assert s["connector"]["state"] == "RUNNING" and s["tasks"][0]["state"] == "RUNNING"   # 그래도 태스크는 살아 있다 (idle)


def test_select_statement_override_limits_snapshot_rows(connectors, pg, tables):
    table = pg.table("big")
    connectors.create(_conf(pg, "ovr", ["big"], **{
        "snapshot.select.statement.overrides": table,
        f"snapshot.select.statement.overrides.{table}": f"SELECT * FROM {table} WHERE id <= 5 ORDER BY id"}))
    evs = consume_all(_topic(pg, "ovr", "big"), quiet=5)
    assert [payload(v)["after"]["id"] for _, v in evs] == [1, 2, 3, 4, 5]


def test_incremental_snapshot_via_signal_table(connectors, pg, tables):
    signal_table = pg.table("dbz_signal")
    name = connectors.create(_conf(pg, "inc", ["big", "dbz_signal"], snapshot__mode="no_data",
                                   signal__data__collection=signal_table, incremental__snapshot__chunk__size="50"))
    big_topic, sig_topic = _topic(pg, "inc", "big"), _topic(pg, "inc", "dbz_signal")

    def signal(kind, data):
        pg.q(f"INSERT INTO {signal_table} VALUES (%s, %s, %s)", (uuid.uuid4().hex[:12], kind, json.dumps(data)))

    signal("execute-snapshot", {"data-collections": [pg.table("big")], "type": "incremental"})
    evs = consume_all(big_topic, quiet=8, timeout=120)
    assert len(evs) == 200
    assert {payload(v)["op"] for _, v in evs} == {"r"}
    assert {payload(v)["source"]["snapshot"] for _, v in evs} == {"incremental"}   # 스냅샷 표시가 "incremental"
    assert [payload(v)["after"]["id"] for _, v in evs] == list(range(1, 201))        # PK 순으로 chunk 단위

    sig = consume_all(sig_topic, quiet=5)
    kinds = [payload(v)["after"]["type"] for _, v in sig if payload(v) and payload(v)["after"]]
    assert kinds[0] == "execute-snapshot"
    assert kinds.count("snapshot-window-open") == 5 and kinds.count("snapshot-window-close") == 5   # chunk(50)×4 + 끝을 확인하는 빈 chunk 1 = 창 5개, 마커는 신호 테이블에 INSERT 된다
    assert pg.q1(f"SELECT count(*) FROM {signal_table}") == 11                        # 마커 행은 지우지 않는다 (1 + 5×2)

    # additional-conditions 로 일부만
    signal("execute-snapshot", {"data-collections": [pg.table("big")], "type": "incremental",
                                "additional-conditions": [{"data-collection": pg.table("big"), "filter": "id <= 10"}]})
    evs = consume_all(big_topic, quiet=8, timeout=120)
    assert len(evs) == 210 and [payload(v)["after"]["id"] for _, v in evs[200:]] == list(range(1, 11))

    # 새 테이블을 include.list 에 더한 뒤(no_data 라 스냅샷 없음) 증분 스냅샷으로 채운다
    conf = connectors.connect.config(name)
    conf["table.include.list"] = ",".join([pg.table("big"), pg.table("dbz_signal"), pg.table("late")])
    connectors.connect.update(name, conf)
    connectors.connect.wait_running(name)
    time.sleep(3)
    assert _topic(pg, "inc", "late") not in topics()
    signal("execute-snapshot", {"data-collections": [pg.table("late")], "type": "incremental"})
    late = consume_all(_topic(pg, "inc", "late"), quiet=5, timeout=90)
    assert [payload(v)["after"]["v"] for _, v in late] == ["late-1", "late-2"]
    assert pg.q("SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = %s ORDER BY 2", (f"pub_{pg.schema}_inc",)) \
        == [(pg.schema, "big"), (pg.schema, "dbz_signal"), (pg.schema, "late")]      # filtered publication 도 갱신됐다
