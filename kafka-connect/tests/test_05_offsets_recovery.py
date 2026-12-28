"""notes/05-offsets-recovery.md 의 증거. 오프셋(Connect 내부 토픽) 과 슬롯(PG) 이 각각 무엇을 기억하고, 재시작/삭제/되감기/슬롯 유실 때 어떻게 되는지.

모듈 공용: 테이블 t. 커넥터 main 으로 오프셋/슬롯 관찰, drop/lost/need 커넥터로 slot.drop.on.stop 과 슬롯 유실 시나리오.
"""
import json
import time

import pytest

from conftest import ConnectError, consume, consume_all, events, payload, pg_connector, wait_for

OFFSETS_TOPIC = "_learn_connect_offsets"


def _conf(pg, suffix, tables, **extra):
    tag = f"{pg.schema}_{suffix}"
    return pg_connector(pg, tables=tables, prefix=tag, slot=tag, publication=f"pub_{tag}", **extra)


def _topic(pg, suffix, table):
    return f"{pg.schema}_{suffix}.{pg.schema}.{table}"


def stored_offsets(name):
    """오프셋 토픽에서 이 커넥터의 레코드만 [(key, value), ...] (시간순)."""
    recs = consume_all(OFFSETS_TOPIC, quiet=2, timeout=30)
    return [(k, v) for k, v in recs if k and k[0] == name]


def lsn_int(pg, lsn_text):
    return pg.q1("SELECT %s::pg_lsn - '0/0'::pg_lsn", (lsn_text,))


def slot_row(pg, slot):
    r = pg.q("SELECT active, confirmed_flush_lsn::text, restart_lsn::text, wal_status FROM pg_replication_slots WHERE slot_name = %s", (slot,))
    return r[0] if r else None


@pytest.fixture(scope="module")
def t(pg):
    pg.q(f"CREATE TABLE {pg.table('t')} (id int PRIMARY KEY, v text)")
    pg.q(f"INSERT INTO {pg.table('t')} VALUES (1, 'a')")
    return pg.table("t")


@pytest.fixture(scope="module")
def main(connectors, pg, t):
    return connectors.create(_conf(pg, "main", ["t"]))


def test_offsets_are_stored_in_connect_topic_keyed_by_connector_name_and_server(connect, pg, main, t):
    topic = _topic(pg, "main", "t")
    assert len(events(topic, 1)) == 1
    pg.q(f"INSERT INTO {t} VALUES (2, 'b')")
    assert len(events(topic, 2)) == 2
    recs = wait_for(lambda: stored_offsets(main), timeout=30, what="offset record")   # offset.flush.interval.ms=1000 이라 금방 커밋된다
    key, value = recs[-1]
    assert key == [main, {"server": f"{pg.schema}_main"}]                           # 키 = [커넥터 이름, 소스 파티션(= topic.prefix)]
    assert {"lsn", "lsn_proc", "txId", "ts_usec", "messageType"} <= set(value)      # 값 = 소스 오프셋 (PG 는 LSN 들). lsn_commit 은 3.8 엔 없다
    api = connect.offsets(main)["offsets"]
    assert api == [{"partition": {"server": f"{pg.schema}_main"}, "offset": value}]  # REST 도 같은 것을 보여 준다 (KIP-875)
    active, flushed, _, wal_status = slot_row(pg, f"{pg.schema}_main")
    assert active and wal_status == "reserved"
    assert abs(lsn_int(pg, flushed) - value["lsn"]) < 10_000_000                     # 슬롯 confirmed_flush ≈ 커밋된 오프셋 (연결 확인 주기 차이)


def test_same_name_recreate_resumes_from_offsets_without_snapshot(connect, connectors, pg, main, t):
    topic = _topic(pg, "main", "t")
    connect.remove(main)
    wait_for(lambda: main not in connect.connectors(), what="deleted")
    wait_for(lambda: slot_row(pg, f"{pg.schema}_main")[0] is False, what="slot inactive")
    pg.q(f"INSERT INTO {t} VALUES (3, 'while-gone')")
    connect.create(main, _conf(pg, "main", ["t"]))                                    # 같은 이름 + 같은 topic.prefix + 같은 slot
    connect.wait_running(main)
    evs = events(topic, 3)
    assert [(v["after"]["id"], v["op"]) for _, v in evs] == [(1, "r"), (2, "c"), (3, "c")]   # 스냅샷 없이, 없던 동안의 3 도 슬롯 덕에 받는다


def test_different_name_has_no_offsets_so_it_snapshots_again(connect, connectors, pg, main, t):
    """오프셋 키에 커넥터 이름이 들어가므로 이름이 다르면 '처음' 이다. 슬롯은 같아도 스냅샷을 다시 한다."""
    connect.remove(main)
    wait_for(lambda: main not in connect.connectors(), what="deleted")
    wait_for(lambda: slot_row(pg, f"{pg.schema}_main")[0] is False, what="slot inactive")
    pg.q(f"INSERT INTO {t} VALUES (4, 'between')")
    other = connectors.create(_conf(pg, "main", ["t"]), name=main + "-renamed")
    topic = _topic(pg, "main", "t")
    evs = consume_all(topic, quiet=6)
    ops = [(payload(v)["after"]["id"], payload(v)["op"]) for _, v in evs]
    assert ops[:3] == [(1, "r"), (2, "c"), (3, "c")]
    assert ops[3:] == [(1, "r"), (2, "r"), (3, "r"), (4, "r")]                       # 전체 재스냅샷 → 소비자 입장에선 중복. 4 는 c 로 또 오지 않는다
    connect.remove(other)
    wait_for(lambda: other not in connect.connectors(), what="deleted")
    connect.create(main, _conf(pg, "main", ["t"]))                                    # 원래 이름으로 복구 (뒤 테스트용)
    connect.wait_running(main)


def test_stopped_connector_keeps_slot_and_wal_accumulates(connect, pg, main, t):
    connect.stop(main)
    connect.wait_state(main, connector="STOPPED", task=None, tasks=0)
    wait_for(lambda: slot_row(pg, f"{pg.schema}_main")[0] is False, what="slot inactive")
    _, flushed_before, _, _ = slot_row(pg, f"{pg.schema}_main")
    pg.q(f"CREATE TABLE {pg.table('filler')} (id int, pad text)")
    pg.q(f"INSERT INTO {pg.table('filler')} SELECT g, repeat('x', 1000) FROM generate_series(1, 20000) g")   # publication 밖 테이블의 WAL 도 쌓인다
    lag = pg.q1("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = %s", (f"{pg.schema}_main",))
    assert lag > 20_000_000                                                           # 20MB 넘게 WAL 을 붙잡고 있다
    assert slot_row(pg, f"{pg.schema}_main")[1] == flushed_before                     # 멈춘 동안 confirmed_flush 는 안 움직인다
    connect.resume(main)
    connect.wait_running(main)
    pg.q(f"INSERT INTO {t} VALUES (5, 'after-resume')")
    ops = [(payload(v)["after"]["id"], payload(v)["op"]) for _, v in consume_all(_topic(pg, "main", "t"), quiet=5)]
    assert ops[7:] == [(4, "c"), (5, "c")]                                            # 이름을 되돌린 main 은 옛 오프셋을 이어받아 4 를 c 로 받았고, 멈춘 동안 WAL 은 유실 없이
    def lag_now():
        return pg.q1("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = %s", (f"{pg.schema}_main",))
    deadline = time.monotonic() + 60
    while lag_now() >= 1_000_000 and time.monotonic() < deadline:
        time.sleep(2)
        pg.q(f"UPDATE {t} SET v = v WHERE id = 5")                                    # 확인할 이벤트가 있어야 LSN 을 확인한다 (publication 밖 WAL 만으론 안 움직인다, 11장 heartbeat)
    assert lag_now() < 1_000_000, lag_now()                                           # 따라잡으면 WAL 을 놓는다


def test_offsets_api_requires_stopped_and_rewinding_below_slot_fails_the_task(connect, pg, main, t):
    before = connect.offsets(main)["offsets"][0]["offset"]
    with pytest.raises(ConnectError) as e:
        connect.patch(f"/connectors/{main}/offsets", {"offsets": [{"partition": {"server": f"{pg.schema}_main"}, "offset": before}]})
    assert e.value.status == 400 and "STOPPED" in e.value.message                   # RUNNING 중엔 수정 불가
    connect.stop(main)
    connect.wait_state(main, connector="STOPPED", task=None, tasks=0)
    wait_for(lambda: slot_row(pg, f"{pg.schema}_main")[0] is False, what="slot inactive")
    rewound = dict(before, lsn=before["lsn"] - 50_000_000, lsn_proc=before["lsn_proc"] - 50_000_000)
    r = connect.patch(f"/connectors/{main}/offsets", {"offsets": [{"partition": {"server": f"{pg.schema}_main"}, "offset": rewound}]})
    assert "altered successfully" in r["message"]                                   # "if this connector manages offsets externally..." 경고도 붙는다 (PG 슬롯이 바로 그 외부 상태)
    assert connect.offsets(main)["offsets"][0]["offset"]["lsn"] == rewound["lsn"]
    connect.resume(main)
    s = connect.wait_state(main, connector="RUNNING", task="FAILED")                 # 되감은 LSN 은 슬롯이 이미 확인한 지점보다 앞이라 서버에 없다
    assert "no longer available on the server" in s["tasks"][0]["trace"]
    assert "snapshot mode when needed" in s["tasks"][0]["trace"]                    # Debezium 의 처방: when_needed 로 재스냅샷
    evs = consume_all(_topic(pg, "main", "t"), quiet=3)
    assert [payload(v)["after"]["id"] for _, v in evs if payload(v)["op"] != "u"] == [1, 2, 3, 1, 2, 3, 4, 4, 5]   # 과거가 다시 오지도, 새 것이 오지도 않는다 (u 는 앞 테스트의 따라잡기용)


def test_delete_offsets_triggers_fresh_snapshot(connect, pg, main, t):
    connect.stop(main)                                                                # FAILED 태스크도 stop 은 된다
    connect.wait_state(main, connector="STOPPED", task=None, tasks=0)
    r = connect.delete(f"/connectors/{main}/offsets")
    assert "reset successfully" in r["message"]
    assert connect.offsets(main)["offsets"] == []
    pg.q(f"INSERT INTO {t} VALUES (6, 'before-resnapshot')")
    connect.resume(main)
    connect.wait_running(main)
    evs = consume_all(_topic(pg, "main", "t"), quiet=6)
    ops = [(payload(v)["after"]["id"], payload(v)["op"]) for _, v in evs if payload(v)["op"] != "u"][9:]
    assert ops == [(i, "r") for i in (1, 2, 3, 4, 5, 6)]                             # 오프셋이 없으니 initial 스냅샷을 다시 한다 (슬롯은 그대로 재사용)


def test_slot_drop_on_stop_removes_slot_but_keeps_publication_on_delete(connect, connectors, pg, t):
    name = connectors.create(_conf(pg, "drop", ["t"], slot__drop__on__stop="true"))
    assert slot_row(pg, f"{pg.schema}_drop") is not None
    connect.remove(name)
    wait_for(lambda: slot_row(pg, f"{pg.schema}_drop") is None, what="slot dropped")
    assert pg.q1("SELECT count(*) FROM pg_publication WHERE pubname = %s", (f"pub_{pg.schema}_drop",)) == 1   # publication 은 남는다 (WAL 을 붙잡진 않으니 무해)


def test_lost_slot_fails_initial_mode_but_when_needed_resnapshots(connect, connectors, pg, t):
    for suffix, mode in (("lost", "initial"), ("need", "when_needed")):
        name = connectors.create(_conf(pg, suffix, ["t"], snapshot__mode=mode))
        topic = _topic(pg, suffix, "t")
        n0 = len(consume_all(topic, quiet=4))
        connect.stop(name)
        connect.wait_state(name, connector="STOPPED", task=None, tasks=0)
        wait_for(lambda: slot_row(pg, f"{pg.schema}_{suffix}")[0] is False, what="slot inactive")
        pg.q("SELECT pg_drop_replication_slot(%s)", (f"{pg.schema}_{suffix}",))      # 운영자가 슬롯을 지웠다 / max_slot_wal_keep_size 로 무효화됐다
        pg.q(f"INSERT INTO {t} VALUES (%s, %s)", (100 if suffix == "lost" else 200, f"while-slot-missing-{suffix}"))
        connect.resume(name)
        if mode == "initial":
            s = connect.wait_state(name, connector="RUNNING", task="FAILED")
            assert "no longer available on the server" in s["tasks"][0]["trace"]  # 새 슬롯을 만들어 봤지만 저장된 오프셋을 서버가 못 주니 조용히 유실하는 대신 실패한다
            assert slot_row(pg, f"{pg.schema}_{suffix}") is None                     # 실패하면서 방금 만든 슬롯은 다시 정리됐다
            assert consume_all(topic, quiet=4)[n0:] == []                            # 100 은 오지 않는다 (운영자가 오프셋을 지우거나 when_needed 로 바꿔야 한다)
        else:
            connect.wait_running(name)
            pg.q(f"INSERT INTO {t} VALUES (201, 'after-new-slot-need')")
            evs = consume_all(topic, quiet=6)[n0:]
            ops = [(payload(v)["after"]["id"], payload(v)["op"]) for _, v in evs]
            assert (200, "r") in ops and ops[-1] == (201, "c") and all(op == "r" for _, op in ops[:-1])   # when_needed: 슬롯이 없으니 스냅샷을 다시 한다
        pg.q(f"DELETE FROM {t} WHERE id >= 100")
        time.sleep(2)
