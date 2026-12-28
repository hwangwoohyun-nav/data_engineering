"""notes/01-connect-model.md 의 증거. 커넥터(설정·분배) 와 태스크(실제 I/O) 의 생명주기를 REST 로 관찰한다.

모듈 공용: 원천 PG 스키마 하나, 테이블 t1. 커넥터는 PostgresConnector 하나를 만들어 pause/stop/resume/restart/update/delete 를 차례로 건다.
"""
import time

import pytest

from conftest import ConnectError, consume, events, pg_connector, topics, wait_for, wait_topic

PG_CLASS = "io.debezium.connector.postgresql.PostgresConnector"


@pytest.fixture(scope="module")
def t1(pg):
    pg.q(f"CREATE TABLE {pg.table('t1')} (id int PRIMARY KEY, v text)")
    pg.q(f"INSERT INTO {pg.table('t1')} VALUES (1, 'a')")
    return pg.table("t1")


@pytest.fixture(scope="module")
def name(connect, connectors, pg, t1):
    """tasks.max=3 을 줘도 PG 커넥터는 태스크를 하나만 만든다."""
    return connectors.create(pg_connector(pg, tables=["t1"], tasks__max="3"))


def test_create_returns_connector_and_status_shows_one_running_task(connect, name, pg):
    info = connect.get(f"/connectors/{name}")
    assert info["type"] == "source"
    assert info["config"]["connector.class"] == PG_CLASS
    assert info["config"]["tasks.max"] == "3"
    assert info["tasks"] == [{"connector": name, "task": 0}]        # 커넥터가 결정: WAL 스트림은 하나이므로 태스크 1개

    status = connect.status(name)
    assert status["connector"]["state"] == "RUNNING"
    assert [t["state"] for t in status["tasks"]] == ["RUNNING"]
    assert status["connector"]["worker_id"].endswith(":8083")       # 어느 워커에 배치됐는지
    assert status["tasks"][0]["worker_id"] == status["connector"]["worker_id"]

    expanded = connect.get("/connectors?expand=status&expand=info")
    assert expanded[name]["status"]["connector"]["state"] == "RUNNING"
    assert expanded[name]["info"]["type"] == "source"


def test_duplicate_name_is_409_and_unknown_class_is_400(connect, name, pg):
    with pytest.raises(ConnectError) as e:
        connect.create(name, pg_connector(pg, tables=["t1"]))
    assert e.value.status == 409 and "already exists" in e.value.message
    with pytest.raises(ConnectError) as e:
        connect.create("learn-01-bad", {"connector.class": "com.example.Nope", "tasks.max": "1"})
    assert e.value.status == 400 and "Failed to find any class that implements Connector" in e.value.message
    assert "learn-01-bad" not in connect.connectors()


def test_validate_reports_missing_required_fields_without_creating(connect, pg):
    conf = pg_connector(pg, tables=["t1"])
    del conf["database.hostname"]
    conf["connector.class"] = PG_CLASS
    r = connect.put(f"/connector-plugins/{PG_CLASS}/config/validate", conf)
    assert r["error_count"] >= 1
    errs = {c["value"]["name"]: c["value"]["errors"] for c in r["configs"] if c["value"]["errors"]}
    assert any("required" in m.lower() for m in errs["database.hostname"])
    assert "database.password" in {c["definition"]["name"] for c in r["configs"]}
    pw = next(c for c in r["configs"] if c["definition"]["name"] == "database.password")
    assert pw["definition"]["type"] == "PASSWORD" and pw["value"]["value"] is None       # validate 응답에선 PASSWORD 타입 값이 null 로 가려진다
    assert len([n for n in connect.connectors() if n.startswith("learn-01")]) == 1       # validate 는 만들지 않는다


def test_connector_config_endpoint_returns_password_in_plain_text(connect, name):
    from conftest import PG_PASSWORD
    assert connect.config(name)["database.password"] == PG_PASSWORD        # 반면 GET /config 는 설정을 그대로 돌려준다 → 운영에선 config provider(${file:...}) 를 쓴다
    assert connect.get(f"/connectors/{name}")["config"]["database.password"] == PG_PASSWORD


def test_connector_creates_topic_itself_and_reports_active_topics(connect, name, pg, t1):
    topic = f"{pg.schema}.{pg.schema}.t1"
    wait_topic(topic)                                                   # 브로커 auto.create 는 꺼져 있다: topic.creation.default.* 로 커넥터가 만들었다
    md = __import__("conftest").admin().list_topics(topic=topic, timeout=10).topics[topic]
    assert len(md.partitions) == 1
    (k, v), = events(topic, 1)
    assert v["op"] == "r" and v["after"] == {"id": 1, "v": "a"}        # 초기 스냅샷 1행
    active = wait_for(lambda: connect.get(f"/connectors/{name}/topics")[name]["topics"], what="active topics")
    assert active == [topic]                                            # 커넥터가 실제로 쓴 토픽 목록 (KIP-558)
    connect.put(f"/connectors/{name}/topics/reset")                     # 리셋은 status 토픽에 tombstone 을 쓰는 비동기 작업
    wait_for(lambda: connect.get(f"/connectors/{name}/topics")[name]["topics"] == [], timeout=15, what="topics reset")   # 다시 쓸 때까지 비어 있다


def test_pause_keeps_task_assigned_but_stops_polling(connect, name, pg, t1):
    topic = f"{pg.schema}.{pg.schema}.t1"
    connect.pause(name)
    s = connect.wait_state(name, connector="PAUSED", task="PAUSED")
    assert len(s["tasks"]) == 1                                          # 태스크는 그대로 배치돼 있다 (상태만 PAUSED)
    assert pg.q1("SELECT active FROM pg_replication_slots WHERE slot_name = %s", (pg.schema,)) is True   # DB 연결/슬롯도 유지
    pg.q(f"INSERT INTO {t1} VALUES (2, 'b')")
    time.sleep(5)
    assert len(consume(topic, 1)) == 1                                   # 멈춘 동안엔 새 레코드가 안 나온다
    with pytest.raises(AssertionError):
        consume(topic, 2, timeout=5)
    connect.resume(name)
    connect.wait_running(name)
    assert events(topic, 2)[1][1]["op"] == "c"                           # 재개하면 WAL 에 쌓여 있던 변경이 나온다


def test_stop_releases_tasks_and_slot_becomes_inactive(connect, name, pg, t1):
    topic = f"{pg.schema}.{pg.schema}.t1"
    connect.stop(name)
    s = connect.wait_state(name, connector="STOPPED", task=None, tasks=0)
    assert s["tasks"] == []                                              # STOPPED: 태스크 자체가 없어진다 (KIP-875)
    wait_for(lambda: pg.q1("SELECT NOT active FROM pg_replication_slots WHERE slot_name = %s", (pg.schema,)), what="slot inactive")
    assert pg.q1("SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", (pg.schema,)) == 1   # 슬롯은 남아 WAL 을 붙잡는다
    pg.q(f"INSERT INTO {t1} VALUES (3, 'c')")
    connect.resume(name)
    connect.wait_running(name)
    assert [v["after"]["id"] for _, v in events(topic, 3)] == [1, 2, 3]  # 스냅샷 없이 이어서 받는다 (오프셋은 05장)


def test_restart_and_config_update_keep_connector_running(connect, name, pg):
    r = connect.restart(name, include_tasks=True)
    assert r["connector"]["state"] in ("RESTARTING", "RUNNING")          # 202 Accepted + 현재 상태 스냅샷
    connect.wait_running(name)
    conf = connect.config(name)
    conf["tasks.max"] = "1"
    updated = connect.update(name, conf)                                 # PUT /config: 없으면 생성, 있으면 교체 (= 커넥터 재시작)
    assert updated["config"]["tasks.max"] == "1"
    connect.wait_running(name)
    assert connect.config(name)["tasks.max"] == "1"


def test_delete_leaves_topic_and_slot_behind(connect, connectors, name, pg):
    topic = f"{pg.schema}.{pg.schema}.t1"
    connect.remove(name)
    wait_for(lambda: name not in connect.connectors(), what="deleted")

    def status_gone():
        try:
            connect.status(name)                                         # 목록에서 빠진 직후엔 status 가 잠깐 더 남아 있다 (status 토픽 반영 지연)
            return False
        except ConnectError as e:
            return e.status == 404
    wait_for(status_gone, timeout=15, what="status 404")
    assert topic in topics()                                             # 데이터 토픽은 그대로
    wait_for(lambda: pg.q1("SELECT NOT active FROM pg_replication_slots WHERE slot_name = %s", (pg.schema,)), what="slot inactive")
    assert pg.q1("SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", (pg.schema,)) == 1   # 슬롯도 남는다 (slot.drop.on.stop=false 기본)
    assert pg.q1("SELECT count(*) FROM pg_publication WHERE pubname = %s", (f"pub_{pg.schema}",)) == 1
