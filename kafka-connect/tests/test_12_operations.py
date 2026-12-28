"""notes/12-operations.md 의 증거. 다중 워커 분배와 리밸런스, Connect/Debezium JMX 메트릭(Jolokia), 동적 로그 레벨, 복제 지연 관측, 상태 API.

모듈 공용: 두 번째 워커(--profile scale, :18084/:18779). 커넥터 4개(테이블 t1~t4) 를 두 워커에 나눠 돌린다.
"""
import time

import pytest
import requests

import conftest
from conftest import CONNECT2_URL, JOLOKIA_URL, Connect, connect_available, consume, events, pg_connector, wait_for

JOLOKIA = {1: JOLOKIA_URL, 2: JOLOKIA_URL.replace("18778", "18779")}


def jmx(worker, mbean, attribute=None):
    body = {"type": "read", "mbean": mbean}
    if attribute:
        body["attribute"] = attribute
    r = requests.post(JOLOKIA[worker] + "/", json=body, timeout=30).json()
    if r.get("status") != 200:
        return None
    return r["value"]


def jmx_search(worker, pattern):
    r = requests.post(JOLOKIA[worker] + "/", json={"type": "search", "mbean": pattern}, timeout=30).json()
    return r.get("value", [])


def _conf(pg, i):
    tag = f"{pg.schema}_c{i}"
    return pg_connector(pg, tables=[f"t{i}"], prefix=tag, slot=tag, publication=f"pub_{tag}")


def workers_of(connect, names):
    return {n: connect.status(n)["tasks"][0]["worker_id"] for n in names}


@pytest.fixture(scope="module")
def two(connect):
    if not connect_available(CONNECT2_URL):
        pytest.skip(f"두 번째 워커가 {CONNECT2_URL} 에 없다: docker compose --profile scale up -d connect-2")
    c2 = Connect(CONNECT2_URL)
    assert c2.get("/")["kafka_cluster_id"] == connect.get("/")["kafka_cluster_id"]
    return c2


@pytest.fixture(scope="module")
def four(connectors, connect, pg, two):
    for i in range(1, 5):
        pg.q(f"CREATE TABLE {pg.table(f't{i}')} (id int PRIMARY KEY, v text)")
        pg.q(f"INSERT INTO {pg.table(f't{i}')} VALUES (1, 'one')")
    names = [connectors.create(_conf(pg, i)) for i in range(1, 5)]
    return names


def test_tasks_are_spread_over_workers_and_any_worker_answers(connect, two, four):
    w = wait_for(lambda: (lambda d: d if len(set(d.values())) == 2 else None)(workers_of(connect, four)), timeout=60, what="두 워커에 분배")
    assert all(v.endswith(":8083") for v in w.values())                                                # worker_id = <컨테이너 IP>:8083 (REST advertised)
    assert connect.status(four[0]) == two.status(four[0])                                              # 어느 워커의 REST 에 물어도 같은 답 (리더로 포워딩/공유 상태 토픽)
    assert set(two.connectors()) >= set(four)
    counts = [jmx(i, "kafka.connect:type=connect-worker-metrics", "task-count") for i in (1, 2)]
    assert sum(counts) >= 4 and all(c >= 1 for c in counts)                                            # 워커별 task-count 메트릭
    rb = jmx(1, "kafka.connect:type=connect-worker-rebalance-metrics")
    assert rb["completed-rebalances-total"] > 0 and rb["leader-name"].startswith("http://") and rb["connect-protocol"] == "SESSIONED"   # leader-name 은 리더의 REST URL, 프로토콜은 incremental cooperative(sessioned)
    assert "epoch" in rb


def test_stopping_a_worker_moves_its_tasks_within_scheduled_rebalance_delay(connect, two, four, pg):
    before = workers_of(connect, four)
    w2 = two.get("/").get("kafka_cluster_id") and [v for v in before.values() if v != before[four[0]]]
    moved = [n for n, v in before.items() if v == conftest.docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", "learn-kc-connect-2").strip() + ":8083"]
    assert moved                                                                                       # 워커 2 가 맡은 커넥터가 있다
    t0 = time.monotonic()
    conftest.docker("stop", "-t", "5", "learn-kc-connect-2")
    try:
        wait_for(lambda: len(set(workers_of(connect, four).values())) == 1, timeout=90, what="한 워커로 재배치")
        took = time.monotonic() - t0
        assert took < 60                                                                               # scheduled.rebalance.max.delay.ms=10000 (기본 5분!) 안에 재배치
        for n in moved:                                                                                # 옮겨 간 커넥터도 이어서 스트리밍 (오프셋/슬롯은 공유)
            i = four.index(n) + 1
            pg.q(f"INSERT INTO {pg.table(f't{i}')} VALUES (2, 'after-move')")
            assert events(f"{pg.schema}_c{i}.{pg.schema}.t{i}", 2)[-1][1]["after"]["id"] == 2
    finally:
        conftest.docker("start", "learn-kc-connect-2")
        wait_for(lambda: connect_available(CONNECT2_URL), timeout=120, what="worker 2 back")
    wait_for(lambda: len(set(workers_of(connect, four).values())) == 2, timeout=120, what="다시 두 워커로")   # 돌아오면 incremental cooperative 리밸런스로 일부가 넘어간다


def test_debezium_and_connect_task_metrics_via_jmx(connect, four, pg):
    name = four[0]
    prefix = f"{pg.schema}_c1"
    ip = connect.status(name)["tasks"][0]["worker_id"].split(":")[0]
    worker = 1 if conftest.docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", "learn-kc-connect").strip() == ip else 2
    streaming = f"debezium.postgres:type=connector-metrics,context=streaming,server={prefix}"
    snap = f"debezium.postgres:type=connector-metrics,context=snapshot,server={prefix}"
    sm = jmx(worker, snap)
    assert sm["SnapshotRunning"] is False and sm["SnapshotPaused"] is False
    assert sm["SnapshotCompleted"] in (True, False)                                                     # 이 태스크 인스턴스가 스냅샷을 했으면 True; 앞 테스트에서 다른 워커로 옮겨 재시작됐으면 False(건너뜀) — 메트릭은 JVM 안 태스크 인스턴스의 것
    assert sm["TotalTableCount"] == (1 if sm["SnapshotCompleted"] else 0)
    assert list(sm["CapturedTables"]) == ([f"{pg.schema}.t1"] if sm["SnapshotCompleted"] else [])   # 스냅샷을 건너뛴 인스턴스는 snapshot 컨텍스트가 비어 있다 (streaming 쪽 CapturedTables 는 찬다)
    pg.q(f"INSERT INTO {pg.table('t1')} VALUES (10, 'metric')")
    consume(f"{prefix}.{pg.schema}.t1", 2)
    m = wait_for(lambda: (lambda v: v if v and v["TotalNumberOfEventsSeen"] >= 1 else None)(jmx(worker, streaming)), timeout=30, what="streaming metrics")
    assert m["Connected"] is True
    assert m["NumberOfCommittedTransactions"] >= 1 and m["TotalNumberOfEventsSeen"] >= 1
    assert m["QueueTotalCapacity"] == 8192 and m["QueueRemainingCapacity"] <= 8192                     # max.queue.size 기본
    assert 0 <= m["MilliSecondsBehindSource"] < 60_000                                                 # 소스 커밋 시각 - 처리 시각
    assert list(m["CapturedTables"]) == [f"{pg.schema}.t1"]
    assert m["MilliSecondsSinceLastEvent"] >= 0 and m["LastEvent"]
    st = jmx(worker, f"kafka.connect:type=connector-task-metrics,connector={name},task=0")
    assert st["status"] == "running"
    src = jmx(worker, f"kafka.connect:type=source-task-metrics,connector={name},task=0")
    assert src["source-record-poll-total"] >= 1 and src["source-record-write-total"] >= 1                # 커넥터가 넘긴 수 / Kafka 에 쓴 수 (SMT 필터링 차이). 앞 테스트에서 태스크가 옮겨졌으면 카운터는 새 인스턴스 것
    assert src["source-record-active-count"] >= 0                                                       # 아직 커밋 안 된 레코드 수
    assert jmx(worker, f"kafka.connect:type=connector-metrics,connector={name}")["status"] == "running"
    other = 2 if worker == 1 else 1
    assert jmx(other, streaming) is None                                                                # 메트릭은 태스크를 도는 워커의 JVM 에만 있다

    connect.stop(name)
    connect.wait_state(name, connector="STOPPED", task=None, tasks=0)                                   # restart 는 202 비동기라 옛 인스턴스를 읽을 수 있다 → stop/resume 으로 확실히 새 인스턴스
    assert jmx(worker, snap) is None                                                                    # 태스크가 없으면 MBean 도 없다
    connect.resume(name)
    connect.wait_running(name)
    worker = 1 if conftest.docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", "learn-kc-connect").strip() == connect.status(name)["tasks"][0]["worker_id"].split(":")[0] else 2
    sm2 = wait_for(lambda: jmx(worker, snap), timeout=30, what="snapshot mbean after restart")
    assert sm2["SnapshotCompleted"] is False and sm2["TotalTableCount"] == 0 and list(sm2["CapturedTables"]) == []   # 재시작한 태스크는 오프셋이 있어 스냅샷을 건너뛰었다 → 스냅샷 메트릭은 초기화


def test_dynamic_log_level_cluster_scope(connect, two):
    logger = "io.debezium.connector.postgresql"
    from conftest import ConnectError
    try:
        before = connect.get(f"/admin/loggers/{logger}")["level"]                                       # 이전 실행이 한 번이라도 PUT 했으면 남아 있다 (INFO 로 되돌려도 목록에 남는다)
    except ConnectError as e:
        assert e.status == 404                                                                          # 명시적으로 레벨을 준 적 없는 로거는 목록에 없다 (부모 레벨 상속)
        before = None
    assert before in (None, "INFO")
    assert any(k.startswith("io.debezium") for k in connect.get("/admin/loggers"))                      # 하지만 PUT 하면 그 이름으로 만들어진다
    r = connect.put(f"/admin/loggers/{logger}?scope=cluster", {"level": "DEBUG"})
    assert r is None                                                                                    # scope=cluster 는 204 (워커들이 config 토픽으로 전파받는다)
    try:
        wait_for(lambda: two.get(f"/admin/loggers/{logger}")["level"] == "DEBUG", timeout=30, what="worker 2 DEBUG")   # 두 번째 워커에도
        g = connect.get(f"/admin/loggers/{logger}")
        assert g["level"] == "DEBUG" and "last_modified" in g and g["last_modified"] is not None
        r = connect.put(f"/admin/loggers/{logger}", {"level": "TRACE"})                                 # 기본 scope=worker 는 그 워커만, 바뀐 로거 목록 200
        assert isinstance(r, list) and logger in r
        assert two.get(f"/admin/loggers/{logger}")["level"] == "DEBUG"
    finally:
        connect.put(f"/admin/loggers/{logger}?scope=cluster", {"level": "INFO"})
        wait_for(lambda: two.get(f"/admin/loggers/{logger}")["level"] == "INFO" and connect.get(f"/admin/loggers/{logger}")["level"] == "INFO", timeout=30, what="INFO 복원")


def test_replication_lag_from_postgres_side(connect, four, pg):
    prefix = f"{pg.schema}_c1"
    row = wait_for(lambda: (pg.q("SELECT state, sent_lsn::text, write_lsn::text, flush_lsn::text, replay_lsn::text, write_lag, flush_lag, replay_lag FROM pg_stat_replication WHERE application_name = 'Debezium Streaming' AND pid = (SELECT active_pid FROM pg_replication_slots WHERE slot_name = %s)", (prefix,)) or [None])[0], timeout=30, what="walsender row")
    assert row[0] == "streaming"
    lag_bytes = pg.q1("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = %s", (prefix,))
    assert lag_bytes < 50_000_000                                                                       # 운영 지표 1: 슬롯이 붙잡은 WAL 바이트
    pending = pg.q("SELECT slot_name, active, wal_status, safe_wal_size FROM pg_replication_slots WHERE slot_name LIKE %s", (f"{pg.schema}%",))
    assert all(p[1] is True and p[2] == "reserved" and p[3] is not None for p in pending)              # 운영 지표 2: wal_status/safe_wal_size (max_slot_wal_keep_size 까지 남은 여유)
    assert pg.q1("SELECT count(*) FROM pg_replication_slots") <= pg.q1("SELECT current_setting('max_replication_slots')::int")   # 운영 지표 3: 슬롯 수 vs 상한 (11장 사고)


def test_status_api_shapes(connect, four):
    name = four[0]
    all_ = connect.get("/connectors?expand=status&expand=info")
    assert set(all_[name]) == {"status", "info"} and all_[name]["status"]["connector"]["state"] == "RUNNING"
    assert all_[name]["info"]["type"] == "source" and all_[name]["info"]["config"]["connector.class"].endswith("PostgresConnector")
    t = connect.get(f"/connectors/{name}/tasks/0/status")
    assert t["state"] == "RUNNING" and t["id"] == 0 and t["worker_id"].endswith(":8083")
    h = requests.get(conftest.CONNECT_URL + "/health", timeout=10)
    assert h.status_code == 200 and h.json()["status"] == "healthy"                                     # KIP-1017 (3.9+) 워커 헬스
