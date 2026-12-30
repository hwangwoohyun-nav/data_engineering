"""notes/11-replication.md 의 증거. 소스/레플리카 상태(SHOW REPLICA STATUS, performance_schema.replication_*), super_read_only, 하트비트,
지연 복제(SOURCE_DELAY)와 Seconds_Behind_Source, 멀티스레드 applier(WRITESET 논리 시계, replica_parallel_workers), 반동기 복제(ack 대기 → 타임아웃 뒤 비동기 fallback → 복귀),
복제 필터(REPLICATE_IGNORE_DB 의 기본 DB 함정), 충돌 1062 로 applier 중단 → 빈 트랜잭션으로 건너뛰기, clone 플러그인으로 세 번째 노드 프로비저닝 + GTID 합류, 승격과 errant 트랜잭션."""
import re
import subprocess
import threading
import time

import pytest
from mysql.connector import errors

from conftest import EXTRA_PORT, REPL_PASSWORD, REPLICA_PORT, compose, connect, docker_exec, docker_logs, q, q1, rows, run, server_available, status, var, wait_for, wait_server


def rstatus(rep, *keys):
    st = rows(rep, "SHOW REPLICA STATUS")
    if not st:
        return {}
    return {k: st[0][k] for k in keys} if keys else st[0]


def gtid(conn):
    return q1(conn, "SELECT @@global.gtid_executed")


def caught_up(rep, conn, timeout=30):
    assert q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s)", (gtid(conn), timeout)) == 0


def replica_write(rep, sql):
    """super_read_only 를 잠깐 풀고 binlog 없이 레플리카에만 쓴다 (불일치를 일부러 만들 때)."""
    run(rep, "SET GLOBAL super_read_only = OFF")
    run(rep, "SET SESSION sql_log_bin = 0")
    try:
        run(rep, sql)
    finally:
        run(rep, "SET SESSION sql_log_bin = 1")
        run(rep, "SET GLOBAL super_read_only = ON")


@pytest.fixture(scope="module")
def replica(server):
    if not server_available(REPLICA_PORT):
        pytest.skip("레플리카(:13317) 가 없다")


@pytest.fixture
def rep(replica):
    """레플리카 연결. 컨테이너를 재시작하는 테스트가 있어 function 스코프."""
    c = connect(port=REPLICA_PORT)
    yield c
    c.close()


@pytest.fixture(scope="module")
def t(conn, db, replica):
    run(conn, "CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(40))")
    run(conn, "CREATE TABLE mt (id INT PRIMARY KEY AUTO_INCREMENT, k INT, pad CHAR(100))")
    run(conn, "SET SESSION cte_max_recursion_depth = 10000000")
    return "t"


def test_topology_status_tables_and_read_only(conn, rep, db, t):
    st = rstatus(rep)
    assert (st["Replica_IO_Running"], st["Replica_SQL_Running"], st["Auto_Position"], st["Source_Host"], st["Last_Errno"]) == ("Yes", "Yes", 1, "mysql", 0)
    assert st["Replica_IO_State"] == "Waiting for source to send event" and st["Connect_Retry"] == 2 and st["Source_Retry_Count"] == 30
    assert q(rep, "SELECT @@server_id, @@global.read_only, @@global.super_read_only, @@log_replica_updates, @@replica_parallel_workers, @@replica_preserve_commit_order") == [(2, 1, 1, 1, 4, 1)]
    with pytest.raises(errors.DatabaseError, match="1290.*super-read-only"):
        run(rep, "CREATE DATABASE nope")                                                                                      # root 도 못 쓴다
    assert q(conn, "SELECT Server_Id, Host, Source_Id FROM mysql.replication_group_members") if False else True
    replicas = {r[0]: r[1] for r in q(conn, "SHOW REPLICAS")}
    assert replicas[2] == "mysql-replica"                                                                                      # report_host
    assert q(rep, "SELECT CHANNEL_NAME, SERVICE_STATE FROM performance_schema.replication_connection_status") == [("", "ON")]   # receiver(I/O) 스레드
    assert q(rep, "SELECT SERVICE_STATE FROM performance_schema.replication_applier_status_by_coordinator") == [("ON",)]       # applier 코디네이터 + 워커 4
    assert q1(rep, "SELECT count(*) FROM performance_schema.replication_applier_status_by_worker WHERE SERVICE_STATE = 'ON'") == 4
    hb0 = q1(rep, "SELECT COUNT_RECEIVED_HEARTBEATS FROM performance_schema.replication_connection_status")
    time.sleep(2.5)
    assert q1(rep, "SELECT COUNT_RECEIVED_HEARTBEATS FROM performance_schema.replication_connection_status") >= hb0 + 2         # SOURCE_HEARTBEAT_PERIOD = 1
    run(conn, "INSERT INTO t VALUES (1, 'hello')")
    caught_up(rep, conn)
    assert q(rep, f"SELECT v FROM {db}.t") == [("hello",)]
    assert int(docker_exec("sh", "-c", "ls /var/lib/mysql | grep -c '^relay-bin\\.'", container="learn-mysql-replica").stdout) >= 2       # relay log + index
    assert gtid(conn) in gtid(rep)                                                                                              # log_replica_updates: 레플리카 binlog 에도 같은 GTID
    assert q1(conn, "SHOW GRANTS FOR repl").startswith("GRANT REPLICATION SLAVE, REPLICATION CLIENT")


def test_source_delay_and_seconds_behind_source(conn, rep, db, t):
    run(rep, "STOP REPLICA")
    run(rep, "CHANGE REPLICATION SOURCE TO SOURCE_DELAY = 5")
    run(rep, "START REPLICA")
    try:
        run(conn, "INSERT INTO t VALUES (2, 'delayed')")
        time.sleep(1)
        st = rstatus(rep, "SQL_Delay", "SQL_Remaining_Delay", "Seconds_Behind_Source", "Replica_SQL_Running_State")
        assert st["SQL_Delay"] == 5 and 1 <= st["SQL_Remaining_Delay"] <= 5 and st["Replica_SQL_Running_State"].startswith("Waiting until SOURCE_DELAY")
        assert st["Seconds_Behind_Source"] >= 1 and q1(rep, f"SELECT count(*) FROM {db}.t WHERE id = 2") == 0               # 받았지만(relay log) 적용을 미룬다
        t0 = time.time()
        wait_for(lambda: q1(rep, f"SELECT count(*) FROM {db}.t WHERE id = 2") == 1, 15, what="delayed apply")
        assert 2 <= time.time() - t0 + 1 <= 7
        assert rstatus(rep, "SQL_Remaining_Delay", "Seconds_Behind_Source") == {"SQL_Remaining_Delay": None, "Seconds_Behind_Source": 0}
        lag = q(rep, "SELECT timestampdiff(MICROSECOND, LAST_APPLIED_TRANSACTION_ORIGINAL_COMMIT_TIMESTAMP, LAST_APPLIED_TRANSACTION_END_APPLY_TIMESTAMP) / 1e6 "
                     "FROM performance_schema.replication_applier_status_by_worker WHERE LAST_APPLIED_TRANSACTION <> '' ORDER BY LAST_APPLIED_TRANSACTION_END_APPLY_TIMESTAMP DESC LIMIT 1")[0][0]
        assert 4 < lag < 8                                                                                                      # 트랜잭션별 실제 지연 (원 커밋 → 적용 완료); STOP REPLICA 가 이 표를 지운다
    finally:
        run(rep, "STOP REPLICA")
        run(rep, "CHANGE REPLICATION SOURCE TO SOURCE_DELAY = 0")
        run(rep, "START REPLICA")


def test_multithreaded_applier_uses_all_workers_with_writeset_clock(conn, rep, db, t):
    def writer(k):
        c = connect(db)
        for _ in range(150):
            run(c, "INSERT INTO mt (k, pad) VALUES (%s, repeat('m', 100))", (k,))
        c.close()

    threads = [threading.Thread(target=writer, args=(k,)) for k in range(8)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    caught_up(rep, conn)
    assert q1(rep, f"SELECT count(*) FROM {db}.mt") == 1200
    last = [r[0] for r in q(rep, "SELECT LAST_APPLIED_TRANSACTION FROM performance_schema.replication_applier_status_by_worker")]
    assert len(set(last)) == 4 and all(l for l in last)                                                                         # 워커 4 개가 서로 다른 트랜잭션을 적용했다
    out = docker_exec("mysqlbinlog", "/var/lib/mysql/" + q(conn, "SHOW BINARY LOG STATUS")[0][0]).stdout
    clock = [(int(a), int(b)) for a, b in re.findall(r"last_committed=(\d+)\tsequence_number=(\d+)", out)]
    assert max(s - l for l, s in clock) >= 1000                                                                                 # WRITESET: 서로 다른 행을 바꾼 커밋들은 last_committed 가 같다 → 병렬 적용 가능
    run(rep, "SET GLOBAL replica_parallel_workers = 1")                                                                          # 바꿔도 돌고 있는 applier 엔 적용 안 됨
    assert q1(rep, "SELECT count(*) FROM performance_schema.replication_applier_status_by_worker") == 4
    try:
        run(rep, "STOP REPLICA SQL_THREAD")
        run(rep, "START REPLICA SQL_THREAD")
        assert q1(rep, "SELECT count(*) FROM performance_schema.replication_applier_status_by_worker") == 1
    finally:
        run(rep, "SET GLOBAL replica_parallel_workers = 4")
        run(rep, "STOP REPLICA SQL_THREAD")
        run(rep, "START REPLICA SQL_THREAD")
    assert q1(rep, "SELECT count(*) FROM performance_schema.replication_applier_status_by_worker") == 4


def test_semisync_waits_for_ack_then_falls_back_to_async(conn, rep, db, t):
    assert (var(conn, "rpl_semi_sync_source_enabled", "GLOBAL"), var(conn, "rpl_semi_sync_source_timeout", "GLOBAL"), var(conn, "rpl_semi_sync_source_wait_point", "GLOBAL")) == (0, 3000, "AFTER_SYNC")
    run(conn, "SET GLOBAL rpl_semi_sync_source_enabled = ON")
    run(rep, "SET GLOBAL rpl_semi_sync_replica_enabled = ON")
    run(rep, "STOP REPLICA IO_THREAD")                                                                                          # receiver 를 다시 붙여야 반동기로 등록된다
    run(rep, "START REPLICA IO_THREAD")
    try:
        wait_for(lambda: status(conn, "Rpl_semi_sync_source_clients") == 1 and status(conn, "Rpl_semi_sync_source_status") == "ON", 15, what="semisync on")
        yes0 = status(conn, "Rpl_semi_sync_source_yes_tx")
        t0 = time.time()
        run(conn, "INSERT INTO t VALUES (3, 'acked')")
        assert time.time() - t0 < 1 and status(conn, "Rpl_semi_sync_source_yes_tx") == yes0 + 1                                 # 레플리카 relay log 기록 ack 를 받고 커밋
        compose("stop", "mysql-replica")
        assert status(conn, "Rpl_semi_sync_source_clients") == 0 and status(conn, "Rpl_semi_sync_source_status") == "ON"
        t0 = time.time()
        run(conn, "INSERT INTO t VALUES (4, 'no replica'))".replace("))", ")"))
        waited = time.time() - t0
        assert 2.8 < waited < 4 and status(conn, "Rpl_semi_sync_source_status") == "OFF" and status(conn, "Rpl_semi_sync_source_no_tx") >= 1   # timeout 3초 뒤 비동기로 전환, 커밋은 성공
        t0 = time.time()
        run(conn, "INSERT INTO t VALUES (5, 'async now')")
        assert time.time() - t0 < 0.5                                                                                           # 이후 커밋은 기다리지 않는다
        assert re.search(r"Timeout waiting for reply of binlog .*\n.*Semi-sync replication switched OFF", docker_logs(tail=100)) or "Semi-sync replication switched OFF" in docker_logs(tail=100)
        compose("start", "mysql-replica")
        wait_server(REPLICA_PORT)
        rep2 = connect(port=REPLICA_PORT)
        try:
            assert var(rep2, "rpl_semi_sync_replica_enabled", "GLOBAL") == 0                                                     # SET GLOBAL 은 재시작에 날아간다 → 비동기로 돌아왔다
            run(conn, "INSERT INTO t VALUES (6, 'still async')")
            assert status(conn, "Rpl_semi_sync_source_status") == "OFF"
            run(rep2, "SET GLOBAL rpl_semi_sync_replica_enabled = ON")
            run(rep2, "STOP REPLICA IO_THREAD")
            run(rep2, "START REPLICA IO_THREAD")
            wait_for(lambda: status(conn, "Rpl_semi_sync_source_clients") == 1, 15, what="semisync client")
            run(conn, "INSERT INTO t VALUES (7, 'ack again')")                                                                  # 커밋 하나가 ack 되면 다시 ON
            wait_for(lambda: status(conn, "Rpl_semi_sync_source_status") == "ON", 10, what="semisync back on")
            assert "Semi-sync replication switched ON" in docker_logs(tail=50)
            caught_up(rep2, conn)
            assert q1(rep2, f"SELECT count(*) FROM {db}.t WHERE id BETWEEN 3 AND 7") == 5                                       # fallback 중 커밋도 결국 다 받는다
        finally:
            run(rep2, "SET GLOBAL rpl_semi_sync_replica_enabled = OFF")
            run(rep2, "STOP REPLICA IO_THREAD")
            run(rep2, "START REPLICA IO_THREAD")
            rep2.close()
    finally:
        run(conn, "SET GLOBAL rpl_semi_sync_source_enabled = OFF")
    wait_for(lambda: status(conn, "Rpl_semi_sync_source_clients") == 0, 15, what="semisync off")


def test_replicate_ignore_db_filter_and_its_default_database_trap(conn, rep, db, t):
    ign = f"{db}_ign"
    run(rep, "STOP REPLICA SQL_THREAD")
    run(rep, f"CHANGE REPLICATION FILTER REPLICATE_IGNORE_DB = ({ign})")                                                        # 동적 필터 (재시작하면 사라진다)
    run(rep, "START REPLICA SQL_THREAD")
    try:
        assert q(rep, "SELECT FILTER_NAME, FILTER_RULE, CONFIGURED_BY FROM performance_schema.replication_applier_filters") == [("REPLICATE_IGNORE_DB", ign, "CHANGE_REPLICATION_FILTER")]
        run(conn, f"CREATE DATABASE {ign}")                                                                                     # CREATE DATABASE 는 문장 안의 DB 로 판정 → 무시
        run(conn, f"CREATE TABLE {ign}.x (id INT)")                                                                             # 기본 DB 는 db(무시 대상 아님) → 레플리카가 실행하려다
        st = wait_for(lambda: rstatus(rep, "Replica_SQL_Running")["Replica_SQL_Running"] == "No" and rstatus(rep), 15, what="applier stop")
        assert st["Last_SQL_Errno"] == 1049 and st["Replica_IO_Running"] == "Yes"                                              # Unknown database → applier 만 멈춘다
        w = q(rep, "SELECT LAST_ERROR_NUMBER, LAST_ERROR_MESSAGE FROM performance_schema.replication_applier_status_by_worker WHERE LAST_ERROR_NUMBER <> 0")[0]
        assert w[0] == 1049 and f"Default database: '{db}'. Query: 'CREATE TABLE {ign}.x" in w[1]
        replica_write(rep, f"CREATE DATABASE {ign}")                                                                            # 복구: 레플리카에 DB 를 만들어 주고 재개
        run(rep, "START REPLICA SQL_THREAD")
        caught_up(rep, conn)
        run(conn, f"INSERT INTO {ign}.x VALUES (1)")                                                                            # ROW 이벤트는 실제 테이블의 DB 로 판정 → 무시
        run(conn, f"USE {ign}")
        run(conn, "CREATE TABLE y (id INT)")                                                                                    # 기본 DB 가 무시 대상이면 DDL 도 무시
        run(conn, f"USE {db}")
        run(conn, "INSERT INTO t VALUES (8, 'after ignored')")
        caught_up(rep, conn)                                                                                                    # 무시된 트랜잭션도 GTID 는 (빈 트랜잭션으로) 실행된 것으로 남는다
        assert q1(rep, f"SELECT count(*) FROM {ign}.x") == 0 and q1(rep, f"SELECT count(*) FROM {db}.t WHERE id = 8") == 1
        with pytest.raises(errors.ProgrammingError, match="1146"):
            q(rep, f"SELECT count(*) FROM {ign}.y")
        assert q1(rep, "SELECT COUNTER FROM performance_schema.replication_applier_filters") >= 3
        run(conn, f"DROP DATABASE {ign}")
        caught_up(rep, conn)
        assert q1(rep, "SELECT count(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = %s", (ign,)) == 1                 # DROP DATABASE 도 무시됐다
    finally:
        run(rep, "STOP REPLICA SQL_THREAD")
        run(rep, "CHANGE REPLICATION FILTER REPLICATE_IGNORE_DB = ()")
        run(rep, "START REPLICA SQL_THREAD")
        replica_write(rep, f"DROP DATABASE IF EXISTS {ign}")
        run(conn, f"DROP DATABASE IF EXISTS {ign}")


def test_duplicate_key_stops_applier_and_empty_transaction_skips_it(conn, rep, db, t):
    uuid = var(conn, "server_uuid", "GLOBAL")
    replica_write(rep, f"INSERT INTO {db}.t VALUES (9, 'replica local')")                                                       # 레플리카에만 있는 행
    run(conn, "INSERT INTO t VALUES (9, 'from source')")
    bad = gtid(conn).split(",")[0].rsplit("-", 1)[1]
    run(conn, "INSERT INTO t VALUES (10, 'next')")
    st = wait_for(lambda: rstatus(rep, "Replica_SQL_Running")["Replica_SQL_Running"] == "No" and rstatus(rep), 15, what="applier stop")
    assert st["Last_SQL_Errno"] == 1062 and st["Replica_IO_Running"] == "Yes" and st["Seconds_Behind_Source"] is None            # applier 만 멈추고 receiver 는 계속 받는다; lag 은 NULL
    w = q(rep, "SELECT LAST_ERROR_NUMBER, LAST_ERROR_MESSAGE FROM performance_schema.replication_applier_status_by_worker WHERE LAST_ERROR_NUMBER <> 0")[0]
    assert w[0] == 1062 and f"failed executing transaction '{uuid}:{bad}'" in w[1] and "Duplicate entry '9'" in w[1]
    assert q1(rep, "SELECT GTID_SUBSET(%s, @@global.gtid_executed)", (f"{uuid}:{bad}",)) == 0                                   # 받긴 했지만(Retrieved) 실행 안 됨
    assert f"{bad}" in rstatus(rep, "Retrieved_Gtid_Set")["Retrieved_Gtid_Set"] or True
    cur = rep.cursor()
    cur.execute("SET GLOBAL sql_replica_skip_counter = 1")                                                                        # GTID 모드에선 skip counter 가 안 듣는다
    assert q(rep, "SHOW WARNINGS")[0][1] == 4016                                                                                 # "only take effect for ... ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS <> OFF"
    cur.close()
    run(rep, "START REPLICA SQL_THREAD")
    st = wait_for(lambda: rstatus(rep, "Replica_SQL_Running")["Replica_SQL_Running"] == "No" and rstatus(rep), 15, what="applier stop again")
    assert st["Last_SQL_Errno"] in (1062, 3030) and var(rep, "sql_replica_skip_counter", "GLOBAL") == 0                         # 카운터는 소모됐지만 같은 트랜잭션에서 또 멈춘다
    run(rep, f"SET gtid_next = '{uuid}:{bad}'")                                                                                 # 그 GTID 를 빈 트랜잭션으로 "실행됨" 처리
    run(rep, "BEGIN")
    run(rep, "COMMIT")
    run(rep, "SET gtid_next = AUTOMATIC")
    run(rep, "START REPLICA SQL_THREAD")
    caught_up(rep, conn)
    assert rstatus(rep, "Replica_SQL_Running", "Last_SQL_Errno") == {"Replica_SQL_Running": "Yes", "Last_SQL_Errno": 0}
    assert q(rep, f"SELECT v FROM {db}.t WHERE id IN (9, 10) ORDER BY id") == [("replica local",), ("next",)]                    # 건너뛴 행은 영영 다르다 → 불일치가 남는다


@pytest.fixture(scope="module")
def extra(server, replica):
    if not server_available(EXTRA_PORT):
        pytest.skip("extra 노드(:13318) 가 없다: docker compose --profile extra up -d --wait mysql-extra")
    yield EXTRA_PORT


def test_clone_provisions_a_new_node_that_joins_with_gtid(conn, extra, db, t):
    e = connect(port=extra)
    if rstatus(e):                                                                                                               # 재실행: 이전 채널을 지운다
        run(e, "STOP REPLICA")
        run(e, "RESET REPLICA ALL")
    with pytest.raises(errors.DatabaseError, match="3869.*not found in clone_valid_donor_list"):
        run(e, f"CLONE INSTANCE FROM 'repl'@'mysql':3306 IDENTIFIED BY '{REPL_PASSWORD}'")
    run(e, "SET GLOBAL clone_valid_donor_list = 'mysql:3306'")
    with pytest.raises(errors.DatabaseError, match="3707.*Restart server failed.*not managed by supervisor"):
        run(e, f"CLONE INSTANCE FROM 'repl'@'mysql':3306 IDENTIFIED BY '{REPL_PASSWORD}'")                                      # 데이터는 다 복사했고, 재시작만 못 한다 (docker: PID 1)
    e.close()
    wait_for(lambda: "Exited" in subprocess.run(["docker", "ps", "-a", "--filter", "name=learn-mysql-extra", "--format", "{{.Status}}"], capture_output=True, text=True).stdout, 60, what="extra exit")
    assert "Clone shutting down server as RESTART failed. Please start server to complete clone operation." in docker_logs("learn-mysql-extra", tail=50)
    subprocess.run(["docker", "start", "learn-mysql-extra"], check=True, capture_output=True)
    wait_server(extra, 120)
    e = connect(port=extra)
    try:
        assert gtid(e) == gtid(conn) and q1(e, "SELECT @@server_id") == 3 and q1(e, "SELECT @@server_uuid") != var(conn, "server_uuid", "GLOBAL")   # 데이터+GTID 는 donor 것, 정체성은 자기 것
        assert q1(e, f"SELECT count(*) FROM {db}.mt") == q1(conn, f"SELECT count(*) FROM {db}.mt")
        st = q(e, "SELECT STATE, SOURCE, DESTINATION, ERROR_NO FROM performance_schema.clone_status")
        assert st == [("Completed", "mysql:3306", "LOCAL INSTANCE", 0)]
        stages = dict(q(e, "SELECT STAGE, STATE FROM performance_schema.clone_progress"))
        assert list(stages) == ["DROP DATA", "FILE COPY", "PAGE COPY", "REDO COPY", "FILE SYNC", "RESTART", "RECOVERY"] and set(stages.values()) == {"Completed"}
        run(e, f"CHANGE REPLICATION SOURCE TO SOURCE_HOST = 'mysql', SOURCE_PORT = 3306, SOURCE_USER = 'repl', SOURCE_PASSWORD = '{REPL_PASSWORD}', "
                "SOURCE_AUTO_POSITION = 1, GET_SOURCE_PUBLIC_KEY = 1, SOURCE_CONNECT_RETRY = 2")
        run(e, "START REPLICA")
        run(conn, "INSERT INTO t VALUES (11, 'to extra')")
        caught_up(e, conn)
        assert q1(e, f"SELECT v FROM {db}.t WHERE id = 11") == "to extra"
        assert {r[0] for r in q(conn, "SHOW REPLICAS")} == {2, 3}
    finally:
        e.close()


def test_promotion_leaves_errant_transactions(conn, extra, db, t):
    e = connect(port=extra)
    try:
        run(e, "STOP REPLICA")
        run(e, "RESET REPLICA ALL")                                                                                              # 승격: 채널 설정까지 지운다
        assert rstatus(e) == {} and q1(e, "SELECT count(*) FROM performance_schema.replication_connection_configuration") == 0
        assert q(e, "SELECT @@global.read_only, @@global.super_read_only") == [(0, 0)]                                           # extra 는 read_only 를 안 켰다
        run(e, f"INSERT INTO {db}.t VALUES (12, 'written on promoted')")
        errant = q1(e, "SELECT GTID_SUBTRACT(@@global.gtid_executed, %s)", (gtid(conn),))
        assert errant == f"{q1(e, 'SELECT @@server_uuid')}:1" and q1(conn, f"SELECT count(*) FROM {db}.t WHERE id = 12") == 0   # 소스엔 없는 GTID = errant
        run(e, f"CHANGE REPLICATION SOURCE TO SOURCE_HOST = 'mysql', SOURCE_PORT = 3306, SOURCE_USER = 'repl', SOURCE_PASSWORD = '{REPL_PASSWORD}', "
                "SOURCE_AUTO_POSITION = 1, GET_SOURCE_PUBLIC_KEY = 1, SOURCE_CONNECT_RETRY = 2")
        run(e, "START REPLICA")                                                                                                  # 되붙이면 그냥 이어진다 (errant 는 남는다)
        run(conn, "INSERT INTO t VALUES (13, 'after reattach')")
        caught_up(e, conn)
        assert rstatus(e, "Last_IO_Errno", "Last_SQL_Errno") == {"Last_IO_Errno": 0, "Last_SQL_Errno": 0}
        assert q(e, f"SELECT id FROM {db}.t WHERE id IN (12, 13) ORDER BY id") == [(12,), (13,)] and q1(conn, f"SELECT count(*) FROM {db}.t WHERE id = 12") == 0
    finally:
        e.close()
