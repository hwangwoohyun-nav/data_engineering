"""notes/11-streaming-replication.md 의 증거. standby 의 복구 상태/스트리밍, 읽기 전용, 복제 지연, 물리 슬롯의 WAL 보존, 복구 충돌과 hot_standby_feedback, 지연 적용, 동기 커밋 대기, 승격(timeline) 과 재생성을 확인한다."""
import threading
import time

import psycopg
import pytest

from conftest import (STANDBY_CONTAINER, STANDBY_PORT, compose, connect, docker_exec, docker_logs, psql, q, q1, recreate_standby, rows, run,
                      server_available, wait_for, wait_server)


@pytest.fixture(scope="module", autouse=True)
def standby_up(server):
    if not server_available(STANDBY_PORT):
        pytest.skip(f"standby 가 :{STANDBY_PORT} 에 없다: docker compose up -d --wait postgres-standby")


@pytest.fixture(scope="module")
def standby_db(db, standby_up):
    """DB 생성이 standby 에 replay 될 때까지 기다린다."""
    wait_for(lambda: server_available(STANDBY_PORT, db), timeout=60, what="database replayed on standby")
    return db


@pytest.fixture
def sb(standby_db):
    """standby 의 모듈 DB 에 붙은 autocommit 연결. standby 를 껐다 켜는 테스트가 있어 함수 스코프로 매번 새로 연다."""
    c = connect(standby_db, port=STANDBY_PORT)
    yield c
    c.close()


def primary_lsn(conn):
    return q1(conn, "SELECT pg_current_wal_lsn()")


def wait_replayed(conn, sb, timeout=60):
    lsn = primary_lsn(conn)
    wait_for(lambda: q1(sb, "SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (lsn,)), timeout=timeout, what=f"standby replay >= {lsn}")


def standby_setting(name, value):
    """standby 의 sighup 설정을 바꾸고 reload 한다."""
    psql(f"ALTER SYSTEM SET {name} = '{value}'", container=STANDBY_CONTAINER)
    psql("SELECT pg_reload_conf()", container=STANDBY_CONTAINER)


def standby_reset(name):
    psql(f"ALTER SYSTEM RESET {name}", container=STANDBY_CONTAINER)
    psql("SELECT pg_reload_conf()", container=STANDBY_CONTAINER)


def wait_streaming(admin, timeout=120):
    wait_for(lambda: q(admin, "SELECT 1 FROM pg_stat_replication WHERE state = 'streaming'"), timeout=timeout, what="walsender streaming")


# ---- 상태 ----

def test_standby_is_in_recovery_and_streaming(admin, sb):
    assert q1(sb, "SELECT pg_is_in_recovery()") is True and q1(admin, "SELECT pg_is_in_recovery()") is False
    assert docker_exec("test", "-f", "/var/lib/postgresql/19/docker/standby.signal", container=STANDBY_CONTAINER).returncode == 0   # 이 파일이 있으면 standby 로 기동
    auto = docker_exec("cat", "/var/lib/postgresql/19/docker/postgresql.auto.conf", container=STANDBY_CONTAINER).stdout
    assert "primary_conninfo = 'user=replicator" in auto and "primary_slot_name = 'standby1'" in auto                     # pg_basebackup -R 이 써 준 것
    assert docker_exec("test", "-f", "/var/lib/postgresql/19/docker/backup_manifest", container=STANDBY_CONTAINER).returncode == 0
    r = rows(sb, "SELECT status, slot_name, sender_host, conninfo FROM pg_stat_wal_receiver")[0]
    assert r["status"] == "streaming" and r["slot_name"] == "standby1" and r["sender_host"] == "postgres" and "password=********" in r["conninfo"]
    p = rows(admin, "SELECT application_name, state, sync_state, client_addr IS NOT NULL AS has_addr, backend_xmin FROM pg_stat_replication")
    assert len(p) == 1 and p[0]["application_name"] == "walreceiver" and p[0]["state"] == "streaming" and p[0]["sync_state"] == "async"   # 기본은 비동기
    assert p[0]["backend_xmin"] is None and q1(admin, "SELECT xmin FROM pg_replication_slots WHERE slot_name = 'standby1'") is None   # hot_standby_feedback off
    s = rows(admin, "SELECT slot_type, active, wal_status, restart_lsn IS NOT NULL AS has_lsn FROM pg_replication_slots WHERE slot_name = 'standby1'")[0]
    assert s == {"slot_type": "physical", "active": True, "wal_status": "reserved", "has_lsn": True}
    assert q1(admin, "SELECT system_identifier FROM pg_control_system()") == q1(sb, "SELECT system_identifier FROM pg_control_system()")   # 같은 클러스터의 복사본
    assert q1(admin, "SELECT timeline_id FROM pg_control_checkpoint()") == q1(sb, "SELECT timeline_id FROM pg_control_checkpoint()") == 1
    assert q(admin, "SELECT rolreplication FROM pg_roles WHERE rolname = 'replicator'") == [(True,)]
    assert q(admin, "SELECT auth_method FROM pg_hba_file_rules WHERE database = '{replication}' AND address = 'all'") == [("scram-sha-256",)]   # replication 은 pg_hba 의 별도 '데이터베이스'
    for name in ("max_prepared_transactions", "max_worker_processes", "max_connections", "max_locks_per_transaction"):
        assert int(q1(sb, f"SHOW {name}")) >= int(q1(admin, f"SHOW {name}"))                                               # standby 설정은 primary 이상이어야 복구를 받아 준다


def test_replication_connection_requires_replication_role(db, admin):
    with connect(db, replication="database") as c:                                                                      # superuser 는 walsender 를 열 수 있다
        sysid, tli, xlogpos, dbname = q(c, "IDENTIFY_SYSTEM")[0]
        assert sysid == str(q1(admin, "SELECT system_identifier FROM pg_control_system()")) and tli == 1 and dbname == db
        assert q(admin, "SELECT state FROM pg_stat_replication ORDER BY 1") == [("startup",), ("streaming",)]              # 복제 연결은 walsender 로 바로 보인다 (START_REPLICATION 전엔 startup)
    run(admin, "CREATE ROLE norepl LOGIN PASSWORD 'x'")
    try:
        with pytest.raises(psycopg.OperationalError, match="permission denied to start WAL sender"):
            connect(db, user="norepl", password="x", replication="database")
    finally:
        run(admin, "DROP ROLE norepl")


# ---- 복제와 읽기 ----

def test_writes_replicate_and_standby_rejects_writes(conn, sb):
    run(conn, "CREATE TABLE t11 (id int PRIMARY KEY, v text)")
    run(conn, "INSERT INTO t11 SELECT i, 'v' || i FROM generate_series(1, 1000) i")
    wait_replayed(conn, sb)
    assert q1(sb, "SELECT count(*) FROM t11") == 1000
    assert (q1(sb, "SELECT now() - pg_last_xact_replay_timestamp()")).total_seconds() < 5
    lag = rows(conn, "SELECT pg_wal_lsn_diff(sent_lsn, replay_lsn) AS bytes, write_lag, flush_lag, replay_lag FROM pg_stat_replication")[0]
    assert lag["bytes"] == 0                                                                                                # 따라잡은 상태: sent = replay
    for sql, err in (("INSERT INTO t11 VALUES (0, 'x')", "cannot execute INSERT in a read-only transaction"),
                     ("CREATE TABLE t11b (id int)", "cannot execute CREATE TABLE in a read-only transaction"),
                     ("CREATE TEMP TABLE tmp11 (id int)", "cannot execute CREATE TABLE in a read-only transaction"),
                     ("SELECT nextval('t11_id_seq')", None),
                     ("VACUUM t11", "cannot execute VACUUM during recovery"),
                     ("SELECT pg_current_xact_id()", "cannot execute pg_current_xact_id() during recovery")):
        with pytest.raises(psycopg.Error) as e:
            run(sb, sql)
        if err:
            assert err in str(e.value) and e.value.sqlstate in ("25006", "25006")
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="cannot set transaction read-write mode during recovery"):
        run(sb, "BEGIN READ WRITE")                                                                                        # 0A000
    run(sb, "ROLLBACK")
    assert q1(sb, "SHOW transaction_read_only") == "on"
    assert q1(sb, "SELECT pg_current_snapshot()") is not None                                                              # 읽기 스냅샷/pg_current_snapshot 은 된다
    assert q1(sb, "SELECT pg_backend_pid() <> 0")


def test_recovery_min_apply_delay(conn, sb):
    standby_setting("recovery_min_apply_delay", "3s")
    try:
        run(conn, "INSERT INTO t11 VALUES (1001, 'delayed')")
        t0 = time.monotonic()
        assert q1(sb, "SELECT count(*) FROM t11 WHERE id = 1001") == 0
        wait_for(lambda: q1(sb, "SELECT count(*) FROM t11 WHERE id = 1001") == 1, timeout=30, interval=0.2, what="delayed replay")
        assert 2.5 < time.monotonic() - t0 < 15                                                                             # 커밋 시각 + 3초 뒤에 적용 (실수 복구용 지연 standby)
        assert q1(sb, "SELECT pg_last_wal_receive_lsn() >= pg_last_wal_replay_lsn()")                                        # 받기(receive) 는 먼저, 적용(replay) 만 늦춘다
    finally:
        standby_reset("recovery_min_apply_delay")
    wait_replayed(conn, sb)


# ---- 슬롯과 WAL 보존 ----

def test_physical_slot_retains_wal_while_standby_is_down(admin, conn, sb):
    nwal_before = q1(admin, "SELECT count(*) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'")
    compose("stop", "postgres-standby")
    try:
        wait_for(lambda: not server_available(STANDBY_PORT), timeout=30, what="standby down")
        wait_for(lambda: q(admin, "SELECT 1 FROM pg_replication_slots WHERE slot_name = 'standby1' AND NOT active"), timeout=30, what="slot inactive")
        before = rows(admin, "SELECT restart_lsn, safe_wal_size FROM pg_replication_slots WHERE slot_name = 'standby1'")[0]
        run(conn, "CREATE TABLE wal11 AS SELECT i, repeat('w', 200) pad FROM generate_series(1, 300000) i")                    # ≈ 70MB 의 WAL
        run(conn, "DROP TABLE wal11")
        run(admin, "CHECKPOINT")
        run(admin, "CHECKPOINT")                                                                                                # 두 번째 체크포인트가 지난 세그먼트를 정리(재활용) 하려 시도한다
        after = rows(admin, "SELECT restart_lsn, safe_wal_size, wal_status, active FROM pg_replication_slots WHERE slot_name = 'standby1'")[0]
        assert after["restart_lsn"] == before["restart_lsn"] and after["active"] is False and after["wal_status"] == "reserved"   # standby 가 없으니 restart_lsn 이 멈춘다
        assert before["safe_wal_size"] - after["safe_wal_size"] > 60_000_000                                                     # max_slot_wal_keep_size(1GB) 까지 남은 여유가 줄어든다
        retained = q1(admin, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) FROM pg_replication_slots WHERE slot_name = 'standby1'")
        assert retained > 60_000_000
        nwal_after = q1(admin, "SELECT count(*) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'")
        oldest = q1(admin, "SELECT min(name) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'")
        assert oldest <= q1(admin, "SELECT pg_walfile_name(restart_lsn) FROM pg_replication_slots WHERE slot_name = 'standby1'")   # 슬롯의 restart_lsn 세그먼트부터는 체크포인트가 지워도 안 지운다
        assert nwal_after > 0 and nwal_before > 0                                                                               # 세그먼트 개수는 재활용/정리 때문에 늘 수도 줄 수도 있어 비교하지 않는다
    finally:
        compose("start", "postgres-standby")                                                                                # 실패해도 standby 는 되살린다 (뒤 테스트가 쓴다)
    wait_server(STANDBY_PORT, timeout=120)
    wait_streaming(admin)
    sb2 = connect(sb.info.dbname, port=STANDBY_PORT)
    wait_replayed(conn, sb2, timeout=120)
    sb2.close()
    assert q1(admin, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) < 20000000 FROM pg_replication_slots WHERE slot_name = 'standby1'")   # 따라잡으면 restart_lsn 이 전진
    assert q(admin, "SELECT setting, unit FROM pg_settings WHERE name = 'max_slot_wal_keep_size'") == [("1024", "MB")]     # 1GB 를 넘기면 슬롯이 'lost' 가 되고 standby 는 재생성해야 한다


# ---- 복구 충돌 ----

def test_snapshot_conflict_cancels_standby_query_unless_feedback(admin, conn, db, sb):
    standby_setting("max_standby_streaming_delay", "2s")
    try:
        run(conn, "CREATE TABLE c11 AS SELECT i FROM generate_series(1, 10000) i")
        wait_replayed(conn, sb)
        before = q1(sb, "SELECT confl_snapshot FROM pg_stat_database_conflicts WHERE datname = %s", (db,))
        reader = connect(db, port=STANDBY_PORT, autocommit=False)
        reader.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        assert reader.execute("SELECT count(*) FROM c11").fetchone()[0] == 10000                                            # 오래된 스냅샷을 쥔 standby 트랜잭션
        run(conn, "DELETE FROM c11 WHERE i <= 5000")
        run(conn, "VACUUM c11")                                                                                             # primary 가 죽은 행을 지운 WAL → standby 스냅샷과 충돌
        with pytest.raises(psycopg.Error) as e:
            for _ in range(30):
                reader.execute("SELECT count(*), pg_sleep(0.5) FROM c11").fetchone()
        assert "conflict with recovery" in str(e.value) and e.value.sqlstate in ("40001", "57P01")                          # 2초 기다린 뒤 취소(또는 idle 이면 연결 종료)
        reader.close()
        wait_for(lambda: q1(sb, "SELECT confl_snapshot FROM pg_stat_database_conflicts WHERE datname = %s", (db,)) > before, timeout=30, what="confl_snapshot")
        wait_replayed(conn, sb)
        standby_setting("hot_standby_feedback", "on")
        reader = connect(db, port=STANDBY_PORT, autocommit=False)
        reader.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        assert reader.execute("SELECT count(*) FROM c11").fetchone()[0] == 5000
        wait_for(lambda: q1(admin, "SELECT xmin IS NOT NULL FROM pg_replication_slots WHERE slot_name = 'standby1'"), timeout=30, what="feedback xmin")   # standby 의 xmin 이 primary 에 전달된다 — 슬롯을 쓰면 pg_stat_replication.backend_xmin 이 아니라 슬롯의 xmin 에 (10초 주기)
        assert q1(admin, "SELECT backend_xmin FROM pg_stat_replication") is None
        run(conn, "DELETE FROM c11 WHERE i <= 8000")
        out = run(conn, "VACUUM (VERBOSE) c11")
        notices = "\n".join(n.message_primary + (n.message_detail or "") for n in conn.notices) if hasattr(conn, "notices") else ""
        wait_replayed(conn, sb)
        time.sleep(3)
        assert reader.execute("SELECT count(*), pg_sleep(0.1) FROM c11").fetchone()[0] == 5000                              # 충돌 없음: primary 가 죽은 행을 못 지워서 (feedback)
        dead = q1(conn, "SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 'c11'")
        assert dead >= 3000                                                                                                  # VACUUM 이 지우지 못한 죽은 행 (standby 가 bloat 을 만든다)
        reader.close()
    finally:
        standby_reset("max_standby_streaming_delay")
        standby_reset("hot_standby_feedback")
    wait_for(lambda: q1(admin, "SELECT xmin IS NULL FROM pg_replication_slots WHERE slot_name = 'standby1'"), timeout=30, what="feedback off")


# ---- 동기 복제 ----

def test_synchronous_commit_waits_for_standby(admin, conn, sb):
    run(admin, "ALTER SYSTEM SET synchronous_standby_names = 'walreceiver'")                                                # standby 의 application_name
    run(admin, "SELECT pg_reload_conf()")
    try:
        wait_for(lambda: q1(admin, "SELECT sync_state FROM pg_stat_replication") == "sync", timeout=30, what="sync standby")
        run(conn, "INSERT INTO t11 VALUES (2001, 'sync')")                                                                   # standby 가 flush 할 때까지 기다렸다 돌아온다
        assert q1(sb, "SELECT count(*) FROM t11 WHERE id = 2001") == 1 or wait_for(lambda: q1(sb, "SELECT count(*) FROM t11 WHERE id = 2001") == 1, timeout=10)
        compose("stop", "postgres-standby")
        wait_for(lambda: q1(admin, "SELECT count(*) FROM pg_stat_replication") == 0, timeout=30, what="walsender gone")
        done = threading.Event()
        err = []
        def writer():
            try:
                with connect(conn.info.dbname) as c:
                    run(c, "INSERT INTO t11 VALUES (2002, 'blocked')")
            except Exception as e:
                err.append(e)
            done.set()
        th = threading.Thread(target=writer)
        th.start()
        waiting = wait_for(lambda: rows(admin, "SELECT pid, wait_event_type, wait_event FROM pg_stat_activity WHERE wait_event = 'SyncRep'"), timeout=30, what="SyncRep wait")
        assert waiting[0]["wait_event_type"] == "IPC" and not done.is_set()                                                  # 커밋이 standby 응답을 기다리며 멈춘다
        assert q1(conn, "SELECT count(*) FROM t11 WHERE id = 2002") == 0                                                     # WAL 은 로컬에 flush 됐지만 standby 응답 전엔 다른 세션에도 안 보인다
        with connect(conn.info.dbname) as c:
            run(c, "SET synchronous_commit = local")
            run(c, "INSERT INTO t11 VALUES (2003, 'local')")                                                                 # 세션 단위로 동기 대기를 끌 수 있다
        assert not done.is_set()
        run(admin, "ALTER SYSTEM RESET synchronous_standby_names")
        run(admin, "SELECT pg_reload_conf()")
        th.join(30)
        assert done.is_set() and not err                                                                                     # 설정을 풀면 대기가 풀린다 (pg_cancel_backend 도 가능: 경고와 함께 로컬 커밋)
        assert q1(conn, "SELECT count(*) FROM t11 WHERE id = 2002") == 1                                                     # 그제야 보인다
    finally:
        run(admin, "ALTER SYSTEM RESET synchronous_standby_names")
        run(admin, "SELECT pg_reload_conf()")
        compose("start", "postgres-standby")
        wait_server(STANDBY_PORT, timeout=120)
        wait_streaming(admin)


# ---- 승격 ----

def test_promote_creates_new_timeline_and_standby_must_be_rebuilt(admin, conn, db):
    sb = connect(db, port=STANDBY_PORT)
    wait_replayed(conn, sb)
    assert q1(sb, "SELECT pg_promote(wait => true, wait_seconds => 60)") is True
    assert q1(sb, "SELECT pg_is_in_recovery()") is False
    assert q1(sb, "SELECT pg_walfile_name(pg_current_wal_lsn())").startswith("00000002")                                   # 새 timeline 2 (control 파일의 timeline 은 다음 체크포인트 때)
    assert q1(sb, "SELECT timeline_id FROM pg_control_checkpoint()") == 1
    run(sb, "CHECKPOINT")
    assert q1(sb, "SELECT timeline_id FROM pg_control_checkpoint()") == 2 and q1(admin, "SELECT timeline_id FROM pg_control_checkpoint()") == 1
    assert "00000002.history" in docker_exec("ls", "/var/lib/postgresql/19/docker/pg_wal", container=STANDBY_CONTAINER).stdout
    assert docker_exec("test", "-f", "/var/lib/postgresql/19/docker/standby.signal", container=STANDBY_CONTAINER, check=False).returncode == 1   # standby.signal 이 사라진다
    run(sb, "INSERT INTO t11 VALUES (3001, 'promoted')")                                                                     # 이제 쓸 수 있다 (primary 와 갈라진 두 클러스터)
    run(conn, "INSERT INTO t11 VALUES (3002, 'old primary')")
    assert q1(sb, "SELECT count(*) FROM t11 WHERE id IN (3001, 3002)") == 1 and q1(conn, "SELECT count(*) FROM t11 WHERE id IN (3001, 3002)") == 1
    sb.close()
    wait_for(lambda: q1(admin, "SELECT count(*) FROM pg_stat_replication") == 0, timeout=30, what="walsender gone")
    assert q1(admin, "SELECT active FROM pg_replication_slots WHERE slot_name = 'standby1'") is False                        # 슬롯은 남아 WAL 을 계속 잡는다 → 지우거나 재사용
    recreate_standby()                                                                                                       # 갈라진 standby 는 pg_basebackup 으로 다시 만든다 (pg_rewind 도 가능)
    wait_streaming(admin)
    sb = connect(db, port=STANDBY_PORT)
    wait_replayed(conn, sb)
    assert q1(sb, "SELECT pg_is_in_recovery()") is True and q1(sb, "SELECT timeline_id FROM pg_control_checkpoint()") == 1
    assert q(sb, "SELECT v FROM t11 WHERE id IN (3001, 3002)") == [("old primary",)]                                         # 승격된 쪽에 쓴 3001 은 사라졌다
    sb.close()
