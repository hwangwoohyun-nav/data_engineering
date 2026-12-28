"""notes/12-logical-replication.md 의 증거. wal_level=logical 의 추가 WAL, 논리 슬롯과 test_decoding/pgoutput, REPLICA IDENTITY, publication 옵션, subscription 초기 복사·스트리밍, DDL 미복제와 apply 오류, 충돌과 SKIP, 슬롯 lag 와 WAL 보존, 시퀀스, origin 과 양방향, 2PC, pg_recvlogical 을 확인한다."""
import datetime as dt
import re
import subprocess
import time

import psycopg
import pytest

from conftest import (CONTAINER, PASSWORD, SUB_CONTAINER, SUB_PORT, connect, docker_logs, q, q1, rows, run, server_available, wait_for)


@pytest.fixture(scope="module", autouse=True)
def sub_up(server):
    if not server_available(SUB_PORT):
        pytest.skip(f"구독자가 :{SUB_PORT} 에 없다: docker compose up -d --wait postgres-sub")


@pytest.fixture(scope="module")
def sub(db, sub_up):
    """구독자 컨테이너에 같은 이름의 DB 를 만들고 붙는다. 끝나면 구독을 지우고(원격 슬롯도) DB 를 지운다."""
    with connect("postgres", port=SUB_PORT) as c:
        run(c, f"CREATE DATABASE {db}")
    c = connect(db, port=SUB_PORT)
    yield c
    for (name,) in q(c, "SELECT subname FROM pg_subscription"):
        run(c, f"DROP SUBSCRIPTION {name}")
    c.close()
    with connect("postgres", port=SUB_PORT) as c:
        run(c, f"DROP DATABASE {db} WITH (FORCE)")


@pytest.fixture(scope="module", autouse=True)
def cleanup_slots(conn):
    yield
    for (name,) in q(conn, "SELECT slot_name FROM pg_replication_slots WHERE slot_type = 'logical' AND NOT active"):
        run(conn, "SELECT pg_drop_replication_slot(%s)", (name,))


PUB_CONNINFO = f"host=postgres port=5432 user=postgres password={PASSWORD} dbname={{db}}"      # 구독자 컨테이너에서 본 primary
SUB_CONNINFO = f"host=postgres-sub port=5432 user=postgres password={PASSWORD} dbname={{db}}"  # primary 에서 본 구독자


def changes(conn, slot, peek=True, **opts):
    fn = "pg_logical_slot_peek_changes" if peek else "pg_logical_slot_get_changes"
    args = ", ".join(f"'{k}', '{v}'" for k, v in opts.items())
    return [r[0] for r in q(conn, f"SELECT data FROM {fn}(%s, NULL, NULL{', ' + args if args else ''})", (slot,))]


def now_utc():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")                           # docker logs --since 용 (이전 실행의 로그와 섞이지 않게; Z 가 없으면 호스트 로컬 시각으로 해석된다)


def wait_sub_synced(sub, subname="s12"):
    wait_for(lambda: q(sub, "SELECT 1 FROM pg_subscription_rel r JOIN pg_subscription s ON s.oid = r.srsubid WHERE s.subname = %s AND r.srsubstate <> 'r'", (subname,)) == []
             and q1(sub, "SELECT count(*) FROM pg_subscription_rel r JOIN pg_subscription s ON s.oid = r.srsubid WHERE s.subname = %s", (subname,)) > 0,
             timeout=60, what="initial sync")


def wait_applied(conn, sub, subname="s12", timeout=60):
    lsn = q1(conn, "SELECT pg_current_wal_lsn()")
    run(conn, "SELECT pg_logical_emit_message(true, 'tick', 'x')")                                     # 적용할 게 없으면 latest_end_lsn 이 안 움직이므로 한 레코드 더
    wait_for(lambda: q1(sub, "SELECT latest_end_lsn >= %s::pg_lsn FROM pg_stat_subscription WHERE subname = %s AND worker_type = 'apply'", (lsn, subname)), timeout=timeout, what=f"apply >= {lsn}")


# ---- 슬롯과 디코딩 ----

def test_wal_level_logical_and_replica_identity_full_writes_more_wal(conn):
    assert q1(conn, "SHOW wal_level") == "logical"
    run(conn, "CREATE TABLE w12 (id int PRIMARY KEY, v text, pad text)")
    run(conn, "INSERT INTO w12 SELECT i, 'v', repeat('p', 500) FROM generate_series(1, 1000) i")
    def wal_for(sql):
        a = q1(conn, "SELECT pg_current_wal_lsn()")
        run(conn, sql)
        return q1(conn, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), %s)", (a,))
    run(conn, "CHECKPOINT")
    run(conn, "UPDATE w12 SET v = 'w'")                                                              # 체크포인트 뒤 첫 수정의 full-page image 를 미리 치른다 (4장)
    default = wal_for("UPDATE w12 SET v = 'x'")                                                     # DEFAULT: old key(id) 만
    run(conn, "ALTER TABLE w12 REPLICA IDENTITY FULL")
    full = wal_for("UPDATE w12 SET v = 'y'")                                                        # FULL: old row 전체 (pad 500B 포함) 를 WAL 에
    assert float(full) > float(default) * 1.5
    assert q1(conn, "SELECT relreplident FROM pg_class WHERE relname = 'w12'") == "f"
    run(conn, "ALTER TABLE w12 REPLICA IDENTITY DEFAULT")


def test_test_decoding_peek_vs_get_and_slot_lsns(conn):
    r = rows(conn, "SELECT * FROM pg_create_logical_replication_slot('s12td', 'test_decoding')")[0]
    assert r["slot_name"] == "s12td" and r["lsn"]
    s = rows(conn, "SELECT plugin, slot_type, database, active, restart_lsn, confirmed_flush_lsn, catalog_xmin, wal_status FROM pg_replication_slots WHERE slot_name = 's12td'")[0]
    assert s["plugin"] == "test_decoding" and s["slot_type"] == "logical" and s["database"] == conn.info.dbname and s["active"] is False and s["wal_status"] == "reserved"
    assert s["catalog_xmin"] is not None and s["restart_lsn"] <= s["confirmed_flush_lsn"]            # restart_lsn: 디코딩 재시작점(더 뒤), confirmed_flush: 소비자가 받았다고 확인한 지점
    run(conn, "CREATE TABLE d12 (id int PRIMARY KEY, v text)")
    run(conn, "INSERT INTO d12 VALUES (1, 'a'), (2, 'b')")
    run(conn, "UPDATE d12 SET v = 'A' WHERE id = 1")
    run(conn, "DELETE FROM d12 WHERE id = 2")
    with connect(conn.info.dbname, autocommit=False) as c:
        run(c, "INSERT INTO d12 VALUES (9, 'rolled back')")
        c.rollback()                                                                                # 롤백된 트랜잭션은 디코딩에 안 나온다
    raw = changes(conn, "s12td")
    assert raw[:2] == [f"BEGIN {raw[0].split()[1]}", f"COMMIT {raw[0].split()[1]}"]                   # CREATE TABLE(DDL) 은 내용 없는 빈 트랜잭션으로만 보인다 (기본: xid 포함, 빈 트랜잭션 포함)
    out = changes(conn, "s12td", **{"include-xids": "0", "skip-empty-xacts": "1"})
    assert out == ["BEGIN",
                   "table public.d12: INSERT: id[integer]:1 v[text]:'a'",
                   "table public.d12: INSERT: id[integer]:2 v[text]:'b'",
                   "COMMIT",
                   "BEGIN",
                   "table public.d12: UPDATE: id[integer]:1 v[text]:'A'",                              # DEFAULT identity: 키가 안 바뀌면 old-key 생략
                   "COMMIT",
                   "BEGIN",
                   "table public.d12: DELETE: id[integer]:2",
                   "COMMIT"]                                                                          # 롤백된 트랜잭션은 없다
    assert changes(conn, "s12td") == raw                                                            # peek 은 소비하지 않는다
    before = q1(conn, "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 's12td'")
    got = changes(conn, "s12td", peek=False, **{"include-xids": "1", "include-timestamp": "1"})
    assert re.match(r"BEGIN \d+", got[0]) and re.match(r"COMMIT \d+ \(at \d{4}-", got[-1])
    assert q1(conn, "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 's12td'") > before   # get 은 confirmed_flush_lsn 을 전진시킨다
    assert changes(conn, "s12td") == []


def test_replica_identity_controls_update_delete_decoding_and_publication_requirement(conn):
    run(conn, "CREATE TABLE nokey (a int, b text)")
    run(conn, "INSERT INTO nokey VALUES (1, 'x')")
    run(conn, "UPDATE nokey SET b = 'y'")                                                            # publication 에 없으면 PK 없어도 된다
    run(conn, "CREATE PUBLICATION p12nokey FOR TABLE nokey")
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState) as e:
        run(conn, "UPDATE nokey SET b = 'z'")
    assert "cannot update table \"nokey\" because it does not have a replica identity and publishes updates" in str(e.value)   # 55000
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState):
        run(conn, "DELETE FROM nokey")
    run(conn, "INSERT INTO nokey VALUES (2, 'ok')")                                                  # INSERT 는 된다
    run(conn, "ALTER TABLE nokey REPLICA IDENTITY FULL")
    run(conn, "UPDATE nokey SET b = 'z' WHERE a = 1")
    out = [l for l in changes(conn, "s12td", peek=False) if "nokey" in l]
    assert out[-1] == "table public.nokey: UPDATE: old-key: a[integer]:1 b[text]:'y' new-tuple: a[integer]:1 b[text]:'z'"   # FULL: old row 전체가 키
    run(conn, "ALTER TABLE d12 REPLICA IDENTITY FULL")
    run(conn, "UPDATE d12 SET id = 10 WHERE id = 1")
    run(conn, "ALTER TABLE d12 REPLICA IDENTITY DEFAULT")
    run(conn, "UPDATE d12 SET id = 11 WHERE id = 10")
    out = [l for l in changes(conn, "s12td", peek=False) if "UPDATE" in l]
    assert out == ["table public.d12: UPDATE: old-key: id[integer]:1 v[text]:'A' new-tuple: id[integer]:10 v[text]:'A'",
                   "table public.d12: UPDATE: old-key: id[integer]:10 new-tuple: id[integer]:11 v[text]:'A'"]     # DEFAULT: 키가 바뀌면 old-key 에 옛 PK 만
    run(conn, "CREATE UNIQUE INDEX nokey_a ON nokey (a)")
    with pytest.raises(psycopg.errors.WrongObjectType, match='cannot be used as replica identity because column "a" is nullable'):
        run(conn, "ALTER TABLE nokey REPLICA IDENTITY USING INDEX nokey_a")                           # NOT NULL 이어야 identity 인덱스가 된다
    run(conn, "ALTER TABLE nokey ALTER a SET NOT NULL")
    run(conn, "ALTER TABLE nokey REPLICA IDENTITY USING INDEX nokey_a")
    assert q(conn, "SELECT relreplident FROM pg_class WHERE relname IN ('nokey', 'd12') ORDER BY relname") == [("d", ), ("i",)]
    run(conn, "DROP PUBLICATION p12nokey")


def test_publication_row_filter_column_list_and_publish_options(conn):
    run(conn, "CREATE TABLE rf (id int PRIMARY KEY, region text, amount int)")
    run(conn, "INSERT INTO rf VALUES (1, 'kr', 1)")
    run(conn, "CREATE PUBLICATION p12rf FOR TABLE rf WHERE (region = 'kr')")
    with pytest.raises(psycopg.errors.InvalidColumnReference, match="Column used in the publication WHERE expression is not part of the replica identity"):
        run(conn, "UPDATE rf SET amount = 2")                                                        # UPDATE/DELETE 를 publish 하면 row filter 열은 replica identity 안에 있어야 한다
    run(conn, "DROP PUBLICATION p12rf")
    run(conn, "CREATE PUBLICATION p12cl FOR TABLE rf (region)")
    with pytest.raises(psycopg.errors.InvalidColumnReference, match="Column list used by the publication does not cover the replica identity"):
        run(conn, "UPDATE rf SET amount = 2")                                                        # column list 도 replica identity 열을 포함해야 한다
    run(conn, "DROP PUBLICATION p12cl")
    run(conn, "CREATE TABLE orders (id int, region text, amount int, secret text, PRIMARY KEY (id, region))")   # 필터 열 region 을 PK 에 포함
    run(conn, "CREATE PUBLICATION p12 FOR TABLE orders (id, region, amount) WHERE (region = 'kr') WITH (publish = 'insert, update, delete')")   # truncate 제외
    pt = rows(conn, "SELECT pubname, tablename, attnames, rowfilter FROM pg_publication_tables WHERE pubname = 'p12'")[0]
    assert pt["attnames"] == ["id", "region", "amount"] and pt["rowfilter"] == "(region = 'kr'::text)"
    assert rows(conn, "SELECT puballtables, pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot FROM pg_publication WHERE pubname = 'p12'")[0] == {
        "puballtables": False, "pubinsert": True, "pubupdate": True, "pubdelete": True, "pubtruncate": False, "pubviaroot": False}
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="System columns are not allowed"):
        run(conn, "CREATE PUBLICATION bad FOR TABLE orders WHERE (ctid IS NOT NULL)")             # 필터는 단순 식만 (시스템 열·사용자 함수·서브쿼리 불가)
    run(conn, "CREATE PUBLICATION p12all FOR ALL TABLES")                                          # 앞으로 만들 테이블도 자동 포함 (superuser)
    assert q1(conn, "SELECT count(*) FROM pg_publication_tables WHERE pubname = 'p12all'") >= 5
    run(conn, "CREATE SCHEMA s12")
    run(conn, "CREATE TABLE s12.inschema (id int PRIMARY KEY)")
    run(conn, "CREATE PUBLICATION p12schema FOR TABLES IN SCHEMA s12")
    assert q(conn, "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'p12schema'") == [("s12", "inschema")]
    run(conn, "DROP PUBLICATION p12all; DROP PUBLICATION p12schema")
    assert q1(conn, "SELECT count(*) FROM pg_replication_slots WHERE slot_type = 'logical' AND plugin = 'pgoutput'") == 0   # publication 만으론 슬롯/WAL 보존이 없다


# ---- subscription ----

def test_subscription_initial_copy_then_streaming_with_filters(conn, sub):
    run(conn, "INSERT INTO orders VALUES (1, 'kr', 100, 'S1'), (2, 'us', 200, 'S2'), (3, 'kr', 300, 'S3')")
    run(sub, "CREATE TABLE orders (id int, region text, amount int, PRIMARY KEY (id, region))")       # DDL 은 복제되지 않는다: 구독자 스키마는 직접 (secret 열 없음)
    run(sub, f"CREATE SUBSCRIPTION s12 CONNECTION '{PUB_CONNINFO.format(db=conn.info.dbname)}' PUBLICATION p12")
    wait_sub_synced(sub)
    assert q(sub, "SELECT id, region, amount FROM orders ORDER BY id") == [(1, "kr", 100), (3, "kr", 300)]   # 초기 복사(copy_data) 도 row filter/column list 를 따른다
    assert q(sub, "SELECT srsubstate FROM pg_subscription_rel") == [("r",)]                           # i(init) → d(data copy) → f/s(sync) → r(ready)
    s = rows(conn, "SELECT slot_name, plugin, active, database FROM pg_replication_slots WHERE slot_name = 's12'")[0]
    assert s == {"slot_name": "s12", "plugin": "pgoutput", "active": True, "database": conn.info.dbname}   # 구독이 primary 에 pgoutput 슬롯을 만든다
    assert q(conn, "SELECT application_name, state FROM pg_stat_replication WHERE application_name = 's12'") == [("s12", "streaming")]   # apply worker = walsender 의 클라이언트
    assert q(sub, "SELECT worker_type, relid FROM pg_stat_subscription WHERE subname = 's12'") == [("apply", None)]   # tablesync 워커는 끝나면 사라진다
    run(conn, "INSERT INTO orders VALUES (4, 'kr', 400, 'S4'), (5, 'us', 500, 'S5')")
    run(conn, "UPDATE orders SET amount = 101 WHERE id = 1")
    run(conn, "DELETE FROM orders WHERE id = 3")
    wait_applied(conn, sub)
    assert q(sub, "SELECT id, region, amount FROM orders ORDER BY id") == [(1, "kr", 101), (4, "kr", 400)]
    run(conn, "UPDATE orders SET region = 'us' WHERE id = 4")                                        # 필터 밖으로 나가면 구독자에선 DELETE 로 간다
    wait_applied(conn, sub)
    assert q(sub, "SELECT id FROM orders ORDER BY id") == [(1,)]
    run(conn, "TRUNCATE orders")                                                                       # publish 에 truncate 가 없으므로 전달되지 않는다
    wait_applied(conn, sub)
    assert q(sub, "SELECT id FROM orders ORDER BY id") == [(1,)]
    run(conn, "INSERT INTO orders VALUES (10, 'kr', 100, 'S10')")                                     # (1 을 다시 넣으면 구독자의 1 과 insert_exists 충돌이 난다)
    wait_applied(conn, sub)
    assert q(sub, "SELECT id FROM orders ORDER BY id") == [(1,), (10,)]
    assert q1(sub, "SELECT apply_error_count FROM pg_stat_subscription_stats WHERE subname = 's12'") == 0
    sr = rows(sub, "SELECT subenabled, substream, subtwophasestate, subdisableonerr, suborigin, subsynccommit, subslotname FROM pg_subscription WHERE subname = 's12'")[0]
    assert sr == {"subenabled": True, "substream": "p", "subtwophasestate": "d", "subdisableonerr": False, "suborigin": "any", "subsynccommit": "off", "subslotname": "s12"}   # 19: streaming 기본 parallel


def test_ddl_is_not_replicated_and_apply_errors_retry(conn, sub):
    run(conn, "ALTER TABLE orders ADD COLUMN note text DEFAULT ''")
    run(conn, "ALTER PUBLICATION p12 SET TABLE orders (id, region, amount, note) WHERE (region = 'kr')")
    t0 = now_utc()
    run(conn, "INSERT INTO orders VALUES (6, 'kr', 600, 'S6', 'n6')")
    before = q1(sub, "SELECT apply_error_count FROM pg_stat_subscription_stats WHERE subname = 's12'")
    wait_for(lambda: q1(sub, "SELECT apply_error_count FROM pg_stat_subscription_stats WHERE subname = 's12'") > before, timeout=60, what="apply error")
    assert q1(sub, "SELECT count(*) FROM orders WHERE id = 6") == 0
    log = docker_logs(SUB_CONTAINER, since=t0)
    assert 'logical replication target relation "public.orders" is missing replicated column: "note"' in log   # 워커가 죽고 5초(wal_retrieve_retry_interval) 뒤 재시도를 반복한다
    run(sub, "ALTER TABLE orders ADD COLUMN note text")                                               # 구독자에 먼저(또는 같이) DDL 을 적용해야 한다
    wait_for(lambda: q1(sub, "SELECT count(*) FROM orders WHERE id = 6") == 1, timeout=60, what="apply resumes")
    assert q(sub, "SELECT note FROM orders WHERE id = 6") == [("n6",)]


def test_conflict_insert_exists_stalls_until_resolved_or_skipped(conn, sub):
    run(sub, "INSERT INTO orders (id, region, amount, note) VALUES (7, 'kr', 0, 'local row')")        # 구독자에 먼저 생긴 행
    before = rows(sub, "SELECT apply_error_count, confl_insert_exists FROM pg_stat_subscription_stats WHERE subname = 's12'")[0]
    t0 = now_utc()
    run(conn, "INSERT INTO orders VALUES (7, 'kr', 700, 'S7', 'n7')")
    run(conn, "INSERT INTO orders VALUES (8, 'kr', 800, 'S8', 'n8')")                                 # 뒤에 오는 변경도 막힌다
    wait_for(lambda: q1(sub, "SELECT confl_insert_exists FROM pg_stat_subscription_stats WHERE subname = 's12'") > before["confl_insert_exists"], timeout=60, what="insert_exists conflict")
    assert q1(sub, "SELECT count(*) FROM orders WHERE id = 8") == 0
    m = wait_for(lambda: re.search(r'conflict=insert_exists\n.*?remote row \(7, kr, 700, n7\)\.\n.*?Key already exists in unique index "orders_pkey".*?finished at ([0-9A-F]+/[0-9A-F]+)', docker_logs(SUB_CONTAINER, since=t0), re.S), timeout=30, what="conflict log")
    finish_lsn = m.group(1)
    run(sub, "ALTER SUBSCRIPTION s12 DISABLE")
    run(sub, f"ALTER SUBSCRIPTION s12 SKIP (lsn = '{finish_lsn}')")                                    # 그 트랜잭션 전체를 건너뛴다 (DISABLE 상태에서만)
    run(sub, "ALTER SUBSCRIPTION s12 ENABLE")
    wait_for(lambda: q1(sub, "SELECT count(*) FROM orders WHERE id = 8") == 1, timeout=60, what="apply resumes after skip")
    assert q(sub, "SELECT amount, note FROM orders WHERE id = 7") == [(0, "local row")]               # 7 은 publisher 의 값이 반영되지 않았다 (영구 불일치)
    assert q1(sub, "SELECT subskiplsn FROM pg_subscription WHERE subname = 's12'") == "0/00000000"   # 한 번 쓰면 리셋 (19: pg_lsn 출력이 0 패딩)
    run(sub, "ALTER SUBSCRIPTION s12 SET (disable_on_error = true)")
    run(sub, "INSERT INTO orders (id, region, amount, note) VALUES (9, 'kr', 0, 'local 9')")
    run(conn, "INSERT INTO orders VALUES (9, 'kr', 900, 'S9', 'n9')")
    wait_for(lambda: q1(sub, "SELECT NOT subenabled FROM pg_subscription WHERE subname = 's12'"), timeout=60, what="disabled on error")   # 재시도 대신 구독을 끈다
    run(sub, "DELETE FROM orders WHERE id = 9")
    run(sub, "ALTER SUBSCRIPTION s12 SET (disable_on_error = false)")
    run(sub, "ALTER SUBSCRIPTION s12 ENABLE")
    wait_for(lambda: q(sub, "SELECT amount FROM orders WHERE id = 9") == [(900,)], timeout=60, what="apply after resolving")


def test_disabled_subscription_retains_wal_on_publisher(conn, sub):
    run(sub, "ALTER SUBSCRIPTION s12 DISABLE")
    wait_for(lambda: q1(conn, "SELECT NOT active FROM pg_replication_slots WHERE slot_name = 's12'"), timeout=30, what="slot inactive")
    s0 = rows(conn, "SELECT confirmed_flush_lsn, restart_lsn, inactive_since, wal_status FROM pg_replication_slots WHERE slot_name = 's12'")[0]
    assert s0["inactive_since"] is not None and s0["wal_status"] == "reserved"
    run(conn, "CREATE TABLE junk12 AS SELECT i, repeat('j', 200) pad FROM generate_series(1, 200000) i")   # publication 밖 테이블이라도 WAL 은 쌓인다 (~50MB)
    run(conn, "DROP TABLE junk12")
    run(conn, "CHECKPOINT")
    s1 = rows(conn, "SELECT confirmed_flush_lsn, restart_lsn FROM pg_replication_slots WHERE slot_name = 's12'")[0]
    assert s1 == {"confirmed_flush_lsn": s0["confirmed_flush_lsn"], "restart_lsn": s0["restart_lsn"]}   # 구독자가 없으니 멈춘다
    lag = q1(conn, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = 's12'")
    assert lag > 40_000_000                                                                             # 슬롯 lag = primary 가 지우지 못하고 쥐고 있는 WAL
    oldest = q1(conn, "SELECT min(name) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'")
    assert oldest <= q1(conn, "SELECT pg_walfile_name(restart_lsn) FROM pg_replication_slots WHERE slot_name = 's12'")
    run(sub, "ALTER SUBSCRIPTION s12 ENABLE")
    wait_applied(conn, sub, timeout=120)
    assert q1(conn, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) < 1_000_000 FROM pg_replication_slots WHERE slot_name = 's12'")   # 따라잡으면 lag 가 줄고 WAL 이 풀린다
    assert q1(conn, "SELECT count(*) FROM pg_stat_replication_slots WHERE slot_name = 's12'") == 1       # 슬롯별 spill/stream 통계


def test_sequences_are_not_streamed_but_can_be_synced(conn, sub):
    run(conn, "CREATE TABLE ser (id serial PRIMARY KEY, v text)")
    run(conn, "INSERT INTO ser (v) SELECT 'v' FROM generate_series(1, 5)")
    run(sub, "CREATE TABLE ser (id serial PRIMARY KEY, v text)")
    run(conn, "ALTER PUBLICATION p12 ADD TABLE ser")
    run(sub, "ALTER SUBSCRIPTION s12 REFRESH PUBLICATION")                                           # publication 에 테이블을 더하면 구독 쪽에서 refresh 해야 복사가 시작된다
    wait_sub_synced(sub)
    assert q1(sub, "SELECT count(*) FROM ser") == 5 and q1(sub, "SELECT last_value FROM ser_id_seq") == 1   # 행은 왔지만 시퀀스는 1 — 구독자에 INSERT 하면 중복 키
    with pytest.raises(psycopg.errors.UniqueViolation):
        run(sub, "INSERT INTO ser (v) VALUES ('boom')")
    run(conn, "CREATE PUBLICATION p12seq FOR ALL SEQUENCES")                                          # 19: 시퀀스 publication (스트리밍이 아니라 동기화)
    run(sub, "ALTER SUBSCRIPTION s12 SET PUBLICATION p12, p12seq")
    run(sub, "ALTER SUBSCRIPTION s12 REFRESH PUBLICATION")
    wait_for(lambda: q1(sub, "SELECT last_value FROM ser_id_seq") == 5, timeout=60, what="sequence synced")
    run(conn, "INSERT INTO ser (v) VALUES ('6')")
    wait_applied(conn, sub)
    assert q1(sub, "SELECT last_value FROM ser_id_seq") == 5                                          # 이후 nextval 은 스트리밍되지 않는다
    run(sub, "ALTER SUBSCRIPTION s12 REFRESH SEQUENCES")                                              # 다시 맞추려면 명시적으로
    wait_for(lambda: q1(sub, "SELECT last_value FROM ser_id_seq") == 6, timeout=60, what="sequence resynced")
    run(sub, "ALTER SUBSCRIPTION s12 SET PUBLICATION p12")
    run(conn, "DROP PUBLICATION p12seq")


def test_origin_none_enables_bidirectional_without_loops(conn, sub):
    run(conn, "CREATE TABLE bidi (id int PRIMARY KEY, src text)")
    run(sub, "CREATE TABLE bidi (id int PRIMARY KEY, src text)")
    run(conn, "CREATE PUBLICATION p12bidi FOR TABLE bidi")
    run(sub, "CREATE PUBLICATION p12bidi FOR TABLE bidi")
    run(sub, f"CREATE SUBSCRIPTION s12bidi CONNECTION '{PUB_CONNINFO.format(db=conn.info.dbname)}' PUBLICATION p12bidi WITH (origin = none, copy_data = false)")
    run(conn, f"CREATE SUBSCRIPTION s12back CONNECTION '{SUB_CONNINFO.format(db=conn.info.dbname)}' PUBLICATION p12bidi WITH (origin = none, copy_data = false)")   # origin=none: 다른 origin 에서 온 변경은 다시 보내지 않는다
    wait_for(lambda: q1(conn, "SELECT count(*) FROM pg_stat_subscription WHERE subname = 's12back' AND pid IS NOT NULL") == 1, timeout=30)
    wait_for(lambda: q1(sub, "SELECT count(*) FROM pg_stat_subscription WHERE subname = 's12bidi' AND pid IS NOT NULL") == 1, timeout=30)
    run(conn, "INSERT INTO bidi VALUES (1, 'primary')")
    run(sub, "INSERT INTO bidi VALUES (2, 'sub')")
    wait_for(lambda: q1(sub, "SELECT count(*) FROM bidi") == 2 and q1(conn, "SELECT count(*) FROM bidi") == 2, timeout=60, what="both directions")
    time.sleep(2)
    assert q(conn, "SELECT id, src FROM bidi ORDER BY id") == q(sub, "SELECT id, src FROM bidi ORDER BY id") == [(1, "primary"), (2, "sub")]
    assert q1(conn, "SELECT count(*) FROM pg_replication_origin") == 1 and q1(sub, "SELECT count(*) FROM pg_replication_origin") == 2   # 구독마다 origin (pg_<subid>) 이 생겨 적용된 변경에 표시된다
    run(conn, "DROP SUBSCRIPTION s12back")
    run(sub, "DROP SUBSCRIPTION s12bidi")
    run(conn, "DROP PUBLICATION p12bidi")
    run(sub, "DROP PUBLICATION p12bidi")


# ---- 2PC, spill, pgoutput 바이너리, pg_recvlogical ----

def test_two_phase_decoding_and_logical_decoding_work_mem_spill(conn):
    run(conn, "SELECT pg_create_logical_replication_slot('s12tp', 'test_decoding', false, true)")   # two_phase
    assert q(conn, "SELECT two_phase, failover FROM pg_replication_slots WHERE slot_name = 's12tp'") == [(True, False)]
    with connect(conn.info.dbname, autocommit=False) as c:
        run(c, "INSERT INTO d12 VALUES (100, 'prepared')")
        run(c, "PREPARE TRANSACTION 'gx12'")
    out = changes(conn, "s12tp")
    assert out[-1].startswith("PREPARE TRANSACTION 'gx12'") and "INSERT: id[integer]:100" in out[-2]   # 커밋 전에 PREPARE 시점에 디코딩된다
    run(conn, "COMMIT PREPARED 'gx12'")
    assert changes(conn, "s12tp", peek=False)[-1].startswith("COMMIT PREPARED 'gx12'")
    run(conn, "SET logical_decoding_work_mem = '64kB'")
    run(conn, "INSERT INTO d12 SELECT i, 'big' FROM generate_series(1000, 20000) i")
    assert len(changes(conn, "s12tp", peek=False)) > 19000
    st = rows(conn, "SELECT spill_txns, spill_count, spill_bytes FROM pg_stat_replication_slots WHERE slot_name = 's12tp'")[0]
    assert st["spill_txns"] >= 1 and st["spill_bytes"] > 1_000_000                                   # 큰 트랜잭션은 디코딩 중 디스크로 spill (pg_replslot/<slot>/)
    run(conn, "RESET logical_decoding_work_mem")
    run(conn, "SELECT pg_drop_replication_slot('s12tp')")


def test_pgoutput_binary_messages_are_what_debezium_reads(conn):
    run(conn, "SELECT pg_create_logical_replication_slot('s12po', 'pgoutput')")
    run(conn, "INSERT INTO orders VALUES (50, 'kr', 5000, 'S50', 'n50'), (51, 'us', 5100, 'S51', 'n51')")
    msgs = q(conn, "SELECT xid, data FROM pg_logical_slot_peek_binary_changes('s12po', NULL, NULL, 'proto_version', '4', 'publication_names', 'p12')")
    kinds = [bytes(d)[:1] for _, d in msgs]
    assert kinds == [b"B", b"R", b"I", b"C"]                                                          # Begin, Relation(스키마 설명), Insert, Commit — us 행은 필터로 빠지고 secret 열도 없다
    rel = bytes(msgs[1][1])
    assert b"public\x00orders\x00" in rel and b"note" in rel and b"secret" not in rel
    assert b"\x00\x00\x00\x02" + b"50" in bytes(msgs[2][1]) and b"kr" in bytes(msgs[2][1])           # 텍스트 표현의 열 값
    assert len({x for x, _ in msgs}) == 1
    run(conn, "SELECT pg_drop_replication_slot('s12po')")


def test_pg_recvlogical_streams_and_confirms(conn, db):
    subprocess.run(["docker", "exec", CONTAINER, "pg_recvlogical", "-U", "postgres", "-d", db, "-S", "s12rl", "-P", "test_decoding", "--create-slot"], check=True, capture_output=True)
    proc = subprocess.Popen(["docker", "exec", CONTAINER, "pg_recvlogical", "-U", "postgres", "-d", db, "-S", "s12rl", "--start", "-f", "-", "--no-loop", "-s", "1", "-o", "include-xids=0"],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        wait_for(lambda: q1(conn, "SELECT active FROM pg_replication_slots WHERE slot_name = 's12rl'"), timeout=30, what="recvlogical connected")
        assert q(conn, "SELECT application_name, state FROM pg_stat_replication WHERE application_name = 'pg_recvlogical'") == [("pg_recvlogical", "streaming")]
        run(conn, "INSERT INTO d12 VALUES (200, 'streamed')")
        run(conn, "SELECT pg_logical_emit_message(true, 'dbz-heartbeat', 'hb')")                      # Debezium 의 heartbeat 처럼 데이터 변경 없이 LSN 을 전진시키는 메시지
        lsn = q1(conn, "SELECT pg_current_wal_lsn()")
        wait_for(lambda: q1(conn, "SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots WHERE slot_name = 's12rl'", (lsn,)), timeout=30, what="client confirmed flush")   # 클라이언트가 확인 응답을 보내면 confirmed_flush_lsn 전진 = WAL 해제
    finally:
        subprocess.run(["docker", "exec", CONTAINER, "pkill", "-INT", "pg_recvlogical"], check=False)   # docker exec 클라이언트를 죽여도 컨테이너 안 프로세스는 안 죽는다
        out, err = proc.communicate(timeout=30)
    assert "table public.d12: INSERT: id[integer]:200 v[text]:'streamed'" in out and "message: transactional: 1 prefix: dbz-heartbeat, sz: 2 content:hb" in out
    wait_for(lambda: not q1(conn, "SELECT active FROM pg_replication_slots WHERE slot_name = 's12rl'"), timeout=30, what="slot released")
    run(conn, "SELECT pg_drop_replication_slot('s12rl')")
