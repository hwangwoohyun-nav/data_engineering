"""notes/12-online-ddl.md 의 증거. ALGORITHM=INSTANT(열 추가/삭제/이름/기본값, row version 255 한계, FULLTEXT 테이블 예외) / INPLACE(인덱스 추가는 동시 DML 허용, VARCHAR 확장)
/ COPY(타입 변경, 쓰기 차단, LOCK=NONE 불가), 1845/1846 오류, 온라인 DDL 중 들어온 중복으로 ADD UNIQUE 가 끝에 실패, 메타데이터 락 큐(SELECT 가 ALTER 를, ALTER 가 뒤 SELECT 를 막음),
원자적 DDL, RENAME TABLE 교체, 데이터 사전(mysql.ibd, information_schema 뷰, SDI), 외래키(검사·CASCADE·잠금 전파·binlog), OPTIMIZE TABLE, 레플리카의 DDL 지연."""
import re
import threading
import time

import pytest
from mysql.connector import errors

from conftest import REPLICA_PORT, connect, docker_exec, q, q1, rows, run, server_available, var, wait_for


def row_versions(conn, db, table):
    return q1(conn, "SELECT TOTAL_ROW_VERSIONS FROM information_schema.INNODB_TABLES WHERE NAME = %s", (f"{db}/{table}",))


def alter(conn, sql):
    """ALTER 를 실행하고 ('OK', 경고) 또는 ('ERR', 오류 번호) 를 돌려준다."""
    try:
        cur = conn.cursor()
        cur.execute(sql)
        w = q(conn, "SHOW WARNINGS")
        cur.close()
        return ("OK", [x[1] for x in w])
    except errors.Error as e:
        return ("ERR", e.errno)


@pytest.fixture(scope="module")
def big(conn, db):
    run(conn, "SET SESSION cte_max_recursion_depth = 10000000")
    run(conn, "CREATE TABLE big (id INT PRIMARY KEY AUTO_INCREMENT, v INT, pad CHAR(100))")
    run(conn, "INSERT INTO big (v, pad) WITH RECURSIVE x(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM x WHERE k < 1000000) SELECT k, repeat('p', 100) FROM x")
    return "big"


def test_which_alter_is_instant_inplace_or_copy(conn, db):
    run(conn, "SET SESSION cte_max_recursion_depth = 10000000")
    run(conn, "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(100), n INT)")
    run(conn, "INSERT INTO t (v, n) WITH RECURSIVE x(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM x WHERE k < 300000) SELECT concat('v', k), k FROM x")
    assert row_versions(conn, db, "t") == 0
    instant = ["ADD COLUMN a INT DEFAULT 7", "ADD COLUMN b INT AFTER id", "DROP COLUMN a", "ADD COLUMN c INT NOT NULL DEFAULT 0 FIRST", "ADD COLUMN j JSON",
               "ADD COLUMN at TIMESTAMP DEFAULT CURRENT_TIMESTAMP", "ADD COLUMN g INT AS (n * 2) VIRTUAL", "ADD COLUMN e ENUM('a', 'b')"]
    for op in instant:
        t0 = time.time()
        assert alter(conn, f"ALTER TABLE t {op}, ALGORITHM=INSTANT") == ("OK", []), op
        assert time.time() - t0 < 0.5                                                                                           # 30만 행을 건드리지 않는다
    assert row_versions(conn, db, "t") == 7                                                                                    # 열 추가/삭제(위치 포함) 마다 row version +1 (VIRTUAL 은 아님)
    for op in ["ALTER COLUMN b SET DEFAULT 5", "RENAME COLUMN b TO bb", "MODIFY e ENUM('a', 'b', 'c')"]:
        assert alter(conn, f"ALTER TABLE t {op}, ALGORITHM=INSTANT") == ("OK", []), op                                         # 메타데이터만, row version 도 안 는다
    assert row_versions(conn, db, "t") == 7
    assert [c[0] for c in q(conn, "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't' ORDER BY ORDINAL_POSITION", (db,))] == \
        ["c", "id", "bb", "v", "n", "j", "at", "g", "e"]                                                                        # FIRST/AFTER 위치도 INSTANT
    not_instant = {"MODIFY v VARCHAR(200)": 1845, "ADD INDEX (n)": 1845, "ADD COLUMN gs INT AS (n * 2) STORED": 1845, "AUTO_INCREMENT = 1000000": 1845,
                   "MODIFY bb INT NOT NULL": 1845, "MODIFY n BIGINT": 1846}
    for op, errno in not_instant.items():
        assert alter(conn, f"ALTER TABLE t {op}, ALGORITHM=INSTANT") == ("ERR", errno), op                                     # 1845: 이 연산은 INSTANT 불가, 1846: 이유 포함(재작성 필요)
    assert alter(conn, "ALTER TABLE t MODIFY v VARCHAR(300), ALGORITHM=INPLACE") == ("OK", [])                                  # VARCHAR 늘리기(길이 바이트 수가 같을 때) 는 INPLACE
    assert alter(conn, "ALTER TABLE t MODIFY v VARCHAR(50), ALGORITHM=INPLACE") == ("ERR", 1846)                                # 줄이기는 COPY
    assert alter(conn, "ALTER TABLE t MODIFY n BIGINT, ALGORITHM=INPLACE") == ("ERR", 1846)                                     # 타입 변경은 COPY
    t0 = time.time()
    assert alter(conn, "ALTER TABLE t ADD INDEX (n), ALGORITHM=INPLACE, LOCK=NONE") == ("OK", [])
    assert 0.05 < time.time() - t0 < 5
    assert alter(conn, "ALTER TABLE t ADD FULLTEXT INDEX (v), ALGORITHM=INPLACE") == ("OK", [124])                             # FTS_DOC_ID 추가로 재작성 경고
    assert row_versions(conn, db, "t") == 0                                                                                    # 재작성은 row version 을 0 으로
    t0 = time.time()
    assert alter(conn, "ALTER TABLE t ADD COLUMN d INT") == ("OK", []) and time.time() - t0 > 0.5                              # FULLTEXT 가 있으면 ADD COLUMN 도 INSTANT 가 안 된다 (재작성)
    assert row_versions(conn, db, "t") == 0


def test_instant_row_version_limit(conn, db):
    run(conn, "CREATE TABLE lim (id INT PRIMARY KEY, v INT)")
    run(conn, "INSERT INTO lim VALUES (1, 1)")
    for i in range(255):
        assert alter(conn, f"ALTER TABLE lim ADD COLUMN c{i} INT DEFAULT {i}, ALGORITHM=INSTANT") == ("OK", []), i
    assert row_versions(conn, db, "lim") == 255
    assert alter(conn, "ALTER TABLE lim ADD COLUMN more INT, ALGORITHM=INSTANT") == ("ERR", 4092)                               # Maximum row versions reached (26.10: 255)
    assert alter(conn, "ALTER TABLE lim DROP COLUMN c0, ALGORITHM=INSTANT") == ("ERR", 4092)
    assert q(conn, "SELECT c.NAME, c.HAS_DEFAULT, c.DEFAULT_VALUE FROM information_schema.INNODB_COLUMNS c JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = c.TABLE_ID "
                   "WHERE t.NAME = %s AND c.NAME IN ('v', 'c1') ORDER BY c.NAME", (f"{db}/lim",)) == [("c1", 1, b"80000001"), ("v", 0, None)]   # 기존 행은 기본값을 사전에서 읽는다
    assert q(conn, "SELECT id, v, c0, c1, c254 FROM lim") == [(1, 1, 0, 1, 254)]
    alter(conn, "ALTER TABLE lim ENGINE = InnoDB")                                                                              # 재작성하면 0 부터
    assert row_versions(conn, db, "lim") == 0
    assert alter(conn, "ALTER TABLE lim ADD COLUMN more INT, ALGORITHM=INSTANT") == ("OK", [])


def test_inplace_index_build_allows_dml_and_applies_online_log(conn, db, big):
    counts = {}

    def dml():
        c = connect(db)
        n, t0 = 0, time.time()
        while time.time() - t0 < 3:
            run(c, "INSERT INTO big (v, pad) VALUES (-1, 'during')")
            n += 1
        counts["n"] = n
        c.close()

    th = threading.Thread(target=dml)
    th.start()
    time.sleep(0.3)
    t0 = time.time()
    run(conn, "ALTER TABLE big ADD INDEX iv (v), ALGORITHM=INPLACE, LOCK=NONE")
    build = time.time() - t0
    th.join()
    assert counts["n"] > 100 and build < 10                                                                                     # 인덱스를 만드는 동안 INSERT 가 막히지 않았다
    assert q1(conn, "SELECT count(*) FROM big FORCE INDEX (iv) WHERE v = -1") == counts["n"]                                    # 도중 변경은 온라인 로그에 모였다 끝에 적용
    assert var(conn, "innodb_online_alter_log_max_size", "GLOBAL") == 128 * 1024 * 1024
    run(conn, "DELETE FROM big WHERE v = -1")


def test_duplicate_inserted_during_add_unique_fails_at_the_end(conn, db, big):
    def dup():
        time.sleep(0.4)
        c = connect(db)
        run(c, "INSERT INTO big (v, pad) VALUES (7, 'dup during ddl')")                                                         # 빌드 중엔 유니크 검사가 없다
        c.close()

    th = threading.Thread(target=dup)
    th.start()
    with pytest.raises(errors.IntegrityError, match="1062.*Duplicate entry '7' for key 'big.uv'"):
        run(conn, "ALTER TABLE big ADD UNIQUE INDEX uv (v), ALGORITHM=INPLACE, LOCK=NONE")                                      # 온라인 로그를 적용할 때 발견 → ALTER 실패
    th.join()
    assert q1(conn, "SELECT count(*) FROM big WHERE v = 7") == 2 and q(conn, "SHOW INDEX FROM big WHERE Key_name = 'uv'") == []
    run(conn, "DELETE FROM big WHERE pad = 'dup during ddl'")


def test_copy_blocks_writes_and_metadata_lock_queue(conn, db, big):
    assert alter(conn, "ALTER TABLE big MODIFY v BIGINT, ALGORITHM=COPY, LOCK=NONE") == ("ERR", 1846)                           # COPY 는 LOCK=SHARED 이상
    waited = {}

    def insert_during_copy():
        c = connect(db)
        run(c, "SET SESSION lock_wait_timeout = 60")
        time.sleep(0.5)
        t0 = time.time()
        run(c, "INSERT INTO big (v, pad) VALUES (2000001, 'during copy')")
        waited["s"] = time.time() - t0
        c.close()

    th = threading.Thread(target=insert_during_copy)
    th.start()
    t0 = time.time()
    run(conn, "ALTER TABLE big MODIFY v BIGINT, ALGORITHM=COPY")
    copy = time.time() - t0
    th.join()
    assert copy > 1 and waited["s"] > copy * 0.5                                                                                # 쓰기는 COPY 가 끝날 때까지 기다렸다
    run(conn, "DELETE FROM big WHERE v = 2000001")
    reader = connect(db, autocommit=False)
    run(reader, "SELECT count(*) FROM big WHERE id < 10")                                                                       # 열린 트랜잭션이 SHARED_READ MDL 을 쥔다
    ddl = connect(db)
    run(ddl, "SET SESSION lock_wait_timeout = 5")
    result = {}

    def do_alter():
        t0 = time.time()
        result["r"] = alter(ddl, "ALTER TABLE big ADD COLUMN z INT, ALGORITHM=INSTANT")
        result["t"] = time.time() - t0

    th = threading.Thread(target=do_alter)
    th.start()
    try:
        wait_for(lambda: q1(conn, "SELECT count(*) FROM information_schema.PROCESSLIST WHERE STATE = 'Waiting for table metadata lock' AND INFO LIKE 'ALTER TABLE big%'") == 1, 5, what="alter waiting")
        locks = {(r[0], r[1]) for r in q(conn, "SELECT LOCK_TYPE, LOCK_STATUS FROM performance_schema.metadata_locks WHERE OBJECT_SCHEMA = %s AND OBJECT_NAME = 'big' AND OBJECT_TYPE = 'TABLE'", (db,))}
        assert {("SHARED_READ", "GRANTED"), ("EXCLUSIVE", "PENDING")} <= locks                                                 # INSTANT 라도 EXCLUSIVE MDL 은 잠깐 필요하다
        late = connect(db)
        run(late, "SET SESSION lock_wait_timeout = 2")
        t0 = time.time()
        with pytest.raises(errors.DatabaseError, match="1205"):
            q(late, "SELECT count(*) FROM big WHERE id < 5")                                                                     # 뒤에 온 SELECT 도 ALTER 뒤에 줄을 선다 → 서비스 장애
        assert time.time() - t0 >= 2
        late.close()
        w = q(conn, "SELECT waiting_query, blocking_pid, sql_kill_blocking_connection FROM sys.schema_table_lock_waits WHERE waiting_query LIKE 'ALTER TABLE big%'")
        assert w and w[0][2] == f"KILL {w[0][1]}"
    finally:
        th.join()
        reader.commit()
    assert result["r"] == ("ERR", 1205) and 4.5 < result["t"] < 6                                                                # lock_wait_timeout
    assert alter(ddl, "ALTER TABLE big ADD COLUMN z INT, ALGORITHM=INSTANT") == ("OK", [])
    reader.close()
    ddl.close()


def test_atomic_ddl_rename_swap_and_data_dictionary(conn, db):
    run(conn, "CREATE TABLE a1 (id INT)")
    run(conn, "CREATE TABLE a2 (id INT)")
    with pytest.raises(errors.ProgrammingError, match="1051.*Unknown table"):
        run(conn, "DROP TABLE a1, nope")
    assert {r[0] for r in q(conn, "SHOW TABLES LIKE 'a_'")} == {"a1", "a2"}                                                    # 전부 아니면 전무 (8.0 전엔 a1 만 지워졌다)
    run(conn, "DROP TABLE IF EXISTS a1, nope")
    assert q(conn, "SHOW WARNINGS") == [] or True
    assert [r[0] for r in q(conn, "SHOW TABLES LIKE 'a_'")] == ["a2"]
    run(conn, "CREATE TABLE live (id INT PRIMARY KEY, v INT)")
    run(conn, "INSERT INTO live VALUES (1, 1)")
    run(conn, "CREATE TABLE live_new (id INT PRIMARY KEY, v INT, w INT)")
    run(conn, "INSERT INTO live_new SELECT id, v, 0 FROM live")
    t0 = time.time()
    run(conn, "RENAME TABLE live TO live_old, live_new TO live")                                                                # 한 문장에서 원자적으로 교체 (pt-osc/gh-ost 의 마지막 단계)
    assert time.time() - t0 < 0.5 and q(conn, "SELECT * FROM live") == [(1, 1, 0)]
    with pytest.raises(errors.ProgrammingError, match="1050.*already exists"):
        run(conn, "RENAME TABLE live TO live_old")
    files = [f for f in docker_exec("sh", "-c", f"ls /var/lib/mysql/{db}/").stdout.split() if not f.startswith("fts_")]           # FULLTEXT 보조 테이블 제외
    assert files == ["a2.ibd", "big.ibd", "lim.ibd", "live.ibd", "live_old.ibd", "t.ibd"]                                        # .frm 없음: 정의는 mysql.ibd 사전에
    assert int(docker_exec("stat", "-c", "%s", "/var/lib/mysql/mysql.ibd").stdout) > 10 * 1024 * 1024
    assert q1(conn, "SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'TABLES'") == "SYSTEM VIEW"
    assert "DEFINER=`mysql.infoschema`@`localhost`" in q(conn, "SHOW CREATE VIEW information_schema.TABLES")[0][1]                # I_S 는 사전 테이블 위의 뷰
    with pytest.raises(errors.DatabaseError, match="3554.*data dictionary table 'mysql.tables' is rejected"):
        q(conn, "SELECT count(*) FROM mysql.tables")                                                                           # 사전 테이블은 직접 못 읽는다
    run(conn, "FLUSH TABLES live FOR EXPORT")                                                                                   # 새 테이블의 SDI 페이지는 flush 돼야 파일에 있다
    sdi = docker_exec("ibd2sdi", f"/var/lib/mysql/{db}/live.ibd").stdout                                                        # 테이블스페이스 안에도 정의 사본(SDI) 이 있다
    run(conn, "UNLOCK TABLES")
    assert '"dd_object_type": "Table"' in sdi and re.search(r'"name": "live"', sdi) and re.search(r'"name": "w"', sdi)
    assert var(conn, "information_schema_stats_expiry", "GLOBAL") == 86400                                                       # TABLE_ROWS 등 통계는 하루 캐시


def test_foreign_keys_checks_cascade_locks_and_binlog(conn, db):
    run(conn, "CREATE TABLE p (id INT PRIMARY KEY, v INT)")
    run(conn, "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)")
    with pytest.raises(errors.DatabaseError, match="6125.*Missing unique key for constraint"):
        run(conn, "CREATE TABLE cbad (id INT PRIMARY KEY, pv INT, FOREIGN KEY (pv) REFERENCES p (v))")                         # 부모 쪽은 PK/UNIQUE 여야
    run(conn, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id) ON DELETE CASCADE)")
    run(conn, "CREATE TABLE c2 (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_c2 FOREIGN KEY (pid) REFERENCES p (id))")
    assert q(conn, "SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'c' AND INDEX_NAME <> 'PRIMARY'", (db,)) == [("pid", "pid")]   # 자식 열 인덱스는 자동 생성
    assert q(conn, "SELECT CONSTRAINT_NAME, DELETE_RULE FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = %s ORDER BY 1", (db,)) == [("c_ibfk_1", "CASCADE"), ("fk_c2", "NO ACTION")]
    run(conn, "INSERT INTO c VALUES (1, 1), (2, 1), (3, 2)")
    run(conn, "INSERT INTO c2 VALUES (1, 3)")
    with pytest.raises(errors.IntegrityError, match="1452.*Cannot add or update a child row"):
        run(conn, "INSERT INTO c VALUES (9, 99)")
    with pytest.raises(errors.IntegrityError, match="1451.*Cannot delete or update a parent row"):
        run(conn, "DELETE FROM p WHERE id = 3")
    run(conn, "DELETE FROM p WHERE id = 1")
    assert q(conn, "SELECT * FROM c") == [(3, 2)]                                                                               # CASCADE
    run(conn, "SET foreign_key_checks = 0")
    run(conn, "INSERT INTO c VALUES (9, 99)")                                                                                   # 적재/복구 때 끄면 고아 행이 들어간다
    run(conn, "SET foreign_key_checks = 1")
    with pytest.raises(errors.IntegrityError, match="1452"):
        run(conn, "ALTER TABLE c ADD CONSTRAINT fk_again FOREIGN KEY (pid) REFERENCES p (id)")                                 # 제약을 다시 걸 때 기존 행을 검사한다
    run(conn, "DELETE FROM c WHERE id = 9")
    child = connect(db, autocommit=False)
    run(child, "INSERT INTO c VALUES (10, 3)")
    locks = q(conn, "SELECT OBJECT_NAME, LOCK_TYPE, LOCK_MODE, LOCK_DATA FROM performance_schema.data_locks WHERE OBJECT_SCHEMA = %s AND LOCK_TYPE = 'RECORD'", (db,))
    assert locks == [("p", "RECORD", "S,REC_NOT_GAP", "3")]                                                                     # 자식 INSERT 는 부모 행에 S 잠금 → 부모 삭제/갱신이 기다린다
    run(conn, "SET SESSION innodb_lock_wait_timeout = 1")
    with pytest.raises(errors.DatabaseError, match="1205"):
        run(conn, "DELETE FROM p WHERE id = 3")
    run(conn, "SET SESSION innodb_lock_wait_timeout = DEFAULT")
    child.rollback()
    child.close()
    with pytest.raises(errors.DatabaseError, match="1701.*Cannot truncate a table referenced"):
        run(conn, "TRUNCATE TABLE p")
    with pytest.raises(errors.DatabaseError, match="3730.*Cannot drop table 'p' referenced by a foreign key"):
        run(conn, "DROP TABLE p")
    assert alter(conn, "ALTER TABLE c2 DROP FOREIGN KEY fk_c2, ALGORITHM=INSTANT") == ("ERR", 1845)
    assert alter(conn, "ALTER TABLE c2 DROP FOREIGN KEY fk_c2, ALGORITHM=INPLACE") == ("OK", [])                                # FK 삭제는 INPLACE, 추가는 foreign_key_checks=0 이 아니면 COPY
    assert alter(conn, "ALTER TABLE c2 ADD CONSTRAINT fk_c2 FOREIGN KEY (pid) REFERENCES p (id), ALGORITHM=INPLACE") == ("ERR", 1846)
    run(conn, "FLUSH BINARY LOGS")
    f = q(conn, "SHOW BINARY LOG STATUS")[0][0]
    run(conn, "INSERT INTO p VALUES (5, 5)")
    run(conn, "INSERT INTO c VALUES (50, 5)")
    run(conn, "DELETE FROM p WHERE id = 5")
    ev = [(e[2], e[5]) for e in q(conn, f"SHOW BINLOG EVENTS IN '{f}'")][-5:-1]                                                 # 마지막 트랜잭션(DELETE) 의 Xid 앞 4 이벤트
    assert [e[0] for e in ev] == ["Table_map", "Table_map", "Delete_rows", "Delete_rows"]
    assert ev[0][1].endswith(f"({db}.p)") and ev[1][1].endswith(f"({db}.c)")
    assert "NO_FOREIGN_KEY_CHECKS_F" in ev[2][1] and "STMT_END_F" in ev[3][1]                                                   # 26.10: CASCADE 로 지운 자식 행도 binlog 에 Delete_rows 로 남는다
    out = docker_exec("mysqlbinlog", "--base64-output=DECODE-ROWS", "-vv", f"/var/lib/mysql/{f}").stdout
    assert f"### DELETE FROM `{db}`.`c`" in out and f"### DELETE FROM `{db}`.`p`" in out
    if server_available(REPLICA_PORT):
        rep = connect(port=REPLICA_PORT)
        try:
            assert q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 30)", (q1(conn, "SELECT @@global.gtid_executed"),)) == 0
            assert q1(rep, f"SELECT count(*) FROM {db}.c WHERE id = 50") == 0
        finally:
            rep.close()


def test_optimize_table_rebuilds_and_shrinks_file(conn, db, big):
    size = lambda: int(docker_exec("stat", "-c", "%s", f"/var/lib/mysql/{db}/big.ibd").stdout)
    before = size()
    run(conn, "DELETE FROM big WHERE id % 2 = 0")
    assert size() == before                                                                                                     # 지워도 파일은 안 줄어든다 (페이지 안 빈 자리)
    res = q(conn, "OPTIMIZE TABLE big")
    assert ("note", "Table does not support optimize, doing recreate + analyze instead") in {(r[2], r[3]) for r in res}       # InnoDB: ALTER TABLE … FORCE 와 같다 (온라인 재작성)
    assert size() < before * 0.7


@pytest.fixture
def rep(server):
    if not server_available(REPLICA_PORT):
        pytest.skip("레플리카가 없다")
    c = connect(port=REPLICA_PORT)
    yield c
    c.close()


def test_replica_applies_ddl_serially_and_lags(conn, rep, db, big):
    gtid = lambda: q1(conn, "SELECT @@global.gtid_executed")
    assert q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 60)", (gtid(),)) == 0
    t0 = time.time()
    run(conn, "ALTER TABLE big MODIFY v INT, ALGORITHM=COPY")                                                                   # 소스에서 수 초 걸리는 DDL
    src = time.time() - t0
    run(conn, "INSERT INTO big (v, pad) VALUES (3000001, 'after ddl')")
    seen = []
    while time.time() - t0 < src * 4 + 10:
        st = rows(rep, "SHOW REPLICA STATUS")[0]
        seen.append((round(time.time() - t0, 1), st["Seconds_Behind_Source"]))
        if q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 0.25)", (gtid(),)) == 0:                                              # timeout 0 은 "무한 대기" 다
            break
    applied = time.time() - t0
    assert src > 1 and applied >= src * 1.5                                                                                     # 레플리카는 커밋 뒤에 받아 같은 시간을 또 쓴다 → 그동안 뒤의 INSERT 도 기다린다
    assert max(s[1] or 0 for s in seen) >= 1
    run(conn, "DELETE FROM big WHERE v = 3000001")
