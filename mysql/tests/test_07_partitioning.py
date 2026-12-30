"""notes/07-partitioning.md 의 증거. RANGE COLUMNS/LIST COLUMNS/HASH/KEY 파티션, 파티션별 .ibd, 프루닝(EXPLAIN partitions 열),
유니크 키 규칙(1503)/FK 불가(1506), 파티션 관리(DROP/REORGANIZE/TRUNCATE/EXCHANGE), 파티션 키 UPDATE 로 행 이동, 범위 밖 값(1526),
NULL 처리, 서브파티션, 파티션 수 한계."""
import pytest
from mysql.connector import errors

from conftest import DATADIR, docker_exec, q, q1, rows, run

S = lambda n: f"(WITH RECURSIVE x(seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM x WHERE seq < {n}) SELECT seq FROM x) sq"  # noqa: E731


def ex(conn, sql):
    return rows(conn, "EXPLAIN FORMAT=TRADITIONAL " + sql)[0]


def parts(conn, db, table):
    return {r[0]: r[1] for r in q(conn, "SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
                                        "AND PARTITION_NAME IS NOT NULL ORDER BY PARTITION_ORDINAL_POSITION", (db, table))}


def files(db, prefix):
    return sorted(n for n in docker_exec("ls", f"{DATADIR}/{db}").stdout.split() if n.startswith(prefix))


@pytest.fixture(scope="module", autouse=True)
def ev(conn):
    run(conn, "SET SESSION cte_max_recursion_depth = 1000000")
    run(conn, """CREATE TABLE ev (id BIGINT NOT NULL AUTO_INCREMENT, ts DATETIME NOT NULL, v INT, PRIMARY KEY (id, ts), INDEX (ts))
                 PARTITION BY RANGE COLUMNS (ts) (
                   PARTITION p2026_01 VALUES LESS THAN ('2026-02-01'),
                   PARTITION p2026_02 VALUES LESS THAN ('2026-03-01'),
                   PARTITION p2026_03 VALUES LESS THAN ('2026-04-01'),
                   PARTITION pmax VALUES LESS THAN (MAXVALUE))""")
    run(conn, f"INSERT INTO ev (ts, v) SELECT date_add('2026-01-01', INTERVAL seq * 2 HOUR), seq FROM {S(2000)}")
    run(conn, "ANALYZE TABLE ev")


def test_each_partition_is_its_own_tablespace(conn, db):
    assert files(db, "ev") == ["ev#p#p2026_01.ibd", "ev#p#p2026_02.ibd", "ev#p#p2026_03.ibd", "ev#p#pmax.ibd"]     # 테이블 하나 = 파티션 수만큼 .ibd
    names = [r[0] for r in q(conn, "SELECT NAME FROM information_schema.INNODB_TABLES WHERE NAME LIKE %s ORDER BY NAME", (f"{db}/ev#p#%",))]
    assert names == [f"{db}/ev#p#p2026_01", f"{db}/ev#p#p2026_02", f"{db}/ev#p#p2026_03", f"{db}/ev#p#pmax"]          # InnoDB 에겐 테이블 4개
    p = rows(conn, "SELECT PARTITION_NAME, PARTITION_METHOD, PARTITION_EXPRESSION, PARTITION_DESCRIPTION, TABLE_ROWS FROM information_schema.PARTITIONS "
                   "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'ev' ORDER BY PARTITION_ORDINAL_POSITION", (db,))
    assert [(r["PARTITION_NAME"], r["PARTITION_METHOD"], r["PARTITION_DESCRIPTION"]) for r in p] == [
        ("p2026_01", "RANGE COLUMNS", "'2026-02-01'"), ("p2026_02", "RANGE COLUMNS", "'2026-03-01'"), ("p2026_03", "RANGE COLUMNS", "'2026-04-01'"), ("pmax", "RANGE COLUMNS", "MAXVALUE")]
    assert all(r["PARTITION_EXPRESSION"] == "`ts`" for r in p)
    assert 300 < p[0]["TABLE_ROWS"] < 400 and p[3]["TABLE_ROWS"] > 800                                                # 1월 372시간/2 = 372 행 (추정치)
    assert q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_02)") == 336                                             # 2월 28일 × 12


def test_pruning_shows_in_explain_partitions_column(conn):
    assert ex(conn, "SELECT * FROM ev WHERE ts = '2026-02-10'")["partitions"] == "p2026_02"
    assert ex(conn, "SELECT * FROM ev WHERE ts BETWEEN '2026-02-10' AND '2026-03-05'")["partitions"] == "p2026_02,p2026_03"
    assert ex(conn, "SELECT * FROM ev WHERE v = 5")["partitions"] == "p2026_01,p2026_02,p2026_03,pmax"                # 파티션 키가 조건에 없다
    assert ex(conn, "SELECT * FROM ev WHERE date(ts) = '2026-02-10'")["partitions"] == "p2026_01,p2026_02,p2026_03,pmax"   # 함수로 감싸면 프루닝 못 한다
    assert ex(conn, "SELECT * FROM ev WHERE year(ts) = 2026 AND month(ts) = 2")["partitions"] == "p2026_01,p2026_02,p2026_03,pmax"
    r = ex(conn, "SELECT * FROM ev PARTITION (p2026_02, p2026_03) WHERE v = 5")
    assert r["partitions"] == "p2026_02,p2026_03"                                                                       # 명시적 파티션 선택
    run(conn, "CREATE TABLE lookup (ts DATETIME PRIMARY KEY)")
    run(conn, "INSERT INTO lookup VALUES ('2026-02-10 00:00:00'), ('2026-02-11 00:00:00')")
    plan = rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT * FROM lookup l JOIN ev ON ev.ts = l.ts")
    assert [(r["table"], r["partitions"]) for r in plan] == [("l", None), ("ev", "p2026_01,p2026_02,p2026_03,pmax")]   # 조인 값은 실행 때 정해져 EXPLAIN 엔 전부 (동적 프루닝)
    assert "Index lookup on ev using ts in partitions (p2026_01,p2026_02,p2026_03,pmax) (ts = l.ts)" in q(conn, "EXPLAIN FORMAT=TREE SELECT * FROM lookup l JOIN ev ON ev.ts = l.ts")[0][0]
    assert q1(conn, "SELECT count(*) FROM lookup l JOIN ev ON ev.ts = l.ts") == 2


def test_unique_keys_must_include_partition_columns_and_no_foreign_keys(conn):
    with pytest.raises(errors.DatabaseError, match="1503.*A UNIQUE INDEX must include all columns in the table's partitioning function"):
        run(conn, "ALTER TABLE ev ADD UNIQUE (v)")
    run(conn, "ALTER TABLE ev ADD UNIQUE (v, ts)")                                                                     # 파티션 열을 포함하면 된다 (파티션 안에서만 유일성 검사)
    run(conn, "ALTER TABLE ev DROP INDEX v")
    with pytest.raises(errors.DatabaseError, match="1503.*A PRIMARY KEY must include all columns"):
        run(conn, "CREATE TABLE bad (id INT, n INT, PRIMARY KEY (id)) PARTITION BY RANGE (n) (PARTITION p0 VALUES LESS THAN (10))")
    run(conn, "CREATE TABLE plain (id INT PRIMARY KEY)")
    with pytest.raises(errors.DatabaseError, match="1506.*Foreign keys are not yet supported in conjunction with partitioning"):
        run(conn, "CREATE TABLE child (id INT PRIMARY KEY, ev_id BIGINT, ts DATETIME, FOREIGN KEY (ev_id, ts) REFERENCES ev (id, ts))")
    with pytest.raises(errors.DatabaseError, match="1506"):
        run(conn, "ALTER TABLE ev ADD FOREIGN KEY (v) REFERENCES plain (id)")


def test_update_of_partition_key_moves_row_and_out_of_range_insert_fails(conn, db):
    before = parts(conn, db, "ev")
    run(conn, "UPDATE ev SET ts = '2026-03-15' WHERE id = 1")                                                           # 1월 → 3월
    assert q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_03) WHERE id = 1") == 1
    assert q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_01) WHERE id = 1") == 0
    run(conn, "ANALYZE TABLE ev")
    after = parts(conn, db, "ev")
    assert after["p2026_03"] == before["p2026_03"] + 1 and after["p2026_01"] == before["p2026_01"] - 1
    run(conn, "CREATE TABLE rn (id INT, n INT, PRIMARY KEY (id, n)) PARTITION BY RANGE (n) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))")
    with pytest.raises(errors.DatabaseError, match="1526.*Table has no partition for value 25"):
        run(conn, "INSERT INTO rn VALUES (1, 25)")                                                                     # MAXVALUE 파티션이 없으면 거부


def test_partition_management_drop_reorganize_truncate(conn, db):
    total = q1(conn, "SELECT count(*) FROM ev")
    jan = q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_01)")
    run(conn, "ALTER TABLE ev DROP PARTITION p2026_01")                                                                # 행 삭제가 아니라 파일 삭제 (DELETE 보다 훨씬 싸다)
    assert q1(conn, "SELECT count(*) FROM ev") == total - jan
    assert files(db, "ev") == ["ev#p#p2026_02.ibd", "ev#p#p2026_03.ibd", "ev#p#pmax.ibd"]
    with pytest.raises(errors.DatabaseError, match="1493.*VALUES LESS THAN value must be strictly increasing"):
        run(conn, "ALTER TABLE ev ADD PARTITION (PARTITION p2026_04 VALUES LESS THAN ('2026-05-01'))")                 # MAXVALUE 뒤엔 ADD 못 한다
    pmax = q1(conn, "SELECT count(*) FROM ev PARTITION (pmax)")
    run(conn, "ALTER TABLE ev REORGANIZE PARTITION pmax INTO (PARTITION p2026_04 VALUES LESS THAN ('2026-05-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))")
    assert q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_04)") + q1(conn, "SELECT count(*) FROM ev PARTITION (pmax)") == pmax   # 행을 나눠 담는다
    feb = q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_02)")
    run(conn, "ALTER TABLE ev TRUNCATE PARTITION p2026_02")
    assert q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_02)") == 0 and q1(conn, "SELECT count(*) FROM ev") == total - jan - feb


def test_exchange_partition_swaps_a_plain_table_in(conn, db):
    run(conn, "CREATE TABLE stage LIKE ev")                                                                            # LIKE 는 파티션 정의까지 복사한다
    assert len(parts(conn, db, "stage")) == len(parts(conn, db, "ev"))
    run(conn, "ALTER TABLE stage REMOVE PARTITIONING")                                                                 # 교환 상대는 파티션 없는 같은 구조여야 한다
    run(conn, f"INSERT INTO stage (ts, v) SELECT date_add('2026-02-01', INTERVAL seq HOUR), seq FROM {S(100)}")
    run(conn, "ALTER TABLE ev EXCHANGE PARTITION p2026_02 WITH TABLE stage")                                           # 적재 테이블을 통째로 파티션 자리에 (메타데이터 교환)
    assert q1(conn, "SELECT count(*) FROM ev PARTITION (p2026_02)") == 100 and q1(conn, "SELECT count(*) FROM stage") == 0
    run(conn, "INSERT INTO stage (ts, v) VALUES ('2026-03-05 12:34:56', -1)")
    with pytest.raises(errors.DatabaseError, match="1737.*Found a row that does not match the partition"):
        run(conn, "ALTER TABLE ev EXCHANGE PARTITION p2026_02 WITH TABLE stage")                                       # 기본은 행을 검증한다
    run(conn, "ALTER TABLE ev EXCHANGE PARTITION p2026_02 WITH TABLE stage WITHOUT VALIDATION")
    assert q1(conn, "SELECT count(*) FROM ev WHERE v = -1") == 1                                                      # 잘못된 파티션에 들어간 행: ts 조건 없이는 보인다
    assert q1(conn, "SELECT count(*) FROM ev WHERE v = -1 AND ts = '2026-03-05 12:34:56'") == 0                       # 프루닝이 p2026_03 만 봐서 못 찾는다
    assert ex(conn, "SELECT * FROM ev WHERE ts = '2026-03-05 12:34:56'")["partitions"] == "p2026_03"
    assert ex(conn, "SELECT * FROM ev PARTITION (p2026_02) WHERE ts = '2026-03-05 12:34:56'")["partitions"] is None   # 명시 선택 ∩ 프루닝 = 공집합
    run(conn, "ALTER TABLE ev EXCHANGE PARTITION p2026_02 WITH TABLE stage WITHOUT VALIDATION")                       # 되돌린다


def test_list_hash_key_and_nulls(conn, db):
    run(conn, "CREATE TABLE lst (id INT, region VARCHAR(4) NOT NULL, PRIMARY KEY (id, region)) PARTITION BY LIST COLUMNS (region) "
              "(PARTITION pasia VALUES IN ('kr', 'jp'), PARTITION pwest VALUES IN ('us', 'eu'))")
    with pytest.raises(errors.DatabaseError, match="1526.*Table has no partition for value from column_list"):
        run(conn, "INSERT INTO lst VALUES (1, 'xx')")
    run(conn, "INSERT IGNORE INTO lst VALUES (1, 'xx')")                                                               # IGNORE 면 조용히 버린다
    assert q1(conn, "SELECT count(*) FROM lst") == 0
    run(conn, "CREATE TABLE h (id INT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 4")
    run(conn, f"INSERT INTO h SELECT seq, seq FROM {S(1000)}")
    run(conn, "ANALYZE TABLE h")
    assert parts(conn, db, "h") == {"p0": 250, "p1": 250, "p2": 250, "p3": 250}                                          # MOD(id, 4)
    assert ex(conn, "SELECT * FROM h WHERE id = 6")["partitions"] == "p2"
    assert ex(conn, "SELECT * FROM h WHERE id BETWEEN 6 AND 7")["partitions"] == "p2,p3"                                # 짧은 범위는 값마다 계산
    assert ex(conn, "SELECT * FROM h WHERE id BETWEEN 6 AND 100")["partitions"] == "p0,p1,p2,p3"
    run(conn, "ALTER TABLE h ADD PARTITION PARTITIONS 2")                                                              # HASH 는 재분배 (전부 다시 쓴다)
    run(conn, "ANALYZE TABLE h")
    assert len(parts(conn, db, "h")) == 6 and sum(parts(conn, db, "h").values()) in range(900, 1100)
    run(conn, "CREATE TABLE k (id INT PRIMARY KEY, s VARCHAR(20)) PARTITION BY KEY () PARTITIONS 3")                    # KEY () 는 PK 를 쓴다
    assert q1(conn, "SELECT PARTITION_EXPRESSION FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'k' LIMIT 1", (db,)) is None
    run(conn, "CREATE TABLE rnn (id INT, n INT) PARTITION BY RANGE (n) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))")
    run(conn, "INSERT INTO rnn VALUES (1, NULL), (2, 5), (3, 15)")
    assert q1(conn, "SELECT count(*) FROM rnn PARTITION (p0)") == 2                                                    # RANGE 에서 NULL 은 가장 작은 값 → 첫 파티션
    with pytest.raises(errors.DatabaseError, match="1048"):
        run(conn, "INSERT INTO lst VALUES (3, NULL)")                                                                  # (LIST 는 NULL 을 VALUES IN (NULL) 로 명시해야 한다)


def test_subpartitions_and_partition_count_limit(conn, db):
    run(conn, "CREATE TABLE sp (id INT, ts DATE NOT NULL, PRIMARY KEY (id, ts)) PARTITION BY RANGE (YEAR(ts)) SUBPARTITION BY HASH (id) SUBPARTITIONS 2 "
              "(PARTITION p2025 VALUES LESS THAN (2026), PARTITION p2026 VALUES LESS THAN (2027))")
    assert q(conn, "SELECT PARTITION_NAME, SUBPARTITION_NAME FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'sp' ORDER BY 1, 2", (db,)) == [
        ("p2025", "p2025sp0"), ("p2025", "p2025sp1"), ("p2026", "p2026sp0"), ("p2026", "p2026sp1")]
    assert files(db, "sp") == ["sp#p#p2025#sp#p2025sp0.ibd", "sp#p#p2025#sp#p2025sp1.ibd", "sp#p#p2026#sp#p2026sp0.ibd", "sp#p#p2026#sp#p2026sp1.ibd"]
    run(conn, "CREATE TABLE many (id INT PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 1024")
    assert len(files(db, "many")) == 1024                                                                              # 파일 1024 개 (open_files_limit, 열기 비용)
    with pytest.raises(errors.DatabaseError, match="1499.*Too many partitions"):
        run(conn, "CREATE TABLE toomany (id INT PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 8193")                  # 최대 8192
    run(conn, "DROP TABLE many")
