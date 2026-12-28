"""notes/08-partitioning.md 의 증거. 선언적 파티셔닝의 라우팅/프루닝(플랜·실행 시점)/행 이동/ATTACH·DETACH/인덱스/제약/partitionwise/플래닝 비용을 확인한다."""
import time

import psycopg
import pytest

from conftest import connect, q, q1, rows, run


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "SET timezone = 'UTC'")                                                                 # 경계 문자열이 세션 타임존으로 해석된다
    run(conn, "CREATE TABLE ev (id int, ts timestamptz NOT NULL, v int) PARTITION BY RANGE (ts)")
    for m in (1, 2, 3):
        run(conn, f"CREATE TABLE ev_2024_{m:02d} PARTITION OF ev FOR VALUES FROM ('2024-{m:02d}-01') TO ('2024-{m + 1:02d}-01')")
    run(conn, "INSERT INTO ev SELECT i, '2024-01-01'::timestamptz + (i || ' hours')::interval, i % 10 FROM generate_series(0, 2183) i")   # 1~3월 매 시간
    run(conn, "ANALYZE ev")


def explain(conn, sql, **opts):
    o = ", ".join(f"{k} {str(v).lower()}" for k, v in {"costs": False, **opts}.items())
    return "\n".join(r[0] for r in q(conn, f"EXPLAIN ({o}) {sql}"))


def scanned(txt):
    return sorted({line.split(" on ")[1].split()[0] for line in txt.splitlines() if " Scan on ev_" in line or " Scan using " in line and " on ev_" in line})


# ---- 라우팅과 카탈로그 ----

def test_rows_are_routed_and_catalog_shows_tree(conn):
    assert q(conn, "SELECT tableoid::regclass::text, count(*) FROM ev GROUP BY 1 ORDER BY 1") == [("ev_2024_01", 744), ("ev_2024_02", 696), ("ev_2024_03", 744)]
    assert q1(conn, "SELECT relkind FROM pg_class WHERE relname = 'ev'") == "p" and q1(conn, "SELECT pg_relation_size('ev')") == 0   # 부모는 데이터가 없는 껍데기
    assert q(conn, "SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = 'ev'::regclass ORDER BY 1") == [("ev_2024_01",), ("ev_2024_02",), ("ev_2024_03",)]
    assert q1(conn, "SELECT pg_get_expr(relpartbound, oid) FROM pg_class WHERE relname = 'ev_2024_02'") == "FOR VALUES FROM ('2024-02-01 00:00:00+00') TO ('2024-03-01 00:00:00+00')"
    assert q1(conn, "SELECT pg_get_partkeydef('ev'::regclass)") == "RANGE (ts)"
    tree = rows(conn, "SELECT relid::regclass::text AS rel, parentrelid::regclass::text AS parent, isleaf, level FROM pg_partition_tree('ev') ORDER BY level, rel")
    assert tree[0] == {"rel": "ev", "parent": None, "isleaf": False, "level": 0} and all(t["isleaf"] and t["level"] == 1 for t in tree[1:])
    with pytest.raises(psycopg.errors.CheckViolation, match="no partition of relation \"ev\" found for row"):
        run(conn, "INSERT INTO ev VALUES (1, '2024-04-01', 0)")                                   # 23514
    run(conn, "CREATE TABLE ev_default PARTITION OF ev DEFAULT")
    run(conn, "INSERT INTO ev VALUES (-1, '2024-04-01', 0)")
    assert q1(conn, "SELECT tableoid::regclass::text FROM ev WHERE id = -1") == "ev_default"


def test_default_partition_blocks_new_partition_with_overlapping_rows(conn):
    with pytest.raises(psycopg.errors.CheckViolation, match="updated partition constraint for default partition \"ev_default\" would be violated by some row"):
        run(conn, "CREATE TABLE ev_2024_04 PARTITION OF ev FOR VALUES FROM ('2024-04-01') TO ('2024-05-01')")   # default 에 4월 행이 있다
    run(conn, "DELETE FROM ev WHERE id = -1")
    run(conn, "CREATE TABLE ev_2024_04 PARTITION OF ev FOR VALUES FROM ('2024-04-01') TO ('2024-05-01')")       # default 를 스캔해 확인한 뒤 성공


# ---- 프루닝 ----

def test_plan_time_pruning(conn):
    txt = explain(conn, "SELECT count(*) FROM ev WHERE ts >= '2024-03-01'")
    assert scanned(txt) == ["ev_2024_03", "ev_2024_04", "ev_default"]                               # 1,2월은 계획에서 빠진다 (default 는 못 뺀다)
    assert scanned(explain(conn, "SELECT * FROM ev WHERE ts = '2024-02-14 12:00+09'")) == ["ev_2024_02"] and "Append" not in explain(conn, "SELECT * FROM ev WHERE ts = '2024-02-14 12:00+09'")   # 하나면 Append 도 없다
    run(conn, "SET enable_partition_pruning = off")
    assert len(scanned(explain(conn, "SELECT count(*) FROM ev WHERE ts >= '2024-03-01'"))) == 5
    run(conn, "RESET enable_partition_pruning")
    assert len(scanned(explain(conn, "SELECT count(*) FROM ev WHERE date_trunc('month', ts) = '2024-02-01'"))) == 5   # 키에 함수를 씌우면 프루닝 불가
    assert len(scanned(explain(conn, "SELECT count(*) FROM ev WHERE v = 3"))) == 5                   # 키가 아닌 열: 전부
    assert scanned(explain(conn, "SELECT count(*) FROM ev WHERE ts >= now() - interval '100 years' AND ts < '2024-02-01'")) == ["ev_2024_01", "ev_default"]   # 상수 조건으론 1월만 남지만 default 는 STABLE 함수(now) 조건을 실행 시점에야 판단한다


def test_execution_time_pruning(conn):
    run(conn, "CREATE TABLE picks (ts timestamptz)")
    run(conn, "INSERT INTO picks VALUES ('2024-02-10')")
    txt = explain(conn, "SELECT count(*) FROM ev WHERE ts = (SELECT ts FROM picks)", analyze=True, timing=False, summary=False)
    assert txt.count("(never executed)") == 4 and "Subplans Removed" not in txt                      # 값이 실행 중(InitPlan) 에 정해지는 조건: 자식 5개 중 4개를 실행 시점에 건너뜀 (계획엔 남는다)
    run(conn, "PREPARE p08 (timestamptz) AS SELECT count(*) FROM ev WHERE ts = $1")
    run(conn, "SET plan_cache_mode = force_generic_plan")
    txt = explain(conn, "EXECUTE p08('2024-02-10')", analyze=True, timing=False, summary=False)
    assert "Subplans Removed: 4" in txt and "ev_2024_02" in txt                                      # generic plan: 파라미터는 실행 시작(init) 때 알 수 있어 그때 가지치기 → Subplans Removed
    run(conn, "RESET plan_cache_mode; DEALLOCATE p08")
    txt = explain(conn, "SELECT count(*) FROM ev WHERE ts >= now() - interval '100 years' AND ts < '2024-02-01'", analyze=True, timing=False, summary=False)
    assert "ev_2024_01" in txt and "Subplans Removed" not in txt                                     # now() 는 "초기 실행 시점(init)" 에 평가돼 이미 걸러져 있음


# ---- 행 이동, 제약, 인덱스 ----

def test_update_moves_row_across_partitions(conn):
    old = q1(conn, "SELECT ctid::text FROM ev WHERE id = 100")
    assert q1(conn, "SELECT tableoid::regclass::text FROM ev WHERE id = 100") == "ev_2024_01"
    run(conn, "UPDATE ev SET ts = '2024-03-15' WHERE id = 100")
    assert q1(conn, "SELECT tableoid::regclass::text FROM ev WHERE id = 100") == "ev_2024_03"       # DELETE + INSERT 로 옮겨진다 (트리거는 각 파티션의 DELETE/INSERT 로 본다)
    assert q1(conn, "SELECT count(*) FROM ev_2024_01 WHERE id = 100") == 0 and q1(conn, "SELECT ctid::text FROM ev WHERE id = 100") != old
    run(conn, "UPDATE ev SET ts = '2024-01-05 04:00+09' WHERE id = 100")


def test_unique_must_include_partition_key_and_partitioned_index(conn):
    with pytest.raises(psycopg.errors.FeatureNotSupported) as e:
        run(conn, "ALTER TABLE ev ADD CONSTRAINT ev_id_uq UNIQUE (id)")                             # 0A000
    assert "UNIQUE constraint on partitioned table must include all partitioning columns" in str(e.value)
    run(conn, "ALTER TABLE ev ADD CONSTRAINT ev_id_ts_uq UNIQUE (id, ts)")                           # 파티션마다 (id, ts) 유니크 = 전역 유니크 (키가 파티션을 결정하므로)
    run(conn, "CREATE INDEX ev_v ON ev (v)")                                                         # 부모에 만들면 모든 파티션에 생긴다
    idx = q(conn, "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = 'ev_v'::regclass ORDER BY 1")
    assert [r[0] for r in idx] == ["ev_2024_01_v_idx", "ev_2024_02_v_idx", "ev_2024_03_v_idx", "ev_2024_04_v_idx", "ev_default_v_idx"]
    assert q1(conn, "SELECT relkind FROM pg_class WHERE relname = 'ev_v'") == "I"                    # 파티션드 인덱스 (데이터 없음)
    run(conn, "CREATE TABLE ev_2024_05 PARTITION OF ev FOR VALUES FROM ('2024-05-01') TO ('2024-06-01')")
    assert q1(conn, "SELECT count(*) FROM pg_indexes WHERE tablename = 'ev_2024_05'") == 2          # 새 파티션도 자동으로 (id,ts) 유니크 + v 인덱스
    assert "Bitmap Index Scan on ev_2024_02_v_idx" in explain(conn, "SELECT * FROM ev WHERE ts = '2024-02-10' AND v = 3")   # 프루닝된 파티션의 자기 인덱스를 쓴다


def test_attach_and_detach_concurrently(conn):
    run(conn, "CREATE TABLE ev_2023_12 (LIKE ev INCLUDING ALL)")                                      # 기존 테이블을 파티션으로
    run(conn, "INSERT INTO ev_2023_12 VALUES (9001, '2023-12-15', 1)")
    run(conn, "ALTER TABLE ev_2023_12 ADD CONSTRAINT pre CHECK (ts >= '2023-12-01' AND ts < '2024-01-01')")   # 미리 CHECK 가 있으면 ATTACH 가 검증 스캔을 건너뛴다
    run(conn, "ALTER TABLE ev ATTACH PARTITION ev_2023_12 FOR VALUES FROM ('2023-12-01') TO ('2024-01-01')")
    assert q1(conn, "SELECT tableoid::regclass::text FROM ev WHERE id = 9001") == "ev_2023_12"
    run(conn, "ALTER TABLE ev_2023_12 DROP CONSTRAINT pre")
    assert q1(conn, "SELECT count(*) FROM pg_constraint WHERE conrelid = 'ev_2024_01'::regclass AND contype = 'c'") == 0   # 파티션 경계는 CHECK 제약이 아니라 relpartbound
    with pytest.raises(psycopg.errors.ActiveSqlTransaction):
        with connect(conn.info.dbname, autocommit=False) as c:
            c.execute("ALTER TABLE ev DETACH PARTITION ev_2024_01 CONCURRENTLY")                      # 트랜잭션 블록 안에선 불가
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState, match="cannot detach partitions concurrently when a default partition exists"):
        run(conn, "ALTER TABLE ev DETACH PARTITION ev_2024_01 CONCURRENTLY")
    run(conn, "ALTER TABLE ev DETACH PARTITION ev_default")                                            # default 가 있으면 CONCURRENTLY 불가 → 먼저 떼어 낸다
    run(conn, "ALTER TABLE ev DETACH PARTITION ev_2024_01 CONCURRENTLY")                              # 2 트랜잭션: 읽기를 막지 않는다
    assert q1(conn, "SELECT count(*) FROM ev") == 1 + 696 + 744                                       # 1월 744 행이 빠진다 (id=100 은 1월로 돌려놨었다)
    assert q1(conn, "SELECT count(*) FROM ev_2024_01") == 744                                          # 독립 테이블로 남는다
    assert q(conn, "SELECT contype, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'ev_2024_01'::regclass ORDER BY 1") == [("n", "NOT NULL ts"), ("u", "UNIQUE (id, ts)")]   # 19: 옛 경계가 CHECK 로 남지 않는다 (NOT NULL 은 18+ 부터 카탈로그 제약)
    run(conn, "ALTER TABLE ev ATTACH PARTITION ev_2024_01 FOR VALUES FROM ('2024-01-01') TO ('2024-02-01')")
    run(conn, "ALTER TABLE ev ATTACH PARTITION ev_default DEFAULT")
    assert q1(conn, "SELECT count(*) FROM ev") == 1 + 744 + 696 + 744


# ---- LIST/HASH, partitionwise, 플래닝 비용 ----

def test_list_and_hash_partitions(conn):
    run(conn, "CREATE TABLE byregion (region text, v int) PARTITION BY LIST (region)")
    run(conn, "CREATE TABLE byregion_kr PARTITION OF byregion FOR VALUES IN ('seoul', 'busan')")
    run(conn, "CREATE TABLE byregion_other PARTITION OF byregion DEFAULT")
    run(conn, "INSERT INTO byregion VALUES ('seoul', 1), ('busan', 2), ('tokyo', 3)")
    assert q(conn, "SELECT tableoid::regclass::text, count(*) FROM byregion GROUP BY 1 ORDER BY 1") == [("byregion_kr", 2), ("byregion_other", 1)]
    run(conn, "CREATE TABLE byhash (id int, v int) PARTITION BY HASH (id)")
    for i in range(4):
        run(conn, f"CREATE TABLE byhash_{i} PARTITION OF byhash FOR VALUES WITH (MODULUS 4, REMAINDER {i})")
    run(conn, "INSERT INTO byhash SELECT i, i FROM generate_series(1, 10000) i")
    counts = [r[0] for r in q(conn, "SELECT count(*) FROM byhash GROUP BY tableoid ORDER BY tableoid")]
    assert len(counts) == 4 and all(2300 < c < 2700 for c in counts)                                  # 해시로 고르게
    assert q1(conn, "SELECT count(*) FROM byhash WHERE id = 77") == 1
    assert "Append" not in explain(conn, "SELECT * FROM byhash WHERE id = 77")                          # = 조건은 해시로 한 파티션만


def test_partitionwise_join_and_aggregate(conn):
    for t in ("j1", "j2"):                                                                              # 경계가 똑같은 두 테이블
        run(conn, f"CREATE TABLE {t} (id int, ts timestamptz NOT NULL, v int) PARTITION BY RANGE (ts)")
        for m in (1, 2, 3):
            run(conn, f"CREATE TABLE {t}_{m} PARTITION OF {t} FOR VALUES FROM ('2024-{m:02d}-01') TO ('2024-{m + 1:02d}-01')")
        run(conn, f"INSERT INTO {t} SELECT i, '2024-01-01'::timestamptz + (i || ' hours')::interval, i % 10 FROM generate_series(0, 2183) i")
        run(conn, f"ANALYZE {t}")
    sql = "SELECT count(*) FROM j1 a JOIN j2 b ON a.ts = b.ts AND a.id = b.id"
    txt = explain(conn, sql)
    assert txt.count("Hash Join") == 1 and txt.count("Append") == 2                                     # 기본(off): Append 두 개를 통째로 조인
    run(conn, "SET enable_partitionwise_join = on")
    txt = explain(conn, sql)
    assert txt.count("Hash Join") == 3 and txt.count("Append") == 1                                     # 같은 경계끼리 파티션 쌍으로 조인 (Append 아래 조인 3개)
    run(conn, "RESET enable_partitionwise_join")
    sql = "SELECT ts, count(*) FROM j1 GROUP BY ts"
    assert explain(conn, sql).count("HashAggregate") == 1
    run(conn, "SET enable_partitionwise_aggregate = on")
    assert explain(conn, sql).count("HashAggregate") == 3                                                # 파티션마다 따로 집계 (GROUP BY 에 파티션 키가 있어야 완전 분리)
    run(conn, "RESET enable_partitionwise_aggregate")


def test_many_partitions_cost_planning_time(conn):
    run(conn, "CREATE TABLE many (id int, k int) PARTITION BY LIST (k)")
    for i in range(300):
        run(conn, f"CREATE TABLE many_{i} PARTITION OF many FOR VALUES IN ({i})")
    run(conn, "CREATE TABLE few (id int, k int) PARTITION BY LIST (k)")
    for i in range(2):
        run(conn, f"CREATE TABLE few_{i} PARTITION OF few FOR VALUES IN ({i})")
    def planning_ms(sql):
        return min(q1(conn, f"EXPLAIN (FORMAT JSON, SUMMARY ON) {sql}")[0]["Planning Time"] for _ in range(5))
    pruned = planning_ms("SELECT * FROM many WHERE k = 7")
    unpruned = planning_ms("SELECT * FROM many WHERE id = 7")
    few = planning_ms("SELECT * FROM few WHERE id = 7")
    assert unpruned > few * 10 and unpruned > pruned * 3                                               # 프루닝 못 하는 쿼리는 파티션 수에 비례해 플래닝(잠금·통계) 비용이 든다
    assert q1(conn, "SELECT count(*) FROM pg_locks WHERE locktype = 'relation' AND pid = pg_backend_pid() AND relation <> 'pg_locks'::regclass") == 0   # autocommit 이라 플래닝이 잡은 300개 잠금은 문장 끝에 풀렸다
