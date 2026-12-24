"""notes/08-materialized-views.md 의 증거. 동기 MV(rollup) 와 비동기 MV 의 갱신·자동 재작성·staleness·파티션 단위 리프레시."""
import re
import time

import pytest

from conftest import rows, scalar, sql, wait_for


def scan(conn, query):
    """EXPLAIN 의 스캔 대상: (TABLE, rollup) 쌍 목록. 재작성되면 MV 이름이 나온다."""
    p = "\n".join(r[0] for r in sql(conn, f"EXPLAIN {query}"))
    return list(zip(re.findall(r"TABLE: (\w+)", p), re.findall(r"rollup: (\w+)", p)))


def mv(conn, name):
    return rows(conn, f"SHOW MATERIALIZED VIEWS WHERE name = '{name}'")[0]


@pytest.fixture(scope="module", autouse=True)
def tables(conn, db):
    sql(conn, "CREATE TABLE sales (dt DATE, k INT, v INT) DUPLICATE KEY(dt, k) PARTITION BY date_trunc('day', dt) DISTRIBUTED BY HASH(k) BUCKETS 2")
    sql(conn, "CREATE TABLE dim (k INT, name VARCHAR(10)) PRIMARY KEY(k) DISTRIBUTED BY HASH(k)")
    sql(conn, "INSERT INTO sales VALUES ('2026-01-01', 1, 10), ('2026-01-01', 2, 20), ('2026-01-02', 1, 30)")
    sql(conn, "INSERT INTO dim VALUES (1, 'one'), (2, 'two')")


def test_sync_mv_is_a_rollup_that_is_always_fresh(conn, db):
    sql(conn, "CREATE MATERIALIZED VIEW smv AS SELECT k, sum(v) AS s FROM sales GROUP BY k")
    job = wait_for(lambda: next((r for r in rows(conn, f"SHOW ALTER MATERIALIZED VIEW FROM {db}") if r["State"] in ("FINISHED", "CANCELLED")), None),
                   timeout=120, what="동기 MV 생성")
    assert job["State"] == "FINISHED" and job["RollupIndexName"] == "smv" and job["BaseIndexName"] == "sales"   # 기반 테이블의 rollup 인덱스
    assert scan(conn, "SELECT k, sum(v) FROM sales GROUP BY k") == [("sales", "smv")]       # 테이블은 sales, 읽는 인덱스가 smv
    assert scan(conn, "SELECT sum(v) FROM sales") == [("sales", "smv")]                      # 더 거친 집계도 rollup 으로
    assert scan(conn, "SELECT k, max(v) FROM sales GROUP BY k") == [("sales", "sales")]      # sum 만 있으니 max 는 못 쓴다
    sql(conn, "INSERT INTO sales VALUES ('2026-01-03', 2, 5)")
    assert rows(conn, "SELECT k, sum(v) AS s FROM sales GROUP BY k ORDER BY k") == [{"k": 1, "s": 40}, {"k": 2, "s": 25}]   # 적재와 함께 갱신 (동기)
    assert rows(conn, "SHOW MATERIALIZED VIEWS WHERE name = 'smv'") == []                 # WHERE 필터는 비동기 MV 만 본다
    assert [(m["name"], m["refresh_type"]) for m in rows(conn, "SHOW MATERIALIZED VIEWS")] == [("smv", "SYNC")]   # 전체 목록에는 나온다


def test_async_mv_rewrites_until_base_changes(conn, db):
    sql(conn, """CREATE MATERIALIZED VIEW amv REFRESH MANUAL
                 AS SELECT s.dt, d.name, sum(s.v) AS total FROM sales s JOIN dim d ON s.k = d.k GROUP BY s.dt, d.name""")
    m = mv(conn, "amv")
    assert (m["refresh_type"], m["is_active"], m["last_refresh_state"]) == ("ASYNC", "true", "PENDING")   # 만들어졌지만 아직 비었다
    q = "SELECT d.name, sum(s.v) FROM sales s JOIN dim d ON s.k = d.k GROUP BY d.name"
    assert ("amv", "amv") not in scan(conn, q)                                                # 빈 MV 로는 재작성하지 않는다
    sql(conn, "REFRESH MATERIALIZED VIEW amv WITH SYNC MODE")
    assert mv(conn, "amv")["last_refresh_state"] == "SUCCESS"
    assert scalar(conn, "SELECT @@enable_materialized_view_rewrite") == 1
    assert scan(conn, q) == [("amv", "amv")]                                                  # 조인+집계 쿼리가 MV 스캔 하나로 바뀐다
    assert rows(conn, q + " ORDER BY 1") == [{"name": "one", "sum(s.v)": 40}, {"name": "two", "sum(s.v)": 25}]
    sql(conn, "INSERT INTO sales VALUES ('2026-01-03', 1, 7)")
    assert ("amv", "amv") not in scan(conn, q)                                                # 기반 테이블이 바뀌면(stale) 기본 정책은 MV 를 안 쓴다
    assert rows(conn, q + " ORDER BY 1")[0] == {"name": "one", "sum(s.v)": 47}               # 그래서 결과는 항상 최신
    assert rows(conn, "SELECT sum(total) AS t FROM amv WHERE name = 'one'") == [{"t": 40}]    # MV 를 직접 읽으면 옛 값
    sql(conn, "REFRESH MATERIALIZED VIEW amv WITH SYNC MODE")
    assert scan(conn, q) == [("amv", "amv")]


def test_partitioned_mv_refreshes_only_changed_partitions_automatically(conn, db):
    sql(conn, "CREATE MATERIALIZED VIEW pmv PARTITION BY dt REFRESH ASYNC AS SELECT dt, k, sum(v) AS total FROM sales GROUP BY dt, k")
    wait_for(lambda: mv(conn, "pmv")["last_refresh_state"] == "SUCCESS", timeout=120, what="첫 리프레시")
    m = mv(conn, "pmv")
    assert m["partition_type"] == "RANGE" and [p["PartitionName"] for p in rows(conn, "SHOW PARTITIONS FROM pmv")] == ["p20260101", "p20260102", "p20260103"]   # 기반 테이블 파티션을 따라간다
    sql(conn, "INSERT INTO sales VALUES ('2026-01-02', 2, 1)")
    # REFRESH ASYNC (주기 없음) = 기반 테이블이 바뀌면 자동 리프레시. FE 가 주기적으로 확인해서 약 1분 걸린다
    m = wait_for(lambda: (lambda x: x if x["last_refresh_mv_refresh_partitions"] == "[p20260102]" and x["last_refresh_state"] == "SUCCESS" else None)(mv(conn, "pmv")),
                 timeout=180, interval=1, what="자동 파티션 리프레시")
    assert m["last_refresh_base_refresh_partitions"] == "{sales=[p20260102]}"                # 바뀐 파티션만 다시 계산
    assert rows(conn, "SELECT total FROM pmv WHERE dt = '2026-01-02' AND k = 2") == [{"total": 1}]
    assert scan(conn, "SELECT k, sum(v) FROM sales WHERE dt = '2026-01-02' GROUP BY k") == [("pmv", "pmv")]   # 더 거친 집계(rollup rewrite) 도 MV 로
    runs = rows(conn, "SELECT STATE FROM information_schema.task_runs WHERE TASK_NAME = %s", (m["task_name"],))
    assert {r["STATE"] for r in runs} <= {"SUCCESS", "SKIPPED"} and len(runs) >= 2


def test_mv_becomes_inactive_when_base_table_is_dropped(conn, db):
    sql(conn, "DROP TABLE dim")
    m = mv(conn, "amv")
    assert (m["is_active"], m["inactive_reason"]) == ("false", "base-table dropped: dim")
    assert scalar(conn, "SELECT count(*) FROM amv") == 5                                        # 비활성이어도 직접 조회는 된다 (옛 데이터)
    q = "SELECT dt, sum(total) FROM amv GROUP BY dt"
    assert ("amv", "amv") in scan(conn, q)
