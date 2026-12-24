"""notes/02-partition-bucket.md 의 증거. 파티션(1차 분할)과 버킷(2차 분할)이 tablet 을 어떻게 만들고, 쿼리가 얼마나 건너뛰는지."""
import datetime as dt
import re

import pymysql
import pytest

from conftest import rows, scalar, sql, wait_for


def scan_line(conn, query):
    """EXPLAIN 결과에서 OlapScanNode 의 partitions=/tabletRatio= 줄을 dict 로."""
    plan = "\n".join(r[0] for r in sql(conn, f"EXPLAIN {query}"))
    m = re.search(r"partitions=(\d+)/(\d+)", plan)
    t = re.search(r"tabletRatio=(\d+)/(\d+)", plan)
    return {"partitions": (int(m[1]), int(m[2])), "tablets": (int(t[1]), int(t[2]))}


def test_expression_partition_is_created_on_load(conn, db):
    sql(conn, """CREATE TABLE ev (dt DATE, id INT, v INT) DUPLICATE KEY(dt, id)
                 PARTITION BY date_trunc('day', dt) DISTRIBUTED BY HASH(id) BUCKETS 4""")
    assert rows(conn, "SHOW PARTITIONS FROM ev") == []                 # 만들 때는 파티션이 없다
    sql(conn, "INSERT INTO ev VALUES ('2026-01-01', 1, 1), ('2026-01-01', 2, 1), ('2026-01-02', 3, 1), ('2026-01-03', 4, 1)")
    parts = rows(conn, "SHOW PARTITIONS FROM ev")
    assert [p["PartitionName"] for p in parts] == ["p20260101", "p20260102", "p20260103"]   # 적재가 파티션을 만든다
    assert parts[0]["Range"].startswith("[types: [DATE]; keys: [2026-01-01]; ..types: [DATE]; keys: [2026-01-02]; )")
    assert all(p["Buckets"] == "4" for p in parts)


def test_tablets_are_partitions_times_buckets(conn, db):
    tablets = rows(conn, "SHOW TABLETS FROM ev")
    assert len(tablets) == (3 + 1) * 4                                  # (파티션 3 + 숨은 shadow 파티션 1) × 버킷 4 × 복제 1
    assert len({t["TabletId"] for t in tablets}) == 16
    meta = rows(conn, "SELECT PARTITION_NAME FROM information_schema.partitions_meta WHERE DB_NAME = %s AND TABLE_NAME = 'ev'", (db,))
    assert sorted(m["PARTITION_NAME"] for m in meta) == ["$shadow_automatic_partition", "p20260101", "p20260102", "p20260103"]
    # 표현식 파티션 테이블은 새 파티션을 찍어낼 틀(shadow 파티션)을 하나 더 갖는다. SHOW PARTITIONS 에는 안 나오고 tablet 수에는 들어간다
    sql(conn, "CREATE TABLE ev_fixed (dt DATE, id INT) DUPLICATE KEY(dt) PARTITION BY RANGE(dt) (PARTITION p1 VALUES LESS THAN ('2027-01-01')) DISTRIBUTED BY HASH(id) BUCKETS 4")
    assert len(rows(conn, "SHOW TABLETS FROM ev_fixed")) == 4           # 고정 RANGE 파티션에는 shadow 가 없다


def test_count_star_with_partition_filter_is_meta_scan(conn, db):
    """파티션 조건만 있는 count(*) 는 데이터를 읽지 않고 tablet 메타데이터의 행 수를 합친다 (MetaScan)."""
    def node(query):
        plan = "\n".join(r[0] for r in sql(conn, f"EXPLAIN {query}"))
        return [line.strip() for line in plan.splitlines() if re.search(r"^\s*\d+:\w*Scan", line)]
    assert node("SELECT count(*) FROM ev") == ["0:MetaScan"]
    assert node("SELECT count(*) FROM ev WHERE dt >= '2026-01-02'") == ["0:MetaScan"]
    assert node("SELECT count(*) FROM ev WHERE v = 1") == ["0:OlapScanNode"]       # 값 열 조건이 붙으면 진짜 스캔
    assert node("SELECT sum(v) FROM ev") == ["0:OlapScanNode"]


def test_partition_and_bucket_pruning(conn, db):
    # tabletRatio 의 분모는 "선택된 파티션 안의 tablet 수" 다 (전체 tablet 수가 아니다)
    assert scan_line(conn, "SELECT sum(v) FROM ev") == {"partitions": (3, 3), "tablets": (12, 12)}
    assert scan_line(conn, "SELECT sum(v) FROM ev WHERE dt = '2026-01-02'") == {"partitions": (1, 3), "tablets": (4, 4)}
    assert scan_line(conn, "SELECT sum(v) FROM ev WHERE dt >= '2026-01-02'") == {"partitions": (2, 3), "tablets": (8, 8)}
    assert scan_line(conn, "SELECT sum(v) FROM ev WHERE dt = '2026-01-02' AND id = 3") == {"partitions": (1, 3), "tablets": (1, 4)}   # HASH 키 등호는 버킷 하나로
    assert scan_line(conn, "SELECT sum(v) FROM ev WHERE id = 3") == {"partitions": (3, 3), "tablets": (3, 12)}   # 파티션마다 버킷 1개
    assert scan_line(conn, "SELECT sum(v) FROM ev WHERE id IN (3, 4)") == {"partitions": (3, 3), "tablets": (6, 12)}   # IN 도 버킷 프루닝
    assert scan_line(conn, "SELECT sum(v) FROM ev WHERE v = 1") == {"partitions": (3, 3), "tablets": (12, 12)}   # 값 열로는 못 건너뛴다


def test_range_partition_rejects_rows_outside(conn, db):
    sql(conn, """CREATE TABLE rng (dt DATE, id INT) DUPLICATE KEY(dt)
                 PARTITION BY RANGE(dt) (
                   PARTITION p1 VALUES [('2026-01-01'), ('2026-02-01')),
                   PARTITION p2 VALUES [('2026-02-01'), ('2026-03-01')))
                 DISTRIBUTED BY HASH(id) BUCKETS 2""")
    sql(conn, "INSERT INTO rng VALUES ('2026-01-15', 1)")
    with pytest.raises(pymysql.err.ProgrammingError) as e:
        sql(conn, "INSERT INTO rng VALUES ('2026-03-15', 2)")           # 어느 파티션에도 안 들어가는 행
    assert "filtered data" in e.value.args[1]
    assert scalar(conn, "SELECT count(*) FROM rng") == 1
    sql(conn, "ALTER TABLE rng ADD PARTITION p3 VALUES [('2026-03-01'), ('2026-04-01'))")
    sql(conn, "INSERT INTO rng VALUES ('2026-03-15', 2)")
    assert scalar(conn, "SELECT count(*) FROM rng") == 2


def test_drop_partition_and_recover(conn, db):
    sql(conn, "ALTER TABLE rng DROP PARTITION p1")
    assert [p["PartitionName"] for p in rows(conn, "SHOW PARTITIONS FROM rng")] == ["p2", "p3"]
    assert sql(conn, "SELECT id FROM rng") == [(2,)]
    sql(conn, "RECOVER PARTITION p1 FROM rng")                           # catalog_trash_expire_second 안에는 되살릴 수 있다
    assert sql(conn, "SELECT id FROM rng ORDER BY id") == [(1,), (2,)]


def test_unpartitioned_table_has_one_partition_named_after_table(conn, db):
    sql(conn, "CREATE TABLE flat (id INT, v INT) DISTRIBUTED BY HASH(id) BUCKETS 3")
    parts = rows(conn, "SHOW PARTITIONS FROM flat")
    assert [p["PartitionName"] for p in parts] == ["flat"]
    assert len(rows(conn, "SHOW TABLETS FROM flat")) == 3


def test_random_distribution_auto_buckets(conn, db):
    sql(conn, "CREATE TABLE rnd (id INT, v INT) DISTRIBUTED BY RANDOM")
    sql(conn, "INSERT INTO rnd VALUES (1, 1)")
    parts = rows(conn, "SHOW PARTITIONS FROM rnd")
    buckets = int(parts[0]["Buckets"])
    assert buckets >= 1 and len(rows(conn, "SHOW TABLETS FROM rnd")) == buckets
    assert scan_line(conn, "SELECT sum(v) FROM rnd WHERE id = 1")["tablets"] == (buckets, buckets)   # RANDOM 은 버킷 프루닝이 없다


def test_list_partition_by_column_value(conn, db):
    sql(conn, """CREATE TABLE city (city VARCHAR(10) NOT NULL, id INT, v INT) DUPLICATE KEY(city, id)
                 PARTITION BY city DISTRIBUTED BY HASH(id) BUCKETS 2""")
    sql(conn, "INSERT INTO city VALUES ('seoul', 1, 1), ('busan', 2, 1), ('seoul', 3, 1)")
    parts = rows(conn, "SHOW PARTITIONS FROM city")
    assert sorted(p["PartitionName"] for p in parts) == ["pbusan", "pseoul"]
    assert scan_line(conn, "SELECT sum(v) FROM city WHERE city = 'seoul'")["partitions"] == (1, 2)


def test_dynamic_partition_precreates_future_partitions(conn, db):
    sql(conn, """CREATE TABLE dyn (dt DATE, id INT) DUPLICATE KEY(dt)
                 PARTITION BY RANGE(dt) () DISTRIBUTED BY HASH(id) BUCKETS 2
                 PROPERTIES ("dynamic_partition.enable" = "true", "dynamic_partition.time_unit" = "DAY",
                             "dynamic_partition.start" = "-2", "dynamic_partition.end" = "2", "dynamic_partition.prefix" = "p")""")
    today = scalar(conn, "SELECT current_date()")
    expect = ["p" + (today + dt.timedelta(days=i)).strftime("%Y%m%d") for i in range(0, 3)]   # 오늘 ~ end(+2) 를 미리 만든다
    # 파티션은 CREATE TABLE 과 같은 문장 안에서가 아니라 FE 의 스케줄러가 비동기로 만든다 (보통 1~2초 안)
    names = wait_for(lambda: (lambda n: n if len(n) == 3 else None)([p["PartitionName"] for p in rows(conn, "SHOW PARTITIONS FROM dyn")]),
                     timeout=60, what="동적 파티션 3개 생성")
    assert names == expect
    with pytest.raises(pymysql.err.ProgrammingError):
        sql(conn, "INSERT INTO dyn VALUES ('2020-01-01', 1)")           # start(-2) 이전 날짜는 파티션이 없다
    d = rows(conn, "SHOW DYNAMIC PARTITION TABLES")
    assert [x["TableName"] for x in d] == ["dyn"] and d[0]["Enable"] == "true"
