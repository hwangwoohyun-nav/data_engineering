"""notes/03-optimizer.md 의 증거. zonemap 프루닝, 필터/프로젝션 pushdown, 조인 순서와 동적 필터, ART 인덱스가 도움이 되는 경우, IN 리스트 변환, prepared statement."""
from __future__ import annotations

import duckdb
import pytest

from conftest import explain, one, operators, profile, q

ROW_GROUPS = -(-5_000_000 // 122_880)     # 41


@pytest.fixture
def big(con):
    con.execute("create table t as select i, (random() * 5000000)::bigint as r, i % 1000 as k, md5(i::varchar) as s from range(5000000) r(i)")
    con.execute("create table small as select i * 7 as k, 'x' as v from range(10) r(i)")
    return con


def scan(prof, table="t") -> dict:
    node, = [n for n in operators(prof, "TABLE_SCAN") if n["extra_info"]["Table"].endswith("." + table)]
    return node


def test_zonemap_skips_row_groups_only_when_sorted(big):
    """세그먼트의 min/max(zonemap) 로 row group 을 건너뛴다. 삽입 순서대로 정렬된 열은 41 개 중 1 개만, 난수 열은 전부 읽는다.
    2.0 프로파일의 row_groups_scanned/rows_scanned 가 그걸 바로 보여준다."""
    s = scan(profile(big, "select count(*) from t where i between 1000000 and 1000100"))
    assert (s["row_groups_scanned"], s["total_row_groups_to_scan"]) == (1, ROW_GROUPS)
    assert s["rows_scanned"] < 122_880 and s["rows_scanned"] % 2048 == 0           # 벡터 단위로 센다
    s = scan(profile(big, "select count(*) from t where r between 1000000 and 1000100"))
    assert (s["row_groups_scanned"], s["rows_scanned"]) == (ROW_GROUPS, 5_000_000)
    # 통계는 stats() 로도 본다 (2.0: struct)
    st = one(big, "select stats(i) from t limit 1")
    assert (st["min"], st["max"], st["has_null"]) == (0, 4_999_999, False) and st["approx_unique"] > 4_000_000


def test_filter_and_projection_pushdown(big):
    """서브쿼리/뷰/CTE 를 거쳐도 필터와 필요한 열만 스캔까지 내려간다. 옵티마이저를 끄면 Filter 연산자가 스캔 위에 남고 전부 읽는다."""
    big.execute("create view v as select * from t")
    for sql in ["select k from (select * from t) where i < 10",
                "select k from v where i < 10",
                "with c as (select * from t) select k from c where i < 10"]:
        s = scan(profile(big, sql))
        assert s["extra_info"]["Filters"] == "(i < 10)" and s["extra_info"]["Projections"] == "k"
        assert s["row_groups_scanned"] == 1
    big.execute("set enable_optimizer = false")
    p = profile(big, "select k from (select * from t) where i < 10")
    s = scan(p)
    assert "Filters" not in s["extra_info"] and s["rows_scanned"] == 5_000_000
    assert operators(p, "FILTER")
    assert "Filter" in explain(big, "select k from (select * from t) where i < 10")


def test_join_build_side_and_filters_from_build_side(big):
    """해시 조인은 작은 쪽을 build(오른쪽) 로 둔다. build 쪽 통계(min/max) 가 probe 스캔의 정적 필터로, 실제 build 값이 동적 필터로 붙는다."""
    p = profile(big, "select count(*) from t join small on t.k = small.k where small.v = 'x'")
    hj, = operators(p, "HASH_JOIN")
    assert hj["children"][1]["extra_info"]["Table"].endswith(".small")      # build = small
    s = scan(p)
    assert s["extra_info"]["Filters"] == "(k <= 63)"                          # small.k 의 max 가 63 → 계획 때 이미 붙는다
    assert "k IN (0, 7, 14, 21, 28, 35, 42, 49, 56, 63)" in s["extra_info"]["Dynamic Filters"]
    assert s["intermediate_rows"] == 50_000
    # FROM 순서를 바꿔도 build 는 small
    p2 = profile(big, "select count(*) from small join t on t.k = small.k")
    assert operators(p2, "HASH_JOIN")[0]["children"][1]["extra_info"]["Table"].endswith(".small")


def test_art_index_helps_point_lookup_only(big):
    """CREATE INDEX(ART): 동등 조건 point lookup 만 Index Scan(rows_scanned 1). 범위/집계는 그대로 전체 스캔.
    EXPLAIN 텍스트는 여전히 Sequential Scan 이라고 쓴다 — 인덱스 사용은 실행 때 정해진다."""
    val = one(big, "select r from t where i = 777")
    hits = one(big, f"select count(*) from t where r = {val}")
    s = scan(profile(big, f"select * from t where r = {val}"))
    assert (s["extra_info"]["Type"], s["rows_scanned"]) == ("Sequential Scan", 5_000_000)
    mem0 = one(big, "select memory_usage from pragma_database_size()")

    big.execute("create index idx_r on t(r)")
    assert q(big, "select index_name, is_unique, expressions from duckdb_indexes()") == [("idx_r", False, "[r]")]
    assert "Sequential Scan" in explain(big, f"select * from t where r = {val}")
    s = scan(profile(big, f"select * from t where r = {val}"))
    assert (s["extra_info"]["Type"], s["rows_scanned"], s["row_groups_scanned"]) == ("Index Scan", hits, 0)
    assert 1 <= hits <= 5
    s = scan(profile(big, "select count(*) from t where r between 100 and 1100"))        # ~1000 행이어도 범위는 안 쓴다
    assert s["extra_info"]["Type"] == "Sequential Scan" and s["row_groups_scanned"] == ROW_GROUPS
    s = scan(profile(big, "select sum(r) from t"))
    assert s["extra_info"]["Type"] == "Sequential Scan"
    assert q(big, "select name, value from duckdb_settings() where name in ('index_scan_max_count', 'index_scan_percentage')") == [("index_scan_max_count", "2048"), ("index_scan_percentage", "0.001")]
    mem1 = one(big, "select memory_usage from pragma_database_size()")
    assert mem1 != mem0                                                     # 인덱스는 메모리(블록) 를 먹는다


def test_in_list_rewrites(big):
    """연속된 상수 IN 리스트는 범위 필터로 스캔에 내려간다(정확한 필터, FILTER 연산자 없음).
    흩어진 리스트는 'optional' IN 필터로 내려가는데 이건 zonemap 프루닝 전용이고, 정확한 비교는 위의 FILTER 연산자가 한다."""
    p = profile(big, "select * from t where i in (1,2,3,4,5,6,7,8,9,10)")
    assert scan(p)["extra_info"]["Filters"] == "((i >= 1) AND (i <= 10))" and not operators(p, "FILTER")

    p = profile(big, "select * from t where i in (1, 5, 99, 2000, 3000000, 17, 44, 123456)")
    s = scan(p)
    assert s["extra_info"]["Filters"] == "optional: (i IN (1, 5, 17, 44, 99, 2000, 123456, 3000000))"       # 정렬해서 내린다
    assert s["row_groups_scanned"] == 3 and s["intermediate_rows"] == 3 * 122_880      # 값이 든 row group 3 개를 통째로 올리고
    f, = operators(p, "FILTER")
    assert f["extra_info"]["Expression"] == "IN (...)" and f["intermediate_rows"] == 8    # 정확한 비교는 FILTER 가 한다

    many = ", ".join(str(v) for v in [1, 5, 9, 100, 2000, 3000000, 17, 44, 99, 123456] + list(range(7, 31)))
    p = profile(big, f"select * from t where i in ({many})")
    assert scan(p)["extra_info"]["Filters"].startswith("optional: (i IN (1, 5, 7, 8, 9, 9, 10")          # 중복은 남긴다
    assert operators(p, "FILTER")[0]["intermediate_rows"] == 32


def test_prepared_statements(big):
    """PREPARE/EXECUTE 와 duckdb_prepared_statements(). Python 의 execute(sql, params) 는 매번 바인딩하지만 같은 계획을 쓴다."""
    big.execute("prepare p1 as select count(*) from t where i < $1")
    assert one(big, "execute p1(100)") == 100
    assert one(big, "execute p1(0)") == 0
    assert q(big, "select name, statement from duckdb_prepared_statements()") == [("p1", "SELECT count_star() FROM t WHERE (i < $1)")]
    assert big.execute("select count(*) from t where i < ?", [100]).fetchall() == [(100,)]
    assert big.execute("select count(*) from t where i < $n", {"n": 5}).fetchall() == [(5,)]


def test_aggregate_strategy_from_statistics(big):
    """그룹 키의 min/max 범위가 작으면 PERFECT_HASH_GROUP_BY(배열 인덱싱), 넓으면 HASH_GROUP_BY."""
    assert operators(profile(big, "select k, count(*) from t group by k"), "GROUP_BY")[0]["type"] == "PERFECT_HASH_GROUP_BY"
    assert operators(profile(big, "select r, count(*) from t group by r"), "GROUP_BY")[0]["type"] == "HASH_GROUP_BY"
