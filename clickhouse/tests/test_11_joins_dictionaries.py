"""notes/11-joins-dictionaries.md 의 증거. 해시 조인은 오른쪽을 메모리에 올린다(어느 쪽이 오른쪽이 되는지, 한도, 디스크로 넘어가기), 조인 종류/엄격도, ASOF, IN 서브쿼리, 딕셔너리."""
import time

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import PASSWORD, USER, cmd, q, q1, query_log, run

S = {"async_insert": 0}


def plan(ch, sql, **settings):
    return ch.raw_query("EXPLAIN PLAN " + sql, settings=settings or None, fmt="TSVRaw").decode()


def plan_lines(ch, sql, *keys, **settings):
    return [l.strip() for l in plan(ch, sql, **settings).splitlines() if any(k in l for k in keys)]


def stats(ch, sql, **settings):
    r = run(ch, sql, **settings)
    ql = query_log(ch, r.query_id)
    return r.result_rows, ql["memory_usage"], ql["ProfileEvents"]


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


def source(db, table):
    """딕셔너리 소스. 서버가 자기 자신에 붙을 때도 자격 증명이 필요하다 (.env 의 값, system.tables 엔 [HIDDEN])."""
    return f"SOURCE(CLICKHOUSE(DB '{db}' TABLE '{table}' USER '{USER}' PASSWORD '{PASSWORD}'))"


@pytest.fixture(scope="module")
def tables(ch):
    cmd(ch, "CREATE TABLE fact (id UInt64, uid UInt32, pid UInt32, amount UInt32) ORDER BY id")
    cmd(ch, "CREATE TABLE users (uid UInt32, name String, country LowCardinality(String)) ORDER BY uid")
    cmd(ch, "CREATE TABLE products (pid UInt32, title String, price UInt32) ORDER BY pid")
    cmd(ch, "INSERT INTO fact SELECT number, number % 1000000, number % 10000, number % 100 FROM numbers(5000000)", max_insert_threads=1, **S)
    cmd(ch, "INSERT INTO users SELECT number, concat('u', toString(number)), ['KR', 'US', 'JP', 'DE'][1 + number % 4] FROM numbers(1000000)", **S)
    cmd(ch, "INSERT INTO products SELECT number, concat('p', toString(number)), number % 500 FROM numbers(10000)", **S)
    cmd(ch, "CREATE TABLE l (k UInt32, v String) ORDER BY k")
    cmd(ch, "CREATE TABLE r (k UInt32, w String) ORDER BY k")
    cmd(ch, "INSERT INTO l VALUES (1, 'a'), (2, 'b'), (3, 'c'), (3, 'c2')", **S)
    cmd(ch, "INSERT INTO r VALUES (2, 'x'), (3, 'y'), (3, 'y2'), (4, 'z')", **S)


FACT_RIGHT = "SELECT count() FROM products p JOIN fact f ON f.pid = p.pid"
USERS_RIGHT = "SELECT count(), sum(amount) FROM fact f JOIN users u ON f.uid = u.uid WHERE u.country = 'KR'"


def test_right_side_is_built_in_memory_and_planner_swaps_automatically(ch, db, tables):
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'query_plan_join_swap_table'") == "auto"
    rows_auto, mem_auto, _ = stats(ch, FACT_RIGHT)
    rows_fixed, mem_fixed, ev = stats(ch, FACT_RIGHT, query_plan_join_swap_table="false")
    assert rows_auto == rows_fixed == [(5000000,)]
    assert mem_fixed > 5 * mem_auto                                                                  # 500만 행 fact 를 해시 테이블로 올리면 100MB 쯤
    assert plan_lines(ch, FACT_RIGHT, "ReadFromMergeTree")[-1].endswith(f"({db}.products)")           # auto: 작은 products 를 오른쪽(빌드) 으로 바꿨다
    assert plan_lines(ch, FACT_RIGHT, "ReadFromMergeTree", query_plan_join_swap_table="false")[-1].endswith(f"({db}.fact)")
    _, mem_users, _ = stats(ch, USERS_RIGHT)
    _, mem_swapped, _ = stats(ch, USERS_RIGHT, query_plan_join_swap_table="true")                   # 강제로 fact 를 빌드 쪽으로
    assert mem_swapped > 3 * mem_users


def test_join_limits_and_spilling(ch, tables):
    assert err_code(lambda: q(ch, FACT_RIGHT, max_bytes_in_join=10_000_000, query_plan_join_swap_table="false")) == 191   # SET_SIZE_LIMIT_EXCEEDED
    assert plan_lines(ch, FACT_RIGHT, "Algorithm") == ["│  Type: inner | Strictness: all | Algorithm: SpillingHashJoin(HashJoin)"]
    rows, mem, ev = stats(ch, FACT_RIGHT, query_plan_join_swap_table="false", max_memory_usage=100_000_000)
    assert rows == [(5000000,)] and mem < 100_000_000
    assert ev["JoinSpillingHashJoinSwitchedToGraceJoin"] == 1                                       # 한도에 닿으면 grace hash 로 바꿔 디스크를 쓴다


def test_join_algorithms(ch, tables):
    expected = {"hash": "SpillingHashJoin(HashJoin)", "parallel_hash": "SpillingHashJoin(HashJoin)", "grace_hash": "GraceHashJoin",
                "full_sorting_merge": "FullSortingMergeJoin", "partial_merge": "PartialMergeJoin"}
    for algo, name in expected.items():
        assert plan_lines(ch, USERS_RIGHT, "Algorithm", join_algorithm=algo, query_plan_join_swap_table="false") == [f"│  Type: inner | Strictness: all | Algorithm: {name}"], algo
        assert q(ch, USERS_RIGHT, join_algorithm=algo) == [(1250000, 60000000)], algo
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'join_algorithm'") == "direct,hash,inequality"


def test_join_kinds_and_strictness(ch, tables):
    def j(kind, on=" ON l.k = r.k"):
        return q(ch, f"SELECT l.k, v, r.k, w FROM l {kind} r{on} ORDER BY ALL")
    assert j("INNER JOIN") == [(2, "b", 2, "x"), (3, "c", 3, "y"), (3, "c", 3, "y2"), (3, "c2", 3, "y"), (3, "c2", 3, "y2")]
    assert j("LEFT JOIN") == [(1, "a", 0, "")] + j("INNER JOIN")                                     # 짝 없는 쪽은 NULL 이 아니라 기본값
    assert j("FULL JOIN") == [(0, "", 4, "z"), (1, "a", 0, "")] + j("INNER JOIN")
    assert j("LEFT ANY JOIN") == [(1, "a", 0, ""), (2, "b", 2, "x"), (3, "c", 3, "y"), (3, "c2", 3, "y")]   # 오른쪽 첫 짝 하나만
    assert j("ANY INNER JOIN") == [(2, "b", 2, "x"), (3, "c", 3, "y")]                                   # 양쪽 다 하나
    assert j("SEMI LEFT JOIN") == [(2, "b", 2, "x"), (3, "c", 3, "y"), (3, "c2", 3, "y")]                # 짝이 있는 왼쪽 행
    assert j("ANTI LEFT JOIN") == [(1, "a", 0, "")]                                                       # 짝이 없는 왼쪽 행
    assert len(j("CROSS JOIN", on="")) == 16
    assert j("PASTE JOIN", on="") == [(1, "a", 2, "x"), (2, "b", 3, "y"), (3, "c", 3, "y2"), (3, "c2", 4, "z")]   # 행 번호로 나란히 붙이기
    assert q(ch, "SELECT l.k, v, r.k, w FROM l LEFT JOIN r ON l.k = r.k ORDER BY ALL LIMIT 1", join_use_nulls=1) == [(1, "a", None, None)]
    assert q1(ch, "SELECT toTypeName(w) FROM l LEFT JOIN r ON l.k = r.k LIMIT 1", join_use_nulls=1) == "Nullable(String)"


def test_asof_join_matches_nearest_earlier_row(ch, tables):
    cmd(ch, "CREATE TABLE quotes (sym String, ts DateTime, px Float64) ORDER BY (sym, ts)")
    cmd(ch, "CREATE TABLE trades (sym String, ts DateTime, qty UInt32) ORDER BY (sym, ts)")
    cmd(ch, "INSERT INTO quotes VALUES ('A', '2024-01-01 09:00:00', 10), ('A', '2024-01-01 09:00:05', 11), ('A', '2024-01-01 09:00:10', 12)", **S)
    cmd(ch, "INSERT INTO trades VALUES ('A', '2024-01-01 08:59:00', 4), ('A', '2024-01-01 09:00:04', 1), ('A', '2024-01-01 09:00:05', 2), ('A', '2024-01-01 09:00:12', 3)", **S)
    sql = "SELECT qty, px FROM trades t ASOF {kind} JOIN quotes q ON t.sym = q.sym AND t.ts {op} q.ts ORDER BY t.ts"
    assert q(ch, sql.format(kind="", op=">=")) == [(1, 10.0), (2, 11.0), (3, 12.0)]                  # 같은 시각(09:00:05) 포함, 이전 호가가 없는 08:59 는 탈락
    assert q(ch, sql.format(kind="LEFT", op=">=")) == [(4, 0.0), (1, 10.0), (2, 11.0), (3, 12.0)]
    assert q(ch, sql.format(kind="", op=">")) == [(1, 10.0), (2, 10.0), (3, 12.0)]                  # 엄격 부등호면 09:00:05 는 그 전 호가
    assert q(ch, sql.format(kind="", op=">="), join_algorithm="full_sorting_merge") == [(1, 10.0), (2, 11.0), (3, 12.0)]


def test_in_subquery_builds_a_set_first(ch, tables):
    sql = "SELECT count() FROM fact WHERE uid IN (SELECT uid FROM users WHERE country = 'KR')"
    assert q1(ch, sql) == 1250000
    lines = plan_lines(ch, sql, "CreatingSet", "Filter column")
    assert lines[0].startswith("CreatingSets") and "Filter column: uid IN subquery" in lines[1]
    assert q1(ch, "SELECT count() FROM products p WHERE NOT EXISTS (SELECT 1 FROM fact f WHERE f.pid = p.pid AND f.amount = 99)") == 9900   # 상관 서브쿼리 EXISTS 도 된다


def test_dictionary_is_lazy_loaded_into_memory(ch, db, tables):
    cmd(ch, f"CREATE DICTIONARY users_dict (uid UInt32, name String, country String) PRIMARY KEY uid {source(db, 'users')} LAYOUT(HASHED()) LIFETIME(MIN 0 MAX 0)")
    assert q(ch, "SELECT status, element_count FROM system.dictionaries WHERE database = currentDatabase() AND name = 'users_dict'") == [("NOT_LOADED", 0)]
    assert q(ch, "SELECT dictGet('users_dict', 'country', toUInt32(7)), dictGet('users_dict', ('name', 'country'), toUInt32(7)), dictGetOrDefault('users_dict', 'name', toUInt32(99999999), 'none'), dictHas('users_dict', toUInt32(99999999)), dictGetOrNull('users_dict', 'name', toUInt32(99999999))") == [("DE", {"name": "u7", "country": "DE"}, "none", 0, None)]
    status, n, bytes_, typ = q(ch, "SELECT status, element_count, bytes_allocated, type FROM system.dictionaries WHERE database = currentDatabase() AND name = 'users_dict'")[0]
    assert status == "LOADED" and n == 1000000 and bytes_ > 100_000_000 and typ == "Hashed"        # 첫 dictGet 이 소스 전체를 읽어 올린다
    assert "PASSWORD '[HIDDEN]'" in q1(ch, "SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'users_dict'")
    assert q(ch, "SELECT * FROM users_dict WHERE uid = 7") == [(7, "u7", "DE")]                        # 테이블처럼도 읽힌다
    assert q1(ch, "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'users_dict'") == "Dictionary"


def test_dictionary_replaces_join(ch, db, tables):
    expected = [(1250000, 60000000)]
    assert q(ch, "SELECT count(), sum(amount) FROM fact WHERE dictGet('users_dict', 'country', uid) = 'KR'") == expected
    rows, mem_direct, _ = stats(ch, "SELECT count(), sum(amount) FROM fact f JOIN users_dict u ON f.uid = u.uid WHERE u.country = 'KR'")
    assert rows == expected
    assert plan_lines(ch, "SELECT count() FROM fact f JOIN users_dict u ON f.uid = u.uid", "Algorithm") == ["│  Algorithm: DirectKeyValueJoin"]   # 딕셔너리가 오른쪽이면 해시 테이블을 또 만들지 않고 키 조회
    _, mem_hash, _ = stats(ch, "SELECT count(), sum(amount) FROM fact f JOIN users_dict u ON f.uid = u.uid WHERE u.country = 'KR'", join_algorithm="hash")
    assert mem_hash > 3 * mem_direct


def test_dictionary_lifetime_and_reload(ch, db, tables):
    cmd(ch, "INSERT INTO users VALUES (2000000, 'late', 'FR')", **S)
    assert q1(ch, "SELECT dictHas('users_dict', toUInt32(2000000))") == 0                             # LIFETIME 0 = 자동 갱신 없음
    cmd(ch, "SYSTEM RELOAD DICTIONARY users_dict")
    assert q1(ch, "SELECT dictHas('users_dict', toUInt32(2000000))") == 1
    cmd(ch, f"CREATE DICTIONARY prod_dict (pid UInt32, title String, price UInt32) PRIMARY KEY pid {source(db, 'products')} LAYOUT(FLAT()) LIFETIME(MIN 1 MAX 2)")
    assert q1(ch, "SELECT dictGet('prod_dict', 'price', toUInt32(5))") == 5
    cmd(ch, "INSERT INTO products VALUES (10000, 'late', 1)", **S)
    deadline = time.time() + 10
    while time.time() < deadline and q1(ch, "SELECT dictHas('prod_dict', toUInt32(10000))") == 0:
        time.sleep(0.5)
    assert q1(ch, "SELECT dictHas('prod_dict', toUInt32(10000))") == 1                                 # 1~2초 사이 무작위 주기로 다시 읽는다
    assert q1(ch, "SELECT type FROM system.dictionaries WHERE name = 'prod_dict'") == "Flat"


def test_dictionary_layouts(ch, db, tables):
    cmd(ch, f"CREATE DICTIONARY bad (uid UInt32, name String) PRIMARY KEY uid {source(db, 'users')} LAYOUT(FLAT()) LIFETIME(0)")
    assert err_code(lambda: q(ch, "SELECT dictGet('bad', 'name', toUInt32(1))")) == 69                 # FLAT 은 키 < 500000 (max_array_size)
    assert q1(ch, "SELECT status FROM system.dictionaries WHERE name = 'bad'") == "FAILED"
    cmd(ch, "CREATE TABLE fx (cur String, start Date, end Date, rate Float64) ORDER BY (cur, start)")
    cmd(ch, "INSERT INTO fx VALUES ('USD', '2024-01-01', '2024-01-31', 1300), ('USD', '2024-02-01', '2024-02-29', 1320), ('USD', '2024-03-01', '2024-12-31', 1350)", **S)
    cmd(ch, f"CREATE DICTIONARY fx_dict (cur String, start Date, end Date, rate Float64) PRIMARY KEY cur {source(db, 'fx')} LAYOUT(RANGE_HASHED()) RANGE(MIN start MAX end) LIFETIME(0)")
    assert q(ch, "SELECT dictGet('fx_dict', 'rate', 'USD', toDate('2024-02-15')), dictGet('fx_dict', 'rate', 'USD', toDate('2024-01-31')), dictGet('fx_dict', 'rate', 'USD', toDate('2023-01-01')), dictHas('fx_dict', 'USD', toDate('2023-01-01'))") == [(1320.0, 1300.0, 0.0, 0)]   # 구간 양끝 포함
    cmd(ch, f"CREATE DICTIONARY ck (cur String, start Date, rate Float64) PRIMARY KEY cur, start {source(db, 'fx')} LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0)")
    assert q1(ch, "SELECT dictGet('ck', 'rate', ('USD', toDate('2024-02-01')))") == 1320.0           # 복합 키는 튜플
    cmd(ch, "CREATE TABLE regions (id UInt64, parent UInt64, name String) ORDER BY id")
    cmd(ch, "INSERT INTO regions VALUES (1, 0, 'Asia'), (2, 1, 'Korea'), (3, 2, 'Seoul'), (4, 1, 'Japan')", **S)
    cmd(ch, f"CREATE DICTIONARY reg (id UInt64, parent UInt64 HIERARCHICAL, name String) PRIMARY KEY id {source(db, 'regions')} LAYOUT(HASHED()) LIFETIME(0)")
    assert q(ch, "SELECT dictGetHierarchy('reg', toUInt64(3)), dictIsIn('reg', toUInt64(3), toUInt64(1)), dictGetChildren('reg', toUInt64(1)), dictGetDescendants('reg', toUInt64(1))") == [([3, 2, 1], 1, [4, 2], [4, 2, 3])]
