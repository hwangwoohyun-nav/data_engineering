"""notes/02-primary-index.md 의 증거. ORDER BY 가 만드는 희소 기본 인덱스가 어떤 필터에서 granule 을 건너뛰는지 summary.read_rows 와 EXPLAIN indexes 로 본다."""
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, q, q1, rows, run


def read_rows(ch, sql, **settings):
    return int(run(ch, sql, **settings).summary["read_rows"])


def explain_indexes(ch, sql):
    return "\n".join(r[0] for r in q(ch, "EXPLAIN indexes = 1 " + sql))


@pytest.fixture(scope="module")
def ev(ch, db):
    """100 명 사용자 × 10,000 이벤트 = 100만 행, ORDER BY (user_id, ts), 파트 하나."""
    cmd(ch, "CREATE TABLE ev (user_id UInt32, ts DateTime, url String, dur UInt32) ENGINE = MergeTree ORDER BY (user_id, ts)")
    cmd(ch, "INSERT INTO ev SELECT number % 100, toDateTime('2024-01-01') + intDiv(number, 100) * 60, concat('/p/', toString(number % 1000)), number % 500 FROM numbers(1000000)", max_insert_threads=1)
    cmd(ch, "OPTIMIZE TABLE ev FINAL")
    return "ev"


def test_granules_and_marks(ch, db, ev):
    p = rows(ch, "SELECT rows, marks, primary_key_bytes_in_memory FROM system.parts WHERE database = {db:String} AND table = 'ev' AND active", {"db": db})[0]
    assert p["rows"] == 1000000 and p["marks"] == 124                             # granule 8192행 → 123개 + 끝 마크 1
    assert p["primary_key_bytes_in_memory"] == 124 * (4 + 4)                      # 인덱스는 granule 마다 (user_id UInt32, ts DateTime) 한 줄: 메모리에 992 바이트
    idx = q(ch, "SELECT mark_number, rows_in_granule, user_id FROM mergeTreeIndex({db:Identifier}, ev) ORDER BY mark_number LIMIT 3", {"db": db})
    assert idx == [(0, 8192, 0), (1, 8192, 0), (2, 8192, 1)]                      # 각 granule 의 첫 행 키값이 인덱스 항목


def test_prefix_filter_uses_binary_search(ch, ev):
    assert read_rows(ch, "SELECT count() FROM ev WHERE dur = 7") == 1000000        # 키가 아닌 열: 전체 스캔
    assert read_rows(ch, "SELECT count() FROM ev WHERE user_id = 7") == 2 * 8192   # 첫 키 열: granule 2개만 (경계 포함)
    assert read_rows(ch, "SELECT count() FROM ev WHERE user_id = 7 AND ts < '2024-01-02'") == 8192
    plan = explain_indexes(ch, "SELECT count() FROM ev WHERE user_id = 7")
    assert "Condition: (user_id in [7, 7])" in plan and "Granules: 2/123" in plan and "Search Algorithm: binary search" in plan


def test_second_key_column_alone_uses_generic_exclusion_search(ch, ev):
    n = read_rows(ch, "SELECT count() FROM ev WHERE ts < '2024-01-01 01:00:00'")
    assert 800000 < n < 1000000                                                   # 두 번째 키 열만: 인덱스를 아예 못 쓰진 않지만 거의 못 건너뛴다 (101/123)
    plan = explain_indexes(ch, "SELECT count() FROM ev WHERE ts < '2024-01-01 01:00:00'")
    assert "Search Algorithm: generic exclusion search" in plan and "Granules: 101/123" in plan


def test_monotonic_function_on_key_keeps_index(ch, ev):
    assert read_rows(ch, "SELECT count() FROM ev WHERE user_id = 7 AND toDate(ts) = '2024-01-01'") == 8192    # toDate 는 단조 → ts 조건으로 변환
    assert read_rows(ch, "SELECT count() FROM ev WHERE user_id = 7 AND toHour(ts) = 3") == 2 * 8192           # toHour 는 비단조 → user_id 로만 좁힌다


def test_trivial_count_and_read_in_order(ch, ev):
    assert read_rows(ch, "SELECT count() FROM ev") == 1                           # WHERE 없는 count() 는 메타데이터(count.txt) 로 답한다
    plan = explain_indexes(ch, "SELECT count() FROM ev")
    assert "ReadFromPreparedSource (Optimized trivial count)" in plan
    assert read_rows(ch, "SELECT count() FROM ev", optimize_trivial_count_query=0) == 1                                   # 꺼도 1행: 암묵 프로젝션 _minmax_count_projection 이 받는다
    assert "_minmax_count_projection" in "\n".join(r[0] for r in q(ch, "EXPLAIN indexes = 1 SELECT count() FROM ev", optimize_trivial_count_query=0))
    assert read_rows(ch, "SELECT count() FROM ev", optimize_trivial_count_query=0, optimize_use_implicit_projections=0) == 1000000   # 둘 다 꺼야 진짜 스캔
    assert read_rows(ch, "SELECT user_id, ts FROM ev ORDER BY user_id, ts LIMIT 5") == 8192          # 정렬 키 순 ORDER BY + LIMIT 은 첫 granule 만 읽는다
    assert read_rows(ch, "SELECT user_id, ts FROM ev ORDER BY dur LIMIT 5") == 1000000 + 8192        # 다른 열 정렬은 전체 (+ 결과용 granule)


def test_primary_key_can_be_prefix_of_order_by(ch, db):
    cmd(ch, "CREATE TABLE ev2 (user_id UInt32, ts DateTime, url String) ENGINE = MergeTree PRIMARY KEY user_id ORDER BY (user_id, ts)")
    cmd(ch, "INSERT INTO ev2 SELECT user_id, ts, url FROM ev")
    cmd(ch, "OPTIMIZE TABLE ev2 FINAL")
    assert q(ch, "SELECT primary_key, sorting_key FROM system.tables WHERE database = {db:String} AND name = 'ev2'", {"db": db}) == [("user_id", "user_id, ts")]
    assert q1(ch, "SELECT primary_key_bytes_in_memory FROM system.parts WHERE database = {db:String} AND table = 'ev2' AND active", {"db": db}) == 124 * 4   # 인덱스 메모리 절반
    assert read_rows(ch, "SELECT count() FROM ev2 WHERE user_id = 7") == 2 * 8192
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "CREATE TABLE bad (user_id UInt32, ts DateTime) ENGINE = MergeTree PRIMARY KEY ts ORDER BY (user_id, ts)")
    assert "Code: 36" in str(e.value) and "Primary key must be a prefix of the sorting key" in str(e.value)


def test_low_cardinality_column_first(ch):
    for t, key in [("k_low_first", "(site, uid, ts)"), ("k_high_first", "(uid, site, ts)")]:
        cmd(ch, f"CREATE TABLE {t} (site UInt8, uid UInt32, ts DateTime) ENGINE = MergeTree ORDER BY {key}")
        cmd(ch, f"INSERT INTO {t} SELECT number % 4, number % 50000, toDateTime('2024-01-01') + number FROM numbers(2000000)", max_insert_threads=1)
        cmd(ch, f"OPTIMIZE TABLE {t} FINAL")
    assert read_rows(ch, "SELECT count() FROM k_low_first WHERE site = 2") == 16385             # 카디널리티 낮은 열이 앞: site 로 1/4 만
    assert read_rows(ch, "SELECT count() FROM k_high_first WHERE site = 2") == 2000000          # 뒤에 있으면 site 필터는 전체 스캔
    assert read_rows(ch, "SELECT count() FROM k_low_first WHERE uid = 123") == 4 * 8192         # uid 만: site 4개 구간마다 한 granule (generic exclusion)
    assert read_rows(ch, "SELECT count() FROM k_high_first WHERE uid = 123") == 8192
    assert read_rows(ch, "SELECT count() FROM k_low_first WHERE site = 2 AND uid = 123") == 8192  # 둘 다 주면 어느 순서든 좁다
    assert read_rows(ch, "SELECT count() FROM k_high_first WHERE site = 2 AND uid = 123") == 8192


def test_index_granularity_setting_and_no_key(ch, db):
    cmd(ch, "CREATE TABLE g (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1024")
    cmd(ch, "INSERT INTO g SELECT number, number FROM numbers(100000)", max_insert_threads=1)
    cmd(ch, "OPTIMIZE TABLE g FINAL")
    assert q1(ch, "SELECT marks FROM system.parts WHERE database = {db:String} AND table = 'g' AND active", {"db": db}) == 99   # 100000/1024 = 98 + 끝 마크
    assert read_rows(ch, "SELECT count() FROM g WHERE id = 5000") == 1024                        # granule 이 작으면 점 조회가 덜 읽는다 (대신 인덱스가 커진다)
    cmd(ch, "CREATE TABLE nk (id UInt32) ENGINE = MergeTree ORDER BY tuple()")
    cmd(ch, "INSERT INTO nk SELECT number FROM numbers(100000)", max_insert_threads=1)
    assert read_rows(ch, "SELECT count() FROM nk WHERE id = 5") == 100000                        # ORDER BY tuple() 은 인덱스가 없다
