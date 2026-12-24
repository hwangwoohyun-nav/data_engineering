"""notes/07-indexes-pruning.md 의 증거. 스캔 노드 프로파일의 ScanFilters/RawRowsRead 로 어떤 인덱스가 얼마나 걸러 주는지 본다."""
import re
import time

import pytest

from conftest import rows, scalar, sql, wait_for

ANSI = re.compile(r"\x1b\[[0-9;]*m")
N = 1_000_000


def scan_profile(conn, query):
    """쿼리를 프로파일 켜고 실행한 뒤 OLAP_SCAN(id=0) 노드의 카운터를 dict 로 돌려준다."""
    sql(conn, "SET enable_profile = true")
    try:
        sql(conn, query)
        qid = scalar(conn, "SELECT last_query_id()")
    finally:
        sql(conn, "SET enable_profile = false")

    def fetch():
        try:
            return ANSI.sub("", "\n".join(r[0] for r in sql(conn, f"ANALYZE PROFILE FROM '{qid}', 0")))
        except Exception:   # 프로파일은 비동기로 모인다: 'query not exists'
            return None
    text = wait_for(fetch, timeout=30, interval=0.2, what="프로파일 수집")
    out = {k: int(v) for k, v in re.findall(r"(RawRowsRead|RowsRead|ReadPagesNum|SegmentsReadCount): [^(\n]*\((\d+)\)", text)}
    out.update({"RawRowsRead": int(m[1]) for m in [re.search(r"RawRowsRead: (\d+)\n", text)] if m})   # 1000 미만이면 괄호가 없다
    out.update({"RowsRead": int(m[1]) for m in [re.search(r"RowsRead: (\d+)\n", text)] if m})
    for name, cnt in re.findall(r"(\w+Filter): Rows: [^(\n]*\((\d+)\)", text):
        out[name] = int(cnt)
    return out


@pytest.fixture(scope="module", autouse=True)
def table(conn, db):
    # 전문 역색인(GIN) 은 실험 기능이라 FE 설정으로 켜야 만들 수 있다. 끝나면 되돌린다
    old = rows(conn, "ADMIN SHOW FRONTEND CONFIG LIKE 'enable_experimental_gin'")[0]["Value"]
    sql(conn, "ADMIN SET FRONTEND CONFIG ('enable_experimental_gin' = 'true')")
    yield from _table(conn, db)
    sql(conn, f"ADMIN SET FRONTEND CONFIG ('enable_experimental_gin' = '{old}')")


def _table(conn, db):
    # id: 정렬 키(앞) / k: 정렬 키(뒤, 1000 가지) / tag: 정렬과 무관한 고카디널리티 / v: id 와 같이 커지는 값 / note: 본문
    sql(conn, """CREATE TABLE ev (id INT, k INT, tag VARCHAR(16), v INT, note VARCHAR(40),
                                  INDEX idx_note (note) USING GIN("parser" = "english"))
                 DUPLICATE KEY(id, k) DISTRIBUTED BY HASH(id) BUCKETS 1
                 PROPERTIES ("bloom_filter_columns" = "tag")""")
    sql(conn, f"""INSERT INTO ev SELECT g, g % 1000, concat('t', (g * 7919) % 1000003), g,
                         concat('row ', g, if(g % 100000 = 7, ' needle in haystack', ' plain text'))
                  FROM TABLE(generate_series(1, {N})) AS t(g)""")
    yield


def test_prefix_index_reads_one_block(conn, db):
    p = scan_profile(conn, "SELECT sum(v) FROM ev WHERE id = 777")
    assert p["RowsRead"] == 1 and p["RawRowsRead"] <= 16384          # 정렬 키 앞 열: 블록(페이지) 하나만 읽는다
    p = scan_profile(conn, "SELECT sum(v) FROM ev WHERE id BETWEEN 1000 AND 2000")
    assert p["RowsRead"] == 1001 and p["RawRowsRead"] <= 16384


def test_non_leading_sort_key_scans_everything(conn, db):
    p = scan_profile(conn, "SELECT sum(v) FROM ev WHERE k = 777")
    assert p["RowsRead"] == 1000 and p["RawRowsRead"] == N              # k 는 prefix 가 아니라 전부 읽고 걸러낸다
    assert p.get("ZoneMapIndexFilter", 0) == 0                          # 페이지마다 k 가 0~999 를 다 가져 zone map 도 못 거른다


def test_zone_map_works_on_any_correlated_column(conn, db):
    p = scan_profile(conn, "SELECT sum(v) FROM ev WHERE v = 777")
    assert p["RowsRead"] == 1 and p["RawRowsRead"] <= 16384             # v 는 키가 아니지만 id 순으로 커져서 페이지 min/max 로 건너뛴다
    assert p["ZoneMapIndexFilter"] >= N - 16384


def test_bloom_filter_skips_pages_for_high_cardinality_column(conn, db):
    p = scan_profile(conn, "SELECT sum(v) FROM ev WHERE tag = 't7919'")   # g=1 의 tag
    assert p["RowsRead"] == 1 and p["RawRowsRead"] <= 16384
    assert p["BloomFilterFilter"] >= N - 16384                          # 값이 없는 페이지를 bloom filter 가 건너뛴다 (zone map 은 무력: 페이지마다 min~max 가 전 범위)
    assert p.get("ZoneMapIndexFilter", 0) == 0


def test_bitmap_index_is_async_and_reads_only_matching_rows(conn, db):
    sql(conn, "CREATE INDEX idx_k ON ev (k) USING BITMAP")
    job = wait_for(lambda: next((r for r in rows(conn, f"SHOW ALTER TABLE COLUMN FROM {db}") if r["State"] in ("FINISHED", "CANCELLED")), None),
                   timeout=120, what="bitmap index 생성")
    assert job["State"] == "FINISHED"
    idx = rows(conn, "SHOW INDEX FROM ev")
    assert {(i["Key_name"], i["Column_name"], i["Index_type"].split("(")[0]) for i in idx} == {("idx_k", "k", "BITMAP"), ("idx_note", "note", "GIN")}   # bloom filter 는 인덱스가 아니라 속성
    p = scan_profile(conn, "SELECT sum(v) FROM ev WHERE k = 777")
    assert p["RowsRead"] == 1000 and p["RawRowsRead"] == 1000           # 이제 해당 행만 읽는다
    assert p["BitmapIndexFilter"] == N - 1000


def test_inverted_index_match(conn, db):
    assert scalar(conn, "SELECT @@enable_gin_filter") == 1
    assert scalar(conn, "SELECT count(*) FROM ev WHERE note MATCH 'needle'") == 10
    p = scan_profile(conn, "SELECT sum(v) FROM ev WHERE note MATCH 'needle'")
    assert p["RowsRead"] == 10 and p["RawRowsRead"] < N                 # 토큰 → 행 번호 매핑으로 바로 찾는다
    assert p["GinFilter"] == N - 10
