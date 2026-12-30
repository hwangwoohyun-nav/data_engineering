"""notes/05-indexes.md 의 증거. B+tree 클러스터드/보조 인덱스(2단계 탐색, 긴 PK 비용), 복합 인덱스 leftmost prefix 와 범위 뒤 열,
커버링/ICP/정렬, 내림차순·prefix·함수 기반·invisible·multi-valued·FULLTEXT(ngram) 인덱스, 통계(샘플링, 자동 재계산, ANALYZE) 와
옵티마이저의 ALL 선택, index merge, 유니크 인덱스와 NULL, 인덱스 사용 통계."""
import time

import pytest
from mysql.connector import errors

from conftest import q, q1, rows, run, status, var, wait_for

N = 100_000


def ex(conn, sql):
    """EXPLAIN 전통 형식의 첫 행 (type/key/key_len/rows/Extra)."""
    return rows(conn, "EXPLAIN FORMAT=TRADITIONAL " + sql)[0]


def stat(conn, db, table, index, name):
    return q1(conn, "SELECT stat_value FROM mysql.innodb_index_stats WHERE database_name = %s AND table_name = %s AND index_name = %s AND stat_name = %s",
              (db, table, index, name))


def seq(n):
    return f"(WITH RECURSIVE x(seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM x WHERE seq < {n}) SELECT seq FROM x) sq"


@pytest.fixture(scope="module", autouse=True)
def data(conn):
    run(conn, "SET SESSION cte_max_recursion_depth = 1000000")
    run(conn, "CREATE TABLE u (id INT PRIMARY KEY AUTO_INCREMENT, a INT NOT NULL, b INT NOT NULL, c INT NOT NULL, s VARCHAR(50) NOT NULL, "
              "pad CHAR(100) NOT NULL DEFAULT '', INDEX ab (a, b), INDEX c (c), INDEX s (s))")
    run(conn, f"INSERT INTO u (a, b, c, s) SELECT seq % 100, seq % 1000, seq % 10, concat('name', seq) FROM {seq(N)}")
    run(conn, "ANALYZE TABLE u")


def test_clustered_and_secondary_index_shapes(conn, db):
    idx = {r[0]: r[1:] for r in q(conn, "SELECT i.NAME, i.TYPE, i.N_FIELDS, i.PAGE_NO FROM information_schema.INNODB_INDEXES i "
                                        "JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = %s", (f"{db}/u",))}
    assert idx["PRIMARY"] == (3, 8, 4)                                                  # TYPE 3 = clustered, 필드 = 6 열 + DB_TRX_ID + DB_ROLL_PTR, 루트 page 4
    assert idx["ab"] == (0, 3, 5) and idx["c"] == (0, 2, 6)                             # 보조 인덱스 = 키 열 + PK (id)
    sizes = {r[0]: r[1] for r in q(conn, "SELECT index_name, stat_value FROM mysql.innodb_index_stats WHERE database_name = %s AND table_name = 'u' AND stat_name = 'size'", (db,))}
    assert sizes["PRIMARY"] > 5 * sizes["ab"]                                           # 행 전체(pad 100 바이트) 는 PK 에만 있다
    tree = q(conn, "EXPLAIN FORMAT=TREE SELECT * FROM u WHERE a = 5")[0][0]
    assert "Index lookup on u using ab (a = 5)" in tree
    r0 = status(conn, "Innodb_buffer_pool_read_requests")
    q(conn, "SELECT a, b FROM u WHERE a = 5")                                           # 커버링: 보조 인덱스만 읽는다
    r1 = status(conn, "Innodb_buffer_pool_read_requests")
    q(conn, "SELECT * FROM u WHERE a = 5")                                              # 1000 행마다 PK 로 다시 탐색 (2단계)
    r2 = status(conn, "Innodb_buffer_pool_read_requests")
    assert (r2 - r1) > 3 * (r1 - r0)


def test_long_primary_key_inflates_every_secondary_index(conn, db):
    run(conn, "CREATE TABLE pk_int (id INT PRIMARY KEY, k INT, INDEX (k))")
    run(conn, "CREATE TABLE pk_str (id CHAR(36) PRIMARY KEY, k INT, INDEX (k))")
    run(conn, f"INSERT INTO pk_int SELECT seq, seq FROM {seq(N)}")
    run(conn, f"INSERT INTO pk_str SELECT lpad(seq, 36, '0'), seq FROM {seq(N)}")
    run(conn, "ANALYZE TABLE pk_int, pk_str")
    k_int, k_str = stat(conn, db, "pk_int", "k", "size"), stat(conn, db, "pk_str", "k", "size")
    assert k_str > 3 * k_int                                                            # 같은 INT 열 인덱스인데 PK 가 36 바이트라 3배 넘게 크다
    assert q1(conn, "SELECT max(len) FROM (SELECT length(id) len FROM pk_str LIMIT 10) t") == 36


def test_leftmost_prefix_and_range_stops_index_use(conn):
    assert (ex(conn, "SELECT * FROM u WHERE a = 5")["key"], ex(conn, "SELECT * FROM u WHERE a = 5")["key_len"]) == ("ab", "4")
    assert ex(conn, "SELECT * FROM u WHERE a = 5 AND b = 5")["key_len"] == "8"         # 두 열 다 사용
    assert ex(conn, "SELECT * FROM u WHERE b = 5")["type"] == "ALL"                     # 선두 열이 없으면 못 쓴다
    r = ex(conn, "SELECT * FROM u WHERE a > 95 AND b = 5")
    assert r["key"] == "ab" and r["key_len"] == "4" and r["Extra"] == "Using index condition"   # 범위 뒤 열 b 는 탐색엔 못 쓰고 ICP 로 걸러진다
    assert ex(conn, "SELECT * FROM u WHERE a > 5 AND b = 5")["type"] == "ALL"           # 범위가 너무 넓으면 아예 안 쓴다


def test_covering_icp_and_order_by(conn):
    assert ex(conn, "SELECT a, b FROM u WHERE a = 5")["Extra"] == "Using index"         # 커버링
    assert ex(conn, "SELECT a, b, id FROM u WHERE a > 90")["Extra"] == "Using where; Using index"   # PK 는 보조 인덱스에 들어 있어 커버된다
    r = ex(conn, "SELECT * FROM u WHERE a = 5 AND b > 500 AND s LIKE 'name1%'")
    assert r["type"] == "range" and r["key_len"] == "8" and r["Extra"] == "Using index condition; Using where"   # b 는 ICP, s 는 서버에서
    assert ex(conn, "SELECT * FROM u WHERE a = 5 ORDER BY b")["Extra"] is None          # 인덱스 순서 = 정렬 순서
    assert ex(conn, "SELECT * FROM u WHERE a = 5 ORDER BY b DESC")["Extra"] == "Backward index scan"
    assert ex(conn, "SELECT * FROM u WHERE a = 5 ORDER BY c")["Extra"] == "Using filesort"
    r = ex(conn, "SELECT * FROM u ORDER BY a LIMIT 10")
    assert r["type"] == "index" and r["key"] == "ab" and r["rows"] == 10                # 인덱스 순서로 10 행만
    assert ex(conn, "SELECT count(*) FROM u")["key"] == "c"                             # count(*) 는 가장 작은 보조 인덱스를 훑는다
    assert ex(conn, "SELECT max(a) FROM u")["Extra"] == "Select tables optimized away"


def test_optimizer_picks_full_scan_when_range_is_wide_or_expression_hides_column(conn):
    assert ex(conn, "SELECT * FROM u WHERE a > 95")["type"] == "range"                  # 4%
    r = ex(conn, "SELECT * FROM u WHERE a > 10")
    assert r["type"] == "ALL" and r["possible_keys"] == "ab" and r["filtered"] == 50.0   # 90% 는 풀스캔이 싸다 (인덱스가 있어도)
    assert ex(conn, "SELECT * FROM u FORCE INDEX (ab) WHERE a > 10")["type"] == "range"
    assert ex(conn, "SELECT * FROM u WHERE c IN (1, 2, 3, 4, 5, 6, 7)")["type"] == "ALL"
    for sql in ("SELECT * FROM u WHERE a + 0 = 5", "SELECT * FROM u WHERE upper(s) = 'NAME5'", "SELECT * FROM u WHERE s LIKE '%ame5'",
                "SELECT * FROM u WHERE s = 5"):                                        # 열을 식으로 감싸거나 앞 와일드카드, 문자열 열 = 정수 (암시적 CAST)
        assert ex(conn, sql)["type"] == "ALL", sql
    assert ex(conn, "SELECT * FROM u WHERE s = 'name5'")["type"] == "ref"


def test_descending_prefix_and_functional_indexes(conn, db):
    run(conn, "ALTER TABLE u ADD INDEX ab_desc (a, b DESC)")
    assert ex(conn, "SELECT * FROM u WHERE a = 5 ORDER BY b DESC")["Extra"] == "Backward index scan"   # 역방향 스캔도 싸서 굳이 안 바꾼다
    r = ex(conn, "SELECT * FROM u FORCE INDEX (ab_desc) WHERE a = 5 ORDER BY b DESC")
    assert r["key"] == "ab_desc" and r["Extra"] is None
    assert ex(conn, "SELECT * FROM u FORCE INDEX (ab_desc) WHERE a = 5 ORDER BY a, b DESC")["Extra"] is None   # 혼합 순서는 DESC 인덱스만 정렬 없이 된다
    run(conn, "CREATE TABLE p (s VARCHAR(50) NOT NULL, INDEX s5 (s(5)))")
    run(conn, f"INSERT INTO p SELECT concat('name', seq) FROM {seq(10000)}")
    run(conn, "ANALYZE TABLE p")
    r = ex(conn, "SELECT * FROM p WHERE s = 'name5'")
    assert r["key"] == "s5" and r["key_len"] == "22" and r["Extra"] == "Using where"   # 5 글자(utf8mb4 20 바이트 + 길이 2) 로 찾고 나머지는 행에서 다시 비교
    assert ex(conn, "SELECT s FROM p WHERE s = 'name5'")["Extra"] == "Using where"     # prefix 인덱스는 커버링이 안 된다
    run(conn, "ALTER TABLE u ADD INDEX fn ((upper(s)))")
    r = ex(conn, "SELECT * FROM u WHERE upper(s) = 'NAME5'")
    assert r["key"] == "fn" and r["type"] == "ref"
    virtual = q(conn, "SELECT v.POS, v.BASE_POS FROM information_schema.INNODB_VIRTUAL v JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = v.TABLE_ID WHERE t.NAME = %s", (f"{db}/u",))
    assert len(virtual) == 1 and virtual[0][1] == 4                                     # 함수 인덱스 = 숨은 VIRTUAL 생성 열(s 열 기반) + 그 열의 인덱스
    assert "KEY `fn` ((upper(`s`)))" in q(conn, "SHOW CREATE TABLE u")[0][1]
    assert q1(conn, "SELECT count(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'u'", (db,)) == 6


def test_invisible_index(conn):
    run(conn, "ALTER TABLE u ALTER INDEX c INVISIBLE")
    assert ex(conn, "SELECT * FROM u WHERE c = 1")["type"] == "ALL"
    assert q1(conn, "SELECT IS_VISIBLE FROM information_schema.STATISTICS WHERE TABLE_NAME = 'u' AND INDEX_NAME = 'c'") == "NO"
    run(conn, "SET SESSION optimizer_switch = 'use_invisible_indexes=on'")
    assert ex(conn, "SELECT * FROM u WHERE c = 1")["key"] == "c"                        # 지우기 전 "없어도 되나" 시험
    run(conn, "SET SESSION optimizer_switch = 'use_invisible_indexes=off'")
    with pytest.raises(errors.DatabaseError, match="3522"):
        run(conn, "ALTER TABLE u ALTER INDEX `PRIMARY` INVISIBLE")                     # PK 는 안 된다
    run(conn, "ALTER TABLE u ALTER INDEX c VISIBLE")


def test_multi_valued_and_fulltext_ngram(conn):
    run(conn, "CREATE TABLE j (id INT PRIMARY KEY AUTO_INCREMENT, tags JSON, INDEX mv ((CAST(tags -> '$' AS UNSIGNED ARRAY))))")
    run(conn, "INSERT INTO j (tags) VALUES ('[1, 2, 3]'), ('[3, 4]'), ('[5]')")
    r = ex(conn, "SELECT * FROM j WHERE 3 MEMBER OF (tags -> '$')")
    assert r["key"] == "mv" and r["type"] == "ref"
    assert q(conn, "SELECT id FROM j WHERE 3 MEMBER OF (tags -> '$') ORDER BY id") == [(1,), (2,)]
    assert q(conn, "SELECT id FROM j WHERE JSON_OVERLAPS(tags, '[4, 5]') ORDER BY id") == [(2,), (3,)]
    run(conn, "CREATE TABLE ft (id INT PRIMARY KEY AUTO_INCREMENT, body TEXT, FULLTEXT ft_ngram (body) WITH PARSER ngram)")
    run(conn, "INSERT INTO ft (body) VALUES ('데이터베이스 인덱스 학습'), ('MySQL 인덱스는 B+tree'), ('오늘 점심은 김치찌개')")
    assert var(conn, "ngram_token_size", "GLOBAL") == 2                                 # 2 글자씩 토큰 (한국어는 공백 분리만으론 부족)
    assert [r[0] for r in q(conn, "SELECT id FROM ft WHERE MATCH(body) AGAINST('인덱스') ORDER BY id")] == [1, 2]
    assert q(conn, "SELECT id FROM ft WHERE MATCH(body) AGAINST('김치' IN BOOLEAN MODE)") == [(3,)]
    assert ex(conn, "SELECT * FROM ft WHERE MATCH(body) AGAINST('인덱스')")["type"] == "fulltext"
    assert ex(conn, "SELECT * FROM ft WHERE body LIKE '%인덱스%'")["type"] == "ALL"


def test_statistics_are_sampled_and_recalculated(conn, db):
    assert (var(conn, "innodb_stats_persistent", "GLOBAL"), var(conn, "innodb_stats_persistent_sample_pages", "GLOBAL"), var(conn, "innodb_stats_auto_recalc", "GLOBAL")) == (1, 20, 1)
    card = {(r[0], r[1]): r[2] for r in q(conn, "SELECT INDEX_NAME, COLUMN_NAME, CARDINALITY FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'u'", (db,))}
    assert card[("c", "c")] == 9 and 95 <= card[("ab", "a")] <= 110                     # 20 페이지 샘플 → 실제 10/100 근처의 추정
    assert 900 <= stat(conn, db, "u", "ab", "n_diff_pfx02") <= 1100 and stat(conn, db, "u", "ab", "n_diff_pfx03") > 90000   # (a,b) / (a,b,id) 의 추정
    assert stat(conn, db, "u", "s", "n_diff_pfx01") != N                               # 전부 다른 열도 샘플이라 정확하지 않다
    run(conn, "ALTER TABLE u STATS_SAMPLE_PAGES = 1000")                                # 리프 183 페이지 전부 샘플
    run(conn, "ANALYZE TABLE u")
    assert stat(conn, db, "u", "s", "n_diff_pfx01") == N and stat(conn, db, "u", "ab", "n_diff_pfx01") == 100
    run(conn, "ALTER TABLE u STATS_SAMPLE_PAGES = DEFAULT")
    run(conn, "CREATE TABLE st (id INT PRIMARY KEY AUTO_INCREMENT, k INT, INDEX (k))")
    run(conn, f"INSERT INTO st (k) SELECT 1 FROM {seq(20000)}")
    run(conn, "ANALYZE TABLE st")
    assert stat(conn, db, "st", "k", "n_diff_pfx01") == 1
    run(conn, "UPDATE st SET k = id")                                                   # 행의 10% 넘게 바뀌면 백그라운드 자동 재계산
    t0 = time.perf_counter()
    wait_for(lambda: stat(conn, db, "st", "k", "n_diff_pfx01") > 15000, timeout=120, what="auto recalc")
    assert time.perf_counter() - t0 > 5                                                 # 즉시가 아니라 백그라운드 스레드가 돌 때 (관찰 30초)
    t = rows(conn, "SELECT last_update, n_rows FROM mysql.innodb_table_stats WHERE database_name = %s AND table_name = 'st'", (db,))[0]
    assert 18000 < t["n_rows"] < 22000                                                  # n_rows 도 추정치


def test_index_merge_unique_nulls_and_usage_stats(conn, db):
    r = ex(conn, "SELECT * FROM u WHERE s = 'name5' OR a = 5")
    assert r["type"] == "index_merge" and "union(" in r["Extra"]                        # 두 인덱스 결과를 합친다 (PK 순 정렬이 필요하면 sort_union)
    assert ex(conn, "SELECT * FROM u WHERE c = 1 OR a = 5")["type"] == "ALL"            # c = 1 이 10% 라 합집합보다 풀스캔
    run(conn, "CREATE TABLE un (a INT, UNIQUE (a))")
    run(conn, "INSERT INTO un VALUES (NULL), (NULL), (1)")                              # NULL 은 유니크 제약에 안 걸린다
    assert q1(conn, "SELECT count(*) FROM un") == 3
    with pytest.raises(errors.IntegrityError, match="1062.*Duplicate entry '1' for key 'un.a'"):
        run(conn, "INSERT INTO un VALUES (1)")
    before = q1(conn, "SELECT COUNT_FETCH FROM performance_schema.table_io_waits_summary_by_index_usage WHERE OBJECT_SCHEMA = %s AND OBJECT_NAME = 'u' AND INDEX_NAME = 'ab'", (db,))
    q(conn, "SELECT * FROM u WHERE a = 7")
    after = q1(conn, "SELECT COUNT_FETCH FROM performance_schema.table_io_waits_summary_by_index_usage WHERE OBJECT_SCHEMA = %s AND OBJECT_NAME = 'u' AND INDEX_NAME = 'ab'", (db,))
    assert after - before == 1000                                                        # 인덱스로 가져온 행 수
    unused = {r[0] for r in q(conn, "SELECT index_name FROM sys.schema_unused_indexes WHERE object_schema = %s AND object_name = 'u'", (db,))}
    assert "ab_desc" in unused and "ab" not in unused
