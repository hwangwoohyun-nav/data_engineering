"""notes/06-indexes.md 의 증거. B-tree 내부(pageinspect), 인덱스 종류별 쓰임, 플래너의 선택 조건, CONCURRENTLY/invalid, 사용 통계, amcheck 를 확인한다."""
import pytest

from conftest import q, q1, rows, run, wait_for


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION pageinspect; CREATE EXTENSION amcheck; CREATE EXTENSION btree_gin")
    run(conn, "CREATE TABLE t06 (id int, grp int, rnd int, email text, tags int[], span int4range, status text)")
    run(conn, """INSERT INTO t06 SELECT i, i % 10, (random() * 1000000)::int, 'User' || i || '@Example.com',
                        ARRAY[i % 7, i % 11], int4range(i, i + 5), CASE WHEN i % 100 = 0 THEN 'active' ELSE 'done' END
                 FROM generate_series(1, 100000) i""")
    run(conn, "CREATE INDEX t06_id ON t06 (id); CREATE INDEX t06_grp ON t06 (grp); CREATE INDEX t06_rnd ON t06 (rnd)")
    run(conn, "VACUUM ANALYZE t06")


def plan(conn, sql, **opts):
    o = ", ".join(f"{k} {str(v).lower()}" for k, v in {"costs": False, **opts}.items())
    return "\n".join(r[0] for r in q(conn, f"EXPLAIN ({o}) {sql}"))


def plan_json(conn, sql):
    return q1(conn, f"EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS OFF, TIMING OFF) {sql}")[0]["Plan"]


def walk(node):
    yield node
    for c in node.get("Plans", []):
        yield from walk(c)


# ---- B-tree 내부 ----

def test_btree_structure_and_deduplication(conn):
    meta = rows(conn, "SELECT * FROM bt_metap('t06_id')")[0]
    assert meta["level"] == 1 and meta["root"] == 3                                           # 10만 int: 루트 1 + 리프 (메타 페이지는 0)
    assert meta["allequalimage"] is True                                                      # deduplication 가능 타입
    root = rows(conn, "SELECT itemoffset, ctid::text, data FROM bt_page_items('t06_id', 3) ORDER BY itemoffset LIMIT 3")
    assert len(root) == 3 and root[0]["data"] == "" and root[0]["ctid"] == "(1,0)"            # 루트의 첫 항목은 "−∞" (키 없이 리프 1 로의 하향 링크만)
    leaf = rows(conn, "SELECT * FROM bt_page_stats('t06_id', 1)")[0]
    assert leaf["type"] == "l" and leaf["live_items"] > 300 and leaf["btpo_level"] == 0        # 리프: 항목마다 (키, 힙 ctid)
    items = rows(conn, "SELECT itemoffset, ctid::text, data, htid::text, tids FROM bt_page_items('t06_id', 1) WHERE itemoffset BETWEEN 2 AND 3 ORDER BY itemoffset")
    assert items[0]["data"] == "01 00 00 00 00 00 00 00" and items[0]["htid"] == "(0,1)" and items[0]["tids"] is None   # id=1 → 힙 (0,1), 중복 없음
    grp = rows(conn, "SELECT itemoffset, htid::text, tids FROM bt_page_items('t06_grp', 1) WHERE tids IS NOT NULL ORDER BY itemoffset LIMIT 1")
    assert grp and len(grp[0]["tids"]) > 100                                                  # 값이 10개뿐인 열: 같은 키의 ctid 들이 posting list 하나로 (deduplication)
    assert q1(conn, "SELECT pg_relation_size('t06_grp') < pg_relation_size('t06_id') / 2")       # 그래서 훨씬 작다
    assert q1(conn, "SELECT bt_index_check('t06_id', true)") == ""                              # amcheck: 구조/순서 검증 (문제 없으면 조용히 void)


# ---- 플래너가 인덱스를 고르는 조건 ----

def test_planner_chooses_by_selectivity_and_table_size(conn):
    assert "Index Scan using t06_id" in plan(conn, "SELECT * FROM t06 WHERE id = 5")             # 1행
    assert "Seq Scan" in plan(conn, "SELECT * FROM t06 WHERE id > 10")                            # 거의 전부
    p = plan(conn, "SELECT * FROM t06 WHERE rnd BETWEEN 1 AND 200000")                           # 20%, 물리 순서와 무관한 열
    assert "Bitmap Heap Scan" in p and "Bitmap Index Scan on t06_rnd" in p                        # 중간: ctid 를 모아 페이지 순서로 정렬해 힙을 한 번씩
    assert "Index Scan using t06_id" in plan(conn, "SELECT * FROM t06 WHERE id BETWEEN 1 AND 20000")   # 같은 20% 라도 correlation 1 인 id 는 인덱스 순서 = 힙 순서라 Index Scan
    assert q(conn, "SELECT attname, correlation FROM pg_stats WHERE tablename = 't06' AND attname IN ('id', 'rnd') ORDER BY 1") == [("id", 1.0), ("rnd", pytest.approx(0, abs=0.05))]
    run(conn, "CREATE TABLE t06_small (id int PRIMARY KEY)"); run(conn, "INSERT INTO t06_small SELECT i FROM generate_series(1, 50) i"); run(conn, "ANALYZE t06_small")
    assert "Seq Scan" in plan(conn, "SELECT * FROM t06_small WHERE id = 5")                     # 1 페이지 테이블: 인덱스 페이지를 읽는 게 더 비싸다
    run(conn, "SET enable_seqscan = off")
    assert "Index" in plan(conn, "SELECT * FROM t06_small WHERE id = 5")
    run(conn, "RESET enable_seqscan")
    assert "Seq Scan" in plan(conn, "SELECT * FROM t06 WHERE id + 0 = 5")                        # 열에 연산을 씌우면 인덱스 못 쓴다
    assert "Index Scan" in plan(conn, "SELECT * FROM t06 WHERE id = 5::bigint")                   # 타입이 달라도 호환 연산자면 OK


def test_composite_index_prefix_and_skip_scan(conn):
    run(conn, "CREATE INDEX t06_grp_id ON t06 (grp, id)")
    run(conn, "CREATE INDEX t06_rnd_id ON t06 (rnd, id)")
    assert "Index Scan using t06_grp_id" in plan(conn, "SELECT * FROM t06 WHERE grp = 3 AND id = 33")   # 접두사 열 조건: 정상
    run(conn, "DROP INDEX t06_id")
    try:
        p = plan_json(conn, "SELECT count(*) FROM t06 WHERE id = 500")
        scan = [n for n in walk(p) if "Index" in n["Node Type"]][0]
        assert scan["Index Name"] == "t06_grp_id" and scan["Index Searches"] == 11               # 18+ skip scan: grp 의 10개 값마다 한 번씩 탐색 (+1)
        run(conn, "DROP INDEX t06_grp_id")
        p = plan_json(conn, "SELECT count(*) FROM t06 WHERE id = 500")
        scan = [n for n in walk(p) if "Index" in n["Node Type"]][0]
        assert scan["Index Name"] == "t06_rnd_id" and scan["Index Searches"] == 1                # rnd(10만 값) 접두사론 skip 이 무의미: 인덱스 전체를 한 번에 훑는다 (테이블보다 작아 Seq Scan 보단 싸다고 봄)
    finally:
        run(conn, "DROP INDEX IF EXISTS t06_rnd_id; DROP INDEX IF EXISTS t06_grp_id; CREATE INDEX IF NOT EXISTS t06_id ON t06 (id)")


def test_index_provides_order_and_covering(conn):
    p = plan(conn, "SELECT * FROM t06 ORDER BY id LIMIT 10")
    assert "Index Scan using t06_id" in p and "Sort" not in p                                     # 정렬을 인덱스 순서로 대신
    assert "Index Scan Backward" in plan(conn, "SELECT * FROM t06 ORDER BY id DESC LIMIT 10")
    p = plan(conn, "SELECT id, email FROM t06 WHERE id < 100")
    assert "Index Scan" in p and "Index Only Scan" not in p                                       # email 이 인덱스에 없다
    run(conn, "CREATE INDEX t06_id_inc ON t06 (id) INCLUDE (email)")
    p = plan(conn, "SELECT id, email FROM t06 WHERE id < 100")
    assert "Index Only Scan using t06_id_inc" in p                                                # INCLUDE 열은 키가 아니지만 리프에 있어 힙을 안 본다 (VM 전제, 3장)
    assert q1(conn, "SELECT indnkeyatts FROM pg_index WHERE indexrelid = 't06_id_inc'::regclass") == 1


def test_partial_and_expression_index(conn):
    run(conn, "CREATE INDEX t06_active ON t06 (id) WHERE status = 'active'")
    assert q1(conn, "SELECT pg_relation_size('t06_active') < pg_relation_size('t06_id') / 20")   # 1% 행만
    assert "t06_active" in plan(conn, "SELECT * FROM t06 WHERE status = 'active' AND id > 50000")
    assert "t06_active" not in plan(conn, "SELECT * FROM t06 WHERE status = 'done' AND id = 7")    # 술어가 안 맞으면 못 쓴다
    assert "Seq Scan" in plan(conn, "SELECT * FROM t06 WHERE lower(email) = 'user7@example.com'")
    run(conn, "CREATE INDEX t06_email_lower ON t06 (lower(email))")
    assert "t06_email_lower" in plan(conn, "SELECT * FROM t06 WHERE lower(email) = 'user7@example.com'")   # 식이 글자 그대로 같아야
    assert "Seq Scan" in plan(conn, "SELECT * FROM t06 WHERE email = 'User7@Example.com'")
    assert q1(conn, "SELECT count(*) FROM pg_stats WHERE tablename = 't06_email_lower'") == 0
    run(conn, "ANALYZE t06")
    assert q1(conn, "SELECT n_distinct FROM pg_stats WHERE tablename = 't06_email_lower'") == -1   # 표현식 인덱스는 그 식의 통계도 갖는다 (전부 다름)


def test_hash_gin_gist_brin(conn):
    run(conn, "CREATE INDEX t06_hash ON t06 USING hash (email)")
    assert "t06_hash" in plan(conn, "SELECT * FROM t06 WHERE email = 'User7@Example.com'")
    assert "t06_hash" not in plan(conn, "SELECT * FROM t06 WHERE email < 'User1'")                # hash 는 = 만
    run(conn, "CREATE INDEX t06_tags ON t06 USING gin (tags)")
    p = plan(conn, "SELECT * FROM t06 WHERE tags @> ARRAY[3, 5]")
    assert "Bitmap Index Scan on t06_tags" in p and "Recheck Cond" in p                           # GIN 은 항상 bitmap 으로
    assert q1(conn, "SELECT count(*) FROM t06 WHERE tags @> ARRAY[3, 5]") == q1(conn, "SELECT count(*) FROM t06 WHERE (id % 7 = 3 AND id % 11 = 5) OR (id % 7 = 5 AND id % 11 = 3)")
    run(conn, "INSERT INTO t06 (id, tags) SELECT i, ARRAY[1] FROM generate_series(200001, 201000) i")
    pending = q1(conn, "SELECT n_pending_pages FROM gin_metapage_info(get_raw_page('t06_tags', 0))")
    assert pending > 0                                                                             # fastupdate: 새 항목은 pending list 에 쌓인다
    assert q1(conn, "SELECT gin_clean_pending_list('t06_tags')") == pending                       # VACUUM/임계 도달 때 본 구조로 옮긴다
    assert q1(conn, "SELECT n_pending_pages FROM gin_metapage_info(get_raw_page('t06_tags', 0))") == 0
    run(conn, "CREATE INDEX t06_span ON t06 USING gist (span)")
    assert "t06_span" in plan(conn, "SELECT * FROM t06 WHERE span && int4range(500, 510)")       # GiST: 겹침/포함 연산자
    assert q1(conn, "SELECT count(*) FROM t06 WHERE span && int4range(500, 510)") == 14           # [i, i+5) 가 [500, 510) 과 겹치는 i = 496..509
    run(conn, "CREATE TABLE t06_brin AS SELECT id, rnd FROM t06 WHERE grp IS NOT NULL ORDER BY id")   # BRIN 만 있는 테이블 (B-tree 가 있으면 그걸 쓴다)
    run(conn, "CREATE INDEX t06_brin_id ON t06_brin USING brin (id) WITH (pages_per_range = 16)")
    run(conn, "CREATE INDEX t06_brin_rnd ON t06_brin USING brin (rnd) WITH (pages_per_range = 16)")
    run(conn, "ANALYZE t06_brin")
    assert q1(conn, "SELECT pg_relation_size('t06_brin_id') < pg_relation_size('t06_id') / 50")   # 범위마다 min/max 만
    run(conn, "SET enable_seqscan = off")
    def brin(sql):
        p = plan_json(conn, sql)
        heap = [n for n in walk(p) if n["Node Type"] == "Bitmap Heap Scan"][0]
        idx = [n for n in walk(p) if n["Node Type"] == "Bitmap Index Scan"][0]["Index Name"]
        return idx, heap["Exact Heap Blocks"] + heap["Lossy Heap Blocks"], heap["Rows Removed by Index Recheck"]
    idx, blocks_id, _ = brin("SELECT count(*) FROM t06_brin WHERE id BETWEEN 5000 AND 5100")
    assert idx == "t06_brin_id" and blocks_id <= 32                                                 # 물리 순서와 상관관계가 높은 열: 범위 1~2개(16 페이지씩) 만
    idx, blocks_rnd, removed = brin("SELECT count(*) FROM t06_brin WHERE rnd BETWEEN 5000 AND 5100")
    assert idx == "t06_brin_rnd" and blocks_rnd > 400 and removed > 90000                           # 무작위 열: 모든 범위의 min/max 가 걸려 전 페이지 + recheck
    run(conn, "RESET enable_seqscan")
    assert q(conn, "SELECT indexname, amname FROM pg_indexes i JOIN pg_class c ON c.relname = i.indexname JOIN pg_am a ON a.oid = c.relam WHERE indexname IN ('t06_hash','t06_tags','t06_span','t06_brin_id') ORDER BY 1") == \
        [("t06_brin_id", "brin"), ("t06_hash", "hash"), ("t06_span", "gist"), ("t06_tags", "gin")]


# ---- CONCURRENTLY, invalid, 통계, REINDEX ----

def test_create_index_concurrently_failure_leaves_invalid_index(conn):
    run(conn, "INSERT INTO t06 (id) VALUES (1)")                                                   # id=1 중복
    with pytest.raises(Exception, match="could not create unique index"):
        run(conn, "CREATE UNIQUE INDEX CONCURRENTLY t06_uniq ON t06 (id)")
    assert q1(conn, "SELECT indisvalid FROM pg_index WHERE indexrelid = 't06_uniq'::regclass") is False   # 실패해도 인덱스 객체가 남는다
    assert "t06_uniq" not in plan(conn, "SELECT * FROM t06 WHERE id = 5")                          # 플래너는 안 쓰지만 쓰기는 유지 비용을 낸다
    run(conn, "DROP INDEX t06_uniq")
    run(conn, "DELETE FROM t06 WHERE id = 1 AND grp IS NULL")
    run(conn, "CREATE UNIQUE INDEX CONCURRENTLY t06_uniq ON t06 (id)")                              # 쓰기를 막지 않고(ShareUpdateExclusive) 두 번 스캔
    assert q1(conn, "SELECT indisvalid FROM pg_index WHERE indexrelid = 't06_uniq'::regclass") is True


def test_index_usage_stats_and_reindex_concurrently(conn):
    run(conn, "SELECT pg_stat_reset()")
    for _ in range(3):
        q(conn, "SELECT * FROM t06 WHERE id = 42")
    st = wait_for(lambda: (r := rows(conn, "SELECT idx_scan, idx_tup_read, idx_tup_fetch FROM pg_stat_user_indexes WHERE indexrelname = 't06_uniq'")[0]) if rows(conn, "SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 't06_uniq'")[0]["idx_scan"] >= 3 else None, timeout=15)
    assert st["idx_scan"] == 3 and st["idx_tup_read"] == 3
    run(conn, "CREATE INDEX t06_never ON t06 (status, grp)")
    unused = q(conn, "SELECT indexrelname, pg_relation_size(indexrelid) > 0 FROM pg_stat_user_indexes WHERE relname = 't06' AND idx_scan = 0 AND indexrelname = 't06_never'")
    assert unused == [("t06_never", True)]                                                        # 안 쓰이는 인덱스 찾기: idx_scan = 0 인데 크기와 쓰기 비용은 든다
    oid = q1(conn, "SELECT 't06_uniq'::regclass::oid")
    run(conn, "REINDEX INDEX CONCURRENTLY t06_uniq")
    assert q1(conn, "SELECT 't06_uniq'::regclass::oid") != oid                                    # 새 인덱스를 만들어 이름을 바꿔치기 (oid 가 바뀐다)
    assert q1(conn, "SELECT indisvalid FROM pg_index WHERE indexrelid = 't06_uniq'::regclass") is True
