"""notes/01-storage.md 의 증거. pageinspect 로 8KB 페이지와 튜플 헤더를 보고, 파일 레이아웃(relfilenode/세그먼트/포크), TOAST, 정렬 패딩, fillfactor 를 확인한다."""
import os
import random

import pytest

from conftest import docker_exec, q, q1, rows, run

PGDATA = "/var/lib/postgresql/19/docker"


@pytest.fixture(scope="module", autouse=True)
def ext(conn):
    run(conn, "CREATE EXTENSION pageinspect")


def fpath(conn, rel):
    return f"{PGDATA}/" + q1(conn, "SELECT pg_relation_filepath(%s)", (rel,))


def ls_rel(conn, rel):
    """relfilenode 로 시작하는 파일 목록 (main, .1 세그먼트, _fsm, _vm)."""
    p = fpath(conn, rel)
    d, base = os.path.split(p)
    out = docker_exec("sh", "-c", f"ls {d} | grep -E '^{base}(\\.|_|$)'").stdout.split()
    return sorted(out)


# ---- 페이지와 튜플 헤더 ----

def test_page_header_and_line_pointers(conn):
    run(conn, "CREATE TABLE t01 (a int, b int)")
    run(conn, "INSERT INTO t01 SELECT i, i FROM generate_series(1, 3) i")
    h = rows(conn, "SELECT * FROM page_header(get_raw_page('t01', 0))")[0]
    assert h["pagesize"] == 8192 and h["version"] == 4
    assert h["lower"] == 24 + 4 * 3                                               # 페이지 헤더 24B + 라인 포인터 4B × 3
    assert h["upper"] == 8192 - 3 * 32                                            # 튜플은 끝에서 앞으로 쌓인다: 헤더 24 + int4×2 = 32B
    assert h["special"] == 8192                                                   # 힙 페이지는 special 영역이 없다 (B-tree 는 있다)
    items = rows(conn, "SELECT lp, lp_off, lp_len, t_xmin, t_xmax, t_ctid, t_hoff, t_infomask FROM heap_page_items(get_raw_page('t01', 0)) ORDER BY lp")
    assert [i["lp"] for i in items] == [1, 2, 3]
    assert [i["lp_off"] for i in items] == [8192 - 32, 8192 - 64, 8192 - 96]      # 첫 튜플이 페이지 맨 끝
    assert all(i["lp_len"] == 32 and i["t_hoff"] == 24 and str(i["t_xmax"]) == "0" for i in items)
    assert [str(i["t_ctid"]) for i in items] == ["(0,1)", "(0,2)", "(0,3)"]
    xmin = q1(conn, "SELECT xmin FROM t01 LIMIT 1")
    assert all(str(i["t_xmin"]) == xmin for i in items)                           # 한 INSERT = 같은 xmin
    assert q(conn, "SELECT ctid, a FROM t01 ORDER BY a") == [("(0,1)", 1), ("(0,2)", 2), ("(0,3)", 3)]


def test_rows_per_page_for_two_int4(conn):
    run(conn, "CREATE TABLE t01_fit (a int, b int)")
    run(conn, "INSERT INTO t01_fit SELECT i, i FROM generate_series(1, 1000) i")
    per_page = q1(conn, "SELECT count(*) FROM t01_fit WHERE (ctid::text::point)[0] = 0")
    assert per_page == 226                                                        # (8192 - 24) / (32 + 4) = 226.8
    assert q1(conn, "SELECT pg_relation_size('t01_fit') / 8192") == 5             # 1000 / 226 → 5 페이지
    assert q1(conn, "SELECT max((ctid::text::point)[0]) FROM t01_fit") == 4


def test_null_bitmap_and_infomask(conn):
    run(conn, "CREATE TABLE t01_null (a int, b int, c text)")
    run(conn, "INSERT INTO t01_null VALUES (1, 2, 'x'), (1, NULL, NULL)")
    items = rows(conn, "SELECT lp, lp_len, t_hoff, t_bits, raw_flags AS flags FROM heap_page_items(get_raw_page('t01_null', 0)), LATERAL heap_tuple_infomask_flags(t_infomask, t_infomask2) ORDER BY lp")
    assert items[0]["t_bits"] is None and "HEAP_HASNULL" not in items[0]["flags"]
    assert items[1]["t_bits"] == "10000000" and "HEAP_HASNULL" in items[1]["flags"]   # NULL 비트맵: 열마다 1비트(1 = 값 있음), 바이트 단위로 패딩
    assert items[0]["t_hoff"] == 24 and items[1]["t_hoff"] == 24                   # 비트맵 1B 가 헤더 23B 뒤 패딩에 들어가 t_hoff 는 그대로
    assert items[0]["lp_len"] == 24 + 4 + 4 + 2 and items[1]["lp_len"] == 24 + 4  # 'x' 는 1B 헤더 + 1B; NULL 열은 공간 0
    assert q(conn, "SELECT pg_column_size(a), pg_column_size(c), pg_column_size(row(a,b,c)) FROM t01_null WHERE b IS NOT NULL") == [(4, 2, 34)]


def test_delete_leaves_tuple_with_xmax(conn):
    run(conn, "DELETE FROM t01 WHERE a = 2")
    items = rows(conn, "SELECT lp, t_xmax, lp_flags FROM heap_page_items(get_raw_page('t01', 0)) ORDER BY lp")
    assert [i["lp_flags"] for i in items] == [1, 1, 1]                            # LP_NORMAL: 지운 튜플도 아직 페이지에 있다
    assert str(items[1]["t_xmax"]) != "0" and str(items[0]["t_xmax"]) == "0"       # xmax 만 찍힘 (2장 MVCC, 3장 VACUUM)
    assert q1(conn, "SELECT count(*) FROM t01") == 2


# ---- 파일 레이아웃 ----

def test_forks_appear_on_bulk_insert_and_vacuum(conn):
    run(conn, "CREATE TABLE t01_fork (a int, b int)")
    run(conn, "INSERT INTO t01_fork SELECT i, i FROM generate_series(1, 100) i")
    base = os.path.basename(fpath(conn, "t01_fork"))
    assert ls_rel(conn, "t01_fork") == [base]                                     # 작은 테이블은 main 포크 파일 하나
    run(conn, "INSERT INTO t01_fork SELECT i, i FROM generate_series(1, 100000) i")
    assert ls_rel(conn, "t01_fork") == [base, f"{base}_fsm"]                       # 페이지를 계속 늘리는 INSERT 가 free space map 을 만든다
    run(conn, "VACUUM t01_fork")
    assert ls_rel(conn, "t01_fork") == [base, f"{base}_fsm", f"{base}_vm"]         # visibility map 은 VACUUM 이 만든다
    assert q1(conn, "SELECT pg_relation_size('t01_fork', 'fsm')") == 8192 * 3 and q1(conn, "SELECT pg_relation_size('t01_fork', 'vm')") == 8192
    assert q1(conn, "SELECT pg_relation_size('t01_fork')") == q1(conn, "SELECT pg_relation_size('t01_fork', 'main')")
    assert q1(conn, "SELECT pg_table_size('t01_fork')") == q1(conn, "SELECT pg_relation_size('t01_fork')") + 8192 * (3 + 1)   # main + fsm + vm (+ toast)


def test_segments_split_at_1gb(conn):
    run(conn, "CREATE TABLE t01_big (i int, pad text)")
    run(conn, "ALTER TABLE t01_big ALTER pad SET STORAGE PLAIN")                     # TOAST 로 안 빠지게
    run(conn, "INSERT INTO t01_big SELECT i, repeat('x', 1000) FROM generate_series(1, 1100000) i")
    size = q1(conn, "SELECT pg_relation_size('t01_big')")
    assert size > 1024 ** 3
    base = os.path.basename(fpath(conn, "t01_big"))
    files = ls_rel(conn, "t01_big")
    assert files == [base, f"{base}.1", f"{base}_fsm"]                             # 1GB 마다 .1, .2 ... 세그먼트
    sizes = docker_exec("sh", "-c", f"stat -c %s {os.path.dirname(fpath(conn, 't01_big'))}/{base} {os.path.dirname(fpath(conn, 't01_big'))}/{base}.1").stdout.split()
    assert int(sizes[0]) == 1024 ** 3 and int(sizes[1]) == size - 1024 ** 3
    run(conn, "DROP TABLE t01_big")


# ---- 정렬 패딩과 열 순서 ----

def test_column_order_padding(conn):
    run(conn, "CREATE TABLE t01_pad_bad (a int4, b int8, c int4, d int8)")
    run(conn, "CREATE TABLE t01_pad_good (b int8, d int8, a int4, c int4)")
    for t in ("t01_pad_bad", "t01_pad_good"):
        run(conn, f"INSERT INTO {t} (a, b, c, d) SELECT i, i, i, i FROM generate_series(1, 10000) i")
    bad = q1(conn, "SELECT lp_len FROM heap_page_items(get_raw_page('t01_pad_bad', 0)) LIMIT 1")
    good = q1(conn, "SELECT lp_len FROM heap_page_items(get_raw_page('t01_pad_good', 0)) LIMIT 1")
    assert bad == 24 + 32 and good == 24 + 24                                     # int4 뒤 int8 은 8B 정렬 때문에 4B 패딩이 두 번
    assert q1(conn, "SELECT pg_relation_size('t01_pad_bad')") > q1(conn, "SELECT pg_relation_size('t01_pad_good')")
    assert q(conn, "SELECT attname, attalign, attlen FROM pg_attribute WHERE attrelid = 't01_pad_bad'::regclass AND attnum > 0 ORDER BY attnum") == \
        [("a", "i", 4), ("b", "d", 8), ("c", "i", 4), ("d", "d", 8)]


def test_fillfactor_reserves_space(conn):
    run(conn, "CREATE TABLE t01_ff (a int, b int) WITH (fillfactor = 50)")
    run(conn, "INSERT INTO t01_ff SELECT i, i FROM generate_series(1, 1000) i")
    assert q1(conn, "SELECT count(*) FROM t01_ff WHERE (ctid::text::point)[0] = 0") == 113   # 226 의 절반: 나머지는 같은 페이지 UPDATE(HOT) 용
    assert q1(conn, "SELECT pg_relation_size('t01_ff') / 8192") == 9


# ---- TOAST ----

def test_toast_threshold_compression_and_out_of_line(conn):
    run(conn, "CREATE TABLE t01_toast (id int, v text)")
    toast = q1(conn, "SELECT reltoastrelid::regclass::text FROM pg_class WHERE relname = 't01_toast'")
    assert toast.startswith("pg_toast.pg_toast_")                                 # text 열이 있으면 TOAST 테이블이 미리 만들어진다
    assert q1(conn, "SHOW default_toast_compression") == "lz4"                     # 19 부터 기본이 lz4 (18 까지 pglz)
    random.seed(1)
    rnd = "".join(random.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(3000))
    run(conn, "INSERT INTO t01_toast VALUES (1, repeat('a', 1500)), (2, repeat('a', 100000)), (3, %s::text), (4, repeat('b', 10))", (rnd,))
    r = {x["id"]: x for x in rows(conn, "SELECT id, pg_column_size(v) AS sz, pg_column_compression(v) AS comp, octet_length(v) AS len FROM t01_toast ORDER BY id")}
    assert r[4]["comp"] is None and r[4]["sz"] == 11                              # 짧은 값: 1B 헤더 + 10
    assert r[1]["comp"] is None and r[1]["sz"] == 1504                            # 2KB(TOAST_TUPLE_THRESHOLD ≈ 2000B) 미만이면 손대지 않음
    assert r[2]["comp"] == "lz4" and r[2]["sz"] < 2000 and r[2]["len"] == 100000   # 반복 문자열은 압축돼 인라인에 남는다
    assert r[3]["comp"] is None and r[3]["sz"] == 3000                            # 무작위 문자열은 압축이 안 먹어 그대로 out-of-line (외부 저장 크기 = 원본)
    chunks = rows(conn, f"SELECT chunk_id, count(*) AS n, sum(length(chunk_data)) AS bytes FROM {toast} GROUP BY chunk_id")
    assert len(chunks) == 1 and chunks[0]["n"] == 2 and chunks[0]["bytes"] == 3000   # id=3 만 out-of-line: 2000B 청크 둘로
    inline = rows(conn, "SELECT lp, lp_len FROM heap_page_items(get_raw_page('t01_toast', 0)) ORDER BY lp")
    assert inline[2]["lp_len"] < 100                                              # 힙에는 18B TOAST 포인터만 남는다
    assert q1(conn, "SELECT pg_total_relation_size('t01_toast')") > q1(conn, "SELECT pg_relation_size('t01_toast')")
    run(conn, "ALTER TABLE t01_toast ALTER v SET COMPRESSION pglz")
    run(conn, "INSERT INTO t01_toast VALUES (5, repeat('a', 100000))")
    assert q1(conn, "SELECT pg_column_compression(v) FROM t01_toast WHERE id = 5") == "pglz"   # 열 단위로 바꿀 수 있고 기존 행은 그대로
    assert q1(conn, "SELECT pg_column_compression(v) FROM t01_toast WHERE id = 2") == "lz4"
    sizes = {x["id"]: x["sz"] for x in rows(conn, "SELECT id, pg_column_size(v) AS sz FROM t01_toast WHERE id IN (2, 5)")}
    assert sizes[2] < sizes[5]                                                     # 같은 입력을 lz4 가 더 작게 (반복 문자열 기준)


def test_storage_strategies(conn):
    assert q(conn, "SELECT attname, attstorage FROM pg_attribute WHERE attrelid = 't01_toast'::regclass AND attnum > 0 ORDER BY attnum") == [("id", "p"), ("v", "x")]
    run(conn, "CREATE TABLE t01_ext (v text STORAGE EXTERNAL)")                     # 압축 없이 바로 out-of-line
    run(conn, "INSERT INTO t01_ext VALUES (repeat('a', 100000))")
    assert q1(conn, "SELECT pg_column_compression(v) FROM t01_ext") is None
    toast = q1(conn, "SELECT reltoastrelid::regclass::text FROM pg_class WHERE relname = 't01_ext'")
    assert q1(conn, f"SELECT count(*) FROM {toast}") == 51                        # 100000 / 1996B 청크
    assert q1(conn, "SELECT substr(v, 99990, 5) FROM t01_ext") == "aaaaa"         # EXTERNAL 은 substr 이 필요한 청크만 읽는다


def test_size_functions(conn):
    r = rows(conn, """SELECT pg_relation_size('t01_toast') AS main, pg_table_size('t01_toast') AS tbl,
                             pg_indexes_size('t01_toast') AS idx, pg_total_relation_size('t01_toast') AS total""")[0]
    assert r["idx"] == 0 and r["main"] == 8192 and r["tbl"] > r["main"] and r["total"] == r["tbl"] + r["idx"]
    run(conn, "CREATE INDEX ON t01_toast (id)")
    assert q1(conn, "SELECT pg_indexes_size('t01_toast')") == 8192 * 2            # B-tree 는 meta 페이지 + 루트(리프) 페이지
    assert q1(conn, "SELECT pg_size_pretty(pg_total_relation_size('t01_toast'))").endswith("kB")
