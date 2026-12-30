"""notes/01-storage.md 의 증거. 클러스터드 인덱스, 16KB 페이지(.ibd 바이트 직접 디코딩 + innochecksum 대조), 테이블스페이스 종류,
행 포맷(DYNAMIC/COMPACT 의 off-page), 순차 vs 랜덤 PK 의 페이지 분할, SDI(ibd2sdi), 테이블 크기 통계."""
import json
import re
import struct
import uuid

import pytest
from mysql.connector import errors

from conftest import DATADIR, connect, docker_exec, q, q1, read_file, rows, run, var

PAGE = 16384
# FIL 헤더(38바이트): checksum(4) page_no(4) prev(4) next(4) lsn(8) type(2) flush_lsn(8) space_id(4)
PAGE_TYPES = {0: "ALLOCATED", 2: "UNDO_LOG", 3: "INODE", 5: "IBUF_BITMAP", 6: "SYS", 7: "TRX_SYS", 8: "FSP_HDR", 9: "XDES", 10: "BLOB",
              11: "ZBLOB", 12: "ZBLOB2", 14: "RSEG_ARRAY", 17853: "SDI", 17855: "INDEX",
              22: "LOB_INDEX", 23: "LOB_DATA", 24: "LOB_FIRST", 25: "ZLOB_FIRST", 26: "ZLOB_DATA", 27: "ZLOB_INDEX", 28: "ZLOB_FRAG", 29: "ZLOB_FRAG_ENTRY"}   # storage/innobase/include/fil0fil.h


def fil_header(page):
    chk, no, prev, nxt, lsn, typ, flush_lsn, space = struct.unpack(">IIIIQHQI", page[:38])
    return {"page_no": no, "prev": prev, "next": nxt, "lsn": lsn, "type": PAGE_TYPES.get(typ, typ), "space_id": space}


def index_header(page):
    """INDEX 페이지 헤더 (FIL 헤더 뒤 38 바이트부터): n_dir_slots heap_top n_heap free garbage last_insert direction n_direction n_recs max_trx_id level index_id"""
    f = struct.unpack(">HHHHHHHHHQHQ", page[38:38 + 36])
    return {"n_recs": f[8], "level": f[10], "index_id": f[11], "n_heap": f[2] & 0x7fff, "garbage": f[4], "heap_top": f[1]}


def pages(data):
    assert len(data) % PAGE == 0
    return [data[i:i + PAGE] for i in range(0, len(data), PAGE)]


def page_type_counts(data):
    c = {}
    for p in pages(data):
        t = fil_header(p)["type"]
        c[t] = c.get(t, 0) + 1
    return c


def ibd(db, table):
    return read_file(f"{DATADIR}/{db}/{table}.ibd")


def export_snapshot(conn, db, table):
    """FLUSH TABLES ... FOR EXPORT 로 더티 페이지를 내려 .ibd 를 일관된 상태로 만든 뒤 bytes 를 읽는다 (.cfg 도 생긴다)."""
    run(conn, f"FLUSH TABLES {table} FOR EXPORT")
    try:
        return ibd(db, table)
    finally:
        run(conn, "UNLOCK TABLES")


def innochecksum_summary(db, table):
    """innochecksum --page-type-summary 를 복사본에 돌려 {타입: 수} 를 돌려준다 (서버가 연 파일은 잠금 때문에 직접 못 읽는다)."""
    src = f"{DATADIR}/{db}/{table}.ibd"
    out = docker_exec("sh", "-c", f"cp {src} /tmp/chk.ibd && innochecksum --page-type-summary /tmp/chk.ibd; rm -f /tmp/chk.ibd").stdout
    counts = {}
    for m in re.finditer(r"^\s*(\d+)\s+(\S+)\s", out, re.M):
        counts[m.group(2)] = int(m.group(1))
    return counts, out


# ---- 클러스터드 인덱스 ----

def test_rows_are_stored_in_primary_key_order(conn, db):
    assert var(conn, "innodb_page_size", "GLOBAL") == PAGE
    run(conn, "CREATE TABLE t_pk (id INT PRIMARY KEY, k INT, v VARCHAR(20), INDEX (k))")
    run(conn, "INSERT INTO t_pk VALUES (30, 3, 'c'), (10, 1, 'a'), (20, 2, 'b')")
    assert q(conn, "SELECT id FROM t_pk") == [(10,), (20,), (30,)]                   # 풀스캔(클러스터드 인덱스 순회) 이 PK 순서로 나온다
    # 보조 인덱스 리프엔 PK 값이 따라 들어간다 → SELECT id ... WHERE k 가 보조 인덱스만으로 커버된다
    assert var(conn, "explain_format") == "TREE"                                     # 기본 EXPLAIN 출력이 TREE 다 (전통 표는 FORMAT=TRADITIONAL)
    assert "Covering index lookup on t_pk using k" in q1(conn, "EXPLAIN SELECT id FROM t_pk WHERE k = 2")
    plan = rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT id FROM t_pk WHERE k = 2")[0]
    assert plan["key"] == "k" and "Using index" in plan["Extra"]
    plan = rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT v FROM t_pk WHERE k = 2")[0]
    assert plan["key"] == "k" and "Using index" not in (plan["Extra"] or "")        # v 는 PK 로 클러스터드 인덱스를 한 번 더 찾는다
    assert "Index lookup on t_pk using k" in q1(conn, "EXPLAIN SELECT v FROM t_pk WHERE k = 2")
    idx = {r["NAME"]: r for r in rows(conn, "SELECT i.NAME, i.TYPE, i.N_FIELDS FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = %s", (f"{db}/t_pk",))}
    assert idx["PRIMARY"]["TYPE"] == 3 and idx["PRIMARY"]["N_FIELDS"] == 5          # 3 = clustered(1) + unique(2); 클러스터드 인덱스 = id + DB_TRX_ID + DB_ROLL_PTR + k + v 전부
    assert idx["k"]["TYPE"] == 0 and idx["k"]["N_FIELDS"] == 2                      # 보조 인덱스 = k + (숨은) PK id
    fields = q(conn, "SELECT i.NAME, f.NAME, f.POS FROM information_schema.INNODB_FIELDS f JOIN information_schema.INNODB_INDEXES i ON i.INDEX_ID = f.INDEX_ID JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = %s ORDER BY 1, 3", (f"{db}/t_pk",))
    assert fields == [("k", "k", 0), ("PRIMARY", "id", 0)]                          # INNODB_FIELDS 는 사용자가 정의한 키 열만 보여 준다


def test_without_primary_key_innodb_makes_a_hidden_row_id_or_uses_unique_not_null(conn, db):
    run(conn, "CREATE TABLE t_nopk (a INT, b INT)")
    run(conn, "CREATE TABLE t_uniq (a INT NOT NULL UNIQUE, b INT NULL UNIQUE)")
    run(conn, "CREATE TABLE t_uniq_null (a INT NULL UNIQUE)")
    idx = q(conn, "SELECT t.NAME, i.NAME, i.TYPE FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME LIKE %s ORDER BY 1, 2", (f"{db}/t_%",))
    by = {(t.split("/")[1], n): typ for t, n, typ in idx}
    assert by[("t_nopk", "GEN_CLUST_INDEX")] == 1                                   # PK 없음 → 숨은 6바이트 DB_ROW_ID 로 클러스터드 인덱스
    assert by[("t_uniq", "a")] == 3 and by[("t_uniq", "b")] == 2                    # 첫 NOT NULL 유니크가 클러스터드 인덱스가 된다, NULL 허용 유니크는 보조
    assert by[("t_uniq_null", "GEN_CLUST_INDEX")] == 1 and by[("t_uniq_null", "a")] == 2
    cols = [r[0] for r in q(conn, "SELECT c.NAME FROM information_schema.INNODB_COLUMNS c JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = c.TABLE_ID WHERE t.NAME = %s ORDER BY c.POS", (f"{db}/t_nopk",))]
    assert cols == ["a", "b"]                                                       # DB_ROW_ID/DB_TRX_ID/DB_ROLL_PTR 는 INNODB_COLUMNS 에 안 나온다 (숨은 열)
    run(conn, "INSERT INTO t_nopk VALUES (2, 1), (1, 2)")
    assert q(conn, "SELECT a FROM t_nopk") == [(2,), (1,)]                          # row id 는 삽입 순서라 삽입 순서로 나온다


# ---- 페이지와 .ibd 바이트 ----

def test_new_ibd_has_seven_pages_with_known_types(conn, db):
    run(conn, "CREATE TABLE t_empty (id INT PRIMARY KEY)")
    data = export_snapshot(conn, db, "t_empty")
    assert len(data) == 7 * PAGE
    hdrs = [fil_header(p) for p in pages(data)]
    assert [h["page_no"] for h in hdrs] == [0, 1, 2, 3, 4, 0, 0]                   # 아직 안 쓴 페이지는 헤더도 0
    assert [h["type"] for h in hdrs] == ["FSP_HDR", "IBUF_BITMAP", "INODE", "SDI", "INDEX", "ALLOCATED", "ALLOCATED"]
    space = q1(conn, "SELECT SPACE FROM information_schema.INNODB_TABLES WHERE NAME = %s", (f"{db}/t_empty",))
    assert {h["space_id"] for h in hdrs[:5]} == {space}                            # 모든 쓰인 페이지에 space id
    assert hdrs[4]["lsn"] > 0 and hdrs[5]["lsn"] == 0                              # ALLOCATED 페이지는 아직 안 쓰였다
    root = index_header(pages(data)[4])
    assert root["level"] == 0 and root["n_recs"] == 0                               # 빈 클러스터드 인덱스: 루트가 곧 리프
    index_id = q1(conn, "SELECT i.INDEX_ID FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = %s", (f"{db}/t_empty",))
    assert root["index_id"] == index_id
    assert q1(conn, "SELECT i.PAGE_NO FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = %s", (f"{db}/t_empty",)) == 4
    counts, out = innochecksum_summary(db, "t_empty")
    assert counts.get("Index") == 1 and counts.get("Freshly") == 2 or "Freshly allocated" in out


def test_btree_grows_and_leaf_record_counts_add_up(conn, db):
    run(conn, "CREATE TABLE t_tree (id INT PRIMARY KEY, pad CHAR(200) NOT NULL)")
    with pytest.raises(errors.DatabaseError, match="3636.*cte_max_recursion_depth"):   # 재귀 CTE 기본 깊이 1000
        run(conn, "INSERT INTO t_tree WITH RECURSIVE s(seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM s WHERE seq < 5000) SELECT seq, REPEAT('x', 200) FROM s")
    run(conn, "SET SESSION cte_max_recursion_depth = 10000")
    run(conn, "INSERT INTO t_tree WITH RECURSIVE s(seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM s WHERE seq < 5000) SELECT seq, REPEAT('x', 200) FROM s")
    data = export_snapshot(conn, db, "t_tree")
    idx_pages = [index_header(p) for p in pages(data) if fil_header(p)["type"] == "INDEX"]
    root = index_header(pages(data)[4])
    assert root["level"] == 1                                                       # 5000 × ~220 바이트 → 높이 2 (루트 + 리프)
    leaves = [h for h in idx_pages if h["level"] == 0]
    assert sum(h["n_recs"] for h in leaves) == 5000                                 # 리프 페이지 레코드 수의 합 = 행 수
    assert root["n_recs"] == len(leaves)                                            # 루트의 레코드 하나 = 리프 포인터 하나
    assert len(data) // PAGE >= len(idx_pages) + 4
    # 영속 통계(mysql.innodb_index_stats 의 size = 인덱스에 할당된 페이지 수) 와 대조: 32 페이지를 넘으면 64 페이지 익스텐트 단위로 할당되어 실제 쓴 페이지보다 크다
    run(conn, "ANALYZE TABLE t_tree")
    st = dict(q(conn, "SELECT stat_name, stat_value FROM mysql.innodb_index_stats WHERE database_name = %s AND table_name = 't_tree' AND index_name = 'PRIMARY'", (db,)))
    assert st["n_leaf_pages"] == len(leaves) and st["size"] >= len(idx_pages)
    assert 4500 <= st["n_diff_pfx01"] <= 5500                                       # 카디널리티는 20 페이지 샘플 추정치 (정확히 5000 이 아니다)


# ---- 테이블스페이스 종류 ----

def test_tablespace_kinds(conn, db):
    assert var(conn, "innodb_file_per_table", "GLOBAL") == 1
    run(conn, "CREATE TABLE t_single (id INT PRIMARY KEY)")
    ts_name = f"ts_{db}"                                                            # 범용 테이블스페이스는 서버 전역 이름이라 실행마다 유일하게
    run(conn, f"CREATE TABLESPACE {ts_name} ADD DATAFILE '{ts_name}.ibd' ENGINE=InnoDB")
    run(conn, f"CREATE TABLE t_general (id INT PRIMARY KEY) TABLESPACE {ts_name}")
    run(conn, f"CREATE TABLE t_general2 (id INT PRIMARY KEY) TABLESPACE {ts_name}")
    run(conn, "CREATE TABLE t_system (id INT PRIMARY KEY) TABLESPACE innodb_system")
    ts = {r["NAME"]: r for r in rows(conn, "SELECT t.NAME, s.SPACE_TYPE, s.FS_BLOCK_SIZE, s.FILE_SIZE, s.ROW_FORMAT, s.SPACE FROM information_schema.INNODB_TABLES t JOIN information_schema.INNODB_TABLESPACES s USING (SPACE) WHERE t.NAME LIKE %s", (f"{db}/t_%",))}
    assert ts[f"{db}/t_single"]["SPACE_TYPE"] == "Single" and ts[f"{db}/t_single"]["FILE_SIZE"] == 7 * PAGE
    assert ts[f"{db}/t_general"]["SPACE_TYPE"] == "General" and ts[f"{db}/t_general"]["SPACE"] == ts[f"{db}/t_general2"]["SPACE"]   # 범용 테이블스페이스는 여러 테이블이 공유
    assert f"{db}/t_system" not in ts                                               # 시스템 테이블스페이스(space 0) 는 INNODB_TABLESPACES 에 없다
    assert q1(conn, "SELECT SPACE FROM information_schema.INNODB_TABLES WHERE NAME = %s", (f"{db}/t_system",)) == 0
    files = docker_exec("sh", "-c", f"ls {DATADIR}/{db} {DATADIR}/{ts_name}.ibd").stdout
    assert "t_single.ibd" in files and "t_general.ibd" not in files and "t_system.ibd" not in files and f"{ts_name}.ibd" in files   # 범용은 datadir 바로 아래 한 파일
    paths = dict(q(conn, "SELECT SPACE, PATH FROM information_schema.INNODB_DATAFILES WHERE PATH LIKE %s", (f"%{ts_name}%",)))
    assert [p.lstrip("./") for p in paths.values()] == [f"{ts_name}.ibd"]          # 기동 뒤 만든 파일은 "./" 없이, 기동 때 연 파일은 "./" 붙어 보인다
    with pytest.raises(errors.DatabaseError, match="3120.*Tablespace .* is not empty"):
        run(conn, f"DROP TABLESPACE {ts_name}")
    run(conn, "DROP TABLE t_general, t_general2")
    run(conn, f"DROP TABLESPACE {ts_name}")


# ---- 행 포맷 ----

def test_row_format_dynamic_vs_compact_off_page(conn, db):
    assert var(conn, "innodb_default_row_format", "GLOBAL") == "dynamic"
    run(conn, "CREATE TABLE t_dyn (id INT PRIMARY KEY, body TEXT)")
    run(conn, "CREATE TABLE t_cmp (id INT PRIMARY KEY, body TEXT) ROW_FORMAT=COMPACT")
    assert dict(q(conn, "SELECT TABLE_NAME, ROW_FORMAT FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN ('t_dyn','t_cmp')", (db,))) == {"t_dyn": "Dynamic", "t_cmp": "Compact"}
    big = "y" * 40000                                                               # 페이지(16KB) 보다 큰 값 → 반드시 off-page
    for t in ("t_dyn", "t_cmp"):
        run(conn, f"INSERT INTO {t} VALUES (1, %s), (2, 'short')", (big,))
    dyn_data, cmp_data = export_snapshot(conn, db, "t_dyn"), export_snapshot(conn, db, "t_cmp")
    dyn, cmp_ = page_type_counts(dyn_data), page_type_counts(cmp_data)
    # 8.0+ 는 행 포맷과 상관없이 새 LOB 페이지(LOB_FIRST 1 + LOB_DATA 2) 를 쓴다. 옛 BLOB(10) 페이지는 안 나온다.
    assert dyn.get("LOB_FIRST") == 1 and dyn.get("LOB_DATA") == 2 and "BLOB" not in dyn
    assert cmp_.get("LOB_FIRST") == 1 and cmp_.get("LOB_DATA") == 2 and "BLOB" not in cmp_
    assert dyn["INDEX"] == 1 and cmp_["INDEX"] == 1                                 # 둘 다 행 2개는 리프 페이지 하나
    # 차이는 리프 레코드 안에 있다: DYNAMIC 은 20바이트 포인터만, COMPACT 는 768바이트 접두사 + 20바이트 포인터
    dyn_leaf = index_header(pages(dyn_data)[4]); cmp_leaf = index_header(pages(cmp_data)[4])
    assert 700 < cmp_leaf["heap_top"] - dyn_leaf["heap_top"] < 800
    # innochecksum(26.10) 은 새 LOB 타입을 "Other type of page" 로 센다
    counts, out = innochecksum_summary(db, "t_dyn")
    assert "3\tOther type of page" in out and "0\tBLOB page" in out
    # 짧은 값은 페이지 안에 (LOB 페이지가 안 생긴다)
    run(conn, "CREATE TABLE t_dyn_short (id INT PRIMARY KEY, body TEXT)")
    run(conn, "INSERT INTO t_dyn_short VALUES (1, REPEAT('z', 3000))")
    assert "LOB_FIRST" not in page_type_counts(export_snapshot(conn, db, "t_dyn_short"))


def test_row_size_limits(conn):
    # 행 크기 상한 65535 바이트 (BLOB/TEXT 제외; VARCHAR 는 문자셋 최대 바이트로 계산)
    with pytest.raises(errors.DatabaseError, match="1118.*Row size too large.*65535"):
        run(conn, "CREATE TABLE t_toowide (" + ", ".join(f"c{i} VARCHAR(4000)" for i in range(20)) + ") CHARACTER SET utf8mb4")
    run(conn, "CREATE TABLE t_wide_ok (" + ", ".join(f"c{i} VARCHAR(4000)" for i in range(4)) + ") CHARACTER SET utf8mb4")   # 4 × 16000 = 64000 < 65535
    with pytest.raises(errors.DatabaseError, match="1118.*Row size too large.*65535"):
        run(conn, "ALTER TABLE t_wide_ok ADD COLUMN c5 VARCHAR(400)")
    run(conn, "ALTER TABLE t_wide_ok ADD COLUMN c5 TEXT")                           # TEXT 는 off-page 라 안 센다


# ---- 순차 PK vs 랜덤 PK ----

def test_random_primary_key_splits_pages_and_wastes_space(conn, db):
    run(conn, "CREATE TABLE t_seq (id INT PRIMARY KEY, pad CHAR(100) NOT NULL)")
    run(conn, "CREATE TABLE t_rnd (id BINARY(16) PRIMARY KEY, pad CHAR(100) NOT NULL)")
    n = 20000
    with conn.cursor() as cur:
        seq_rows = [(i, "p" * 100) for i in range(1, n + 1)]
        rnd_rows = [(uuid.uuid4().bytes, "p" * 100) for _ in range(n)]
        for i in range(0, n, 2000):
            cur.executemany("INSERT INTO t_seq VALUES (%s, %s)", seq_rows[i:i + 2000])
            cur.executemany("INSERT INTO t_rnd VALUES (%s, %s)", rnd_rows[i:i + 2000])
    seq = export_snapshot(conn, db, "t_seq")
    rnd = export_snapshot(conn, db, "t_rnd")
    seq_leaves = [index_header(p) for p in pages(seq) if fil_header(p)["type"] == "INDEX" and index_header(p)["level"] == 0]
    rnd_leaves = [index_header(p) for p in pages(rnd) if fil_header(p)["type"] == "INDEX" and index_header(p)["level"] == 0]
    assert sum(h["n_recs"] for h in seq_leaves) == n == sum(h["n_recs"] for h in rnd_leaves)
    seq_fill = n / len(seq_leaves)
    rnd_fill = n / len(rnd_leaves)
    assert seq_fill > rnd_fill * 1.3                                                # 랜덤 삽입은 페이지 분할로 페이지당 레코드가 훨씬 적다
    assert len(rnd_leaves) > len(seq_leaves) * 1.3
    assert len(rnd) % (64 * PAGE) == 0 and len(seq) % (64 * PAGE) == 0            # 파일은 64 페이지 익스텐트(1MB) 단위로 자라 크기 비교는 거칠다
    # 순차 삽입 리프는 거의 가득(16KB 의 15/16 까지 채우고 넘어감), 랜덤은 분할 직후 반쯤
    assert seq_leaves[0]["heap_top"] > PAGE * 0.85
    assert rnd_fill < seq_fill * 0.75
    # 리빌드(정렬된 인덱스 빌드, innodb_fill_factor=100) 하면 랜덤 테이블도 꽉 찬다
    assert var(conn, "innodb_fill_factor", "GLOBAL") == 100
    run(conn, "ALTER TABLE t_rnd ENGINE=InnoDB")
    rnd2 = export_snapshot(conn, db, "t_rnd")
    rnd2_leaves = [index_header(p) for p in pages(rnd2) if fil_header(p)["type"] == "INDEX" and index_header(p)["level"] == 0]
    assert len(rnd2_leaves) < len(rnd_leaves) * 0.8 and len(rnd2) < len(rnd)


def test_long_primary_key_inflates_secondary_indexes(conn, db):
    run(conn, "CREATE TABLE t_pk_int (id BIGINT PRIMARY KEY, k INT, INDEX (k))")
    run(conn, "CREATE TABLE t_pk_char (id CHAR(36) PRIMARY KEY, k INT, INDEX (k))")
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO t_pk_int VALUES (%s, %s)", [(i, i % 100) for i in range(20000)])
        cur.executemany("INSERT INTO t_pk_char VALUES (%s, %s)", [(f"{i:036d}", i % 100) for i in range(20000)])
    run(conn, "ANALYZE TABLE t_pk_int, t_pk_char")
    leaf = {(t, i): v for t, i, v in q(conn, "SELECT table_name, index_name, stat_value FROM mysql.innodb_index_stats WHERE database_name = %s AND stat_name = 'n_leaf_pages'", (db,))}
    assert leaf[("t_pk_char", "k")] > leaf[("t_pk_int", "k")] * 2.5                  # 보조 인덱스(k) 리프마다 PK 값(8 vs 36 바이트) 이 들어간다
    assert leaf[("t_pk_char", "PRIMARY")] > leaf[("t_pk_int", "PRIMARY")] * 1.5
    # INNODB_TABLESTATS 는 메모리 캐시라 ANALYZE 직후엔 Uninitialized 로 비워진다
    assert q1(conn, "SELECT STATS_INITIALIZED FROM information_schema.INNODB_TABLESTATS WHERE NAME = %s", (f"{db}/t_pk_int",)) == "Uninitialized"


# ---- SDI, 테이블 크기 통계, 압축 ----

def test_ibd2sdi_reads_the_dictionary_copy_inside_ibd(conn, db):
    run(conn, "CREATE TABLE t_sdi (id INT PRIMARY KEY, name VARCHAR(10) COMMENT 'nm', INDEX ix_name (name)) COMMENT='sdi test'")
    r = docker_exec("ibd2sdi", f"{DATADIR}/{db}/t_sdi.ibd", check=False)
    assert r.returncode == 1 and "Unexpected SDI version" in r.stderr               # SDI 페이지가 아직 버퍼 풀에만 있어 파일엔 없다
    export_snapshot(conn, db, "t_sdi")                                              # FLUSH TABLES ... FOR EXPORT 로 내리면 읽힌다
    out = docker_exec("ibd2sdi", f"{DATADIR}/{db}/t_sdi.ibd").stdout
    docs = json.loads(out)
    tbl = [d for d in docs if isinstance(d, dict) and d.get("object", {}).get("dd_object_type") == "Table"][0]["object"]["dd_object"]
    assert tbl["name"] == "t_sdi" and tbl["comment"] == "sdi test" and tbl["engine"] == "InnoDB"
    assert [c["name"] for c in tbl["columns"]] == ["id", "name", "DB_TRX_ID", "DB_ROLL_PTR"]   # SDI 엔 숨은 열이 보인다 (PK 가 있으니 DB_ROW_ID 는 없다)
    assert [i["name"] for i in tbl["indexes"]] == ["PRIMARY", "ix_name"]
    assert len(docs[1:]) >= 1


def test_information_schema_tables_stats_are_cached(conn, db):
    run(conn, "CREATE TABLE t_stats (id INT PRIMARY KEY, k INT, INDEX (k))")
    assert q1(conn, "SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't_stats'", (db,)) == 0   # 이 조회가 캐시(mysql.table_stats) 를 채운다
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO t_stats VALUES (%s, %s)", [(i, i) for i in range(10000)])
    assert var(conn, "information_schema_stats_expiry") == 86400
    r = rows(conn, "SELECT TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH, DATA_FREE FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't_stats'", (db,))[0]
    assert r["TABLE_ROWS"] == 0 and r["DATA_LENGTH"] == PAGE                         # 캐시된(비어 있을 때의) 통계: 하루 동안 안 바뀐다
    run(conn, "SET SESSION information_schema_stats_expiry = 0")                     # 0 이면 매번 엔진에 묻는다
    r = rows(conn, "SELECT TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't_stats'", (db,))[0]
    assert 9000 <= r["TABLE_ROWS"] <= 11000                                         # 추정치라 정확히 10000 이 아닐 수 있다
    run(conn, "ANALYZE TABLE t_stats")                                              # 페이지 수(DATA_LENGTH/INDEX_LENGTH) 는 영속 통계라 ANALYZE 뒤에 맞다
    r = rows(conn, "SELECT TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't_stats'", (db,))[0]
    assert r["DATA_LENGTH"] > PAGE * 10 and r["INDEX_LENGTH"] >= PAGE and r["DATA_LENGTH"] % PAGE == 0   # 페이지 수 × 16KB
    run(conn, "SET SESSION information_schema_stats_expiry = DEFAULT")
    assert q1(conn, "SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't_stats'", (db,)) >= 9000   # ANALYZE 가 캐시도 갱신했다


def test_compressed_row_format_shrinks_file(conn, db):
    run(conn, "CREATE TABLE t_plain (id INT PRIMARY KEY, pad VARCHAR(500) NOT NULL)")
    run(conn, "CREATE TABLE t_zip (id INT PRIMARY KEY, pad VARCHAR(500) NOT NULL) ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=4")
    with conn.cursor() as cur:
        data = [(i, "compressible-" * 30) for i in range(5000)]
        cur.executemany("INSERT INTO t_plain VALUES (%s, %s)", data)
        cur.executemany("INSERT INTO t_zip VALUES (%s, %s)", data)
    plain = export_snapshot(conn, db, "t_plain")
    zipped = export_snapshot(conn, db, "t_zip")
    assert len(zipped) < len(plain) * 0.5
    ts = {r["NAME"].split("/")[1]: r for r in rows(conn, "SELECT t.NAME, s.ROW_FORMAT, s.PAGE_SIZE, s.ZIP_PAGE_SIZE FROM information_schema.INNODB_TABLES t JOIN information_schema.INNODB_TABLESPACES s USING (SPACE) WHERE t.NAME IN (%s, %s)", (f"{db}/t_plain", f"{db}/t_zip"))}
    assert ts["t_zip"]["ROW_FORMAT"] == "Compressed" and ts["t_zip"]["ZIP_PAGE_SIZE"] == 4096 and ts["t_plain"]["ZIP_PAGE_SIZE"] == 0
    assert len(zipped) % 4096 == 0                                                  # 압축 테이블스페이스의 페이지는 4KB
    # 페이지 압축(투명, 파일시스템 hole punch) 은 별개 기능: 되는지 경고로 확인
    c = connect(db, get_warnings=True)
    try:
        cur = run(c, "CREATE TABLE t_pagecomp (id INT PRIMARY KEY, pad VARCHAR(500)) COMPRESSION='zlib'")
        w = cur.warnings or []
        assert w == [] or w[0][1] == 138                                            # 138 = punch hole 미지원 (파일시스템/커널에 따라)
    finally:
        c.close()
