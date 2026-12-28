"""notes/03-vacuum.md 의 증거. dead tuple 이 언제 생기고 VACUUM/autovacuum 이 무엇을 치우는지, HOT·visibility map·freeze 를 확인한다."""
import json
import time

import pytest

from conftest import connect, q, q1, rows, run, wait_for


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION pageinspect; CREATE EXTENSION pgstattuple; CREATE EXTENSION pg_visibility")


def stat(conn, table):
    return rows(conn, "SELECT n_live_tup, n_dead_tup, n_tup_upd, n_tup_hot_upd, vacuum_count, autovacuum_count FROM pg_stat_user_tables WHERE relname = %s", (table,))[0]


def size_pages(conn, table):
    return q1(conn, "SELECT pg_relation_size(%s) / 8192", (table,))


def vacuum(conn, table, opts="VERBOSE"):
    """VACUUM 을 돌리고 VERBOSE 메시지(notice) 를 돌려준다."""
    notices = []
    handler = lambda d: notices.append(d.message_primary + ("\n" + d.message_detail if d.message_detail else ""))
    conn.add_notice_handler(handler)
    try:
        run(conn, f"VACUUM ({opts}) {table}")
    finally:
        conn.remove_notice_handler(handler)
    return "\n".join(notices)


# ---- dead tuple 과 공간 회수 ----

def test_delete_half_keeps_file_size_vacuum_reuses_space(conn):
    run(conn, "CREATE TABLE t03 (id int, v int) WITH (autovacuum_enabled = false)")        # 수동 VACUUM 을 보는 테스트라 autovacuum(naptime 5s) 이 먼저 치우지 않게
    run(conn, "INSERT INTO t03 SELECT i, i FROM generate_series(1, 100000) i")
    pages = size_pages(conn, "t03")
    assert pages == 443                                                                  # 100000 / 226
    run(conn, "DELETE FROM t03 WHERE id <= 50000")                                        # 앞쪽 절반 (페이지 0~221)
    run(conn, "SELECT pg_stat_force_next_flush()")
    wait_for(lambda: stat(conn, "t03")["n_dead_tup"] >= 50000, timeout=10, what="stats")  # 통계는 트랜잭션 끝에 비동기로 모인다
    assert size_pages(conn, "t03") == pages                                               # DELETE 는 파일을 줄이지 않는다
    dead = q1(conn, "SELECT dead_tuple_count FROM pgstattuple('t03')")
    assert dead == 50000 and q1(conn, "SELECT round(dead_tuple_percent) FROM pgstattuple('t03')") == 44   # 튜플 바이트 기준 (헤더/라인 포인터 때문에 50 이 아님)
    out = vacuum(conn, "t03")
    assert "removable" in out and "50000 removed" in out.replace("tuples: ", "")           # "tuples: 50000 removed, 50000 remain ..."
    assert size_pages(conn, "t03") == pages                                               # 중간 페이지의 빈 공간은 파일 크기를 못 줄인다
    assert q1(conn, "SELECT dead_tuple_count FROM pgstattuple('t03')") == 0
    assert q1(conn, "SELECT round(free_percent) FROM pgstattuple('t03')") >= 49            # 빈 공간은 FSM 에 등록돼 재사용된다
    run(conn, "INSERT INTO t03 SELECT i, i FROM generate_series(1, 50000) i")
    assert size_pages(conn, "t03") == pages                                               # 새 행이 빈 자리에 들어가 파일이 안 는다
    assert q1(conn, "SELECT min((ctid::text::point)[0]) FROM t03 WHERE id <= 50000") == 0


def test_delete_all_then_vacuum_truncates_file(conn):
    run(conn, "DELETE FROM t03 WHERE id > 50000")                                         # 뒤쪽 절반 → 끝 페이지들이 전부 빈다
    vacuum(conn, "t03")
    assert size_pages(conn, "t03") == 222                                                 # 끝에서부터 빈 페이지만 잘라 낸다 (lazy truncate)
    run(conn, "DELETE FROM t03")
    vacuum(conn, "t03")
    assert size_pages(conn, "t03") == 0


def test_vacuum_full_rewrites_with_new_relfilenode(conn):
    run(conn, "CREATE TABLE t03_full (id int, v int)")
    run(conn, "INSERT INTO t03_full SELECT i, i FROM generate_series(1, 100000) i")
    run(conn, "DELETE FROM t03_full WHERE id % 2 = 0")                                     # 모든 페이지에 구멍
    vacuum(conn, "t03_full")
    before = size_pages(conn, "t03_full"); rf = q1(conn, "SELECT relfilenode FROM pg_class WHERE relname = 't03_full'")
    assert before == 443                                                                  # 일반 VACUUM 으론 안 줄어든다
    run(conn, "VACUUM FULL t03_full")
    assert size_pages(conn, "t03_full") == 222                                             # 새 파일에 산 행만 복사 (ACCESS EXCLUSIVE 잠금 + 2배 공간)
    assert q1(conn, "SELECT relfilenode FROM pg_class WHERE relname = 't03_full'") != rf


# ---- HOT update ----

def test_hot_update_needs_same_page_space_and_no_indexed_column_change(conn):
    run(conn, "CREATE TABLE t03_hot (id int PRIMARY KEY, v int) WITH (fillfactor = 100)")
    run(conn, "CREATE TABLE t03_hot50 (id int PRIMARY KEY, v int) WITH (fillfactor = 50)")
    for t in ("t03_hot", "t03_hot50"):
        run(conn, f"INSERT INTO {t} SELECT i, 0 FROM generate_series(1, 1000) i")
        run(conn, f"VACUUM {t}")
    run(conn, "UPDATE t03_hot SET v = 1 WHERE id = 1")
    run(conn, "UPDATE t03_hot50 SET v = 1 WHERE id = 1")
    wait_for(lambda: stat(conn, "t03_hot")["n_tup_upd"] == 1 and stat(conn, "t03_hot50")["n_tup_upd"] == 1, timeout=10)
    assert stat(conn, "t03_hot")["n_tup_hot_upd"] == 0                                    # 페이지 0 이 꽉 차서 새 버전이 다른 페이지로 → HOT 아님
    assert q1(conn, "SELECT ctid::text FROM t03_hot WHERE id = 1") != "(0,1)" and q1(conn, "SELECT (ctid::text::point)[0] FROM t03_hot WHERE id = 1") == 4
    assert stat(conn, "t03_hot50")["n_tup_hot_upd"] == 1                                  # 같은 페이지 안 → HOT
    def page(lp):
        return rows(conn, "SELECT lp_flags, lp_off, t_ctid::text, raw_flags FROM heap_page_items(get_raw_page('t03_hot50', 0)) LEFT JOIN LATERAL heap_tuple_infomask_flags(t_infomask, t_infomask2) ON true WHERE lp = %s", (lp,))[0]
    old, new = page(1), page(114)
    assert "HEAP_HOT_UPDATED" in old["raw_flags"] and old["t_ctid"] == "(0,114)"           # 옛 튜플: 체인의 머리. 인덱스는 여전히 (0,1) 을 가리킨다
    assert "HEAP_ONLY_TUPLE" in new["raw_flags"]                                           # 새 튜플: 인덱스 엔트리가 없는 heap-only 튜플
    assert q1(conn, "SELECT ctid::text FROM t03_hot50 WHERE id = 1") == "(0,114)"           # 인덱스 → (0,1) → 체인을 따라 (0,114)
    old = page(1)
    assert old["lp_flags"] == 2 and old["lp_off"] == 114 and old["raw_flags"] is None       # 방금 그 읽기가 페이지를 prune: 죽은 머리는 LP_REDIRECT → 114 로
    idx_before = q1(conn, "SELECT pg_relation_size('t03_hot50_pkey')")
    run(conn, "UPDATE t03_hot50 SET id = 2001 WHERE id = 2")                               # 인덱스 열 변경 → HOT 불가, 인덱스 엔트리 추가
    wait_for(lambda: stat(conn, "t03_hot50")["n_tup_upd"] == 2, timeout=10)
    assert stat(conn, "t03_hot50")["n_tup_hot_upd"] == 1
    for i in range(300):
        run(conn, "UPDATE t03_hot50 SET v = v + 1 WHERE id = 3")                           # 같은 행을 계속 HOT update 하면
    wait_for(lambda: stat(conn, "t03_hot50")["n_tup_upd"] == 302, timeout=10)
    assert stat(conn, "t03_hot50")["n_tup_hot_upd"] >= 290                                 # 대부분 HOT (페이지 안 pruning 이 죽은 버전을 치워 공간을 재활용)
    assert q1(conn, "SELECT pg_relation_size('t03_hot50_pkey')") == idx_before              # 인덱스는 안 자란다
    assert q1(conn, "SELECT count(*) FROM heap_page_items(get_raw_page('t03_hot50', 0)) WHERE lp_flags = 2") > 0   # LP_REDIRECT: pruning 이 남긴 리다이렉트 포인터


# ---- 긴 트랜잭션이 VACUUM 을 막는다 ----

def test_old_snapshot_blocks_dead_tuple_removal(conn, db):
    run(conn, "CREATE TABLE t03_old (id int)")
    run(conn, "INSERT INTO t03_old SELECT i FROM generate_series(1, 1000) i")
    holder = connect(db, autocommit=False)
    run(holder, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    assert q1(holder, "SELECT count(*) FROM t03_old") == 1000                              # 스냅샷을 쥐고 있는 세션
    run(conn, "DELETE FROM t03_old WHERE id <= 500")
    out = vacuum(conn, "t03_old")
    assert "500 are dead but not yet removable" in out                                     # holder 가 아직 볼 수 있는 버전이라 못 지운다
    assert q1(conn, "SELECT dead_tuple_count FROM pgstattuple('t03_old')") == 500
    pid = q1(holder, "SELECT pg_backend_pid()")
    assert q1(conn, "SELECT backend_xmin IS NOT NULL FROM pg_stat_activity WHERE pid = %s", (pid,))   # 그 세션의 backend_xmin 이 "수평선"
    holder.rollback(); holder.close()
    out = vacuum(conn, "t03_old")
    assert "500 removed" in out and q1(conn, "SELECT dead_tuple_count FROM pgstattuple('t03_old')") == 0


# ---- autovacuum ----

def test_autovacuum_threshold(conn):
    assert q(conn, "SELECT name, setting FROM pg_settings WHERE name IN ('autovacuum_vacuum_threshold','autovacuum_vacuum_scale_factor','autovacuum_naptime') ORDER BY name") == \
        [("autovacuum_naptime", "5"), ("autovacuum_vacuum_scale_factor", "0.2"), ("autovacuum_vacuum_threshold", "50")]
    run(conn, "CREATE TABLE t03_av (id int)")
    run(conn, "INSERT INTO t03_av SELECT i FROM generate_series(1, 1000) i")
    run(conn, "VACUUM ANALYZE t03_av")                                                     # reltuples = 1000 → 임계 = 50 + 0.2 × 1000 = 250
    run(conn, "DELETE FROM t03_av WHERE id <= 100")
    time.sleep(12)                                                                         # naptime 5s 의 두 바퀴
    assert stat(conn, "t03_av")["autovacuum_count"] == 0 and stat(conn, "t03_av")["n_dead_tup"] == 100
    run(conn, "DELETE FROM t03_av WHERE id <= 300")                                        # dead 300 > 250
    wait_for(lambda: stat(conn, "t03_av")["autovacuum_count"] == 1, timeout=30, what="autovacuum")
    assert stat(conn, "t03_av")["n_dead_tup"] == 0
    assert q1(conn, "SELECT last_autovacuum IS NOT NULL FROM pg_stat_user_tables WHERE relname = 't03_av'")
    run(conn, "ALTER TABLE t03_av SET (autovacuum_vacuum_threshold = 10, autovacuum_vacuum_scale_factor = 0)")   # 테이블 단위 재설정
    run(conn, "DELETE FROM t03_av WHERE id <= 320")
    wait_for(lambda: stat(conn, "t03_av")["autovacuum_count"] == 2, timeout=30, what="autovacuum")
    assert q1(conn, "SELECT reloptions FROM pg_class WHERE relname = 't03_av'") == ["autovacuum_vacuum_threshold=10", "autovacuum_vacuum_scale_factor=0"]


# ---- visibility map 과 index only scan ----

def test_visibility_map_and_index_only_scan(conn):
    run(conn, "CREATE TABLE t03_vm (id int PRIMARY KEY, v int)")
    run(conn, "INSERT INTO t03_vm SELECT i, i FROM generate_series(1, 10000) i")
    def vm():
        return rows(conn, "SELECT all_visible, all_frozen FROM pg_visibility_map_summary('t03_vm')")[0]
    assert vm() == {"all_visible": 0, "all_frozen": 0}                                    # INSERT 만으론 VM 비트가 없다
    def heap_fetches():
        plan = q1(conn, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(*) FROM t03_vm WHERE id BETWEEN 1 AND 5000")[0]["Plan"]
        node = plan["Plans"][0]
        return node["Node Type"], node.get("Heap Fetches")
    run(conn, "SET enable_seqscan = off; SET enable_bitmapscan = off")
    assert heap_fetches() == ("Index Only Scan", 23)                                      # VM 비트가 없으면 힙을 열어 가시성 확인. 19 는 처음 연 페이지가 전부 보이면 그 자리에서 VM 비트를 켜므로 페이지(23)당 1번
    assert vm()["all_visible"] == 23                                                      # 스캔이 지나간 23 페이지가 all-visible 이 됐다 (VACUUM 없이)
    assert heap_fetches() == ("Index Only Scan", 0)
    run(conn, "VACUUM t03_vm")
    assert vm()["all_visible"] == 45                                                      # 모든 페이지 all-visible
    assert heap_fetches() == ("Index Only Scan", 0)
    run(conn, "UPDATE t03_vm SET v = -1 WHERE id = 10")
    assert vm()["all_visible"] == 43                                                      # 옛 버전 페이지 0 과 새 버전이 들어간 마지막 페이지 44, 둘의 비트가 지워진다
    assert heap_fetches()[1] == 226 + 1                                                   # 페이지 0 의 226 엔트리 + 페이지 44 의 1 행을 힙에서 확인
    assert vm()["all_visible"] == 43                                                      # 읽기만으론 다시 안 켜진다 (죽은 버전이 있는 페이지 0, 새 튜플이 있는 44 모두 VACUUM 이 필요)
    assert q1(conn, "SELECT (ctid::text::point)[0] FROM t03_vm WHERE id = 10") == 44
    assert heap_fetches()[1] == 226                                                       # 첫 스캔이 옛 버전의 인덱스 엔트리를 killed 로 표시해 두 번째부턴 안 본다 (225 + 1)
    run(conn, "VACUUM t03_vm")
    assert vm()["all_visible"] == 45 and heap_fetches()[1] == 0
    run(conn, "RESET enable_seqscan; RESET enable_bitmapscan")


# ---- freeze ----

def test_freeze_keeps_xmin_but_sets_frozen_flag(conn):
    run(conn, "CREATE TABLE t03_fz (id int)")
    run(conn, "INSERT INTO t03_fz VALUES (1)")
    xmin = q1(conn, "SELECT xmin::text FROM t03_fz")
    age_before = q1(conn, "SELECT age(relfrozenxid) FROM pg_class WHERE relname = 't03_fz'")
    assert q1(conn, "SHOW vacuum_freeze_min_age") == "50000000"                            # 평소엔 5천만 xid 가 지난 튜플만 freeze
    run(conn, "VACUUM t03_fz")
    assert q1(conn, "SELECT age(relfrozenxid) FROM pg_class WHERE relname = 't03_fz'") >= age_before - 1   # 일반 VACUUM 은 relfrozenxid 를 거의 못 올린다 (어린 튜플)
    run(conn, "VACUUM (FREEZE) t03_fz")
    assert q1(conn, "SELECT age(relfrozenxid) FROM pg_class WHERE relname = 't03_fz'") <= 2    # 전부 얼려서 "나이" 가 0 근처
    assert q1(conn, "SELECT xmin::text FROM t03_fz") == xmin                              # 9.4+ 는 xmin 을 2(FrozenXid) 로 덮지 않고
    f = rows(conn, "SELECT raw_flags, combined_flags FROM heap_page_items(get_raw_page('t03_fz', 0)), LATERAL heap_tuple_infomask_flags(t_infomask, t_infomask2)")[0]
    assert "HEAP_XMIN_COMMITTED" in f["raw_flags"] and "HEAP_XMIN_INVALID" in f["raw_flags"] and f["combined_flags"] == ["HEAP_XMIN_FROZEN"]   # committed+invalid 두 비트 = frozen
    assert rows(conn, "SELECT all_frozen FROM pg_visibility_map_summary('t03_fz')")[0]["all_frozen"] == 1
    assert q1(conn, "SELECT age(datfrozenxid) < 2000000000 FROM pg_database WHERE datname = current_database()")   # wraparound 한계 2^31 까지 남은 여유


def test_vacuum_does_not_shrink_index_reindex_does(conn):
    run(conn, "CREATE TABLE t03_idx (id int PRIMARY KEY)")
    run(conn, "INSERT INTO t03_idx SELECT i FROM generate_series(1, 100000) i")
    full = q1(conn, "SELECT pg_relation_size('t03_idx_pkey')")
    run(conn, "DELETE FROM t03_idx WHERE id > 1000")
    vacuum(conn, "t03_idx")
    assert q1(conn, "SELECT pg_relation_size('t03_idx_pkey')") == full                    # 인덱스 페이지는 비워질 뿐 파일은 그대로
    st = rows(conn, "SELECT leaf_pages, deleted_pages, avg_leaf_density FROM pgstatindex('t03_idx_pkey')")[0]
    assert st["leaf_pages"] == 4 and st["deleted_pages"] == 270                           # 빈 리프 페이지는 "deleted" 로 표시돼 재사용 대기
    run(conn, "REINDEX INDEX t03_idx_pkey")
    assert q1(conn, "SELECT pg_relation_size('t03_idx_pkey')") < full / 50
