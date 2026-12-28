"""notes/08-materialized-views.md 의 증거. MV 는 INSERT 트리거, Refreshable MV 는 주기 재계산, Projection 은 파트 안의 또 다른 정렬/집계 복사본임을 본다."""
import datetime as dt
import time

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, docker_exec, flush_logs, parts, q, q1, rows, run, wait_for

S = {"async_insert": 0}


def read_rows(ch, sql, **settings):
    return int(run(ch, sql, **settings).summary["read_rows"])


@pytest.fixture(scope="module")
def ev(ch):
    cmd(ch, "CREATE TABLE ev (ts DateTime, site UInt8, uid UInt32, amt UInt32) ORDER BY (site, ts)")
    cmd(ch, "INSERT INTO ev SELECT toDateTime('2024-01-01') + number, number % 3, number % 100, 1 FROM numbers(1000)", **S)
    return "ev"


def test_mv_is_an_insert_trigger_not_a_backfill(ch, db, ev):
    cmd(ch, "CREATE MATERIALIZED VIEW mv_inner ENGINE = SummingMergeTree ORDER BY site AS SELECT site, count() AS cnt, sum(amt) AS amt FROM ev GROUP BY site")
    assert q(ch, "SELECT * FROM mv_inner") == []                                                        # 만들기 전 1000행은 안 들어간다
    tables = dict(q(ch, "SELECT name, engine FROM system.tables WHERE database = {db:String} AND name LIKE '%inner%' ORDER BY name", {"db": db}))
    assert tables["mv_inner"] == "MaterializedView" and any(k.startswith(".inner_id.") and v == "SummingMergeTree" for k, v in tables.items())   # TO 가 없으면 숨은 .inner_id 테이블에 저장
    cmd(ch, "INSERT INTO ev SELECT toDateTime('2024-01-02') + number, number % 3, number % 100, 1 FROM numbers(300)", **S)
    assert q(ch, "SELECT site, sum(cnt), sum(amt) FROM mv_inner GROUP BY site ORDER BY site") == [(0, 100, 100), (1, 100, 100), (2, 100, 100)]   # 새 INSERT 블록만 통과
    cmd(ch, "CREATE MATERIALIZED VIEW mv_pop ENGINE = SummingMergeTree ORDER BY site POPULATE AS SELECT site, count() AS cnt FROM ev GROUP BY site")
    assert q(ch, "SELECT site, sum(cnt) FROM mv_pop GROUP BY site ORDER BY site") == [(0, 434), (1, 433), (2, 433)]   # POPULATE 는 기존 1300행을 채운다


def test_mv_to_aggregating_target_accumulates_states(ch, ev):
    cmd(ch, """CREATE TABLE daily (day Date, site UInt8, uniq_users AggregateFunction(uniq, UInt32), amt SimpleAggregateFunction(sum, UInt64))
               ENGINE = AggregatingMergeTree ORDER BY (day, site)""")
    cmd(ch, "CREATE MATERIALIZED VIEW mv_daily TO daily AS SELECT toDate(ts) AS day, site, uniqState(uid) AS uniq_users, sum(amt) AS amt FROM ev GROUP BY day, site")
    cmd(ch, "INSERT INTO ev SELECT toDateTime('2024-01-03') + number, number % 3, number % 50, 2 FROM numbers(600)", **S)
    cmd(ch, "INSERT INTO ev SELECT toDateTime('2024-01-03') + number, number % 3, 1000 + number % 10, 2 FROM numbers(60)", **S)
    assert q1(ch, "SELECT count() FROM daily") == 6                                                     # MV 의 GROUP BY 는 블록 단위: INSERT 2번 × site 3 = 상태 6행
    assert q(ch, "SELECT day, site, uniqMerge(uniq_users), sum(amt) FROM daily GROUP BY day, site ORDER BY site") == \
        [(dt.date(2024, 1, 3), 0, 60, 440), (dt.date(2024, 1, 3), 1, 60, 440), (dt.date(2024, 1, 3), 2, 60, 440)]   # 읽을 때 -Merge 로 합치면 정확한 uniq
    assert q1(ch, "SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'mv_daily'").startswith("SELECT toDate(ts) AS day")


def test_mv_failure_does_not_roll_back_source_insert(ch, ev):
    cmd(ch, "CREATE TABLE bad_t (x UInt8) ORDER BY x")
    cmd(ch, "CREATE MATERIALIZED VIEW mv_bad TO bad_t AS SELECT throwIf(amt = 99, 'mv boom') AS x FROM ev")
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "INSERT INTO ev VALUES ('2024-01-04 00:00:00', 1, 1, 99)", **S)
    assert "Code: 395" in str(e.value) and "mv boom" in str(e.value)
    assert q1(ch, "SELECT count() FROM ev WHERE amt = 99") == 1                                          # 오류가 났지만 원본 테이블엔 들어갔다
    cmd(ch, "INSERT INTO ev VALUES ('2024-01-04 00:00:00', 1, 1, 99)", materialized_views_ignore_errors=1, **S)
    assert q1(ch, "SELECT count() FROM ev WHERE amt = 99") == 2 and q1(ch, "SELECT count() FROM bad_t") == 0
    cmd(ch, "DROP VIEW mv_bad")


def test_mv_chain_and_views_log(ch, db, ev):
    cmd(ch, "CREATE TABLE lvl2 (site UInt8, total UInt64) ENGINE = SummingMergeTree ORDER BY site")
    cmd(ch, "CREATE MATERIALIZED VIEW mv_chain TO lvl2 AS SELECT site, amt AS total FROM daily")          # MV 의 대상 테이블에 또 MV
    cmd(ch, "INSERT INTO ev VALUES ('2024-01-05 00:00:00', 2, 7, 5)", **S)
    assert q(ch, "SELECT site, sum(total) FROM lvl2 GROUP BY site") == [(2, 5)]
    flush_logs(ch)
    log = q(ch, "SELECT view_name, view_type, status, written_rows FROM system.query_views_log WHERE view_name LIKE {p:String} AND view_name LIKE '%chain%' ORDER BY event_time_microseconds DESC LIMIT 1", {"p": db + ".%"})
    assert log == [(f"{db}.mv_chain", "Materialized", "QueryFinish", 1)]                                 # INSERT 하나가 거친 뷰마다 한 행


def test_mv_with_join_fires_only_on_left_table(ch, ev):
    cmd(ch, "CREATE TABLE dim (site UInt8, name String) ORDER BY site")
    cmd(ch, "INSERT INTO dim VALUES (0, 'a'), (1, 'b'), (2, 'c')", **S)
    cmd(ch, "CREATE TABLE joined (site UInt8, name String, amt UInt32) ORDER BY site")
    cmd(ch, "CREATE MATERIALIZED VIEW mv_join TO joined AS SELECT ev.site, dim.name, ev.amt FROM ev JOIN dim ON ev.site = dim.site")
    cmd(ch, "INSERT INTO ev VALUES ('2024-01-06 00:00:00', 2, 7, 5)", **S)
    cmd(ch, "INSERT INTO dim VALUES (3, 'd')", **S)                                                        # 오른쪽 테이블 INSERT 는 아무 일도 없다
    assert q(ch, "SELECT * FROM joined") == [(2, "c", 5)]


def test_refreshable_mv_recomputes_on_schedule_or_demand(ch, db, ev):
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'allow_experimental_refreshable_materialized_view'") == "1"
    cmd(ch, "CREATE MATERIALIZED VIEW mv_ref REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY site AS SELECT site, count() AS cnt FROM ev GROUP BY site")
    wait_for(lambda: q1(ch, "SELECT count() FROM mv_ref") > 0, timeout=30, what="first refresh")      # 만들자마자 한 번 전체 계산 (기존 데이터 포함)
    total = q1(ch, "SELECT count() FROM ev")
    assert q1(ch, "SELECT sum(cnt) FROM mv_ref") == total
    st = rows(ch, "SELECT status, next_refresh_time > now() AS future FROM system.view_refreshes WHERE database = {db:String} AND view = 'mv_ref'", {"db": db})[0]
    assert st["status"] == "Scheduled" and st["future"] == 1
    cmd(ch, "INSERT INTO ev VALUES ('2024-01-07 00:00:00', 0, 7, 5)", **S)
    assert q1(ch, "SELECT sum(cnt) FROM mv_ref") == total                                               # INSERT 트리거가 아니다
    cmd(ch, "SYSTEM REFRESH VIEW mv_ref")
    wait_for(lambda: q1(ch, "SELECT sum(cnt) FROM mv_ref") == total + 1, timeout=30, what="manual refresh")


def test_projection_is_a_second_copy_inside_each_part(ch, db):
    cmd(ch, "CREATE TABLE p (k UInt32, uid UInt32, cat UInt8, v UInt32) ORDER BY k")
    cmd(ch, "INSERT INTO p SELECT number, number % 10000, number % 5, 1 FROM numbers(1000000)", max_insert_threads=1, **S)
    assert read_rows(ch, "SELECT count() FROM p WHERE uid = 7") == 1000000
    cmd(ch, "ALTER TABLE p ADD PROJECTION by_uid (SELECT * ORDER BY uid)")
    cmd(ch, "ALTER TABLE p ADD PROJECTION agg_cat (SELECT cat, sum(v), count() GROUP BY cat)")
    assert read_rows(ch, "SELECT count() FROM p WHERE uid = 7") == 1000000                               # ADD 만으론 기존 파트에 없다
    assert q(ch, "SELECT name FROM system.projection_parts WHERE database = {db:String} AND table = 'p' AND active", {"db": db}) == []
    cmd(ch, "ALTER TABLE p MATERIALIZE PROJECTION by_uid", mutations_sync=1)                            # mutation 으로 기존 파트에 채운다
    cmd(ch, "ALTER TABLE p MATERIALIZE PROJECTION agg_cat", mutations_sync=1)
    assert read_rows(ch, "SELECT count() FROM p WHERE uid = 7") == 8192                                 # uid 로 정렬된 복사본의 granule 하나
    assert read_rows(ch, "SELECT cat, sum(v) FROM p GROUP BY cat") == 5                                 # 집계 프로젝션: 5행
    assert read_rows(ch, "SELECT cat, avg(v) FROM p GROUP BY cat") == 1000000                           # 정의에 없는 집계는 못 쓴다
    assert read_rows(ch, "SELECT count() FROM p WHERE uid = 7", optimize_use_projections=0) == 1000000
    plan = "\n".join(r[0] for r in q(ch, "EXPLAIN indexes = 1 SELECT count() FROM p WHERE uid = 7"))
    assert "ReadFromMergeTree (by_uid)" in plan and "Granules: 1/123" in plan                           # 옵티마이저가 자동 선택
    pp = {r["name"]: r for r in rows(ch, "SELECT name, parent_name, rows FROM system.projection_parts WHERE database = {db:String} AND table = 'p' AND active", {"db": db})}
    assert pp["by_uid"]["rows"] == 1000000 and pp["agg_cat"]["rows"] == 5 and pp["by_uid"]["parent_name"].startswith("all_1_1_0_")
    files = docker_exec("ls", parts(ch, db, "p")[0]["path"]).stdout.split()
    assert {"by_uid.proj", "agg_cat.proj"} <= set(files)                                                 # 파트 디렉터리 안의 하위 디렉터리
    assert q(ch, "SELECT name, type FROM system.projections WHERE database = {db:String} ORDER BY name", {"db": db}) == [("agg_cat", "Aggregate"), ("by_uid", "Normal")]


def test_projection_is_maintained_on_insert_but_blocks_lightweight_delete(ch):
    cmd(ch, "INSERT INTO p VALUES (2000000, 7, 1, 100)", **S)
    assert q1(ch, "SELECT count() FROM p WHERE uid = 7") == 101 and read_rows(ch, "SELECT count() FROM p WHERE uid = 7") == 8193   # 새 파트에도 프로젝션이 같이 생긴다
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "DELETE FROM p WHERE k = 1")
    assert "Code: 344" in str(e.value) and "because it has projections" in str(e.value)                 # 기본 lightweight_mutation_projection_mode = throw
    assert q1(ch, "SELECT value FROM system.merge_tree_settings WHERE name = 'lightweight_mutation_projection_mode'") == "throw"
