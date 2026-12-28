"""notes/05-inserts.md 의 증거. 입력 포맷, 오류 행, 블록 단위 원자성, 삽입 블록 중복 제거, async insert 를 확인한다."""
import datetime as dt
import io
import threading
import time

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import HTTP_URL, PASSWORD, USER, cmd, flush_logs, get_client, parts, q, q1, rows, wait_for

AUTH = (USER, PASSWORD)


def http_insert(db, query, data, **params):
    return requests.post(HTTP_URL, params={"database": db, "query": query, **params}, data=data, auth=AUTH, timeout=30)


@pytest.fixture(scope="module")
def f(ch):
    cmd(ch, "CREATE TABLE f (id UInt32, name String, ts DateTime) ORDER BY id")
    return "f"


def test_input_formats_over_http(ch, db, f):
    assert http_insert(db, "INSERT INTO f FORMAT CSV", "1,a,2024-01-01 00:00:00\n2,b,2024-01-02 00:00:00\n").status_code == 200
    assert http_insert(db, "INSERT INTO f FORMAT JSONEachRow", '{"id":3,"name":"c","ts":"2024-01-03 00:00:00","extra":1}\n').status_code == 200    # 모르는 필드는 무시 (input_format_skip_unknown_fields=1)
    assert http_insert(db, "INSERT INTO f FORMAT JSONEachRow", '{"id":4,"ts":"2024-01-04T00:00:00Z"}\n').status_code == 200                      # 빠진 필드는 기본값, ISO 8601 도 파싱 (date_time_input_format=best_effort)
    buf = io.BytesIO()
    pq.write_table(pa.table({"id": pa.array([5, 6], pa.int64()), "name": ["e", "f"], "ts": pa.array(pd.to_datetime(["2024-01-05", "2024-01-06"]))}), buf)
    assert http_insert(db, "INSERT INTO f FORMAT Parquet", buf.getvalue()).status_code == 200                                                        # Parquet 바이트를 그대로 (int64 → UInt32 변환됨)
    assert q(ch, "SELECT id, name, ts FROM f ORDER BY id") == [(1, "a", dt.datetime(2024, 1, 1)), (2, "b", dt.datetime(2024, 1, 2)), (3, "c", dt.datetime(2024, 1, 3)),
                                                              (4, "", dt.datetime(2024, 1, 4)), (5, "e", dt.datetime(2024, 1, 5)), (6, "f", dt.datetime(2024, 1, 6))]
    defaults = dict(q(ch, "SELECT name, value FROM system.settings WHERE name IN ('input_format_skip_unknown_fields', 'input_format_defaults_for_omitted_fields', 'date_time_input_format', 'input_format_null_as_default')"))
    assert defaults == {"input_format_skip_unknown_fields": "1", "input_format_defaults_for_omitted_fields": "1", "date_time_input_format": "best_effort", "input_format_null_as_default": "1"}


def test_bad_row_fails_whole_insert_unless_errors_allowed(ch, db, f):
    r = http_insert(db, "INSERT INTO f FORMAT CSV", "7,g,2024-01-07 00:00:00\nx,h,2024-01-08 00:00:00\n")
    assert r.status_code == 400 and "Code: 27" in r.text and "(at row 2)" in r.text
    assert q1(ch, "SELECT count() FROM f WHERE id = 7") == 0                                                     # 1행도 안 들어간다: 블록 단위 원자성
    r = http_insert(db, "INSERT INTO f FORMAT CSV", "7,g,2024-01-07 00:00:00\nx,h,2024-01-08 00:00:00\n", input_format_allow_errors_num=1)
    assert r.status_code == 200 and q1(ch, "SELECT count() FROM f WHERE id = 7") == 1                           # 허용하면 깨진 행만 버린다


def test_client_inserts_and_input_function(ch, f):
    ch.insert("f", [(11, "k", dt.datetime(2024, 1, 11))], column_names=["id", "name", "ts"])                     # Native 포맷으로 간다
    ch.insert_df("f", pd.DataFrame({"id": [12], "name": ["l"], "ts": pd.to_datetime(["2024-01-12"])}))
    ch.insert_arrow("f", pa.table({"id": pa.array([13], pa.uint32()), "name": ["m"], "ts": pa.array([pd.Timestamp("2024-01-13")]).cast(pa.timestamp("s"))}))
    cmd(ch, "INSERT INTO f SELECT toUInt32(a) * 10, upper(b), toDateTime(c) FROM input('a String, b String, c String') FORMAT CSV 9,i,2024-01-09 00:00:00")   # 입력을 변환하며 적재
    assert q(ch, "SELECT id, name FROM f WHERE id >= 9 ORDER BY id") == [(11, "k"), (12, "l"), (13, "m"), (90, "I")]
    cmd(ch, "INSERT INTO f VALUES (20, NULL, NULL)")
    assert q(ch, "SELECT name, ts FROM f WHERE id = 20") == [("", dt.datetime(1970, 1, 1))]                     # NULL → 비 Nullable 열의 기본값
    cmd(ch, "INSERT INTO f VALUES (30, upper('z'), now() - INTERVAL 1 DAY)")                                      # VALUES 에 식도 된다
    assert q1(ch, "SELECT name FROM f WHERE id = 30") == "Z"


def test_insert_select_is_positional(ch):
    cmd(ch, "CREATE TABLE f2 (name String, id UInt32) ORDER BY id")
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "INSERT INTO f2 SELECT id, name FROM f WHERE id = 1")                                             # 이름이 아니라 위치로 맞춘다
    assert "Code: 6" in str(e.value) and "Cannot parse string 'a' as UInt32" in str(e.value)
    cmd(ch, "INSERT INTO f2 (id, name) SELECT id, name FROM f WHERE id = 1")
    assert q(ch, "SELECT name, id FROM f2") == [("a", 1)]


def test_multi_block_insert_select_is_not_atomic(ch, db):
    cmd(ch, "CREATE TABLE big (n UInt64, x UInt8) ORDER BY n")
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "INSERT INTO big SELECT number, throwIf(number = 2500000, 'boom') FROM numbers(3000000)", max_insert_threads=1)
    assert "Code: 395" in str(e.value)
    assert q1(ch, "SELECT count() FROM big") == 1111953                                                           # 첫 블록은 이미 파트로 커밋됐다
    assert [(p["name"], p["rows"]) for p in parts(ch, db, "big")] == [("all_1_1_0", 1111953)]


def test_block_deduplication_needs_window_and_same_block(ch, db):
    cmd(ch, "CREATE TABLE d0 (id UInt32) ORDER BY id")
    for _ in range(2):
        ch.insert("d0", [(1,), (2,)], column_names=["id"])
    assert q1(ch, "SELECT count() FROM d0") == 4                                                                  # 비복제 MergeTree 기본: 중복 제거 없음 (non_replicated_deduplication_window = 0)
    assert q1(ch, "SELECT value FROM system.merge_tree_settings WHERE name = 'non_replicated_deduplication_window'") == "0"
    cmd(ch, "CREATE TABLE d1 (id UInt32) ORDER BY id SETTINGS non_replicated_deduplication_window = 100")
    cmd(ch, "SYSTEM STOP MERGES d1")
    ch.insert("d1", [(1,), (2,)], column_names=["id"])
    ch.insert("d1", [(1,), (2,)], column_names=["id"])
    assert q1(ch, "SELECT count() FROM d1") == 2 and [p["name"] for p in parts(ch, db, "d1")] == ["all_1_1_0"]      # 같은 블록은 조용히 버려진다
    cmd(ch, "INSERT INTO d1 VALUES (1), (2)")
    assert q1(ch, "SELECT count() FROM d1") == 2                                                                  # 포맷이 달라도 같은 블록
    ch.insert("d1", [(2,), (1,)], column_names=["id"])
    assert q1(ch, "SELECT count() FROM d1") == 4                                                                  # 행 순서가 다르면 다른 블록
    ch.insert("d1", [(100,)], column_names=["id"], settings={"insert_deduplication_token": "tok-1"})
    ch.insert("d1", [(200,)], column_names=["id"], settings={"insert_deduplication_token": "tok-1"})
    assert q(ch, "SELECT id FROM d1 WHERE id >= 100") == [(100,)]                                                 # 토큰을 주면 데이터와 무관하게 토큰으로 판단
    ch.insert("d1", [(1,), (2,)], column_names=["id"], settings={"insert_deduplicate": 0})
    assert q1(ch, "SELECT count() FROM d1") == 5                                                                  # insert_deduplicate=0 은 Replicated 테이블용: 비복제 창은 그대로 적용된다
    flush_logs(ch)
    log = rows(ch, "SELECT part_name, error, exception FROM system.part_log WHERE database = {db:String} AND table = 'd1' AND event_type = 'NewPart' ORDER BY event_time_microseconds", {"db": db})
    assert [(r["part_name"], r["error"]) for r in log] == [("all_1_1_0", 0), ("all_2_2_0", 389), ("all_3_3_0", 389), ("all_4_4_0", 0), ("all_5_5_0", 0), ("all_6_6_0", 389), ("all_7_7_0", 389)]
    assert {r["exception"] for r in log if r["error"]} == {"The part was deduplicated"}                          # 버려진 블록도 part_log 에 남는다
    cmd(ch, "SYSTEM START MERGES d1")


def _insert_one(db, table, i, settings):
    c = get_client(database=db)
    c.insert(table, [(i,)], column_names=["id"], settings=settings)
    c.close()


def _concurrent_inserts(db, table, settings, n=20):
    threads = [threading.Thread(target=_insert_one, args=(db, table, i, settings)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def test_async_insert_is_default_since_26_2_and_batches_concurrent_inserts(ch, db):
    assert dict(q(ch, "SELECT name, value FROM system.settings WHERE name IN ('async_insert', 'wait_for_async_insert')")) == {"async_insert": "1", "wait_for_async_insert": "1"}
    change = q(ch, "SELECT version, arrayFilter(x -> x.1 = 'async_insert', changes)[1] FROM system.settings_changes WHERE has(changes.name, 'async_insert')")
    assert change[0][0] == "26.2" and change[0][1]["new_value"] == "1"                                           # 26.2 부터 기본 켜짐
    cmd(ch, "CREATE TABLE a_sync (id UInt32) ORDER BY id")
    cmd(ch, "CREATE TABLE a_async (id UInt32) ORDER BY id")
    cmd(ch, "SYSTEM STOP MERGES a_sync")
    cmd(ch, "SYSTEM STOP MERGES a_async")
    _concurrent_inserts(db, "a_sync", {"async_insert": 0})
    assert len(parts(ch, db, "a_sync")) == 20 and q1(ch, "SELECT count() FROM a_sync") == 20                      # 동기: INSERT 20 = 파트 20
    _concurrent_inserts(db, "a_async", {})
    assert len(parts(ch, db, "a_async")) <= 3 and q1(ch, "SELECT count() FROM a_async") == 20                     # 기본(async): 서버가 모아서 한두 파트로
    flush_logs(ch)
    log = q(ch, "SELECT status, count(), uniq(flush_query_id) FROM system.asynchronous_insert_log WHERE database = {db:String} AND table = 'a_async' GROUP BY status", {"db": db})
    assert log[0][0] == "Ok" and log[0][1] == 20 and log[0][2] <= 3                                               # 20 요청이 소수의 flush 로
    assert dict(q(ch, "SELECT name, value FROM system.settings WHERE name IN ('async_insert_busy_timeout_ms', 'async_insert_max_data_size', 'async_insert_deduplicate')")) == \
        {"async_insert_busy_timeout_ms": "200", "async_insert_max_data_size": "10485760", "async_insert_deduplicate": "0"}
    for t in ("a_sync", "a_async"):
        cmd(ch, f"SYSTEM START MERGES {t}")


def test_async_insert_without_wait_is_eventually_visible(ch, db):
    cmd(ch, "CREATE TABLE a_nowait (id UInt32) ORDER BY id")
    ch.insert("a_nowait", [(1,)], column_names=["id"], settings={"async_insert": 1, "wait_for_async_insert": 0})
    first = q1(ch, "SELECT count() FROM a_nowait")                                                                 # 응답은 버퍼에 들어간 시점에 온다
    wait_for(lambda: q1(ch, "SELECT count() FROM a_nowait") == 1, timeout=10, what="async flush")
    assert first in (0, 1)
