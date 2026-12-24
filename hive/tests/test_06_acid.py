"""notes/06-acid.md 의 증거. ACID 테이블의 delta/base 디렉터리, UPDATE/DELETE/MERGE 가 디스크에 남기는 것, compaction."""
import json
import re
import time

import pytest
from impala.error import Error as ImpalaError

from conftest import describe_formatted, host_path, hs2_data_path, run, session_cursor


def layout(conn, table):
    """테이블 디렉터리 아래 상대 경로 목록 (숨김 파일 포함)."""
    root = host_path(describe_formatted(conn, table)["Location:"])
    return sorted(str(p.relative_to(root)) for p in root.rglob("*") if p.is_file() and not p.name.startswith("."))   # .crc 제외


def compactions(conn, table):
    """SHOW COMPACTIONS 를 dict 목록으로 (열 이름은 description 에: compactionid, dbname, tabname, type, state, ...)."""
    cur = session_cursor(conn)
    cur.execute("SHOW COMPACTIONS")
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall() if r[cols.index("tabname")] == table]


def wait_compaction(conn, table, states=("succeeded",), timeout=180):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = compactions(conn, table)
        if last and last[-1]["state"] in states:
            return last[-1]
        time.sleep(2)
    raise AssertionError(f"compaction of {table} not in {states} within {timeout}s: {last}")


def test_insert_writes_a_delta_directory_with_acid_version_marker(conn):
    run(conn, "CREATE TABLE acc (id INT, bal INT) STORED AS ORC TBLPROPERTIES ('transactional' = 'true')")
    info = describe_formatted(conn, "acc")
    assert info["Table Type:"] == "MANAGED_TABLE" and info["params"]["transactional"] == "true"
    assert info["params"].get("transactional_properties", "default") == "default"
    run(conn, "INSERT INTO acc VALUES (1, 100), (2, 200)")
    assert layout(conn, "acc") == ["delta_0000001_0000001_0000/_orc_acid_version", "delta_0000001_0000001_0000/bucket_00000_0"]
    root = host_path(info["Location:"])
    assert (root / "delta_0000001_0000001_0000" / "_orc_acid_version").read_text() == "2"


def test_row_id_pseudo_column(conn):
    rows = run(conn, "SELECT ROW__ID, id FROM acc ORDER BY id")
    assert [json.loads(r[0]) for r in rows] == [{"writeid": 1, "bucketid": 536870912, "rowid": 0}, {"writeid": 1, "bucketid": 536870912, "rowid": 1}]


def test_update_adds_delta_and_delete_delta_without_touching_old_file(conn):
    before = layout(conn, "acc")
    run(conn, "UPDATE acc SET bal = bal + 1 WHERE id = 1")
    after = layout(conn, "acc")
    assert set(before) <= set(after)                                    # 옛 파일은 그대로
    assert "delta_0000002_0000002_0001/bucket_00000_0" in after         # 새 버전의 행 (마지막 _0001 은 문장 안의 statement id)
    assert "delete_delta_0000002_0000002_0000/bucket_00000_0" in after  # 옛 행의 ROW__ID 를 지운다고 표시
    assert run(conn, "SELECT id, bal FROM acc ORDER BY id") == [(1, 101), (2, 200)]
    (rid,) = run(conn, "SELECT ROW__ID FROM acc WHERE id = 1")[0]
    assert json.loads(rid)["writeid"] == 2                              # 행이 새 writeid 로 옮겨 갔다


def test_delete_adds_only_a_delete_delta(conn):
    run(conn, "DELETE FROM acc WHERE id = 2")
    new = set(layout(conn, "acc")) - {"delta_0000001_0000001_0000/_orc_acid_version", "delta_0000001_0000001_0000/bucket_00000_0",
                                      "delta_0000002_0000002_0001/_orc_acid_version", "delta_0000002_0000002_0001/bucket_00000_0",
                                      "delete_delta_0000002_0000002_0000/_orc_acid_version", "delete_delta_0000002_0000002_0000/bucket_00000_0"}
    assert new == {"delete_delta_0000003_0000003_0000/_orc_acid_version", "delete_delta_0000003_0000003_0000/bucket_00000_0"}
    assert run(conn, "SELECT id FROM acc") == [(1,)]


def test_merge_upserts(conn):
    run(conn, "CREATE TABLE changes (id INT, bal INT, op STRING)")
    run(conn, "INSERT INTO changes VALUES (1, 999, 'u'), (3, 300, 'i'), (1, 0, 'd')")
    run(conn, """MERGE INTO acc AS t USING (SELECT * FROM changes WHERE op <> 'd') AS s ON t.id = s.id
                 WHEN MATCHED THEN UPDATE SET bal = s.bal
                 WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.bal)""")
    assert run(conn, "SELECT id, bal FROM acc ORDER BY id") == [(1, 999), (3, 300)]
    run(conn, "MERGE INTO acc AS t USING (SELECT * FROM changes WHERE op = 'd') AS s ON t.id = s.id WHEN MATCHED THEN DELETE")
    assert run(conn, "SELECT id, bal FROM acc ORDER BY id") == [(3, 300)]
    assert any(p.startswith("delta_0000004_0000004") for p in layout(conn, "acc"))   # MERGE 도 하나의 writeid


def test_show_transactions_and_locks_are_empty_between_statements(conn):
    """autocommit: 문장이 끝나면 트랜잭션이 닫히고 락도 풀린다. 비어 있으면 헤더 행도 없다."""
    assert run(conn, "SHOW TRANSACTIONS") == []
    assert run(conn, "SHOW LOCKS acc") == []


def test_major_compaction_rewrites_everything_into_a_base(conn, db):
    run(conn, "ALTER TABLE acc COMPACT 'major'")
    assert compactions(conn, "acc")[-1]["state"] in ("initiated", "working", "ready for cleaning", "succeeded")
    row = wait_compaction(conn, "acc", states=("ready for cleaning", "succeeded"))   # worker 가 끝내면 'ready for cleaning'
    assert row["type"] == "MAJOR" and row["dbname"] == db
    assert any(re.fullmatch(r"base_0000005_v\d+/bucket_00000", p) for p in layout(conn, "acc")), layout(conn, "acc")   # 마지막 writeid 까지 합친 base (_v 는 compaction 의 visibility txn id)
    assert run(conn, "SELECT id, bal FROM acc") == [(3, 300)]
    wait_compaction(conn, "acc", states=("succeeded",))                 # cleaner 가 옛 delta 를 지우면 'succeeded'
    assert all(p.startswith("base_0000005_v") for p in layout(conn, "acc")), layout(conn, "acc")


def test_insert_only_table_refuses_update(conn):
    run(conn, "CREATE TABLE io (id INT) TBLPROPERTIES ('transactional' = 'true', 'transactional_properties' = 'insert_only')")
    run(conn, "INSERT INTO io VALUES (1)")
    assert layout(conn, "io") == ["delta_0000001_0000001_0000/000000_0"]   # 텍스트 포맷에도 delta 디렉터리는 생긴다 (_orc_acid_version 없음)
    with pytest.raises(ImpalaError, match="(?i)insert.only|not supported"):
        run(conn, "UPDATE io SET id = 2")
    with pytest.raises(ImpalaError, match="(?i)insert.only|not supported"):
        run(conn, "DELETE FROM io WHERE id = 1")


def test_non_acid_table_refuses_update_and_external_cannot_be_acid(conn, db):
    run(conn, "CREATE TABLE plain (id INT) STORED AS ORC")
    with pytest.raises(ImpalaError, match="(?i)transactional|acid"):
        run(conn, "UPDATE plain SET id = 1")
    with pytest.raises(ImpalaError, match="cannot be declared transactional because it's an external table"):
        run(conn, "ALTER TABLE plain SET TBLPROPERTIES ('transactional' = 'true')")      # 번역된 EXTERNAL 도 external 이다
    with pytest.raises(ImpalaError, match="(?i)external|transactional"):
        run(conn, f"CREATE EXTERNAL TABLE ext_acid (id INT) STORED AS ORC LOCATION '{hs2_data_path(f'custom/{db}_ext_acid')}' TBLPROPERTIES ('transactional' = 'true')")


def test_convert_existing_table_to_acid(conn):
    run(conn, "INSERT INTO plain VALUES (7)")
    run(conn, "ALTER TABLE plain SET TBLPROPERTIES ('EXTERNAL' = 'FALSE')")       # 먼저 managed 로 되돌리고
    run(conn, "ALTER TABLE plain SET TBLPROPERTIES ('transactional' = 'true')")   # 그 다음 ACID 로
    info = describe_formatted(conn, "plain")
    assert info["Table Type:"] == "MANAGED_TABLE" and info["params"]["transactional"] == "true"
    assert layout(conn, "plain") == ["000000_0"]                                   # 옛 파일은 그대로 ('원본 파일' = writeid 0 으로 취급)
    run(conn, "UPDATE plain SET id = 8")
    assert run(conn, "SELECT id FROM plain") == [(8,)]
    assert "delta_10000001_10000001_0001/bucket_00000_0" in layout(conn, "plain")   # 변환된 테이블의 writeid 는 10000001 부터
