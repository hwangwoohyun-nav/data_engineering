"""notes/04-loading.md 의 증거. LOAD/INSERT/CTAS 가 디렉터리에 어떤 파일을 남기는지."""
import re

import pytest
from impala.error import Error as ImpalaError

from conftest import HOST_DATA, describe_formatted, host_path, hs2_data_path, hs2_path, run, table_files


def names(conn, table):
    return [f.name for f in table_files(conn, table)]


def test_load_data_local_copies_the_file(conn, staging):
    src = staging / "people1.csv"
    src.write_text("1,ann\n2,bob\n")
    run(conn, "CREATE TABLE people (id INT, name STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ','")
    run(conn, f"LOAD DATA LOCAL INPATH '{hs2_path('people1.csv')}' INTO TABLE people")
    assert src.exists()                                             # LOCAL: 복사
    assert names(conn, "people") == ["people1.csv"]                 # 파일 이름이 그대로 들어간다
    assert run(conn, "SELECT * FROM people ORDER BY id") == [(1, "ann"), (2, "bob")]


def test_load_data_without_local_moves_the_file(conn, staging):
    src = staging / "people2.csv"
    src.write_text("3,cid\n")
    run(conn, f"LOAD DATA INPATH '{hs2_path('people2.csv')}' INTO TABLE people")
    assert not src.exists()                                         # 같은 파일시스템 안에서는 이동
    assert names(conn, "people") == ["people1.csv", "people2.csv"]
    assert run(conn, "SELECT count(*) FROM people") == [(3,)]


def test_load_does_not_validate_content(conn, staging):
    (staging / "bad.csv").write_text("x,y\n4\n5,eve,extra\n")
    run(conn, f"LOAD DATA LOCAL INPATH '{hs2_path('bad.csv')}' INTO TABLE people")
    rows = run(conn, "SELECT * FROM people WHERE id IS NULL OR id >= 4 ORDER BY name")
    assert rows == [(5, "eve"), (None, "y"), (4, None)]             # 숫자가 아니면 NULL, 모자라면 NULL, 넘치면 무시. NULL 은 뒤로 (hive.default.nulls.last=true)


def test_load_overwrite_replaces_all_files(conn, staging):
    (staging / "people3.csv").write_text("9,zed\n")
    run(conn, f"LOAD DATA LOCAL INPATH '{hs2_path('people3.csv')}' OVERWRITE INTO TABLE people")
    assert names(conn, "people") == ["people3.csv"]
    assert run(conn, "SELECT * FROM people") == [(9, "zed")]


def test_load_rejects_duplicate_file_name_by_renaming(conn, staging):
    (staging / "people3.csv").write_text("10,yan\n")
    run(conn, f"LOAD DATA LOCAL INPATH '{hs2_path('people3.csv')}' INTO TABLE people")
    assert names(conn, "people") == ["people3.csv", "people3_copy_1.csv"]   # 같은 이름이면 _copy_N
    assert run(conn, "SELECT count(*) FROM people") == [(2,)]


def test_each_insert_appends_a_new_file(conn):
    run(conn, "CREATE TABLE ins (id INT)")
    run(conn, "INSERT INTO ins VALUES (1)")
    run(conn, "INSERT INTO ins VALUES (2), (3)")
    assert names(conn, "ins") == ["000000_0", "000000_0_copy_1"]   # 작은 INSERT 마다 파일 하나 → small files 문제의 출발점
    run(conn, "INSERT OVERWRITE TABLE ins VALUES (4)")
    assert names(conn, "ins") == ["000000_0"]
    assert run(conn, "SELECT * FROM ins") == [(4,)]


def test_insert_with_column_list_fills_missing_with_null(conn):
    run(conn, "CREATE TABLE wide (a INT, b STRING, c DOUBLE)")
    run(conn, "INSERT INTO wide (c, a) VALUES (1.5, 1)")
    assert run(conn, "SELECT * FROM wide") == [(1, None, 1.5)]
    with pytest.raises(ImpalaError):
        run(conn, "INSERT INTO wide VALUES (1, 'x')")                # 열 목록 없이 개수가 모자라면 오류


def test_multi_insert_scans_source_once(conn, db):
    run(conn, "CREATE TABLE src (id INT, kind STRING)")
    run(conn, "INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'a')")
    run(conn, "CREATE TABLE only_a (id INT)")
    run(conn, "CREATE TABLE cnt (kind STRING, n BIGINT)")
    run(conn, """FROM src
                 INSERT INTO only_a SELECT id WHERE kind = 'a'
                 INSERT OVERWRITE TABLE cnt SELECT kind, count(*) GROUP BY kind""")
    assert run(conn, "SELECT * FROM only_a ORDER BY id") == [(1,), (3,)]
    assert run(conn, "SELECT * FROM cnt ORDER BY kind") == [("a", 2), ("b", 1)]
    plan = "\n".join(r[0] for r in run(conn, "EXPLAIN FROM src INSERT INTO only_a SELECT id WHERE kind = 'a' INSERT INTO cnt SELECT kind, count(*) GROUP BY kind"))
    assert set(re.findall(r"TableScan \[TS_(\d+)\]", plan)) == {"0"}   # 스캔 연산자는 TS_0 하나 (두 가지에서 참조), 출력은 둘 (통계 수집용 File Output 도 섞여 있다)
    assert 'table:{"name:":"' + db + '.only_a"}' in plan and 'table:{"name:":"' + db + '.cnt"}' in plan
    assert plan.startswith("Plan not optimized by CBO.")             # multi-insert 는 CBO 를 안 탄다


def test_ctas_creates_translated_external_table_with_chosen_format(conn, db):
    run(conn, "CREATE TABLE src_orc STORED AS ORC AS SELECT id, kind FROM src WHERE kind = 'a'")
    info = describe_formatted(conn, "src_orc")
    assert info["Table Type:"] == "EXTERNAL_TABLE" and info["params"]["TRANSLATED_TO_EXTERNAL"] == "TRUE"
    assert info["SerDe Library:"].endswith("OrcSerde")
    assert info["columns"] == [("id", "int"), ("kind", "string")]       # 열 타입은 SELECT 에서 온다
    assert run(conn, "SELECT count(*) FROM src_orc") == [(2,)]
    run(conn, "CREATE TABLE src_part PARTITIONED BY (kind) AS SELECT id, kind FROM src")     # Hive 4 는 CTAS 로 파티션 테이블도 만든다 (마지막 열이 파티션 열)
    assert describe_formatted(conn, "src_part")["partition_columns"] == [("kind", "string")]
    assert sorted(p.parent.name for p in table_files(conn, "src_part")) == ["kind=a", "kind=b"]


def test_files_dropped_into_external_dir_are_visible_immediately(conn, db):
    d = HOST_DATA / "custom" / f"{db}_dropin"
    d.mkdir(parents=True, exist_ok=True)
    run(conn, f"CREATE EXTERNAL TABLE dropin (id INT) LOCATION '{hs2_data_path(f'custom/{db}_dropin')}'")
    assert run(conn, "SELECT count(*) FROM dropin") == [(0,)]
    (d / "anything.txt").write_text("1\n2\n")
    (d / ".hidden").write_text("99\n")
    (d / "_tmp").write_text("98\n")
    assert run(conn, "SELECT sum(id) FROM dropin") == [(3,)]          # 메타스토어를 건드리지 않아도 바로 보인다. '.'/'_' 로 시작하는 파일은 무시
    (d / "sub").mkdir()
    (d / "sub" / "more.txt").write_text("3\n")
    assert run(conn, "SELECT sum(id) FROM dropin") == [(6,)]          # 하위 디렉터리도 읽는다 (Hive 4 + Tez 기본)


def test_insert_into_external_table_writes_next_to_hand_made_files(conn, db):
    run(conn, "INSERT INTO dropin VALUES (4)")
    assert sorted(names(conn, "dropin")) == ["000000_0", "anything.txt", "more.txt"]
