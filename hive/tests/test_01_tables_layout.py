"""notes/01-tables-layout.md 의 증거. 테이블 하나가 메타스토어와 웨어하우스에 어떤 모양으로 남는지."""
import pytest
from impala.error import Error as ImpalaError, HiveServer2Error

from conftest import HOST_DATA, describe_formatted, host_path, hs2_data_path, run, table_files


def test_create_database_with_location(conn, db):
    loc = HOST_DATA / "custom" / f"{db}_elsewhere"
    run(conn, f"CREATE DATABASE {db}_elsewhere LOCATION '{hs2_data_path(f'custom/{db}_elsewhere')}'")
    try:
        name, comment, location = run(conn, f"DESCRIBE DATABASE {db}_elsewhere")[0][:3]
        assert host_path(location) == loc and loc.is_dir()
    finally:
        run(conn, f"DROP DATABASE {db}_elsewhere")


def test_plain_create_table_is_translated_to_external(conn, db):
    """Hive 4 의 MetastoreDefaultTransformer: ACID 가 아닌 managed 테이블은 EXTERNAL + purge 로 바뀌어 저장된다."""
    run(conn, "CREATE TABLE plain (id INT, name STRING)")
    info = describe_formatted(conn, "plain")
    assert info["Table Type:"] == "EXTERNAL_TABLE"
    assert info["params"]["TRANSLATED_TO_EXTERNAL"] == "TRUE"
    assert info["params"]["external.table.purge"] == "TRUE"
    assert "transactional" not in info["params"]
    assert info["InputFormat:"] == "org.apache.hadoop.mapred.TextInputFormat"
    assert info["SerDe Library:"] == "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
    assert info["Location:"].endswith(f"/{db}.db/plain")
    assert info["columns"] == [("id", "int"), ("name", "string")]


def test_drop_translated_table_deletes_files(conn):
    run(conn, "INSERT INTO plain VALUES (1, 'a')")
    location = host_path(describe_formatted(conn, "plain")["Location:"])
    assert table_files(conn, "plain")
    run(conn, "DROP TABLE plain")
    assert not location.exists()                       # external 이지만 purge=TRUE 라 디렉터리째 사라진다


def test_external_table_keeps_files_on_drop(conn, db):
    loc = HOST_DATA / "custom" / f"{db}_ext"
    run(conn, f"CREATE EXTERNAL TABLE ext (id INT) LOCATION '{hs2_data_path(f'custom/{db}_ext')}'")
    run(conn, "INSERT INTO ext VALUES (1)")
    info = describe_formatted(conn, "ext")
    assert info["Table Type:"] == "EXTERNAL_TABLE"
    assert "TRANSLATED_TO_EXTERNAL" not in info["params"] and "external.table.purge" not in info["params"]
    files = table_files(conn, "ext")
    assert files
    run(conn, "DROP TABLE ext")
    assert all(f.exists() for f in files)              # 메타데이터만 지워지고 파일은 남는다
    run(conn, f"CREATE EXTERNAL TABLE ext_again (id INT) LOCATION '{hs2_data_path(f'custom/{db}_ext')}'")
    assert run(conn, "SELECT * FROM ext_again") == [(1,)]   # 같은 위치에 다시 걸면 데이터가 그대로 보인다


def test_external_table_with_purge_property(conn, db):
    loc = HOST_DATA / "custom" / f"{db}_ext_purge"
    run(conn, f"CREATE EXTERNAL TABLE ext_purge (id INT) LOCATION '{hs2_data_path(f'custom/{db}_ext_purge')}' TBLPROPERTIES ('external.table.purge'='true')")
    run(conn, "INSERT INTO ext_purge VALUES (1)")
    assert loc.is_dir()
    run(conn, "DROP TABLE ext_purge")
    assert not loc.exists()


def test_acid_needs_db_txn_manager_which_is_a_session_setting(conn):
    """Hive 기본(공식 이미지 포함)은 DummyTxnManager 라 ACID 테이블을 만들 수조차 없다
    ("not allowed on an ACID table ... with a non-ACID transaction manager"). 서버 설정(compose SERVICE_OPTS / hive-site) 으로 켜 두었고,
    세션에서 SET 으로 되돌리면 그 세션만 다시 거부된다. 주의: impyla 는 cursor 마다 새 세션이라 SET 과 쿼리를 같은 cursor 로 보내야 한다 (conftest.run)."""
    assert run(conn, "SET hive.txn.manager") == [("hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager",)]
    run(conn, "SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DummyTxnManager")
    run(conn, "SET hive.support.concurrency=false")
    with pytest.raises(HiveServer2Error, match="non-ACID transaction manager"):
        run(conn, "CREATE TABLE acid_orc_dummy (id INT) STORED AS ORC TBLPROPERTIES ('transactional'='true')")
    run(conn, "SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager")
    run(conn, "SET hive.support.concurrency=true")
    run(conn, "CREATE TABLE acid_orc_dummy (id INT) STORED AS ORC TBLPROPERTIES ('transactional'='true')")


def test_truly_managed_table_requires_acid(conn):
    with pytest.raises(ImpalaError, match="ACID compliant format"):   # 메타스토어가 거부한다 (실행 단계)
        run(conn, "CREATE TABLE acid_txt (id INT) TBLPROPERTIES ('transactional'='true')")
    run(conn, "CREATE TABLE acid_orc (id INT) STORED AS ORC TBLPROPERTIES ('transactional'='true')")
    info = describe_formatted(conn, "acid_orc")
    assert info["Table Type:"] == "MANAGED_TABLE"
    assert info["params"]["transactional"] == "true"
    assert "TRANSLATED_TO_EXTERNAL" not in info["params"]


def test_insert_only_managed_table_can_be_text(conn):
    run(conn, "CREATE TABLE acid_io (id INT) TBLPROPERTIES ('transactional'='true', 'transactional_properties'='insert_only')")
    info = describe_formatted(conn, "acid_io")
    assert info["Table Type:"] == "MANAGED_TABLE"
    assert info["InputFormat:"] == "org.apache.hadoop.mapred.TextInputFormat"


def test_show_create_table_round_trips(conn, db):
    run(conn, "CREATE TABLE sct (id INT COMMENT 'pk', name STRING) COMMENT 'a table' TBLPROPERTIES ('owner.team'='learn')")
    ddl = "\n".join(r[0] for r in run(conn, "SHOW CREATE TABLE sct"))
    assert ddl.startswith("CREATE EXTERNAL TABLE `sct`(")     # 번역된 결과가 그대로 나온다 (DB 이름은 안 붙는다)
    assert "COMMENT 'pk'" in ddl and "'owner.team'='learn'" in ddl and "'TRANSLATED_TO_EXTERNAL'='TRUE'" in ddl
    assert "LOCATION" in ddl and "LazySimpleSerDe" in ddl


def test_rename_moves_directory_for_translated_table(conn, db):
    run(conn, "CREATE TABLE before_name (id INT)")
    run(conn, "INSERT INTO before_name VALUES (1)")
    old = host_path(describe_formatted(conn, "before_name")["Location:"])
    run(conn, "ALTER TABLE before_name RENAME TO after_name")
    new = host_path(describe_formatted(conn, "after_name")["Location:"])
    assert new.name == "after_name" and new.is_dir() and not old.exists()
    assert run(conn, "SELECT * FROM after_name") == [(1,)]


def test_rename_external_table_keeps_location(conn, db):
    loc = HOST_DATA / "custom" / f"{db}_ext_rename"
    run(conn, f"CREATE EXTERNAL TABLE ext_r1 (id INT) LOCATION '{hs2_data_path(f'custom/{db}_ext_rename')}'")
    run(conn, "ALTER TABLE ext_r1 RENAME TO ext_r2")
    assert host_path(describe_formatted(conn, "ext_r2")["Location:"]) == loc


def test_create_table_like_copies_schema_only(conn):
    run(conn, "CREATE TABLE src (id INT, v STRING) STORED AS ORC")
    run(conn, "INSERT INTO src VALUES (1, 'x')")
    run(conn, "CREATE TABLE src_like LIKE src")
    a, b = describe_formatted(conn, "src"), describe_formatted(conn, "src_like")
    assert a["columns"] == b["columns"] and a["InputFormat:"] == b["InputFormat:"]
    assert run(conn, "SELECT count(*) FROM src_like") == [(0,)]


def test_truncate_removes_files_but_keeps_table(conn):
    run(conn, "TRUNCATE TABLE src")
    assert table_files(conn, "src") == []
    assert run(conn, "SELECT count(*) FROM src") == [(0,)]
    assert ("src",) in run(conn, "SHOW TABLES")


def test_truncate_external_without_purge_is_refused(conn, db):
    with pytest.raises(HiveServer2Error, match="Cannot truncate non-managed table"):
        run(conn, "TRUNCATE TABLE ext_r2")


def test_truncate_translated_external_table_is_allowed(conn):
    """번역된 EXTERNAL(purge=TRUE) 테이블은 managed 처럼 TRUNCATE 된다 (위의 src 가 그 예). 진짜 EXTERNAL 만 거부."""
    assert describe_formatted(conn, "src")["Table Type:"] == "EXTERNAL_TABLE"


def test_drop_database_needs_cascade_when_tables_exist(conn, db):
    run(conn, f"CREATE DATABASE {db}_full")
    run(conn, f"CREATE TABLE {db}_full.t (id INT)")
    with pytest.raises(ImpalaError, match="is not empty"):      # 실행 단계 오류라 OperationalError 로 온다
        run(conn, f"DROP DATABASE {db}_full")
    run(conn, f"DROP DATABASE {db}_full CASCADE")
    assert (f"{db}_full",) not in run(conn, "SHOW DATABASES")


def test_table_names_are_case_insensitive_and_lowercased(conn, db):
    run(conn, "CREATE TABLE MixedCase (Id INT)")
    assert ("mixedcase",) in run(conn, "SHOW TABLES")
    assert describe_formatted(conn, "mixedcase")["columns"] == [("id", "int")]
    assert host_path(describe_formatted(conn, "MIXEDCASE")["Location:"]).name == "mixedcase"
