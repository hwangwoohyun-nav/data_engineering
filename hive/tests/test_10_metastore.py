"""notes/10-metastore.md 의 증거. HMS Thrift API(pymetastore) 와 PostgreSQL 백엔드 테이블을 직접 본다."""
import psycopg
import pytest
from impala.error import Error as ImpalaError
from pymetastore.hive_metastore import ttypes as T
from pymetastore.metastore import HMS

from conftest import HMS_PORT, HOST, PG_DSN_TEMPLATE, describe_formatted, host_path, hs2_data_path, run


@pytest.fixture(scope="module")
def pg(env):
    with psycopg.connect(PG_DSN_TEMPLATE.format(password=env["LEARN_PG_PASSWORD"]), autocommit=True) as c:
        yield c


@pytest.fixture(scope="module")
def hms():
    with HMS.create(HOST, HMS_PORT) as h:
        yield h


def q(pg, sql, *params):
    with pg.cursor() as c:
        c.execute(sql, params)
        return c.fetchall()


@pytest.fixture(scope="module", autouse=True)
def data(hive, db):
    run(hive, f"CREATE TABLE {db}.p (id INT, v STRING COMMENT 'value') PARTITIONED BY (dt STRING) STORED AS ORC TBLPROPERTIES ('note' = 'hello')")
    run(hive, f"INSERT INTO {db}.p PARTITION (dt = '2024-01-01') VALUES (1, 'a')")
    run(hive, f"INSERT INTO {db}.p PARTITION (dt = '2024-01-02') VALUES (2, 'b')")


def test_pymetastore_wrappers_that_still_work_on_hive4(hms, db):
    assert db in hms.list_databases()
    assert hms.get_database(db).name == db and host_path(hms.get_database(db).location).is_dir()
    assert hms.list_tables(db) == ["p"]
    assert hms.list_partitions(db, "p") == ["dt=2024-01-01", "dt=2024-01-02"]
    parts = hms.get_partitions(db, "p")
    assert [p.values for p in parts] == [["2024-01-01"], ["2024-01-02"]]
    assert parts[0].parameters["numRows"] == "1" and parts[0].parameters["numFiles"] == "1"         # 파티션마다 자기 통계
    with pytest.raises(Exception, match="Invalid method name: 'get_table'"):
        hms.get_table(db, "p")                                                                       # 옛 Thrift 메서드는 Hive 4 HMS 에서 사라졌다


def test_raw_thrift_get_table_req(hms, db):
    t = hms.client.get_table_req(T.GetTableRequest(dbName=db, tblName="p")).table
    assert t.tableType == "EXTERNAL_TABLE" and t.owner == "hive"                                   # 소유자는 HS2 프로세스 사용자 (doAs 꺼짐)
    assert [(c.name, c.type, c.comment) for c in t.sd.cols] == [("id", "int", None), ("v", "string", "value")]
    assert [(k.name, k.type) for k in t.partitionKeys] == [("dt", "string")]
    assert t.sd.inputFormat.endswith("OrcInputFormat") and t.sd.serdeInfo.serializationLib.endswith("OrcSerde")
    assert t.parameters["note"] == "hello" and t.parameters["TRANSLATED_TO_EXTERNAL"] == "TRUE"
    assert "numRows" not in t.parameters                                                             # 파티션 테이블의 통계는 파티션에 있다
    assert hms.client.get_partition_names(db, "p", -1) == ["dt=2024-01-01", "dt=2024-01-02"]
    assert hms.client.get_config_value("metastore.warehouse.dir", "?") == hs2_data_path("warehouse")


def test_backend_tables_hold_the_same_facts(pg, db):
    (db_id, db_loc) = q(pg, 'SELECT "DB_ID", "DB_LOCATION_URI" FROM "DBS" WHERE "NAME" = %s', db)[0]
    assert host_path(db_loc).is_dir()
    (tbl_id, sd_id, tbl_type) = q(pg, 'SELECT "TBL_ID", "SD_ID", "TBL_TYPE" FROM "TBLS" WHERE "DB_ID" = %s AND "TBL_NAME" = %s', db_id, "p")[0]
    assert tbl_type == "EXTERNAL_TABLE"
    (cd_id, loc, fmt) = q(pg, 'SELECT "CD_ID", "LOCATION", "INPUT_FORMAT" FROM "SDS" WHERE "SD_ID" = %s', sd_id)[0]
    assert loc.endswith(f"/{db}.db/p") and fmt.endswith("OrcInputFormat")
    cols = q(pg, 'SELECT "COLUMN_NAME", "TYPE_NAME", "COMMENT" FROM "COLUMNS_V2" WHERE "CD_ID" = %s ORDER BY "INTEGER_IDX"', cd_id)
    assert cols == [("id", "int", None), ("v", "string", "value")]                                  # 파티션 열은 여기 없고
    assert q(pg, 'SELECT "PKEY_NAME", "PKEY_TYPE" FROM "PARTITION_KEYS" WHERE "TBL_ID" = %s', tbl_id) == [("dt", "string")]   # 여기 있다
    parts = q(pg, 'SELECT "PART_NAME" FROM "PARTITIONS" WHERE "TBL_ID" = %s ORDER BY 1', tbl_id)
    assert parts == [("dt=2024-01-01",), ("dt=2024-01-02",)]
    assert dict(q(pg, 'SELECT "PARAM_KEY", "PARAM_VALUE" FROM "TABLE_PARAMS" WHERE "TBL_ID" = %s', tbl_id))["note"] == "hello"
    assert q(pg, '''SELECT pp."PARAM_VALUE" FROM "PARTITION_PARAMS" pp JOIN "PARTITIONS" p ON p."PART_ID" = pp."PART_ID"
                    WHERE p."TBL_ID" = %s AND pp."PARAM_KEY" = 'numRows' ORDER BY p."PART_NAME"''', tbl_id) == [("1",), ("1",)]
    assert q(pg, 'SELECT "SCHEMA_VERSION" FROM "VERSION"')[0][0].startswith("4.")
    assert q(pg, 'SELECT count(*) FROM "TXNS"')[0][0] >= 0                                           # ACID 트랜잭션 테이블도 같은 DB 에


def test_column_stats_live_in_tab_col_stats(pg, conn, db):
    run(conn, "CREATE TABLE s (id INT, v STRING)")
    run(conn, "INSERT INTO s VALUES (1, 'a'), (2, 'b'), (3, NULL)")
    rows = q(pg, '''SELECT c."COLUMN_NAME", c."LONG_LOW_VALUE", c."LONG_HIGH_VALUE", c."NUM_NULLS", c."NUM_DISTINCTS"
                    FROM "TAB_COL_STATS" c JOIN "TBLS" t ON t."TBL_ID" = c."TBL_ID" JOIN "DBS" d ON d."DB_ID" = t."DB_ID"
                    WHERE d."NAME" = %s AND t."TBL_NAME" = %s ORDER BY 1''', db, "s")                      # Hive 4 스키마는 TBL_ID 로 잇는다 (DB_NAME/TABLE_NAME 열 없음)
    assert rows[0] == ("id", 1, 3, 0, 3) and rows[1][0] == "v" and rows[1][3] == 1


def test_metastore_and_files_can_disagree(conn, db, staging):
    """메타스토어는 파일을 모른다: 파일을 지워도 파티션은 남고, 디렉터리를 바꿔도 파일은 안 움직인다."""
    info = describe_formatted(conn, "p")
    part_dir = host_path(info["Location:"]) / "dt=2024-01-02"
    for f in part_dir.iterdir():
        f.unlink()
    assert ("dt=2024-01-02",) in run(conn, "SHOW PARTITIONS p")
    assert run(conn, "SELECT count(*) FROM p WHERE dt = '2024-01-02'") == [(0,)]                 # 에러 없이 0행
    part_dir.rmdir()
    assert ("dt=2024-01-02",) in run(conn, "SHOW PARTITIONS p")                                   # 디렉터리가 없어도 파티션은 남지만
    with pytest.raises(ImpalaError, match="does not exist"):
        run(conn, "SELECT count(*) FROM p WHERE dt = '2024-01-02'")                                # 읽기는 FileNotFoundException 으로 실패한다
    run(conn, "MSCK REPAIR TABLE p DROP PARTITIONS")                                               # 파일 기준으로 메타스토어를 맞춘다
    assert run(conn, "SHOW PARTITIONS p") == [("dt=2024-01-01",)]

    new_loc = hs2_data_path(f"custom/{db}/moved")
    run(conn, f"ALTER TABLE p SET LOCATION '{new_loc}'")
    assert describe_formatted(conn, "p")["Location:"] == "file:" + new_loc
    assert not host_path(new_loc).exists() or not any(host_path(new_loc).iterdir())               # 파일은 안 옮겨졌고
    assert run(conn, "SELECT count(*) FROM p") == [(1,)]                                           # 기존 파티션은 자기 위치를 따로 기억해 그대로 읽힌다
    assert describe_formatted(conn, "p", partition="dt='2024-01-01'")["Location:"] == info["Location:"] + "/dt=2024-01-01"
    run(conn, "INSERT INTO p PARTITION (dt = '2024-02-01') VALUES (3, 'c')")
    assert (host_path(new_loc) / "dt=2024-02-01").is_dir()                                         # 새 파티션만 새 위치


def test_rename_table_updates_metastore_and_moves_translated_dir(conn, pg, db):
    run(conn, "CREATE TABLE r (id INT)")
    run(conn, "INSERT INTO r VALUES (1)")
    old = host_path(describe_formatted(conn, "r")["Location:"])
    run(conn, "ALTER TABLE r RENAME TO r2")
    assert not old.exists() and host_path(describe_formatted(conn, "r2")["Location:"]).is_dir()
    assert q(pg, 'SELECT count(*) FROM "TBLS" t JOIN "DBS" d ON d."DB_ID" = t."DB_ID" WHERE d."NAME" = %s AND t."TBL_NAME" = %s', db, "r") == [(0,)]


def test_hs2_cannot_work_when_hms_is_wrong(conn):
    with pytest.raises(ImpalaError, match="(?i)table not found|SemanticException"):
        run(conn, "SELECT * FROM nope")
    assert run(conn, "SET hive.metastore.uris")[0][0].startswith("hive.metastore.uris=thrift://")  # HS2 는 자기 메타데이터가 없다; 전부 HMS 에 묻는다
