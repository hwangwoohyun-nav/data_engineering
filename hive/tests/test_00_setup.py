"""notes/00-setup.md 의 증거. HiveServer2 / Metastore / PostgreSQL 세 프로세스가 각자 무엇을 하는지, 클라이언트가 어디에 붙는지."""
import urllib.request

import psycopg
import pytest
from impala import dbapi
from pymetastore.metastore import HMS
from thrift.transport.TTransport import TTransportException

from conftest import HMS_PORT, HOST, PG_DSN_TEMPLATE, PORT, WEBUI_PORT, describe_formatted, host_path, port_open, run


def test_server_version_is_pinned(hive):
    (version,) = run(hive, "SELECT version()")[0]
    assert version.startswith("4.2.1 "), version      # "4.2.1 r<git sha>"


def test_three_processes_listen_on_their_ports(hive):
    assert port_open(PORT)                              # HiveServer2 Thrift (클라이언트가 SQL 을 보내는 곳)
    assert port_open(HMS_PORT)                          # Metastore Thrift (HS2 와 다른 엔진이 메타데이터를 묻는 곳)
    with urllib.request.urlopen(f"http://{HOST}:{WEBUI_PORT}/", timeout=5) as r:
        assert r.status == 200                          # HiveServer2 Web UI


def test_execution_engine_is_tez_in_local_mode(hive):
    """SET <key> 는 'key=value' 한 행을 돌려준다. 이미지 설정대로 Tez 를 HS2 프로세스 안에서(local mode) 돌린다."""
    assert run(hive, "SET hive.execution.engine") == [("hive.execution.engine=tez",)]
    assert run(hive, "SET tez.local.mode") == [("tez.local.mode=true",)]
    assert run(hive, "SET mapreduce.framework.name") == [("mapreduce.framework.name=local",)]


def test_hs2_talks_to_remote_metastore(hive):
    (uris,) = run(hive, "SET hive.metastore.uris")[0]
    assert uris.startswith("hive.metastore.uris=thrift://") and uris.endswith(":9083")


def test_warehouse_is_local_filesystem(hive):
    (wh,) = run(hive, "SET hive.metastore.warehouse.dir")[0]
    wh = wh.split("=", 1)[1]
    assert "hdfs://" not in wh and wh.endswith("/data/warehouse"), wh
    assert host_path(wh).is_dir()


def test_database_is_a_directory_in_the_warehouse(hive, db):
    rows = run(hive, f"DESCRIBE DATABASE {db}")
    name, comment, location = rows[0][:3]
    assert name == db
    assert location.endswith(f"/data/warehouse/{db}.db")
    assert host_path(location).is_dir()                 # CREATE DATABASE 가 <이름>.db 디렉터리를 만든다 (파일 없음)
    assert list(host_path(location).iterdir()) == []


def test_metastore_thrift_api_directly(db):
    """HS2 를 거치지 않고 HMS Thrift 에 직접 묻는다. Spark/Trino/pyiceberg 가 하는 일이 이것이다."""
    with HMS.create(HOST, HMS_PORT) as hms:
        dbs = hms.list_databases()
        assert "default" in dbs and db in dbs
        d = hms.get_database(db)
        assert d.name == db and d.location.endswith(f"{db}.db")


def test_metastore_backend_is_postgres(env, db):
    """HMS 는 메타데이터를 관계형 DB 에 둔다. schematool 이 만든 테이블(DBS, TBLS, ...)과 VERSION 을 본다."""
    with psycopg.connect(PG_DSN_TEMPLATE.format(password=env["LEARN_PG_PASSWORD"])) as pg:
        tables = {r[0] for r in pg.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'")}
        assert {"DBS", "TBLS", "SDS", "COLUMNS_V2", "PARTITIONS", "VERSION"} <= tables
        (schema_version,) = pg.execute('SELECT "SCHEMA_VERSION" FROM "VERSION"').fetchone()
        assert schema_version.startswith("4.")
        (db_location,) = pg.execute('SELECT "DB_LOCATION_URI" FROM "DBS" WHERE "NAME" = %s', (db,)).fetchone()
        assert db_location.endswith(f"{db}.db")


def test_auth_none_trusts_any_user_but_rejects_empty_password():
    """인증 NONE: 클라이언트가 보낸 사용자 이름을 그대로 믿는다. 그래도 SASL PLAIN 은 빈 비밀번호를 거부한다."""
    with pytest.raises(TTransportException, match="Error validating the login"):
        dbapi.connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="learn", password="")
    c = dbapi.connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="someone-else", password="whatever")
    assert run(c, "SELECT logged_in_user()") == [("someone-else",)]
    c.close()


def test_logged_in_user_vs_current_user(hive):
    """logged_in_user() 는 세션 사용자, current_user() 는 authenticator 가 정한 사용자 = doAs=false 면 HS2 프로세스 사용자.
    파일도 그 프로세스 사용자 소유로 만들어진다."""
    (logged_in,) = run(hive, "SELECT logged_in_user()")[0]
    (current,) = run(hive, "SELECT current_user()")[0]
    assert logged_in == "learn"
    assert current != "learn"                           # docker 모드면 hive, 로컬 모드면 스크립트를 실행한 OS 사용자


def test_select_without_table_does_not_need_tez(hive):
    """상수만 있는 SELECT 와 간단한 SELECT 는 fetch task 로 바로 답한다 (08장에서 자세히)."""
    assert run(hive, "SELECT 1 + 1, 'a' || 'b'") == [(2, "ab")]


def test_create_table_puts_files_under_database_dir(conn, db):
    run(conn, "CREATE TABLE t0 (id INT, name STRING)")
    run(conn, "INSERT INTO t0 VALUES (1, 'a'), (2, 'b')")   # 이 INSERT 가 Tez DAG 로 실행된다
    assert run(conn, "SELECT * FROM t0 ORDER BY id") == [(1, "a"), (2, "b")]
    info = describe_formatted(conn, "t0")
    assert info["Location:"].endswith(f"/data/warehouse/{db}.db/t0")
    files = [p for p in host_path(info["Location:"]).iterdir() if p.is_file()]
    assert len(files) >= 1
