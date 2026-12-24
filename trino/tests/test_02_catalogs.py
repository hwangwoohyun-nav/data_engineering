"""notes/02-catalogs.md 의 증거. catalog.schema.table 세 단 이름, 커넥터마다 다른 지원 범위, 동적 카탈로그."""
import pytest
import trino.exceptions

from conftest import HERE, connect, run, unique


def test_three_part_names_and_use(conn):
    assert run(conn, "SELECT count(*) FROM tpch.tiny.nation")[0][0] == 25
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(conn, "SELECT count(*) FROM nation")                       # 연결에 catalog/schema 가 없으면 못 찾는다
    assert e.value.error_name == "MISSING_SCHEMA_NAME"                 # 카탈로그가 아니라 스키마가 없다고 한다
    run(conn, "USE tpch.tiny")                                           # 서버가 보낸 X-Trino-Set-Catalog/Schema 를 클라이언트가 기억한다
    assert (conn._client_session.catalog, conn._client_session.schema) == ("tpch", "tiny")   # 연결 객체의 세션에 반영
    assert run(conn, "SELECT count(*) FROM nation")[0][0] == 25
    c2 = connect(catalog="tpch", schema="sf1")                           # 연결 때 기본값을 줄 수도 있다
    assert run(c2, "SELECT count(*) FROM nation")[0][0] == 25 and run(c2, "SELECT count(*) FROM orders")[0][0] == 1_500_000


def test_metadata_is_per_catalog(conn):
    schemas = {r[0] for r in run(conn, "SHOW SCHEMAS FROM tpch")}
    assert {"tiny", "sf1", "sf100", "information_schema"} <= schemas
    assert {r[0] for r in run(conn, "SHOW TABLES FROM tpch.tiny")} == {
        "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"}
    # information_schema 는 카탈로그마다 하나씩 있고 그 카탈로그만 안다
    assert run(conn, "SELECT count(*) FROM tpch.information_schema.tables WHERE table_schema = 'tiny'")[0][0] == 8
    assert run(conn, "SELECT count(*) FROM memory.information_schema.tables WHERE table_schema = 'tiny'")[0][0] == 0
    # 전체 카탈로그 목록은 system 카탈로그에
    cats = {r[0]: r[2] for r in run(conn, "SELECT catalog_name, connector_id, connector_name FROM system.metadata.catalogs")}
    assert cats["postgres"] == "postgresql" and cats["delta"] == "delta_lake" and cats["tpch"] == "tpch"
    assert run(conn, "SHOW CREATE TABLE tpch.tiny.region")[0][0].startswith("CREATE TABLE tpch.tiny.region (\n   regionkey bigint")


def test_connectors_differ_in_what_they_support(conn):
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(conn, "CREATE TABLE tpch.tiny.t (x int)")                   # tpch 는 읽기 전용 생성기
    assert e.value.error_name == "NOT_SUPPORTED" and "does not support creating tables" in e.value.message
    schema = unique("s")
    run(conn, f"CREATE SCHEMA memory.{schema}")
    try:
        run(conn, f"CREATE TABLE memory.{schema}.t AS SELECT * FROM tpch.tiny.nation")
        assert run(conn, f"SELECT count(*) FROM memory.{schema}.t")[0][0] == 25
        run(conn, f"INSERT INTO memory.{schema}.t SELECT * FROM tpch.tiny.nation")
        assert run(conn, f"SELECT count(*) FROM memory.{schema}.t")[0][0] == 50
        with pytest.raises(trino.exceptions.TrinoUserError) as e:
            run(conn, f"DELETE FROM memory.{schema}.t WHERE nationkey = 1")
        assert e.value.error_name == "NOT_SUPPORTED"                      # memory 커넥터는 행 단위 DELETE/UPDATE 가 없다
        with pytest.raises(trino.exceptions.TrinoUserError):
            run(conn, f"UPDATE memory.{schema}.t SET name = 'x' WHERE nationkey = 1")
        with pytest.raises(trino.exceptions.TrinoUserError) as e:
            run(conn, f"DELETE FROM memory.{schema}.t")                  # 조건 없는 DELETE 도 "modifying table rows" 라 안 된다
        assert "does not support modifying table rows" in e.value.message
        run(conn, f"TRUNCATE TABLE memory.{schema}.t")                   # 통째로 비우는 건 TRUNCATE
        assert run(conn, f"SELECT count(*) FROM memory.{schema}.t")[0][0] == 0
    finally:
        run(conn, f"DROP SCHEMA memory.{schema} CASCADE")
    # 커넥터가 받는 테이블 속성 목록도 메타데이터로 조회된다
    props = {r[0] for r in run(conn, "SELECT property_name FROM system.metadata.table_properties WHERE catalog_name = 'iceberg'")}
    assert {"format", "partitioning", "location"} <= props
    assert run(conn, "SELECT count(*) FROM system.metadata.table_properties WHERE catalog_name = 'tpch'")[0][0] == 0


def test_create_catalog_without_restart(conn):
    """catalog.management=dynamic: CREATE CATALOG 가 즉시 모든 노드에 반영되고 etc/catalog 에 파일이 남는다."""
    name = unique("cat").replace("_", "")
    f = HERE / "etc" / "catalog" / f"{name}.properties"
    run(conn, f"CREATE CATALOG {name} USING tpch WITH (\"tpch.splits-per-node\" = '2')")
    try:
        assert name in {r[0] for r in run(conn, "SHOW CATALOGS")}
        assert f.exists() and "connector.name=tpch" in f.read_text() and "tpch.splits-per-node=2" in f.read_text()
        cur = conn.cursor()
        cur.execute(f"SELECT count(*) FROM {name}.tiny.orders")           # worker 가 새 카탈로그를 알아야 실행된다
        assert cur.fetchall() == [[15000]]
        qid = cur.stats["queryId"]
        splits = run(conn, f"SELECT splits FROM system.runtime.tasks WHERE query_id = '{qid}' AND stage_id = '{qid}.1'")[0][0]
        assert splits == 2                                                 # WITH 로 준 커넥터 속성이 먹었다
        with pytest.raises(trino.exceptions.TrinoUserError) as e:
            run(conn, f"CREATE CATALOG {name} USING memory")
        assert e.value.error_name == "ALREADY_EXISTS"
    finally:
        run(conn, f"DROP CATALOG {name}")
    assert name not in {r[0] for r in run(conn, "SHOW CATALOGS")} and not f.exists()
    with pytest.raises(trino.exceptions.TrinoQueryError) as e:          # 사용자 오류가 아니라 내부 오류로 분류된다
        run(conn, "CREATE CATALOG bad USING no_such_connector")
    assert e.value.error_name == "GENERIC_INTERNAL_ERROR" and "No factory for connector 'no_such_connector'" in e.value.message
    assert "lakehouse" in e.value.message and "duckdb" in e.value.message   # 이미지에 들어 있는 플러그인 목록이 같이 나온다
