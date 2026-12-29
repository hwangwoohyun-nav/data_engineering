"""notes/02-ingestion-workflow.md 의 증거: 워크플로 구조, PostgreSQL 메타데이터 적재 내용, 필터, 재실행 멱등, 원천 변경 반영, 실패."""
import subprocess
import sys

import pytest
import yaml

from conftest import (OMError, ROOT, ingest_shop, metadata_workflow_config, postgres_service_connection, run_workflow,
                      unique, workflow_summary)


@pytest.fixture(scope="module")
def svc_name(api, registry, source_conn):
    name = unique("ing")
    yield name
    try:
        registry.add("/services/databaseServices", api.get(f"/services/databaseServices/name/{name}"))
    except OMError:
        pass


def test_workflow_structure_and_status(svc_name, ingestion_token, api):
    from metadata.workflow.metadata import MetadataWorkflow

    config = metadata_workflow_config(svc_name, ingestion_token, {
        "schemaFilterPattern": {"excludes": ["^scratch$", "^public$", "^pg_.*", "^information_schema$"]},
        "tableFilterPattern": {"excludes": ["^tmp_.*"]}})
    # YAML 의 네 부분: source(type/serviceName/serviceConnection/sourceConfig), (processor), sink, workflowConfig
    assert set(config) == {"source", "sink", "workflowConfig"}
    assert config["source"]["sourceConfig"]["config"]["type"] == "DatabaseMetadata"
    wf = run_workflow(MetadataWorkflow, config)
    assert wf.result_status().name == "SUCCESS"
    assert [type(s).__name__ for s in wf.steps] == ["MetadataRestSink"]  # source 는 wf.source, 나머지 단계가 steps
    s = workflow_summary(wf)
    # source 가 만든 Create*Request 들이 records, 필터에 걸린 것은 filtered 에 이유와 함께
    assert s["Postgres"]["failures"] == 0 and s["OpenMetadata"]["failures"] == 0
    status = wf.source.get_status()
    assert f"CreateDatabaseServiceRequest [{svc_name}]" in status.records
    assert "CreateTableRequest [orders]" in status.records and "CreateTableRequest [v_order_totals]" in status.records
    filtered = {k: v for d in status.filtered for k, v in d.items()}
    assert filtered[f"{svc_name}.shop.scratch"] == "Schema Filtered Out"
    assert filtered[f"{svc_name}.shop.sales.tmp_backup_orders"] == "Table Filtered Out"
    # 서비스/DB/스키마가 생겼고 연결 설정은 서비스에 저장된다 (admin 에게는 비밀번호가 마스킹, bot 에게는 원문)
    svc = api.get(f"/services/databaseServices/name/{svc_name}")
    assert svc["serviceType"] == "Postgres" and svc["connection"]["config"]["authType"]["password"] == "*********"
    assert sorted(s["name"] for s in api.get("/databaseSchemas", database=f"{svc_name}.shop")["data"]) == ["inventory", "sales"]


def test_what_postgres_connector_extracts(svc_name, api):
    sales = {t["name"]: t for t in api.get("/tables", databaseSchema=f"{svc_name}.shop.sales",
                                            fields="tableConstraints")["data"]}
    assert set(sales) == {"customers", "orders", "order_items", "v_order_totals"}  # tmp_backup_orders 는 필터
    # 테이블/열 주석 → description
    assert sales["orders"]["description"] == "주문 헤더"
    cols = {c["name"]: c for c in sales["customers"]["columns"]}
    assert cols["email"]["description"] == "로그인 이메일"
    # 타입과 열 단위 제약
    assert cols["customer_id"]["dataType"] == "INT" and cols["customer_id"]["constraint"] == "PRIMARY_KEY"
    assert cols["email"]["dataType"] == "TEXT" and cols["email"]["constraint"] == "NOT_NULL_UNIQUE"
    assert cols["phone"]["constraint"] == "NULL" and cols["country"]["dataType"] == "CHAR" and cols["country"]["dataLength"] == 2
    assert cols["signed_up_at"]["dataType"] == "TIMESTAMP"
    price = next(c for c in api.get(f"/tables/name/{svc_name}.shop.inventory.products")["columns"] if c["name"] == "unit_price")
    assert (price["dataType"], price["precision"], price["scale"]) == ("NUMERIC", 10, 2)
    # 복합 PK 와 FK 는 tableConstraints (참조 열은 FQN, 관계 종류 추정)
    cons = {c["constraintType"]: c for c in sales["order_items"]["tableConstraints"] if c["constraintType"] == "PRIMARY_KEY"}
    assert sorted(cons["PRIMARY_KEY"]["columns"]) == ["line_no", "order_id"]
    fks = [c for c in sales["order_items"]["tableConstraints"] if c["constraintType"] == "FOREIGN_KEY"]
    assert {(f["columns"][0], f["referredColumns"][0], f["relationshipType"]) for f in fks} == {
        ("order_id", f"{svc_name}.shop.sales.orders.order_id", "MANY_TO_ONE"),
        ("product_id", f"{svc_name}.shop.inventory.products.product_id", "MANY_TO_ONE")}
    stock = api.get(f"/tables/name/{svc_name}.shop.inventory.stock", fields="tableConstraints")
    assert stock["tableConstraints"][0]["relationshipType"] == "ONE_TO_ONE"  # PK 이면서 FK 인 열
    # 뷰: tableType=View, 정의는 schemaDefinition (fields 로 요청해야 온다)
    view = sales["v_order_totals"]
    assert view["tableType"] == "View" and sales["orders"]["tableType"] == "Regular"
    assert "schemaDefinition" not in view
    definition = api.get(f"/tables/name/{svc_name}.shop.sales.v_order_totals", fields="schemaDefinition")["schemaDefinition"]
    # PostgreSQL 이 정규화해 돌려준 정의(pg_get_viewdef) 앞에 "create view ... as" 를 붙인 것
    assert definition.startswith("create view sales.v_order_totals as") and "JOIN sales.order_items i" in definition


def test_rerun_is_idempotent(svc_name, ingestion_token, api):
    before = {t["name"]: t["version"] for t in api.get("/tables", databaseSchema=f"{svc_name}.shop.sales")["data"]}
    wf = ingest_shop(svc_name, ingestion_token)
    assert workflow_summary(wf)["OpenMetadata"]["failures"] == 0
    after = {t["name"]: t["version"] for t in api.get("/tables", databaseSchema=f"{svc_name}.shop.sales")["data"]}
    assert after == before  # 같은 내용의 PUT 은 버전을 올리지 않는다
    assert api.get(f"/services/databaseServices/name/{svc_name}")["version"] == 0.1


def test_source_changes_are_reflected(svc_name, ingestion_token, api, source_conn):
    fqn = f"{svc_name}.shop.sales.orders"
    v0 = api.get(f"/tables/name/{fqn}")["version"]
    source_conn.execute("ALTER TABLE sales.orders ADD COLUMN note text")
    source_conn.execute("CREATE TABLE sales.gone (id int)")
    try:
        ingest_shop(svc_name, ingestion_token)
        t = api.get(f"/tables/name/{fqn}")
        assert [c["name"] for c in t["columns"]][-1] == "note" and t["version"] > v0
        assert t["changeDescription"]["fieldsAdded"][0]["name"] == "columns"
        assert api.get(f"/tables/name/{svc_name}.shop.sales.gone")["deleted"] is False
    finally:
        source_conn.execute("ALTER TABLE sales.orders DROP COLUMN note")
        source_conn.execute("DROP TABLE sales.gone")
    ingest_shop(svc_name, ingestion_token)
    t = api.get(f"/tables/name/{fqn}")
    assert [c["name"] for c in t["columns"]] == ["order_id", "customer_id", "status", "ordered_at"]
    assert t["version"] >= 1.0  # 열 삭제는 major
    # 원천에서 사라진 테이블은 markDeletedTables(기본 true) 로 soft delete 된다
    gone = api.get(f"/tables/name/{svc_name}.shop.sales.gone", include="deleted")
    assert gone["deleted"] is True


def test_mark_deleted_tables_false_keeps_stale_tables(svc_name, ingestion_token, api, source_conn):
    fqn = f"{svc_name}.shop.sales.gone2"
    source_conn.execute("CREATE TABLE sales.gone2 (id int)")
    ingest_shop(svc_name, ingestion_token)
    source_conn.execute("DROP TABLE sales.gone2")
    ingest_shop(svc_name, ingestion_token, {"markDeletedTables": False})
    assert api.get(f"/tables/name/{fqn}")["deleted"] is False  # 남아 있다
    ingest_shop(svc_name, ingestion_token)
    assert api.get(f"/tables/name/{fqn}", include="deleted")["deleted"] is True


def test_include_views_false_marks_existing_view_deleted(svc_name, ingestion_token, api):
    fqn = f"{svc_name}.shop.sales.v_order_totals"
    ingest_shop(svc_name, ingestion_token, {"includeViews": False})
    # 이번 실행에서 안 보인 것은 "원천에서 사라진 것" 과 같이 취급된다
    assert api.get(f"/tables/name/{fqn}", include="deleted")["deleted"] is True
    ingest_shop(svc_name, ingestion_token)
    assert api.get(f"/tables/name/{fqn}")["deleted"] is False  # 다시 보이면 restore


def test_filter_includes_pattern(ingestion_token, api, registry):
    name = unique("filt")
    wf = ingest_shop(name, ingestion_token, {"schemaFilterPattern": {"includes": ["^sales$"]},
                                             "tableFilterPattern": {"includes": [".*order.*"]}})
    registry.add("/services/databaseServices", api.get(f"/services/databaseServices/name/{name}"))
    assert [s["name"] for s in api.get("/databaseSchemas", database=f"{name}.shop")["data"]] == ["sales"]
    assert sorted(t["name"] for t in api.get("/tables", databaseSchema=f"{name}.shop.sales")["data"]) == [
        "order_items", "orders", "tmp_backup_orders", "v_order_totals"]
    filtered = {k for d in wf.source.get_status().filtered for k in d}
    assert f"{name}.shop.sales.customers" in filtered and f"{name}.shop.inventory" in filtered


def test_bad_credentials_fail_at_test_connection(ingestion_token, api):
    from metadata.ingestion.connections.test_connections import SourceConnectionException

    name = unique("bad")
    with pytest.raises(SourceConnectionException, match="test connection step: CheckAccess"):
        ingest_shop(name, ingestion_token,
                    service_connection={**postgres_service_connection(), "authType": {"password": "wrong"}})
    # 서비스조차 만들어지지 않는다 (워크플로가 source 를 열기 전에 연결을 검증한다)
    with pytest.raises(OMError) as e:
        api.get(f"/services/databaseServices/name/{name}")
    assert e.value.status == 404


def test_metadata_cli_runs_same_yaml(ingestion_token, api, registry, tmp_path):
    name = unique("cli")
    cfg = metadata_workflow_config(name, ingestion_token, {"schemaFilterPattern": {"includes": ["^inventory$"]}})
    path = tmp_path / "ingest.yaml"
    path.write_text(yaml.safe_dump(cfg))
    r = subprocess.run([sys.executable, "-m", "metadata", "ingest", "-c", str(path)], capture_output=True, text=True,
                       cwd=ROOT, timeout=300)
    assert r.returncode == 0, r.stderr[-2000:]
    registry.add("/services/databaseServices", api.get(f"/services/databaseServices/name/{name}"))
    assert sorted(t["name"] for t in api.get("/tables", databaseSchema=f"{name}.shop.inventory")["data"]) == ["products", "stock"]
