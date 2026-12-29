"""notes/13-dbt.md 의 증거: dbt 주제 프로젝트의 manifest/catalog/run_results 를 dbtConfigSource local 로 적재 → dataModel, 설명/태그/소유자, 계보, 테스트."""
import json
import os
import shutil
import subprocess
import time
from datetime import datetime
from pathlib import Path

import pytest

from conftest import OMError, run_workflow, unique, workflow_config

DBT_TOPIC = Path(__file__).resolve().parents[2] / "dbt"
TYPEMAP = {"INTEGER": "INT", "BIGINT": "BIGINT", "DOUBLE": "DOUBLE", "VARCHAR": "VARCHAR", "TIMESTAMP": "TIMESTAMP", "DATE": "DATE", "BOOLEAN": "BOOLEAN",
           "HUGEINT": "BIGINT", "TIMESTAMP WITH TIME ZONE": "TIMESTAMPZ"}
MISSING_MODEL = "model.learn_dbt.jinja_context"  # 일부러 OpenMetadata 에 안 만드는 모델


@pytest.fixture(scope="module")
def artifacts(tmp_path_factory):
    """dbt 주제의 프로젝트를 임시 DuckDB/target 으로 build 해 manifest/catalog/run_results 를 만든다 (사용자의 learn.duckdb/target 은 건드리지 않는다)."""
    if not (DBT_TOPIC / "project" / "dbt_project.yml").exists():
        pytest.skip("dbt 주제의 프로젝트가 없다")
    work = tmp_path_factory.mktemp("dbt")
    env = {**os.environ, "LEARN_DBT_DB": str(work / "learn.duckdb"), "DBT_PROJECT_DIR": str(DBT_TOPIC / "project"), "DBT_PROFILES_DIR": str(DBT_TOPIC / "project"),
           "DBT_TARGET_PATH": str(work / "target"), "DBT_LOG_PATH": str(work / "logs")}
    uv = ["uv", "run", "--project", str(DBT_TOPIC)]
    subprocess.run([*uv, "python", "-c", f"""
import duckdb
con = duckdb.connect({str(work / 'learn.duckdb')!r})
con.execute("create schema if not exists raw")
con.execute("create table raw.events as select * from (values (1, 1, 'login', now() - interval 1 hour), (2, 2, 'click', now() - interval 1 hour)) t(event_id, user_id, event_type, loaded_at)")
con.execute("create table raw.customer_profiles as select * from (values (1, 'a', now())) t(customer_id, name, updated_at)")
"""], env=env, check=True, capture_output=True, text=True)
    build = subprocess.run([*uv, "dbt", "build", "--exclude", "resource_type:snapshot"], env=env, capture_output=True, text=True)  # ERROR 노드(flaky, unit test) 가 있어 exit 1
    target = work / "target"
    assert (target / "run_results.json").exists(), build.stdout[-2000:]
    run_results = (target / "run_results.json").read_text()
    # docs generate 는 run_results.json 을 덮어쓰고(which: generate), 06장 모델이 run_query 를 쓰므로 build 뒤에만 돈다
    subprocess.run([*uv, "dbt", "docs", "generate"], env=env, check=True, capture_output=True, text=True)
    (target / "run_results.json").write_text(run_results)
    return {"manifest": json.load(open(target / "manifest.json")), "catalog": json.load(open(target / "catalog.json")),
            "run_results": json.load(open(target / "run_results.json")), "target": target, "build_stdout": build.stdout}


def make_tables(api, registry, artifacts, skip=()):
    """catalog 의 노드(모델/seed/source) 를 Postgres 타입 서비스 아래 learn.<schema>.<name> 테이블로 만든다 (dbt 소스는 테이블을 만들지 않고 찾기만 한다)."""
    svc = registry.add("/services/databaseServices", api.put("/services/databaseServices", {"name": unique("dbt"), "serviceType": "Postgres", "connection": {"config": {
        "type": "Postgres", "username": "learn", "authType": {"password": "learn"}, "hostPort": "duckdb-does-not-exist:5432", "database": "learn"}}}))
    db = api.put("/databases", {"name": "learn", "service": svc["fullyQualifiedName"]})
    schemas = {}
    for key, node in list(artifacts["catalog"]["nodes"].items()) + list(artifacts["catalog"]["sources"].items()):
        md = node["metadata"]
        if key in skip or not node["columns"]:
            continue
        if md["schema"] not in schemas:
            schemas[md["schema"]] = api.put("/databaseSchemas", {"name": md["schema"], "database": db["fullyQualifiedName"]})
        cols = [{"name": cn, "dataType": TYPEMAP.get(cv["type"].upper(), "STRING"), "dataTypeDisplay": cv["type"], **({"dataLength": 255} if cv["type"].upper() == "VARCHAR" else {})}
                for cn, cv in node["columns"].items()]
        api.put("/tables", {"name": md["name"], "databaseSchema": schemas[md["schema"]]["fullyQualifiedName"], "columns": cols})
    return svc


def run_dbt(service, target, token, **opts):
    from metadata.workflow.metadata import MetadataWorkflow

    cfg = {"source": {"type": "dbt", "serviceName": service["name"], "sourceConfig": {"config": {
        "type": "DBT", "dbtConfigSource": {"dbtConfigType": "local", "dbtManifestFilePath": f"{target}/manifest.json", "dbtCatalogFilePath": f"{target}/catalog.json",
                                           "dbtRunResultsFilePath": f"{target}/run_results.json"}, **opts}}},
        "sink": {"type": "metadata-rest", "config": {}}, "workflowConfig": workflow_config(token)}
    return run_workflow(MetadataWorkflow, cfg, raise_on_failure=False)


@pytest.fixture(scope="module")
def analytics_team(api):
    team = api.post("/teams", {"name": "analytics", "teamType": "Group"})  # 모델 meta.owner: analytics 와 이름이 같아야 한다
    yield team
    api.delete(f"/teams/{team['id']}", hardDelete="true")


@pytest.fixture(scope="module")
def exposure_dashboard(api, registry):
    svc = registry.add("/services/dashboardServices", api.put("/services/dashboardServices", {"name": unique("dash"), "serviceType": "CustomDashboard",
                                                                                                 "connection": {"config": {"type": "CustomDashboard", "sourcePythonClass": "learn.Source"}}}))
    return api.put("/dashboards", {"name": "weekly_revenue", "service": svc["fullyQualifiedName"]})


@pytest.fixture(scope="module")
def ingested(api, registry, artifacts, ingestion_token, analytics_team, exposure_dashboard, tmp_path_factory):
    target = tmp_path_factory.mktemp("target")
    for f in ("manifest.json", "catalog.json", "run_results.json"):
        shutil.copy(artifacts["target"] / f, target / f)
    manifest = json.load(open(target / "manifest.json"))
    manifest["exposures"]["exposure.learn_dbt.weekly_revenue_dashboard"]["meta"] = {"open_metadata_fqn": exposure_dashboard["fullyQualifiedName"]}  # exposure 는 이 meta 로만 OM 엔티티와 이어진다
    json.dump(manifest, open(target / "manifest.json", "w"))
    service = make_tables(api, registry, artifacts, skip=(MISSING_MODEL,))
    wf = run_dbt(service, target, ingestion_token, dbtUpdateDescriptions=True, dbtUpdateOwners=True, includeTags=True)
    return {"service": service, "target": target, "status": wf.source.get_status(), "prefix": f"{service['name']}.learn"}


def test_artifacts_and_matching(artifacts, ingested):
    manifest = artifacts["manifest"]
    assert manifest["metadata"]["adapter_type"] == "duckdb" and all(n["database"] == "learn" for n in manifest["nodes"].values() if n["resource_type"] == "model")
    assert "Done. PASS=" in artifacts["build_stdout"] and "ERROR=2" in artifacts["build_stdout"]  # 10장 flaky, 05장 unit test 는 원래 실패한다
    st = ingested["status"]
    assert len(st.failures) == 0 and len(st.records) > 80
    warnings = [str(w) for w in st.warnings]
    assert any(f"Unable to find the table '{ingested['prefix']}.main.jinja_context' in OpenMetadata" in w for w in warnings)  # 없는 테이블은 경고만
    assert any("Unable to find the node or columns in the catalog file for dbt node: model.learn_dbt.eph_paid_orders" in w for w in warnings)  # ephemeral
    assert any("no user or team was found with name data-eng" in w for w in warnings)  # meta.owner 이름의 사용자/팀이 없으면 경고


def test_data_model_descriptions_tags_owners(api, ingested, artifacts):
    pre = ingested["prefix"]
    orders = api.get(f"/tables/name/{pre}.main.orders", fields="dataModel,tags,owners,description")
    dm = orders["dataModel"]
    assert dm["modelType"] == "DBT" and dm["resourceType"] == "model" and dm["path"] == "models/04_tests/orders.sql"
    assert dm["rawSql"].startswith("{{ config(materialized='table') }}") and '"learn"."main"."raw_orders"' in dm["sql"]  # 원문 + 컴파일된 SQL
    assert dm["upstream"] == [f"{pre}.main.raw_orders"]
    assert dm["tags"] == [{"tagFQN": "dbtTags.core", "source": "Classification", "labelType": "Automated", "state": "Suggested"}]
    assert [t["tagFQN"] for t in orders["tags"]] == ["dbtTags.core"] and orders.get("description") is None  # manifest 의 description '' 는 안 쓴다
    assert {"core", "parse_time"} <= {t["name"] for t in api.get("/tags", parent="dbtTags", limit=50)["data"]}
    tier = api.get(f"/tables/name/{pre}.main.customer_tier", fields="dataModel,description")
    assert tier["description"] == artifacts["manifest"]["nodes"]["model.learn_dbt.customer_tier"]["description"] == tier["dataModel"]["description"]
    doc = api.get(f"/tables/name/{pre}.main.documented_orders", fields="owners,columns,dataModel")
    assert [(o["name"], o["type"]) for o in doc["owners"]] == [("analytics", "team")]  # meta.owner → 같은 이름의 팀
    assert {c["name"]: c.get("description") for c in doc["columns"]}["order_id"] == "주문 PK" and doc["dataModel"]["columns"][0]["name"] == "order_id"


def test_lineage_from_refs_sources_seeds_exposures(api, ingested, exposure_dashboard):
    pre = ingested["prefix"]

    def upstream(name):
        lin = api.get("/lineage/getLineage", fqn=f"{pre}.main.{name}", type="table", upstreamDepth=1, downstreamDepth=0)
        edges = [e for e in lin["upstreamEdges"].values() if e["toEntity"]["fullyQualifiedName"] == f"{pre}.main.{name}"]
        assert {e["source"] for e in edges} == {"DbtLineage"} and all(e.get("sqlQuery") for e in edges)
        return sorted(e["fromEntity"]["fullyQualifiedName"].removeprefix(pre + ".") for e in edges)

    assert upstream("orders") == ["main.raw_orders"]  # ref(seed)
    assert upstream("stg_events") == ["raw.events"]  # source()
    assert upstream("order_summary") == ["main.customers", "main.orders"]  # ref(model)
    assert upstream("paid_order_totals") == ["main.raw_orders"]  # ephemeral 은 건너뛰고 그 위로
    lin = api.get("/lineage/getLineage", fqn=exposure_dashboard["fullyQualifiedName"], type="dashboard", upstreamDepth=1, downstreamDepth=0)
    into = [e for e in lin["upstreamEdges"].values() if e["toEntity"]["fullyQualifiedName"] == exposure_dashboard["fullyQualifiedName"]]
    assert sorted(e["fromEntity"]["fullyQualifiedName"].removeprefix(pre + ".") for e in into) == ["main.documented_orders", "main.order_summary"]
    assert {e["source"] for e in into} == {"DbtLineage"}


def test_dbt_tests_become_test_cases(api, ingested, artifacts, ingestion_token):
    pre = ingested["prefix"]
    cases = {t["name"]: t for t in api.get("/dataQuality/testCases", limit=500, fields="testCaseResult,testSuite,parameterValues,testDefinition")["data"] if t["fullyQualifiedName"].startswith(pre)}
    assert len(cases) == 10 == len([n for n in artifacts["manifest"]["nodes"].values() if n["resource_type"] == "test"])
    acc = cases["accepted_values_orders_status__paid__refunded"]
    assert acc["entityLink"] == f"<#E::table::{pre}.main.orders::columns::status>" and acc["fullyQualifiedName"] == f"{pre}.main.orders.status.accepted_values_orders_status__paid__refunded"
    assert acc["parameterValues"] == [{"name": "accepted_values", "value": "paid,refunded"}] and acc["testSuite"]["name"] == f"{pre}.main.orders.testSuite"
    assert api.get(f"/dataQuality/testSuites/name/{pre}.main.orders.testSuite")["basic"] is True  # 09장의 basic suite 와 같다
    for name, entity_type in [("accepted_values", "COLUMN"), ("positive", "COLUMN"), ("assert_no_pending_orders_table", "TABLE")]:
        d = api.get(f"/dataQuality/testDefinitions/name/{name}")
        assert d["entityType"] == entity_type and d["testPlatforms"] == ["dbt"] and d["provider"] == "user"  # dbt 테스트 이름마다 정의가 생긴다
    assert cases["assert_no_pending_orders"]["entityLink"] == f"<#E::table::{pre}.main.orders>"  # singular test → 테이블 수준
    # run_results: warn 도 Failed, pass 는 Success. 결과 시각은 run_results 의 실행 시각
    assert acc["testCaseResult"]["testCaseStatus"] == "Failed" and acc["testCaseResult"]["result"] == "Got 1 result, configured to warn if >0" and acc["testCaseResult"]["incidentId"]
    assert cases["unique_orders_order_id"]["testCaseResult"]["testCaseStatus"] == "Success"
    rr = next(r for r in artifacts["run_results"]["results"] if r["unique_id"].startswith("test.learn_dbt.accepted_values_orders_status"))
    completed = next(t for t in rr["timing"] if t["name"] == "execute")["completed_at"]
    assert abs(acc["testCaseResult"]["timestamp"] - datetime.fromisoformat(completed.replace("Z", "+00:00")).timestamp() * 1000) < 1000
    results = lambda: api.get(f"/dataQuality/testCases/testCaseResults/{acc['fullyQualifiedName']}", startTs=0, endTs=int(time.time() * 1000) + 10**9)["data"]
    assert len(results()) == 1
    run_dbt(ingested["service"], ingested["target"], ingestion_token, dbtUpdateDescriptions=True, dbtUpdateOwners=True, includeTags=True)  # 같은 run_results 로 다시 → 결과가 늘지 않는다
    assert len(results()) == 1


def test_update_options(api, registry, artifacts, ingestion_token):
    service = make_tables(api, registry, artifacts)
    pre = f"{service['name']}.learn"
    tier = api.get(f"/tables/name/{pre}.main.customer_tier")
    api.patch(f"/tables/{tier['id']}", [{"op": "add", "path": "/description", "value": "사람이 쓴 설명"}])
    run_dbt(service, artifacts["target"], ingestion_token, dbtUpdateDescriptions=False, includeTags=False)
    tier = api.get(f"/tables/name/{pre}.main.customer_tier", fields="description,dataModel,tags")
    assert tier["description"] == "사람이 쓴 설명" and tier["dataModel"]["description"].startswith("paid 주문")  # False: 있는 설명은 안 덮는다, dataModel 엔 그대로
    assert api.get(f"/tables/name/{pre}.main.hello_upper", fields="description")["description"] == "hello 를 ref 해서 table 로 만든다."  # 비어 있던 설명은 False 여도 채운다
    orders = api.get(f"/tables/name/{pre}.main.orders", fields="tags,dataModel")
    assert orders["tags"] == [] and orders["dataModel"]["tags"] == []
    run_dbt(service, artifacts["target"], ingestion_token, dbtUpdateDescriptions=True, includeTags=True)
    assert api.get(f"/tables/name/{pre}.main.customer_tier", fields="description")["description"].startswith("paid 주문")  # True: 덮어쓴다
    assert [t["tagFQN"] for t in api.get(f"/tables/name/{pre}.main.orders", fields="tags")["tags"]] == ["dbtTags.core"]
