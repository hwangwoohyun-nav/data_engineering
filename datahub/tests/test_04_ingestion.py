"""notes/04-ingestion.md 의 증거: recipe/Pipeline, mysql 소스가 만드는 aspect, 프로파일링, 뷰 계보, REST 싱크 모드, stateful ingestion, 필터, CLI."""
import collections
import json
import os

import pymysql
import pytest

from conftest import GMS, MYSQL, ROOT, cli, search_urns, unique, wait_for
from datahub.ingestion.graph.filters import RemovedStatusFilter
from datahub.ingestion.run.pipeline import Pipeline
from datahub.metadata.schema_classes import DatasetPropertiesClass, StatusClass

HOST_PORT = f"{MYSQL['host']}:{MYSQL['port']}"


def mysql_source(database, **extra):
    cfg = {"host_port": HOST_PORT, "username": MYSQL["user"], "password": MYSQL["password"], "database": database,
           "include_views": True, **extra}
    return {"type": "mysql", "config": cfg}


def run_pipeline(recipe):
    p = Pipeline.create(recipe)
    p.run()
    p.raise_from_status()
    return p, p.source.get_report().as_obj()


def ds_urn(db, table):
    return f"urn:li:dataset:(urn:li:dataPlatform:mysql,{db}.{table},PROD)"


@pytest.fixture(scope="module")
def db(mysql_conn, graph):
    """실습용 스키마: customers ←FK─ orders, 뷰 v_big_orders. 끝나면 DB 와 DataHub 의 mysql 엔터티를 지운다."""
    name = unique("04")
    with mysql_conn.cursor() as cur:
        cur.execute(f"CREATE DATABASE {name}")
        cur.execute(f"CREATE TABLE {name}.customers (id INT PRIMARY KEY, email VARCHAR(100) COMMENT 'mail') COMMENT='customers table'")
        cur.execute(f"CREATE TABLE {name}.orders (id INT PRIMARY KEY, customer_id INT, amount DECIMAL(10,2), created_at DATETIME, "
                    f"CONSTRAINT fk_cust FOREIGN KEY (customer_id) REFERENCES {name}.customers(id)) COMMENT='orders table'")
        cur.execute(f"CREATE VIEW {name}.v_big_orders AS SELECT o.id, o.amount, c.email FROM {name}.orders o "
                    f"JOIN {name}.customers c ON o.customer_id = c.id WHERE o.amount > 100")
        cur.execute(f"INSERT INTO {name}.customers VALUES (1,'a@x.com'),(2,'b@x.com'),(3,NULL)")
        cur.execute(f"INSERT INTO {name}.orders VALUES (1,1,50,'2026-01-01'),(2,1,150,'2026-01-02'),(3,2,250,'2026-01-03')")
    yield name
    with mysql_conn.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {name}")
    for u in list(graph.get_urns_by_filter(platform="mysql", status=None)) + \
            list(graph.get_urns_by_filter(entity_types=["container", "query"], platform="mysql", status=None)):
        if name in u or u.startswith("urn:li:query:") or u.startswith("urn:li:container:"):
            graph.delete_entity(u, hard=True)


@pytest.fixture(scope="module")
def file_mcps(db, tmp_path_factory):
    out = tmp_path_factory.mktemp("04") / "mcps.json"
    p, rep = run_pipeline({"source": mysql_source(db, profiling={"enabled": True}),
                           "sink": {"type": "file", "config": {"filename": str(out)}}})
    assert rep["failures"] == [] and rep["warnings"] == []
    assert cli("check", "metadata-file", str(out)).returncode == 0   # 파일의 MCP 가 스키마에 맞는지
    return json.load(open(out)), rep, p


def test_file_sink_mcps_per_aspect(db, file_mcps):
    mcps, rep, p = file_mcps
    assert rep["events_produced"] == len(mcps) == p.sink.get_report().as_obj()["total_records_written"]
    assert rep["tables_scanned"] == 2 and rep["views_scanned"] == 1
    counts = collections.Counter((m["entityType"], m["aspectName"]) for m in mcps)
    assert counts[("container", "containerProperties")] == 1 and counts[("container", "subTypes")] == 1   # DB 가 컨테이너
    assert counts[("dataset", "schemaMetadata")] == 3 and counts[("dataset", "container")] == 3
    assert counts[("dataset", "datasetProfile")] == 2        # 뷰는 기본으로 프로파일하지 않는다
    assert counts[("dataset", "viewProperties")] == 1 and counts[("dataset", "upstreamLineage")] == 1
    assert counts[("query", "queryProperties")] == 1         # 뷰 정의가 query 엔터티로도 남는다
    assert {m["entityUrn"] for m in mcps if m["entityType"] == "dataset"} == {ds_urn(db, t) for t in ("customers", "orders", "v_big_orders")}
    sm = mcps[0]["systemMetadata"]
    assert sm["runId"].startswith("mysql-20") and sm["lastRunId"] == "no-run-id-provided"   # 소스가 runId 를 붙인다
    assert all(m["changeType"] == "UPSERT" for m in mcps)


def test_schema_metadata_keys_and_foreign_keys(db, file_mcps):
    mcps = file_mcps[0]
    sm = next(m for m in mcps if m["aspectName"] == "schemaMetadata" and m["entityUrn"] == ds_urn(db, "orders"))["aspect"]["json"]
    assert [(f["fieldPath"], f["nativeDataType"], f.get("isPartOfKey")) for f in sm["fields"]] == [
        ("id", "INTEGER", True), ("customer_id", "INTEGER", False), ("amount", "DECIMAL(10, 2)", False), ("created_at", "DATETIME", False)]
    assert sm["foreignKeys"] == [{"name": "fk_cust", "foreignDataset": ds_urn(db, "customers"),
                                  "foreignFields": [f"urn:li:schemaField:({ds_urn(db, 'customers')},id)"],
                                  "sourceFields": [f"urn:li:schemaField:({ds_urn(db, 'orders')},customer_id)"]}]
    assert "com.linkedin.schema.MySqlDDL" in sm["platformSchema"]
    props = next(m for m in mcps if m["aspectName"] == "datasetProperties" and m["entityUrn"] == ds_urn(db, "orders"))["aspect"]["json"]
    assert props["description"] == "orders table" and props["name"] == "orders"   # 테이블 COMMENT → 설명
    cust = next(m for m in mcps if m["aspectName"] == "schemaMetadata" and m["entityUrn"] == ds_urn(db, "customers"))["aspect"]["json"]
    assert [(f["fieldPath"], f.get("description")) for f in cust["fields"]] == [("id", None), ("email", "mail")]   # 열 COMMENT


def test_profiling(db, file_mcps):
    mcps = file_mcps[0]
    prof = next(m for m in mcps if m["aspectName"] == "datasetProfile" and m["entityUrn"] == ds_urn(db, "orders"))["aspect"]["json"]
    assert (prof["rowCount"], prof["columnCount"], prof["partitionSpec"]["type"]) == (3, 4, "FULL_TABLE")
    amount = next(f for f in prof["fieldProfiles"] if f["fieldPath"] == "amount")
    assert (amount["uniqueCount"], amount["nullCount"], amount["min"], amount["max"], amount["mean"]) == (3, 0, "50.0", "250.0", "150.0")
    assert amount["sampleValues"] == ["50.00", "150.00", "250.00"]
    cust = next(m for m in mcps if m["aspectName"] == "datasetProfile" and m["entityUrn"] == ds_urn(db, "customers"))["aspect"]["json"]
    assert next(f for f in cust["fieldProfiles"] if f["fieldPath"] == "email")["nullCount"] == 1


def test_view_lineage(db, file_mcps):
    mcps = file_mcps[0]
    view = ds_urn(db, "v_big_orders")
    vp = next(m for m in mcps if m["aspectName"] == "viewProperties")["aspect"]["json"]
    assert vp["materialized"] is False and vp["viewLanguage"] == "SQL" and "`orders` `o` join `customers` `c`" in vp["viewLogic"]
    ul = next(m for m in mcps if m["aspectName"] == "upstreamLineage")
    assert ul["entityUrn"] == view
    assert sorted(u["dataset"] for u in ul["aspect"]["json"]["upstreams"]) == sorted([ds_urn(db, "customers"), ds_urn(db, "orders")])
    fine = ul["aspect"]["json"]["fineGrainedLineages"]
    assert {f["downstreams"][0].split(",")[-1].rstrip(")") for f in fine} == {"id", "amount", "email"}   # 열 수준도 SQL 파서가 뽑는다
    assert next(m for m in mcps if m["aspectName"] == "subTypes" and m["entityUrn"] == view)["aspect"]["json"] == {"typeNames": ["View"]}


def test_rest_sink_default_is_async_batch(db, graph):
    orders = ds_urn(db, "orders")
    p, rep = run_pipeline({"source": mysql_source(db), "sink": {"type": "datahub-rest", "config": {"server": GMS}}})
    assert p.sink.config.mode.value == "ASYNC_BATCH"         # 기본: MCP 토픽으로 묶어 보내고 돌아온다
    assert p.sink.get_report().as_obj()["gms_version"] == "v1.9.1"
    props = wait_for(lambda: graph.get_aspect(orders, DatasetPropertiesClass), what="async batch persisted")
    assert props.description == "orders table"
    p, rep = run_pipeline({"source": mysql_source(db), "sink": {"type": "datahub-rest", "config": {"server": GMS, "mode": "SYNC"}}})
    assert p.sink.config.mode.value == "SYNC"
    run_id = graph.get_entity_raw(orders, ["datasetProperties"])["aspects"]["datasetProperties"]["systemMetadata"]["runId"]
    assert run_id == p.config.run_id and run_id.startswith("mysql-20")


def test_stateful_ingestion_soft_deletes_stale_entities(graph, mysql_conn):
    name = unique("04st")
    with mysql_conn.cursor() as cur:
        cur.execute(f"CREATE DATABASE {name}")
        for t in range(1, 9):
            cur.execute(f"CREATE TABLE {name}.t{t} (id INT PRIMARY KEY)")
    pipeline = unique("04pipe")
    sink = {"type": "datahub-rest", "config": {"server": GMS, "mode": "SYNC"}}
    stateful = {"enabled": True, "remove_stale_metadata": True}
    try:
        p, rep = run_pipeline({"pipeline_name": pipeline, "source": mysql_source(name, stateful_ingestion=stateful), "sink": sink})
        assert rep["tables_scanned"] == 8 and rep["soft_deleted_stale_entities"] == []
        # 체크포인트는 timeseries aspect 라 인덱스 refresh 뒤에 보인다. 다음 run 이 이걸 못 보면 stale 삭제가 조용히 건너뛰어진다
        cp = wait_for(lambda: graph.get_latest_pipeline_checkpoint(pipeline, "mysql"), what="checkpoint 1")
        assert cp.job_name == "mysql_stale_entity_removal" and len(cp.state.urns) == 9   # 컨테이너 1 + 테이블 8
        assert cp.run_id == p.config.run_id
        assert ds_urn(name, "t8") in cli("state", "inspect", "--pipeline-name", pipeline, "--platform", "mysql").stdout

        with mysql_conn.cursor() as cur:
            cur.execute(f"DROP TABLE {name}.t8")
        p, rep = run_pipeline({"pipeline_name": pipeline, "source": mysql_source(name, stateful_ingestion=stateful), "sink": sink})
        assert rep["soft_deleted_stale_entities"] == [ds_urn(name, "t8")]
        assert rep["entity_type_deletion_summary"]["dataset"] == {"previous_checkpoint_count": 8, "current_checkpoint_count": 7, "soft_deleted_count": 1}
        t8 = ds_urn(name, "t8")
        assert graph.get_aspect(t8, StatusClass).removed is True and graph.exists(t8) is True   # soft delete: 남아 있되 removed
        wait_for(lambda: t8 not in search_urns(graph, urn=t8), what="soft-deleted out of search")
        wait_for(lambda: t8 in list(graph.get_urns_by_filter(extraFilters=[{"field": "urn", "values": [t8], "condition": "EQUAL"}],
                                                             status=RemovedStatusFilter.ONLY_SOFT_DELETED)), what="soft-deleted filter")   # 인덱스 반영은 비동기
        wait_for(lambda: (c := graph.get_latest_pipeline_checkpoint(pipeline, "mysql")) and len(c.state.urns) == 8, what="checkpoint 2")

        # fail-safe: 변화 비율이 임계값을 넘으면 삭제도 상태 커밋도 하지 않는다 (0 으로 두면 어떤 변화도 막힌다)
        with mysql_conn.cursor() as cur:
            cur.execute(f"DROP TABLE {name}.t7")
        p = Pipeline.create({"pipeline_name": pipeline, "source": mysql_source(name, stateful_ingestion={**stateful, "fail_safe_threshold": 0}), "sink": sink})
        p.run()
        rep = p.source.get_report().as_obj()
        assert rep["soft_deleted_stale_entities"] == []
        assert any("exceeds fail_safe_threshold" in str(f) for f in rep["failures"])
        assert graph.get_aspect(ds_urn(name, "t7"), StatusClass).removed is False
    finally:
        with mysql_conn.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS {name}")
        for u in graph.get_urns_by_filter(platform="mysql", status=None):
            if name in u:
                graph.delete_entity(u, hard=True)
        for u in graph.get_urns_by_filter(entity_types=["container"], platform="mysql", status=None):
            graph.delete_entity(u, hard=True)


def test_table_pattern_filter(db, tmp_path):
    out = tmp_path / "f.json"
    p, rep = run_pipeline({"source": mysql_source(db, table_pattern={"deny": [".*customers"]}),
                           "sink": {"type": "file", "config": {"filename": str(out)}}})
    assert rep["filtered"] == [f"{db}.customers"]
    assert ds_urn(db, "customers") not in {m["entityUrn"] for m in json.load(open(out))}


def test_cli_ingest_with_recipe_file(db, graph):
    out = cli("ingest", "-c", str(ROOT / "recipes" / "04-ingestion" / "mysql.yml"),
              env={"LEARN_DB": db, "DATAHUB_GMS_URL": GMS}).stdout
    assert "Pipeline finished successfully" in out
    assert graph.get_aspect(ds_urn(db, "customers"), DatasetPropertiesClass).description == "customers table"
