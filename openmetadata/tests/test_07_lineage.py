"""notes/07-lineage.md 의 증거: 뷰/쿼리 로그 리니지 워크플로(postgres-lineage), 열 수준 리니지, 수동 edge + 파이프라인, 조회/export/삭제, SQL 파서."""
import csv
import json

import pytest
from collate_sqllineage.runner import LineageRunner
from metadata.generated.schema.entity.data.table import Table
from metadata.workflow.metadata import MetadataWorkflow

from conftest import OMError, ingest_shop, metadata_workflow_config, run_workflow, unique, wait_for

ROLLUP_SQL = ("INSERT INTO sales.daily_sales SELECT date_trunc('day', o.ordered_at)::date AS day, c.country, "
              "sum(i.quantity * i.unit_price) AS revenue, count(DISTINCT o.order_id) AS orders "
              "FROM sales.orders o JOIN sales.customers c ON c.customer_id = o.customer_id "
              "JOIN sales.order_items i ON i.order_id = o.order_id GROUP BY 1, 2")
FILE_SQL = "INSERT INTO sales.daily_sales2 SELECT day, sum(revenue) FROM sales.daily_sales GROUP BY day"


def lineage_config(service, token, source_config):
    cfg = {"type": "DatabaseLineage", "schemaFilterPattern": {"excludes": ["^scratch$", "^public$"]}}
    cfg.update(source_config)
    return metadata_workflow_config(service, token, cfg, source_type="postgres-lineage")


def edges(api, fqn, up=1, down=0, direct=True, **params):
    """getLineage 의 edge 를 (from 이름, to 이름, source, 열 리니지 수) 로. nodes/edges 는 FQN 키 dict.
    direct=True 면 fqn 에 바로 닿는 edge 만 (응답은 노드보다 한 단계 더 먼 edge 까지 담는다)."""
    r = api.get("/lineage/getLineage", fqn=fqn, type="table", upstreamDepth=up, downstreamDepth=down, **params)
    out = []
    for e in list(r["upstreamEdges"].values()) + list(r["downstreamEdges"].values()):
        if direct and fqn not in (e["fromEntity"]["fullyQualifiedName"], e["toEntity"]["fullyQualifiedName"]):
            continue
        out.append((e["fromEntity"]["fullyQualifiedName"].rsplit(".", 1)[1], e["toEntity"]["fullyQualifiedName"].rsplit(".", 1)[1],
                    e.get("source"), len(e.get("columns") or [])))
    return sorted(out)


@pytest.fixture(scope="module")
def svc(api, ingestion_token, registry, source_conn):
    source_conn.execute("DROP TABLE IF EXISTS sales.daily_sales, sales.daily_sales2")
    source_conn.execute("CREATE TABLE sales.daily_sales (day date, country char(2), revenue numeric, orders int)")
    source_conn.execute("CREATE TABLE sales.daily_sales2 (day date, revenue numeric)")
    source_conn.execute("SELECT pg_stat_statements_reset()")
    source_conn.execute(ROLLUP_SQL)
    name = unique("lin")
    ingest_shop(name, ingestion_token)
    s = api.get(f"/services/databaseServices/name/{name}")
    registry.add("/services/databaseServices", s)
    yield s
    source_conn.execute("DROP TABLE IF EXISTS sales.daily_sales, sales.daily_sales2")


def test_metadata_ingestion_has_no_lineage(api, svc):
    v = api.get(f"/tables/name/{svc['name']}.shop.sales.v_order_totals")
    assert v["tableType"] == "View" and v["processedLineage"] is False
    assert edges(api, v["fullyQualifiedName"]) == []


def test_lineage_workflow_from_views_and_query_log(api, ingestion_token, svc):
    s = svc["name"]
    wf = run_workflow(MetadataWorkflow, lineage_config(s, ingestion_token, {
        "queryLogDuration": 1, "processViewLineage": True, "processQueryLineage": True}))
    assert wf.source.get_status().failures == []
    # 뷰 정의 → ViewLineage, pg_stat_statements 의 INSERT ... SELECT → QueryLineage. 열 수준까지
    assert edges(api, f"{s}.shop.sales.v_order_totals") == [
        ("customers", "v_order_totals", "ViewLineage", 1), ("order_items", "v_order_totals", "ViewLineage", 2),
        ("orders", "v_order_totals", "ViewLineage", 4)]
    assert edges(api, f"{s}.shop.sales.daily_sales") == [
        ("customers", "daily_sales", "QueryLineage", 1), ("order_items", "daily_sales", "QueryLineage", 2),
        ("orders", "daily_sales", "QueryLineage", 2)]
    assert api.get(f"/tables/name/{s}.shop.sales.v_order_totals")["processedLineage"] is True
    # 쿼리는 Query 엔티티로도 남고 관련 테이블이 queryUsedIn
    table_id = api.get(f"/tables/name/{s}.shop.sales.daily_sales")["id"]
    q = wait_for(lambda: api.get("/queries", entityId=table_id, fields="queryUsedIn")["data"] or None, timeout=20, what="query entity")
    assert len(q) == 1 and q[0]["query"].startswith("INSERT INTO sales.daily_sales SELECT date_trunc($1")  # 리터럴은 $1 로 정규화
    assert sorted(t["name"] for t in q[0]["queryUsedIn"]) == ["customers", "daily_sales", "order_items", "orders"]
    # 열 필터: 그 열에 닿는 edge/노드만
    r = api.get("/lineage/getLineage", fqn=f"{s}.shop.sales.v_order_totals", type="table", upstreamDepth=1, downstreamDepth=0,
                column_filter=f"{s}.shop.sales.v_order_totals.country")
    assert sorted(v["entity"]["name"] for v in r["nodes"].values()) == ["customers", "v_order_totals"]
    # 같은 워크플로를 다시 돌려도 edge 는 그대로 (멱등)
    run_workflow(MetadataWorkflow, lineage_config(s, ingestion_token, {"queryLogDuration": 1}))
    assert len(edges(api, f"{s}.shop.sales.daily_sales")) == 3


def test_lineage_from_query_log_file(api, ingestion_token, svc, tmp_path):
    s = svc["name"]
    path = tmp_path / "querylog.csv"
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["query_text", "database_name", "schema_name", "user_name", "start_time", "end_time", "aborted"])
        w.writeheader()
        w.writerow({"query_text": FILE_SQL, "database_name": "shop", "schema_name": "sales", "user_name": "learn",
                    "start_time": "2026-12-29 00:00:00", "end_time": "2026-12-29 00:00:01", "aborted": "false"})
    run_workflow(MetadataWorkflow, lineage_config(s, ingestion_token, {"queryLogFilePath": str(path), "processViewLineage": False}))
    # sum(revenue) 는 열 이름이 아니라 열 리니지에서 빠진다 → day 하나만
    assert edges(api, f"{s}.shop.sales.daily_sales2") == [("daily_sales", "daily_sales2", "QueryLineage", 1)]
    # upstreamDepth=N: 노드는 N 홉까지, edge 는 한 홉 더 (N=0 이면 edge 없음)
    for depth, nodes, n_edges in ((0, {"daily_sales2"}, 0), (1, {"daily_sales2", "daily_sales"}, 4),
                                  (2, {"daily_sales2", "daily_sales", "customers", "order_items", "orders"}, 4)):
        r = api.get("/lineage/getLineage", fqn=f"{s}.shop.sales.daily_sales2", type="table", upstreamDepth=depth, downstreamDepth=0)
        assert {v["entity"]["name"] for v in r["nodes"].values()} == nodes and len(r["upstreamEdges"]) == n_edges
    # 파서가 보는 것: 소스/타깃 테이블과 열 경로
    runner = LineageRunner(FILE_SQL, dialect="postgres")
    assert [str(t) for t in runner.source_tables] == ["sales.daily_sales"] and [str(t) for t in runner.target_tables] == ["sales.daily_sales2"]
    assert [tuple(str(c) for c in p) for p in runner.get_column_lineage()] == [
        ("sales.daily_sales.day", "sales.daily_sales2.day"), ("sales.daily_sales.revenue", "sales.daily_sales2.sum(revenue)")]


def test_manual_lineage_with_pipeline_and_column_lineage(api, registry, svc):
    s = svc["name"]
    orders = api.get(f"/tables/name/{s}.shop.sales.orders")
    stock = api.get(f"/tables/name/{s}.shop.inventory.stock")
    ps = registry.add("/services/pipelineServices", api.post("/services/pipelineServices", {
        "name": unique("ps"), "serviceType": "Airflow",
        "connection": {"config": {"type": "Airflow", "hostPort": "http://airflow.example", "connection": {"type": "Backend"}}}}))
    pl = api.post("/pipelines", {"name": "etl_orders_to_stock", "service": ps["fullyQualifiedName"], "tasks": [{"name": "t1"}]})
    edge = {"fromEntity": {"id": orders["id"], "type": "table"}, "toEntity": {"id": stock["id"], "type": "table"},
            "lineageDetails": {"sqlQuery": "update stock from orders", "source": "Manual", "pipeline": {"id": pl["id"], "type": "pipeline"},
                               "columnsLineage": [{"fromColumns": [f"{s}.shop.sales.orders.order_id"],
                                                   "toColumn": f"{s}.shop.inventory.stock.quantity", "function": "count"}]}}
    api.put("/lineage", {"edge": edge})
    assert edges(api, stock["fullyQualifiedName"]) == [("orders", "stock", "Manual", 1)]
    got = api.get(f"/lineage/getLineageEdge/{orders['id']}/{stock['id']}")["edge"]
    assert got["pipeline"]["name"] == "etl_orders_to_stock" and got["columnsLineage"][0]["function"] == "count" and got["createdBy"] == "admin"
    with pytest.raises(OMError) as e:  # edge 는 방향이 있다
        api.get(f"/lineage/getLineageEdge/{stock['id']}/{orders['id']}")
    assert e.value.status == 404
    # 파이프라인 쪽에서 보면 orders → pipeline → stock
    pr = api.get("/lineage/getLineage", fqn=pl["fullyQualifiedName"], type="pipeline", upstreamDepth=1, downstreamDepth=1)
    assert set(pr["nodes"]) == {orders["fullyQualifiedName"], stock["fullyQualifiedName"], pl["fullyQualifiedName"]}
    # CSV export
    r = api.req("GET", "/lineage/export", params={"fqn": stock["fullyQualifiedName"], "type": "table", "upstreamDepth": 1, "downstreamDepth": 0})
    rows = list(csv.DictReader(r.text.splitlines()))
    assert len(rows) == 1 and rows[0]["fromFullyQualifiedName*"] == orders["fullyQualifiedName"] and rows[0]["source"] == "Manual"
    assert rows[0]["columnLineage"] == f"{s}.shop.sales.orders.order_id:{s}.shop.inventory.stock.quantity"
    assert rows[0]["pipelineFullyQualifiedName"] == ""  # edge 에 pipeline 이 있어도 export 엔 안 실린다
    # 없는 열을 쓴 열 리니지는 400 이 아니라 조용히 버려진다 (edge 는 남고 columnsLineage 만 빈 목록)
    bad = json.loads(json.dumps(edge))
    bad["lineageDetails"]["columnsLineage"] = [{"fromColumns": [f"{s}.shop.sales.orders.nope"], "toColumn": f"{s}.shop.inventory.stock.quantity"}]
    api.put("/lineage", {"edge": bad})
    assert api.get(f"/lineage/getLineageEdge/{orders['id']}/{stock['id']}")["edge"]["columnsLineage"] == []
    # 삭제: edge 하나, 또는 엔티티의 source 종류별
    api.delete(f"/lineage/table/name/{orders['fullyQualifiedName']}/table/name/{stock['fullyQualifiedName']}")
    assert edges(api, stock["fullyQualifiedName"]) == []


def test_lineage_in_search_index_and_sdk(api, om, svc):
    s = svc["name"]
    hit = wait_for(lambda: next((h["_source"] for h in api.get("/search/query", q="daily_sales", index="table_search_index",
                                                                 query_filter=json.dumps({"query": {"term": {"service.name.keyword": s}}}))["hits"]["hits"]
                                 if h["_source"]["name"] == "daily_sales" and h["_source"].get("upstreamLineage")), None), timeout=20, what="lineage indexed")
    assert {e["fromEntity"]["fullyQualifiedName"].rsplit(".", 1)[1] for e in hit["upstreamLineage"]} == {"customers", "order_items", "orders"}
    assert hit["processedLineage"] is False  # processedLineage 는 뷰(뷰 정의 파싱) 에만 True
    lineage = om.get_lineage_by_name(entity=Table, fqn=f"{s}.shop.sales.daily_sales", up_depth=1, down_depth=1)
    assert len(lineage["upstreamEdges"]) == 3 and len(lineage["downstreamEdges"]) == 1
    assert lineage["downstreamEdges"][0]["lineageDetails"]["source"] == "QueryLineage"  # 옛 형식: id 문자열 + lineageDetails
    # 테이블을 hard delete 하면 edge 도 사라진다
    ds2 = api.get(f"/tables/name/{s}.shop.sales.daily_sales2")
    api.delete(f"/tables/{ds2['id']}", hardDelete="true")
    assert edges(api, f"{s}.shop.sales.daily_sales", up=0, down=1) == []
