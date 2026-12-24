"""notes/12-docs.md 의 증거. doc 블록, docs generate 의 catalog, persist_docs, exposures."""
import json

import pytest


@pytest.fixture(scope="module", autouse=True)
def built(dbt):
    dbt.run("seed")
    dbt.run("run", "--select", "+documented_orders", "+order_summary")


def test_doc_blocks_are_rendered_into_manifest_descriptions(dbt):
    m = json.loads((dbt.target / "manifest.json").read_text())
    node = m["nodes"]["model.learn_dbt.documented_orders"]
    assert node["description"].startswith("04장 `orders` 를 그대로 노출하되")          # {{ doc() }} 가 렌더링됨
    assert "- `paid`: 결제 완료" in node["columns"]["status"]["description"]
    assert node["meta"] == {"owner": "analytics", "pii": False}
    assert node["docs"]["node_color"] == "#1f77b4"
    assert "doc.learn_dbt.order_status" in m["docs"]                                  # 블록 자체도 manifest 에


def test_docs_generate_writes_a_catalog_from_the_warehouse(dbt):
    res = dbt.run("docs", "generate")
    cat = json.loads((dbt.target / "catalog.json").read_text())
    node = cat["nodes"]["model.learn_dbt.documented_orders"]
    assert node["metadata"]["type"] == "BASE TABLE" and node["metadata"]["schema"] == "main"
    assert {c: v["type"] for c, v in node["columns"].items()} == {"order_id": "INTEGER", "customer_id": "INTEGER", "amount": "DOUBLE", "status": "VARCHAR"}
    assert "seed.learn_dbt.raw_orders" in cat["nodes"]
    assert (dbt.target / "index.html").exists()                                        # 사이트 (manifest+catalog 를 읽는다)


def test_persist_docs_writes_comments_into_duckdb(dbt):
    assert dbt.query("select comment from duckdb_tables() where table_name = 'documented_orders'")[0][0].startswith("04장")
    assert dbt.query("select comment from duckdb_columns() where table_name = 'documented_orders' and column_name = 'order_id'") == [("주문 PK",)]
    assert dbt.query("select comment from duckdb_columns() where table_name = 'documented_orders' and column_name = 'customer_id'") == [(None,)]   # description 없는 열
    assert dbt.query("select comment from duckdb_tables() where table_name = 'orders'") == [(None,)]                                             # persist_docs 안 켠 모델


def test_exposure_is_a_leaf_node_with_owner_and_upstream(dbt):
    m = json.loads((dbt.target / "manifest.json").read_text())
    exp = m["exposures"]["exposure.learn_dbt.weekly_revenue_dashboard"]
    assert exp["type"] == "dashboard" and exp["owner"]["email"] == "analytics@example.com"
    assert sorted(exp["depends_on"]["nodes"]) == ["model.learn_dbt.documented_orders", "model.learn_dbt.order_summary"]
    assert m["child_map"]["exposure.learn_dbt.weekly_revenue_dashboard"] == []
    up = sorted(dbt.run("ls", "--output", "name", "--select", "+exposure:weekly_revenue_dashboard", "--resource-type", "model").result)
    assert up == ["customers", "documented_orders", "order_summary", "orders"]
    assert dbt.run("ls", "--output", "name", "--select", "orders+", "--resource-type", "exposure").result == ["weekly_revenue_dashboard"]


def test_static_site_is_a_single_html_file(dbt):
    dbt.run("docs", "generate", "--static")
    html = (dbt.target / "static_index.html").read_text()
    assert len(html) > 1_000_000 and "documented_orders" in html                      # manifest/catalog 가 inline 됨
