"""notes/15-operations.md 의 증거: 설정/상태/메트릭, DB 와 검색 인덱스의 관계, CSV, ops 스크립트, 백업, Data Insights/KPI."""
import csv
import io
import json
import subprocess
import time

import pytest
import requests

from conftest import ES_URL, OM_URL, OMError, unique, wait_for

ADMIN_URL = OM_URL.replace("18585", "18586")


def db_sql(sql, db="openmetadata_db", user="openmetadata_user"):
    r = subprocess.run(["docker", "exec", "learn-om-db", "psql", "-U", user, "-d", db, "-tAc", sql], capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip(f"docker exec learn-om-db 실패: {r.stderr[:200]}")
    return r.stdout.strip().splitlines()


def ops(*args):
    r = subprocess.run(["docker", "exec", "learn-om-server", "sh", "-c", "cd /opt/openmetadata && ./bootstrap/openmetadata-ops.sh " + " ".join(args)], capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


def test_version_health_and_metrics(api, shop_service):
    assert api.get("/system/version")["version"] == "2.1.2"
    st = api.get("/system/status")
    assert st["database"]["passed"] and st["searchInstance"]["passed"] and "om-db:5432/openmetadata_db" in st["database"]["message"]
    hc = requests.get(f"{ADMIN_URL}/healthcheck", timeout=10).json()  # admin 포트(Dropwizard)
    assert {"OpenMetadataServerHealthCheck", "database", "deadlocks"} <= set(hc) and all(v["healthy"] for v in hc.values())
    prom = requests.get(f"{ADMIN_URL}/prometheus", timeout=10).text
    names = {line.split("{")[0].split(" ")[0] for line in prom.splitlines() if line and not line.startswith("#")}
    assert {"http_server_requests_sec_seconds_count", "db_query_count_total", "entity_operations_total", "jvm_memory_used_bytes", "db_pool_connections"} <= names
    diag = api.get("/system/diagnostics")
    assert diag["jvm"]["heap_max_bytes"] > 0 and diag["jvm"]["thread_count"] > 0
    assert api.get("/search/stats")["clusterHealth"] in ("GREEN", "YELLOW")
    cnt = api.get("/system/entities/count")
    assert cnt["tableCount"] >= 4 and cnt["servicesCount"] >= 1  # shop 서비스의 테이블


def test_system_settings(api):
    types = {s["config_type"] for s in api.get("/system/settings", limit=50)["data"]}
    assert {"loginConfiguration", "searchSettings", "lineageSettings", "assetCertificationSettings", "emailConfiguration", "workflowSettings"} <= types
    login = api.get("/system/settings/loginConfiguration")["config_value"]
    assert login == {"maxLoginFailAttempts": 3, "accessBlockTime": 30, "jwtTokenExpiryTime": 3600}
    assert api.get("/system/config/pipeline-service-client") == {"apiEndpoint": "http://ingestion:8080"} and api.get("/system/config/auth")["provider"] == "basic"
    assert api.get("/system/settings/lineageSettings")["config_value"]["upstreamDepth"] == 2  # 08장의 기본 깊이는 여기서 온다
    try:
        r = api.put("/system/settings", {"config_type": "loginConfiguration", "config_value": {**login, "jwtTokenExpiryTime": 7200}})
        assert r["config_value"]["jwtTokenExpiryTime"] == 7200 and api.get("/system/settings/loginConfiguration")["config_value"]["jwtTokenExpiryTime"] == 7200
    finally:
        api.put("/system/settings", {"config_type": "loginConfiguration", "config_value": login})
    assert api.get("/system/settings/loginConfiguration")["config_value"] == login


def test_csv_export_import(api, shop_service):
    fqn = f"{shop_service['name']}.shop.sales.orders"
    r = api.req("GET", f"/tables/name/{fqn}/export", raw=True)
    assert r.headers["Content-Type"].startswith("text/plain")
    rows = list(csv.reader(io.StringIO(r.text)))
    hdr = rows[0]
    assert hdr[:5] == ["column.name*", "column.displayName", "column.description", "column.dataTypeDisplay", "column.dataType*"] and hdr[-2:] == ["column.tags", "column.glossaryTerms"]  # * = 필수
    assert [row[0] for row in rows[1:]] == ["order_id", "customer_id", "status", "ordered_at"]
    for row in rows[1:]:
        if row[0] == "status":
            row[hdr.index("column.description")] = "CSV 로 넣은 설명"
    out = io.StringIO()
    csv.writer(out, lineterminator="\n").writerows(rows)
    body = out.getvalue().encode()
    version = api.get(f"/tables/name/{fqn}")["version"]

    def imp(data, dry):
        return api.req("PUT", f"/tables/name/{fqn}/import", params={"dryRun": dry}, data=data, headers={"Content-Type": "text/plain"}, raw=True).json()

    dry = imp(body, "true")
    assert dry["dryRun"] is True and dry["status"] == "success" and dry["numberOfRowsProcessed"] == dry["numberOfRowsPassed"] == 4 and dry["importResultsCsv"].startswith("status,details,column.name*")
    assert next(c for c in api.get(f"/tables/name/{fqn}")["columns"] if c["name"] == "status").get("description") is None  # dryRun 은 안 바꾼다
    real = imp(body, "false")
    assert real["dryRun"] is False and real["numberOfRowsFailed"] == 0
    t = api.get(f"/tables/name/{fqn}")
    assert next(c for c in t["columns"] if c["name"] == "status")["description"] == "CSV 로 넣은 설명" and t["version"] > version
    bad = imp(body.replace(b"column.name*", b"column.nam*"), "true")
    assert bad["status"] == "aborted" and bad["abortReason"].startswith("#INVALID_HEADER")


def test_search_index_is_derived_from_db(api, shop_service):
    """ES 는 DB 에서 다시 만들 수 있는 파생 저장소다: 문서/인덱스를 지워도 엔티티는 남고 reindex 로 복구된다."""
    fqn = f"{shop_service['name']}.shop.sales.orders"
    t = api.get(f"/tables/name/{fqn}")
    hits = lambda: api.get("/search/query", q=f'fullyQualifiedName:"{fqn}"', index="table_search_index")["hits"]["total"]["value"]
    doc = requests.get(f"{ES_URL}/table_search_index/_doc/{t['id']}", timeout=10).json()
    assert doc["found"] and doc["_index"].startswith("table_search_index") and doc["_source"]["fullyQualifiedName"] == fqn  # 문서 id = 엔티티 id, alias → 실제 인덱스
    index = doc["_index"]
    assert requests.delete(f"{ES_URL}/{index}/_doc/{t['id']}?refresh=true", timeout=10).status_code == 200
    assert hits() == 0 and api.get(f"/tables/name/{fqn}")["id"] == t["id"]  # 검색만 못 하고 엔티티는 그대로
    r = api.req("POST", "/search/reindexEntities", json=[{"id": t["id"], "type": "table"}], raw=True)
    assert r.status_code == 200 and "Reindex process started for 1 entities" in r.text  # 선택 재색인(최대 500)
    assert wait_for(lambda: hits() == 1 or None, timeout=60, interval=2, what="reindexed doc")
    assert requests.delete(f"{ES_URL}/{index}", timeout=10).status_code in (200, 404)  # 인덱스 통째로 삭제
    with pytest.raises(OMError) as e:
        api.get("/search/query", q="*", index="table_search_index")
    assert e.value.status == 500 and e.value.message == "Failed to find index table_search_index"
    before = int(time.time() * 1000)
    api.req("POST", "/apps/trigger/SearchIndexingApplication", json={"entities": ["table"], "recreateIndex": True}, raw=True)  # UI 의 Settings → Search → Re-index
    run = wait_for(lambda: (s := api.get("/apps/name/SearchIndexingApplication/status", limit=1)["data"]) and s[0]["startTime"] >= before and s[0]["status"] in ("success", "failed") and s[0] or None,
                   timeout=300, interval=3, what="reindex app")
    assert run["status"] == "success" and run["successContext"]["stats"]["jobStats"]["totalRecords"] >= 4
    new_index = requests.get(f"{ES_URL}/_cat/aliases/table_search_index?h=index", timeout=10).text.strip()
    assert new_index.startswith("table_search_index_rebuild_") and new_index != index  # 새 인덱스를 만들고 alias 를 옮긴다
    assert wait_for(lambda: hits() == 1 or None, timeout=60, interval=2, what="search back")


def test_database_tables_and_backup(api, shop_service):
    fqn = f"{shop_service['name']}.shop.sales.orders"
    t = api.get(f"/tables/name/{fqn}")
    row = db_sql(f"select json->>'fullyQualifiedName', name, deleted, updatedby, jsonb_array_length(json->'columns') from table_entity where id='{t['id']}'")
    assert row == [f"{fqn}|orders|f|{t['updatedBy']}|4"]  # 엔티티 = JSONB 한 행 + 생성 열(name/deleted/updatedby 는 json 에서 generated)
    rel = db_sql(f"select fromentity, toentity, relation from entity_relationship where toid='{t['id']}' and fromentity='databaseSchema'")
    assert rel == ["databaseSchema|table|0"]  # 0 = CONTAINS
    assert int(db_sql(f"select count(*) from entity_relationship where fromid='{t['id']}' or toid='{t['id']}'")[0]) >= 2
    tables = set(db_sql("select table_name from information_schema.tables where table_schema='public'"))
    assert {"table_entity", "entity_relationship", "entity_extension", "entity_extension_time_series", "tag_usage", "openmetadata_settings", "server_change_log"} <= tables and len(tables) > 200
    log = db_sql("select version from server_change_log order by installed_on desc limit 1; select count(*) from server_change_log")
    assert log[0] == "2.1.2" and int(log[1]) > 100  # 마이그레이션 이력
    rc, out = ops("validate")
    assert rc == 0 and "Added connection org.postgresql.jdbc.PgConnection" in out
    rc, out = ops("info")
    assert rc == 0 and "| 2.1.2 " in out
    # 백업 = DB 덤프 하나. 새 DB 로 복원하면 엔티티/관계 수가 같다 (ES 는 reindex 로 다시 만든다)
    expected = db_sql("select count(*) from table_entity; select count(*) from entity_relationship")
    r = subprocess.run(["docker", "exec", "learn-om-db", "sh", "-c", "pg_dump -U postgres -Fc openmetadata_db -f /tmp/om.dump && dropdb -U postgres --if-exists learn_restore && createdb -U postgres learn_restore "
                        "&& pg_restore -U postgres -d learn_restore /tmp/om.dump; psql -U postgres -d learn_restore -tAc 'select count(*) from table_entity; select count(*) from entity_relationship'; "
                        "dropdb -U postgres learn_restore; rm -f /tmp/om.dump"], capture_output=True, text=True)
    assert r.stdout.strip().splitlines()[-2:] == expected, r.stderr[-500:]


def test_data_insights_and_kpi(api, shop_service):
    table_count = api.get("/system/entities/count")["tableCount"]
    before = int(time.time() * 1000)
    api.req("POST", "/apps/trigger/DataInsightsApplication", json={}, raw=True)
    run = wait_for(lambda: (s := api.get("/apps/name/DataInsightsApplication/status", limit=1)["data"]) and s[0]["startTime"] >= before and s[0]["status"] in ("success", "failed") and s[0] or None,
                   timeout=600, interval=5, what="DataInsights app")
    stats = run["successContext"]["stats"]["entityStats"]
    assert run["status"] == "success" and stats["[DataAssetsWorkflow] table"]["totalRecords"] == table_count  # 자산마다 di-data-assets-<type> 데이터 스트림에 한 문서
    window = {"start": before - 86_400_000, "end": int(time.time() * 1000) + 86_400_000}
    data = lambda name, **kw: api.get(f"/analytics/dataInsights/system/charts/name/{name}/data", **window, **kw)["results"]
    total = {r["group"]: r["count"] for r in data("total_data_assets")}
    assert total["table"] == table_count and total["database"] >= 1 and total["databaseSchema"] >= 1
    assert {r["group"]: r["count"] for r in data("percentage_of_data_asset_with_description")}["table"] == 100.0  # shop 테이블은 모두 코멘트가 있다
    assert {r["group"]: r["count"] for r in data("percentage_of_data_asset_with_owner")}["table"] == 0.0
    assert data("total_data_assets_summary_card")[0]["count"] == sum(total.values())
    filtered = data("total_data_assets", filter=json.dumps({"query": {"bool": {"must": [{"term": {"entityType.keyword": "table"}}]}}}))
    assert {r["group"]: r["count"] for r in filtered} == {"table": table_count, "database": 0.0, "databaseSchema": 0.0}
    es = requests.get(f"{ES_URL}/di-data-assets-table/_search?size=1", timeout=10).json()["hits"]["hits"][0]["_source"]
    assert es["entityType"] == "table" and set(es["columnCoverage"]) == {"total", "described", "glossaryLinked", "piiClassified"}  # 스냅샷 문서
    kpi_value = data("percentage_of_data_asset_with_description_kpi")[0]["count"]
    now = int(time.time() * 1000)
    kpi = api.post("/kpi", {"name": unique("kpi"), "description": "설명 비율 KPI", "dataInsightChart": "percentage_of_data_asset_with_description_kpi",
                            "startDate": now - 86_400_000, "endDate": now + 7 * 86_400_000, "targetValue": 80, "metricType": "PERCENTAGE"})
    try:
        assert kpi["dataInsightChart"]["type"] == "dataInsightCustomChart" and kpi["targetValue"] == 80
        res = api.get(f"/kpi/{kpi['fullyQualifiedName']}/kpiResult", startTs=0, endTs=now + 10**9)["results"]
        assert res[-1]["count"] == kpi_value  # KPI 결과 = 그 차트의 값
    finally:
        api.delete(f"/kpi/{kpi['id']}", hardDelete="true")
