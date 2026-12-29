"""notes/08-usage-profiler.md 의 증거: usage 워크플로(usageSummary/joins/Query), 프로파일러(테이블·열 메트릭, 이력, 샘플링, 제외 열, 커스텀 메트릭), 자동 분류(PII)·샘플 데이터."""
import json
import subprocess
import time

import pytest
from metadata.workflow.classification import AutoClassificationWorkflow
from metadata.workflow.profiler import ProfilerWorkflow
from metadata.workflow.usage import UsageWorkflow

from conftest import Api, ingest_shop, login, metadata_workflow_config, run_workflow, unique, wait_for

PW = "Learn-user-pw1!"
SCHEMAS = {"excludes": ["^scratch$", "^public$"]}


def failures(wf):
    return [str(f)[:300] for s in [wf.source] + list(wf.steps) for f in s.get_status().failures]


def profiler_config(service, token, tables, **extra):
    cfg = {"type": "Profiler", "schemaFilterPattern": SCHEMAS, "tableFilterPattern": {"includes": [f"^{t}$" for t in tables]}}
    cfg.update(extra)
    c = metadata_workflow_config(service, token, cfg)
    c["processor"] = {"type": "orm-profiler", "config": {}}
    return c


def latest_profile(api, fqn):
    t = api.get(f"/tables/{fqn}/tableProfile/latest", includeColumnProfile="true")
    return t["profile"], {c["name"]: c.get("profile") for c in t["columns"]}


@pytest.fixture(scope="module")
def svc(shop_service):
    return shop_service["name"]


def test_usage_workflow(api, ingestion_token, source_conn, svc, tmp_path):
    # Query 엔티티 이름은 쿼리 문자열의 체크섬이라 다른 서비스에 같은 문장이 있으면 새로 안 생긴다 → 별칭으로 유일하게
    tag = unique("q")
    source_conn.execute("SELECT pg_stat_statements_reset()")
    for _ in range(3):
        source_conn.execute(f"SELECT count(*) AS {tag} FROM sales.orders o JOIN sales.customers c ON c.customer_id = o.customer_id")
    source_conn.execute(f"SELECT max(unit_price) AS {tag} FROM inventory.products")
    stage = str(tmp_path / "usage-stage")
    cfg = metadata_workflow_config(svc, ingestion_token, {"type": "DatabaseUsage", "queryLogDuration": 1, "stageFileLocation": stage},
                                   source_type="postgres-usage")
    del cfg["sink"]  # usage 는 source → processor(query-parser) → stage(파일) → bulkSink 4 단계
    cfg["processor"] = {"type": "query-parser", "config": {}}
    cfg["stage"] = {"type": "table-usage", "config": {"filename": stage}}
    cfg["bulkSink"] = {"type": "metadata-usage", "config": {"filename": stage}}
    wf = run_workflow(UsageWorkflow, cfg)
    assert failures(wf) == []
    # pg_stat_statements 는 같은 문장을 하나로 합치므로 3 번 실행해도 count 1 (문장 수)
    orders = api.get(f"/tables/name/{svc}.shop.sales.orders", fields="usageSummary,joins")
    assert orders["usageSummary"]["dailyStats"]["count"] == 1 and orders["usageSummary"]["date"] == time.strftime("%Y-%m-%d")
    assert orders["joins"]["columnJoins"] == [{"columnName": "customer_id", "joinedWith": [
        {"fullyQualifiedName": f"{svc}.shop.sales.customers.customer_id", "joinCount": 1}]}]
    assert api.get(f"/tables/name/{svc}.shop.sales.order_items", fields="usageSummary")["usageSummary"]["dailyStats"]["count"] == 0
    hist = api.get(f"/usage/table/name/{svc}.shop.sales.orders", days=7)
    assert hist["usage"][0]["dailyStats"]["count"] == 1
    queries = wait_for(lambda: {q["query"].split(" AS ")[0]: q for q in api.get("/queries", service=svc)["data"]} or None,
                       timeout=20, what="query entities")
    assert set(queries) == {"SELECT count(*)", "SELECT max(unit_price)"}
    assert queries["SELECT max(unit_price)"]["usedBy"] == ["learn"] and queries["SELECT max(unit_price)"]["duration"] > 0


def test_profiler_table_and_column_metrics(api, ingestion_token, svc):
    sample = {"profileSampleConfig": {"sampleConfigType": "STATIC", "config": {"profileSampleType": "PERCENTAGE", "profileSample": 100}}}
    wf = run_workflow(ProfilerWorkflow, profiler_config(svc, ingestion_token, ["orders", "products"], **sample))
    assert failures(wf) == []
    table, cols = latest_profile(api, f"{svc}.shop.sales.orders")
    assert table["rowCount"] == 120 and table["columnCount"] == 4 and table["profileSample"] == 100 and table["sizeInByte"] > 0
    assert cols["ordered_at"]["nullCount"] == 0 and cols["ordered_at"]["uniqueCount"] == 120 and cols["ordered_at"]["max"].startswith("2026-12-29")
    assert cols["status"]["distinctCount"] == 4 and cols["status"]["uniqueCount"] == 0  # unique = 한 번만 나온 값
    assert cols["status"]["min"] == 4 and cols["status"]["max"] == 9  # 문자열 열의 min/max 는 길이
    _, pcols = latest_profile(api, f"{svc}.shop.inventory.products")
    up = pcols["unit_price"]
    assert up["min"] == 1137 and up["max"] == 6480 and up["mean"] == 3808.5 and up["median"] == 3808.5 and up["distinctCount"] == 40
    assert {"stddev", "firstQuartile", "thirdQuartile", "interQuartileRange", "nonParametricSkew", "sum"} <= set(up)
    # 이력은 시계열(startTs/endTs) 로, 열은 열 FQN 으로
    now = int(time.time() * 1000) + 1
    assert len(api.get(f"/tables/{svc}.shop.sales.orders/tableProfile", startTs=0, endTs=now)["data"]) == 1
    assert api.get(f"/tables/{svc}.shop.sales.orders.status/columnProfile", startTs=0, endTs=now)["data"][0]["distinctCount"] == 4
    assert api.get(f"/tables/{svc}.shop.sales.orders/systemProfile", startTs=0, endTs=now)["data"] == []  # DML 이력은 Snowflake/BigQuery 등만
    # 저장소: 메타데이터 DB 의 profiler_data_time_series (ES 아님)
    out = subprocess.run(["docker", "exec", "learn-om-db", "psql", "-U", "openmetadata_user", "-d", "openmetadata_db", "-tAc",
                          "select extension, count(*) from profiler_data_time_series where entityfqnhash like 'learn%' or 1=1 group by 1 order by 1"],
                         capture_output=True, text=True, check=True).stdout
    assert "table.tableProfile|" in out and "table.columnProfile|" in out


def test_profiler_config_sampling_exclude_and_custom_metric(api, ingestion_token, source_conn, svc):
    cust = api.get(f"/tables/name/{svc}.shop.sales.customers")
    cfg = api.put(f"/tables/{cust['id']}/tableProfilerConfig", {
        "excludeColumns": ["email"],
        "profileSampleConfig": {"sampleConfigType": "STATIC", "config": {"profileSampleType": "ROWS", "profileSample": 10}}})["tableProfilerConfig"]
    assert cfg["excludeColumns"] == ["email"] and cfg["sampleDataCount"] == 50  # 기본값이 채워져 돌아온다
    cm = api.put(f"/tables/{cust['id']}/customMetric", {"name": "kr_customers", "expression": "SELECT count(*) FROM sales.customers WHERE country = 'KR'"})
    assert [m["name"] for m in cm["customMetrics"]] == ["kr_customers"]
    wf = run_workflow(ProfilerWorkflow, profiler_config(svc, ingestion_token, ["customers"]))
    assert failures(wf) == []
    table, cols = latest_profile(api, f"{svc}.shop.sales.customers")
    assert table["profileSampleType"] == "ROWS" and table["profileSample"] == 10
    assert table["rowCount"] == -1  # 행 샘플링이면 전체 행 수를 세지 않는다
    assert table["customMetrics"] == [{"name": "kr_customers", "value": 10.0}]  # 커스텀 메트릭 SQL 은 샘플이 아니라 테이블 전체에
    assert cols["email"] is None and cols["full_name"]["valuesCount"] == 10
    # 샘플링 설정이 없으면 행 수는 DB 통계(pg_class.reltuples) 에서 오므로 ANALYZE 전엔 -1
    source_conn.execute("DROP TABLE IF EXISTS inventory.stats_probe")
    source_conn.execute("CREATE TABLE inventory.stats_probe AS SELECT generate_series(1, 10) AS n")
    ingest_shop(svc, ingestion_token)
    probe = f"{svc}.shop.inventory.stats_probe"
    try:
        run_workflow(ProfilerWorkflow, profiler_config(svc, ingestion_token, ["stats_probe"]))
        assert latest_profile(api, probe)[0]["rowCount"] == -1
        source_conn.execute("ANALYZE inventory.stats_probe")
        run_workflow(ProfilerWorkflow, profiler_config(svc, ingestion_token, ["stats_probe"]))
        assert latest_profile(api, probe)[0]["rowCount"] == 10
    finally:
        source_conn.execute("DROP TABLE inventory.stats_probe")


def test_auto_classification_and_sample_data(api, ingestion_token, registry, svc):
    cust = api.get(f"/tables/name/{svc}.shop.sales.customers")
    assert api.get(f"/tables/{cust['id']}/sampleData").get("sampleData") is None
    cfg = metadata_workflow_config(svc, ingestion_token, {
        "type": "AutoClassification", "schemaFilterPattern": SCHEMAS, "tableFilterPattern": {"includes": ["^customers$"]},
        "storeSampleData": True, "enableAutoClassification": True, "confidence": 80, "sampleDataCount": 10})
    cfg["processor"] = {"type": "orm-profiler", "config": {}}

    def column_tags():
        return {c["name"]: [(t["tagFQN"], t["labelType"], t["state"]) for t in c["tags"]]
                for c in api.get(f"/tables/{cust['id']}", fields="columns,tags")["columns"]}

    # 앞 테스트가 남긴 tableProfilerConfig(excludeColumns=[email], profileSample) 은 자동 분류에도 적용된다 → email 은 건너뛰고 샘플은 무작위 행
    wf = run_workflow(AutoClassificationWorkflow, cfg)
    assert failures(wf) == [] and column_tags()["email"] == []
    api.delete(f"/tables/{cust['id']}/tableProfilerConfig")  # 이제 샘플은 LIMIT 10 (물리 순서 앞 10 행, 결정적)
    # 점수 = 샘플 값마다 recognizer 점수의 최대(NER 추정은 여러 값에서 확인돼야 인정) 라 데이터에 달려 있다. country 는 'US' 만 LOCATION 으로,
    # signed_up_at 은 DATE_TIME 으로 잡히지만 기본 confidence 80 을 넘는지는 샘플에 따라 갈리므로 70 으로 내려 확인한다
    cfg = metadata_workflow_config(svc, ingestion_token, {
        "type": "AutoClassification", "schemaFilterPattern": SCHEMAS, "tableFilterPattern": {"includes": ["^customers$"]},
        "storeSampleData": True, "enableAutoClassification": True, "confidence": 70, "sampleDataCount": 10})
    cfg["processor"] = {"type": "orm-profiler", "config": {}}
    wf = run_workflow(AutoClassificationWorkflow, cfg)
    assert failures(wf) == []
    cols = column_tags()
    assert cols["email"] == [("PII.Sensitive", "Generated", "Suggested")]
    assert cols["signed_up_at"] == [("PII.NonSensitive", "Generated", "Suggested")]
    assert cols["country"] == [("PII.NonSensitive", "Generated", "Suggested")]  # 국가 코드도 NonSensitive 로 본다
    assert cols["customer_id"] == [] and cols["full_name"] == [] and cols["phone"] == []  # 이름/전화는 점수 0 (recognizer 가 안 걸린다)
    sample = api.get(f"/tables/{cust['id']}/sampleData")["sampleData"]
    assert sample["columns"][:3] == ["customer_id", "email", "full_name"] and len(sample["rows"]) == 10
    assert sample["rows"][0][1].endswith("@example.com")
    # 샘플은 누구나(ViewAll → ViewSampleData) 본다. 막으려면 정책에서 ViewSampleData 를 deny
    u = registry.add("/users", api.post("/users", {"name": unique("cons"), "email": f"{unique('cons')}@example.com",
                                                   "createPasswordType": "ADMIN_CREATE", "password": PW, "confirmPassword": PW}))
    ua = Api(login(u["email"], PW))
    assert len(ua.get(f"/tables/{cust['id']}/sampleData")["sampleData"]["rows"]) == 10
    perms = {p["operation"]: p["access"] for p in ua.get(f"/permissions/table/name/{cust['fullyQualifiedName']}")["permissions"]}
    assert perms["ViewSampleData"] == "allow" and perms["ViewDataProfile"] == "allow"
    api.delete(f"/tables/{cust['id']}/sampleData")
    assert api.get(f"/tables/{cust['id']}/sampleData").get("sampleData") is None
