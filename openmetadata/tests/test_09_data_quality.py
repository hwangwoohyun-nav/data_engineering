"""notes/09-data-quality.md 의 증거: TestDefinition/TestSuite/TestCase, TestSuiteWorkflow 실행과 결과, 실패 행 샘플, 인시던트 상태 흐름과 태스크, 수동 결과, 데이터 계약."""
import json
import time

import pytest
import yaml
from metadata.workflow.data_quality import TestSuiteWorkflow

from conftest import OMError, run_workflow, wait_for, workflow_config


def now():
    return int(time.time() * 1000) + 1


@pytest.fixture(scope="module")
def table(api, shop_service):
    return api.get(f"/tables/name/{shop_service['name']}.shop.sales.orders")


@pytest.fixture(scope="module")
def link(table):
    return f"<#E::table::{table['fullyQualifiedName']}>"


@pytest.fixture(scope="module")
def cases():
    return {}


def test_definitions_and_basic_suite(api, table):
    defs = {d["name"]: d for d in api.get("/dataQuality/testDefinitions", limit=100)["data"]}
    assert len(defs) >= 25 and defs["tableRowCountToBeBetween"]["entityType"] == "TABLE" and defs["columnValuesToBeNotNull"]["entityType"] == "COLUMN"
    params = {p["name"]: p for p in defs["columnValuesToBeBetween"]["parameterDefinition"]}
    assert {"minValue", "maxValue", "threshold", "thresholdUnit"} <= set(params) and params["thresholdUnit"]["optionValues"] == ["ABSOLUTE", "PERCENTAGE"]
    assert "VARCHAR" not in defs["columnValuesToBeBetween"]["supportedDataTypes"] and "INT" in defs["columnValuesToBeBetween"]["supportedDataTypes"]
    # 테이블마다 basic(= 실행 가능한) TestSuite 하나. 이름 규칙 <table fqn>.testSuite
    fqn = table["fullyQualifiedName"]
    assert api.get(f"/tables/{table['id']}", fields="testSuite").get("testSuite") is None
    suite = api.post("/dataQuality/testSuites/basic", {"name": f"{fqn}.testSuite", "basicEntityReference": fqn})
    assert suite["basic"] is True and suite["basicEntityReference"]["name"] == "orders"
    with pytest.raises(OMError) as e:
        api.post("/dataQuality/testSuites/basic", {"name": f"{fqn}.testSuite", "basicEntityReference": fqn})
    assert e.value.status == 409
    assert api.get(f"/tables/{table['id']}", fields="testSuite")["testSuite"]["id"] == suite["id"]


def test_create_test_cases(api, table, link, cases):
    col = f"<#E::table::{table['fullyQualifiedName']}::columns::status>"
    specs = [
        ("rows_between", "tableRowCountToBeBetween", link, [("minValue", "100"), ("maxValue", "200")], {}),
        ("rows_equal_fail", "tableRowCountToEqual", link, [("value", "999")], {}),
        ("status_in_set", "columnValuesToBeInSet", col, [("allowedValues", '["paid","shipped"]')], {"computePassedFailedRowCount": True}),
        ("status_not_null", "columnValuesToBeNotNull", col, [], {}),
        ("custom_sql", "tableCustomSQLQuery", link,
         [("sqlExpression", "SELECT * FROM sales.orders WHERE status = 'cancelled'"), ("strategy", "ROWS"), ("threshold", "5")], {}),
    ]
    for name, td, el, params, extra in specs:
        tc = api.post("/dataQuality/testCases", {"name": name, "testDefinition": td, "entityLink": el,
                                                 "parameterValues": [{"name": k, "value": v} for k, v in params], **extra})
        assert tc["testSuite"]["name"] == f"{table['fullyQualifiedName']}.testSuite" and tc.get("testCaseResult") is None
        cases[name] = tc
    assert cases["status_in_set"]["fullyQualifiedName"] == f"{table['fullyQualifiedName']}.status.status_in_set"  # 열 테스트 FQN 에 열 이름
    with pytest.raises(OMError) as e:
        api.post("/dataQuality/testCases", {"name": "bad", "testDefinition": "tableRowCountToBeBetween", "entityLink": link,
                                            "parameterValues": [{"name": "nope", "value": "1"}]})
    assert e.value.status == 400 and "Parameter 'nope' is not defined in the test definition" in e.value.message
    with pytest.raises(OMError) as e:
        api.post("/dataQuality/testCases", {"name": "bad2", "testDefinition": "columnValuesToBeNotNull", "entityLink": link, "parameterValues": []})
    assert e.value.status == 400 and "Column test case must have a field name" in e.value.message
    suite = api.get(f"/dataQuality/testSuites/name/{table['fullyQualifiedName']}.testSuite", fields="tests")
    assert sorted(t["name"] for t in suite["tests"]) == sorted(cases)


def test_run_test_suite_workflow(api, ingestion_token, table, cases):
    fqn = table["fullyQualifiedName"]
    cfg = {"source": {"type": "testsuite", "serviceName": fqn, "sourceConfig": {"config": {"type": "TestSuite", "entityFullyQualifiedName": fqn}}},
           "processor": {"type": "orm-test-runner", "config": {}}, "sink": {"type": "metadata-rest", "config": {}},
           "workflowConfig": workflow_config(ingestion_token)}
    wf = run_workflow(TestSuiteWorkflow, cfg)  # 테스트는 서버가 아니라 이 워크플로(원천 DB 에 SQL) 가 실행한다
    assert [type(s).__name__ for s in wf.steps] == ["TestCaseRunner", "MetadataRestSink"]

    def result(name):
        return api.get(f"/dataQuality/testCases/{cases[name]['id']}", fields="testCaseResult,incidentId")

    ok = result("rows_between")
    assert ok["testCaseResult"]["testCaseStatus"] == "Success" and ok["testCaseResult"]["testResultValue"] == [{"name": "rowCount", "value": "120"}]
    assert ok["testCaseResult"]["result"].startswith("Row count is 120. Expected between 100 and 200") and ok.get("incidentId") is None
    bad = result("rows_equal_fail")
    assert bad["testCaseResult"]["testCaseStatus"] == "Failed" and bad["incidentId"] == bad["testCaseResult"]["incidentId"]  # 실패 → 인시던트 자동 생성
    in_set = result("status_in_set")["testCaseResult"]
    assert in_set["testCaseStatus"] == "Success" and in_set["passedRows"] == 60 and in_set["failedRows"] == 60  # 하나라도 집합에 있으면 통과
    custom = result("custom_sql")["testCaseResult"]
    assert custom["testCaseStatus"] == "Failed" and custom["testResultValue"] == [{"name": "resultRowCount", "value": "30"}]
    # 실패 행 샘플 (computePassedFailedRowCount 를 켠 열 테스트)
    sample = api.get(f"/dataQuality/testCases/{cases['status_in_set']['id']}/failedRowsSample")
    assert sample["columns"] == ["order_id", "customer_id", "status", "ordered_at"] and {r[2] for r in sample["rows"]} == {"cancelled", "pending"}
    suite_id = cases["rows_between"]["testSuite"]["id"]
    summary = api.get("/dataQuality/testSuites/executionSummary", testSuiteId=suite_id)
    assert (summary["success"], summary["failed"], summary["total"]) == (3, 2, 5) and summary["columnTestSummary"][0]["total"] == 2
    hist = api.get("/dataQuality/testCases/testCaseResults/search/list", testCaseFQN=cases["rows_equal_fail"]["fullyQualifiedName"],
                   startTimestamp=0, endTimestamp=now())["data"]
    assert len(hist) == 1 and hist[0]["testCaseStatus"] == "Failed"
    assert api.get("/search/query", q="*", index="test_case_search_index",
                   query_filter=json.dumps({"query": {"term": {"testSuite.id": suite_id}}}))["hits"]["total"]["value"] == 5


def test_incident_lifecycle_and_tasks(api, table, link, cases):
    bad = cases["rows_equal_fail"]
    admin = api.get("/users/name/admin")
    # testCaseId 파라미터는 걸러 주지 않는다(같은 테이블의 다른 인시던트도 온다) → testCaseReference 로 직접 거른다
    all_statuses = api.get("/dataQuality/testCases/testCaseIncidentStatus", testCaseId=bad["id"], startTs=0, endTs=now())["data"]
    assert {s["testCaseReference"]["name"] for s in all_statuses} == {"rows_equal_fail", "custom_sql"}
    statuses = [s for s in all_statuses if s["testCaseReference"]["id"] == bad["id"]]
    assert [s["testCaseResolutionStatusType"] for s in statuses] == ["New"] and statuses[0]["failureSummary"].startswith("Row count is 120")
    state_id = statuses[0]["stateId"]
    # 실패마다 담당자에게 TestCaseResolution 태스크가 열린다 (about = testCase)
    tasks = {t["about"]["name"]: t for t in api.get("/tasks", entityLink=link)["data"]}
    assert tasks["rows_equal_fail"]["type"] == "TestCaseResolution" and tasks["rows_equal_fail"]["status"] == "Open"
    assert tasks["rows_equal_fail"]["createdBy"]["name"] == "ingestion-bot"
    post = lambda body: api.post("/dataQuality/testCases/testCaseIncidentStatus", {"testCaseReference": bad["fullyQualifiedName"], **body})
    assert post({"testCaseResolutionStatusType": "Ack", "severity": "Severity2"})["stateId"] == state_id
    post({"testCaseResolutionStatusType": "Assigned", "testCaseResolutionStatusDetails": {"assignee": {"id": admin["id"], "type": "user"}}})
    post({"testCaseResolutionStatusType": "Resolved", "testCaseResolutionStatusDetails": {
        "testCaseFailureReason": "FalsePositive", "testCaseFailureComment": "expected", "resolvedBy": {"id": admin["id"], "type": "user"}}})
    history = api.get(f"/dataQuality/testCases/testCaseIncidentStatus/stateId/{state_id}")["data"]
    assert [s["testCaseResolutionStatusType"] for s in history] == ["Resolved", "Assigned", "Ack", "New"]
    assert api.get("/tasks", entityLink=f"<#E::testCase::{bad['fullyQualifiedName']}>")["data"][0]["status"] == "Completed"
    groups = api.get("/dataQuality/testCases/testCaseIncidentStatus/incidentGroups", groupBy="table", startTs=0, endTs=now())["data"]
    assert next(g for g in groups if g["id"] == table["id"])["statusCounts"] == [{"status": "New", "count": 1}]  # custom_sql 만 남음
    # 결과는 API 로 직접 넣을 수도 있다 (외부 도구 연동). Failed 면 인시던트가 생기고, 뒤의 Success 가 자동으로 닫지는 않는다
    ok = cases["rows_between"]
    r = api.post(f"/dataQuality/testCases/testCaseResults/{ok['fullyQualifiedName']}",
                 {"timestamp": now(), "testCaseStatus": "Failed", "result": "manual", "testResultValue": [{"name": "rowCount", "value": "0"}]})
    assert r["incidentId"]
    ts = now()
    api.post(f"/dataQuality/testCases/testCaseResults/{ok['fullyQualifiedName']}", {"timestamp": ts, "testCaseStatus": "Success", "result": "fixed"})
    got = api.get(f"/dataQuality/testCases/{ok['id']}", fields="testCaseResult,incidentId")
    assert got["testCaseResult"]["testCaseStatus"] == "Success" and got["incidentId"] == r["incidentId"]
    assert [s["testCaseResolutionStatusType"] for s in api.get("/dataQuality/testCases/testCaseIncidentStatus", testCaseId=ok["id"],
                                                               startTs=0, endTs=now())["data"] if s["testCaseReference"]["id"] == ok["id"]] == ["New"]
    api.delete(f"/dataQuality/testCases/testCaseResults/{ok['fullyQualifiedName']}/{ts}")
    assert api.get(f"/dataQuality/testCases/{ok['id']}", fields="testCaseResult")["testCaseResult"]["result"] == "manual"


def test_data_contract(api, registry, table, cases):
    body = {"name": "orders_contract", "entity": {"id": table["id"], "type": "table"}, "entityStatus": "Approved",
            "schema": [{"name": "order_id", "dataType": "INT"}, {"name": "status", "dataType": "VARCHAR"}],
            "qualityExpectations": [{"id": cases["rows_between"]["id"], "type": "testCase"}, {"id": cases["rows_equal_fail"]["id"], "type": "testCase"}],
            "semantics": [{"name": "has_owner", "description": "owner required", "rule": json.dumps({"!!": {"var": "owners"}}), "enabled": True}],
            "sla": {"refreshFrequency": {"interval": 1, "unit": "day"}, "maxLatency": {"value": 2, "unit": "hour"}}}
    with pytest.raises(OMError) as e:  # 스키마 열은 만들 때 바로 검증된다
        api.post("/dataContracts", {**body, "schema": body["schema"] + [{"name": "nope", "dataType": "INT"}]})
    assert e.value.status == 400 and "do not exist in the table: nope" in e.value.message
    dc = registry.add("/dataContracts", api.post("/dataContracts", body))
    assert dc["fullyQualifiedName"] == f"{table['fullyQualifiedName']}.dataContract_orders_contract"
    # 품질 기대치는 계약 전용 TestSuite 로 묶인다 (logical suite)
    assert sorted(t["name"] for t in api.get(f"/dataQuality/testSuites/{dc['testSuite']['id']}", fields="tests")["tests"]) == ["rows_between", "rows_equal_fail"]
    assert api.get(f"/tables/{table['id']}", fields="dataContract")["dataContract"]["id"] == dc["id"]
    with pytest.raises(OMError) as e:  # 엔티티당 계약 하나
        api.post("/dataContracts", {**body, "name": "orders_contract2"})
    assert e.value.status == 400 and "A data contract already exists" in e.value.message
    # validate: 스키마/의미 규칙은 서버가 바로 평가, 품질 테스트는 Airflow(파이프라인 서비스) 에 실행을 맡기므로 여기선 Failed
    res = api.post(f"/dataContracts/{dc['id']}/validate", {})
    assert res["schemaValidation"] == {"passed": 2, "failed": 0, "total": 2}
    assert res["semanticsValidation"]["failed"] == 1 and res["semanticsValidation"]["failedRules"][0]["ruleName"] == "has_owner"
    if api.get("/services/ingestionPipelines/status").get("code") == 200:  # 14장의 Airflow 가 떠 있으면 품질 테스트를 거기서 돌려 결과를 채운다
        # 서비스에 저장된 접속 정보(127.0.0.1:15461) 는 Airflow 컨테이너에서 안 닿는다 → 컨테이너 안 주소로 바꾼다 (이 모듈의 마지막 테스트)
        svc_entity = api.get(f"/services/databaseServices/name/{table['fullyQualifiedName'].split('.')[0]}")
        api.patch(f"/services/databaseServices/{svc_entity['id']}", [{"op": "replace", "path": "/connection/config/hostPort", "value": "source:5432"}])
        api.post(f"/dataContracts/{dc['id']}/validate", {})
        res = wait_for(lambda: (r := api.get(f"/dataContracts/{dc['id']}/results/latest")) if api.get(f"/dataContracts/{dc['id']}/results/latest")["contractExecutionStatus"] != "Running" else None,
                       timeout=300, interval=5, what="contract quality run")
        qv = res.get("qualityValidation") or {}
        assert res["contractExecutionStatus"] == "Failed" and qv.get("failed", 0) >= 1 and qv.get("total") == 2, res
    else:
        assert res.get("qualityValidation") is None and res["contractExecutionStatus"] == "Failed" and "Unable to connect to Airflow" in res["result"]
    assert res["slaValidation"]["message"].startswith("Not evaluated")
    # 소유자를 주면 의미 규칙 통과
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/owners", "value": [{"id": api.get("/users/name/admin")["id"], "type": "user"}]}])
    res = api.post(f"/dataContracts/{dc['id']}/validate", {})
    assert res["semanticsValidation"]["passed"] == 1
    # ODCS(Open Data Contract Standard) 로 내보내기
    doc = yaml.safe_load(api.req("GET", f"/dataContracts/name/{dc['fullyQualifiedName']}/odcs/yaml").text)
    assert doc["kind"] == "DataContract" and doc["apiVersion"] == "v3.1.0" and doc["status"] == "active"
    assert [p["name"] for p in doc["schema"][0]["properties"]] == ["order_id", "status"]
    assert doc["schema"][0]["quality"][0] == {"mustBeBetween": [100.0, 200.0], "metric": "rowCount", "id": "rows_between", "name": "rows_between", "type": "library"}
    api.patch(f"/tables/{table['id']}", [{"op": "remove", "path": "/owners"}])
