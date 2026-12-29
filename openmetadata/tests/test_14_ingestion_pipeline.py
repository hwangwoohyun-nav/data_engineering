"""notes/14-ingestion-pipeline.md 의 증거: IngestionPipeline → Airflow(--profile airflow) 배포/트리거/상태/로그, 내장 앱."""
import json
import socket
import subprocess
import time

import pytest
import requests

from conftest import OMError, SOURCE, unique, wait_for

AIRFLOW_URL = "http://127.0.0.1:18587"
AIRFLOW_AUTH = ("admin", "admin")  # compose 의 ingestion 컨테이너 기본 계정 (학습용)
ADMIN_CLAIM = "admin"


def docker_exec(cmd):
    r = subprocess.run(["docker", "exec", "-u", "root", "learn-om-ingestion", "sh", "-c", cmd], capture_output=True, text=True)
    return r.returncode, r.stdout


@pytest.fixture(scope="module")
def airflow(api):
    """서버 → ingestion(Airflow 3) 클라이언트가 살아 있어야 한다. 없으면 skip."""
    with socket.socket() as s:
        s.settimeout(1)
        if s.connect_ex(("127.0.0.1", 18587)) != 0:
            pytest.skip("Airflow(ingestion) 컨테이너가 없다: docker compose --profile airflow up -d --wait")
    st = api.get("/services/ingestionPipelines/status")
    if st.get("code") != 200:
        pytest.skip(f"pipeline service client 가 아직 안 붙었다: {st}")
    token = requests.post(f"{AIRFLOW_URL}/auth/token", json={"username": AIRFLOW_AUTH[0], "password": AIRFLOW_AUTH[1]}, timeout=10).json()["access_token"]
    return {"status": st, "headers": {"Authorization": f"Bearer {token}"}}


def dag(airflow, name):
    r = requests.get(f"{AIRFLOW_URL}/api/v2/dags/{name}", headers=airflow["headers"], timeout=10)
    return r.json() if r.ok else None


def dag_runs(airflow, name):
    return requests.get(f"{AIRFLOW_URL}/api/v2/dags/{name}/dagRuns", headers=airflow["headers"], timeout=10).json().get("dag_runs", [])


def make_service(api, registry, password=SOURCE["password"], username=SOURCE["user"]):
    return registry.add("/services/databaseServices", api.put("/services/databaseServices", {"name": unique("ip"), "serviceType": "Postgres", "connection": {"config": {
        "type": "Postgres", "username": username, "authType": {"password": password}, "hostPort": "source:5432", "database": "shop"}}}))


def make_pipeline(api, service, pipeline_type="metadata", config=None, name=None, **airflow_config):
    return api.post("/services/ingestionPipelines", {"name": name or unique("dag"), "pipelineType": pipeline_type, "service": {"id": service["id"], "type": "databaseService"},
                                                      "sourceConfig": {"config": config or {"type": "DatabaseMetadata"}},
                                                      "airflowConfig": {"scheduleInterval": "0 2 * * *", "startDate": "2026-12-29T00:00:00Z", **airflow_config}})


def wait_run(api, pipeline, run_id, timeout=300):
    def finished():
        s = api.get(f"/services/ingestionPipelines/{pipeline['fullyQualifiedName']}/pipelineStatus", startTs=0, endTs=int(time.time() * 1000) + 10**8)["data"]
        return s[0] if s and s[0]["runId"] == run_id and s[0]["pipelineState"] in ("success", "failed", "partialSuccess") else None
    return wait_for(finished, timeout=timeout, interval=3, what=f"run {run_id}")


@pytest.fixture(scope="module")
def pipelines(api, registry, airflow):
    """서비스 하나 + 그 아래 파이프라인들. 끝나면 파이프라인을 먼저 지운다(DAG 삭제)."""
    svc = make_service(api, registry)
    created = []
    yield {"service": svc, "created": created}
    for p in created:
        try:
            api.delete(f"/services/ingestionPipelines/{p['id']}", hardDelete="true")
        except OMError as e:
            if e.status != 404:
                raise


def test_client_status_and_pipeline_entity(api, registry, airflow, pipelines):
    assert airflow["status"] == {"code": 200, "platform": "Airflow", "version": "2.1.2.0"}  # 플랫폼은 서버 설정(pipelineServiceClientConfiguration) 으로 정해진다
    svc = pipelines["service"]
    assert api.get(f"/services/databaseServices/{svc['id']}")["connection"]["config"]["authType"]["password"] == "*********"  # 02장: admin 에겐 마스킹
    with pytest.raises(OMError) as e:
        api.post("/services/ingestionPipelines", {"name": "x", "pipelineType": "metadata", "service": {"id": svc["id"], "type": "databaseService"},
                                                  "sourceConfig": {"config": {"type": "DatabaseMetadata"}}, "airflowConfig": {"scheduleInterval": "0 2 * * *", "startDate": "2026-12-29"}})
    assert e.value.status == 400  # startDate 는 date-time (날짜만 주면 Invalid request format)
    p = make_pipeline(api, svc, config={"type": "DatabaseMetadata", "schemaFilterPattern": {"includes": ["^sales$"]}})
    pipelines["created"].append(p)
    pipelines["meta"] = p
    assert p["fullyQualifiedName"] == f"{svc['name']}.{p['name']}" and p["deployed"] is False and p["enabled"] is True and p["provider"] == "user"
    assert p["airflowConfig"] == {"pausePipeline": False, "concurrency": 1, "startDate": "2026-12-29T00:00:00.000000Z", "pipelineTimezone": "UTC", "retries": 0, "retryDelay": 300,
                                  "pipelineCatchup": False, "scheduleInterval": "0 2 * * *", "maxActiveRuns": 1, "workflowDefaultView": "tree", "workflowDefaultViewOrientation": "LR"}
    assert "openMetadataServerConnection" not in p  # 서버 연결/토큰은 엔티티가 아니라 배포 시점에 채워진다
    assert [x["name"] for x in api.get(f"/services/databaseServices/{svc['id']}", fields="pipelines")["pipelines"]] == [p["name"]]
    assert dag(airflow, p["name"]) is None  # 만들기만 해선 Airflow 에 없다


def test_deploy_writes_dag_and_config(api, registry, airflow, pipelines):
    p = pipelines["meta"]
    r = api.post(f"/services/ingestionPipelines/deploy/{p['id']}", {})
    assert r["platform"] == "Airflow" and r["code"] == 200 and f"Workflow [{p['name']}] has been created" in r["reason"]
    assert api.get(f"/services/ingestionPipelines/{p['id']}")["deployed"] is True
    d = wait_for(lambda: dag(airflow, p["name"]), timeout=120, interval=3, what="airflow dag")  # DAG 파일이 파싱될 때까지
    assert d["dag_id"] == p["name"] and d["fileloc"] == f"/opt/airflow/dags/{p['name']}.py" and d["timetable_summary"] == "0 2 * * *" and d["is_paused"] is False and d["owners"] == ["openmetadata"]
    rc, py = docker_exec(f"cat /opt/airflow/dags/{p['name']}.py")
    if rc == 0:
        assert f'WorkflowFactory.create("/opt/airflow/dag_generated_configs/{p["name"]}.json")' in py and "workflow.generate_dag(globals())" in py  # DAG 파일은 10줄짜리 j2 템플릿
        cfg = json.loads(docker_exec(f"cat /opt/airflow/dag_generated_configs/{p['name']}.json")[1])
        assert cfg["openMetadataServerConnection"]["hostPort"] == "http://om-server:8585/api" and cfg["openMetadataServerConnection"]["securityConfig"]["jwtToken"].startswith("eyJ")
        assert "connection" not in cfg["service"] and cfg["service"]["name"] == pipelines["service"]["name"]  # 접속 정보는 실행 때 서버에서 받는다
    # DAG id = 파이프라인 name (서비스 무관) → 다른 서비스의 같은 이름은 배포가 거부된다
    other = make_service(api, registry)
    dup = make_pipeline(api, other, name=p["name"])
    pipelines["created"].append(dup)
    with pytest.raises(OMError) as e:
        api.post(f"/services/ingestionPipelines/deploy/{dup['id']}", {})
    assert e.value.status == 400 and "knows it by the same name as the deployed pipeline" in e.value.message
    # 배포된 파이프라인을 PATCH 하면 서버가 바로 다시 배포한다 (deploy 를 또 부를 필요 없음)
    api.patch(f"/services/ingestionPipelines/{p['id']}", [{"op": "replace", "path": "/airflowConfig/scheduleInterval", "value": "0 5 * * *"}])
    assert api.get(f"/services/ingestionPipelines/{p['id']}")["deployed"] is True
    assert wait_for(lambda: dag(airflow, p["name"])["timetable_summary"] == "0 5 * * *" or None, timeout=120, interval=3, what="redeploy by patch")


def test_trigger_status_and_logs(api, airflow, pipelines):
    p, svc = pipelines["meta"], pipelines["service"]
    r = api.post(f"/services/ingestionPipelines/trigger/{p['id']}", {})
    assert r["code"] == 200 and "has been triggered" in r["reason"] and r["runId"]
    st = wait_run(api, p, r["runId"])
    assert st["pipelineState"] == "success" and st["timestamp"] == st["startDate"] and st["endDate"] > st["startDate"]
    steps = {s["name"]: s for s in st["status"]}
    assert steps["Postgres"]["errors"] == 0 and steps["Postgres"]["filtered"] >= 1 and steps["Postgres"]["records"] >= 4  # 소스 단계 요약 (02장 workflow_summary 와 같은 것)
    assert {"OpenMetadata"} <= set(steps) and "yield_table" in steps["Postgres"]["operationMetrics"]["stage_process"]
    assert {t["name"] for t in api.get("/tables", database=f"{svc['name']}.shop", limit=50)["data"]} >= {"customers", "orders", "order_items"}
    assert api.get(f"/services/ingestionPipelines/{p['id']}", fields="pipelineStatuses")["pipelineStatuses"][0]["runId"] == r["runId"]  # 마지막 실행 하나(목록)
    assert api.get(f"/services/ingestionPipelines/{p['fullyQualifiedName']}/pipelineStatus/{r['runId']}")["pipelineState"] == "success"
    last = api.get(f"/services/ingestionPipelines/logs/{p['id']}/last")
    assert set(last) == {"ingestion_task", "total"} and "Workflow finished in time" in last["ingestion_task"]
    by_run = api.get(f"/services/ingestionPipelines/logs/{p['fullyQualifiedName']}/{r['runId']}")
    assert "Pre Execute" in by_run["logs"] and by_run["total"] == "1"
    runs = dag_runs(airflow, p["name"])
    assert [(x["run_type"], x["state"]) for x in runs] == [("manual", "success")]
    tasks = requests.get(f"{AIRFLOW_URL}/api/v2/dags/{p['name']}/dagRuns/{runs[0]['dag_run_id']}/taskInstances", headers=airflow["headers"], timeout=10).json()["task_instances"]
    assert [(t["task_id"], t["state"]) for t in tasks] == [("ingestion_task", "success")]  # DAG 는 태스크 하나
    with pytest.raises(OMError) as e:
        api.post(f"/services/ingestionPipelines/kill/{p['id']}", {})
    assert e.value.status == 400 and "has no running or pending runs" in e.value.message


def test_toggle_profiler_and_failure(api, registry, airflow, pipelines):
    p, svc = pipelines["meta"], pipelines["service"]
    assert api.post(f"/services/ingestionPipelines/toggleIngestion/{p['id']}", {})["enabled"] is False and dag(airflow, p["name"])["is_paused"] is True  # enabled ↔ Airflow pause
    assert api.post(f"/services/ingestionPipelines/toggleIngestion/{p['id']}", {})["enabled"] is True and dag(airflow, p["name"])["is_paused"] is False
    # 다른 타입(profiler): 만들 때는 sourceConfig 를 검사하지 않고 배포 때 Airflow 쪽 pydantic 이 거부한다
    bad_cfg = make_pipeline(api, svc, "profiler", {"type": "Profiler", "computeMetrics": True})
    pipelines["created"].append(bad_cfg)
    with pytest.raises(OMError) as e:
        api.post(f"/services/ingestionPipelines/deploy/{bad_cfg['id']}", {})
    assert e.value.status == 400 and "Extra parameter 'computeMetrics'" in e.value.message
    prof = make_pipeline(api, svc, "profiler", {"type": "Profiler", "schemaFilterPattern": {"includes": ["^sales$"]}, "tableFilterPattern": {"includes": ["^orders$"]},
                                                 "profileSampleConfig": {"sampleConfigType": "STATIC", "config": {"profileSampleType": "PERCENTAGE", "profileSample": 100}}})
    pipelines["created"].append(prof)
    bulk = api.post("/services/ingestionPipelines/bulk/deploy", [p["id"], prof["id"]])
    assert [b["code"] for b in bulk] == [200, 200]
    st = wait_run(api, prof, api.post(f"/services/ingestionPipelines/trigger/{prof['id']}", {})["runId"])
    assert st["pipelineState"] == "success" and {s["name"] for s in st["status"]} == {"OpenMetadata Service", "Profiler", "OpenMetadata"}
    assert api.get(f"/tables/{svc['name']}.shop.sales.orders/tableProfile/latest")["profile"]["rowCount"] == 120.0
    assert {x["name"] for x in api.get("/services/ingestionPipelines", service=svc["name"], pipelineType="profiler", limit=10)["data"]} == {prof["name"], bad_cfg["name"]}  # 배포 실패한 것도 엔티티는 남는다
    # 실패하는 파이프라인: 상태 failed, status 비어 있음, 로그에 원인
    bad = make_service(api, registry, password="wrong", username="nobody")
    fp = make_pipeline(api, bad)
    pipelines["created"].append(fp)
    api.post(f"/services/ingestionPipelines/deploy/{fp['id']}", {})
    st = wait_run(api, fp, api.post(f"/services/ingestionPipelines/trigger/{fp['id']}", {})["runId"])
    assert st["pipelineState"] == "failed" and st["status"] == []
    assert "password authentication failed" in api.get(f"/services/ingestionPipelines/logs/{fp['id']}/last")["ingestion_task"]
    # UI 의 "Test Connection" = automations workflow 를 Airflow 로 실행
    w = api.post("/automations/workflows", {"name": unique("tc"), "workflowType": "TEST_CONNECTION",
                                           "request": {"connection": bad["connection"], "serviceType": "Database", "connectionType": "Postgres", "serviceName": bad["name"]}})
    registry.add("/automations/workflows", w)
    assert api.post(f"/automations/workflows/trigger/{w['id']}", {})["platform"] == "Airflow"
    done = wait_for(lambda: (x := api.get(f"/automations/workflows/{w['id']}")) if api.get(f"/automations/workflows/{w['id']}")["status"] in ("Successful", "Failed") else None, timeout=180, interval=3, what="test connection")
    step = done["response"]["steps"][0]
    assert done["status"] == "Failed" and step["name"] == "CheckAccess" and step["passed"] is False and step["diagnosis"]["title"] == "Authentication failed" and "password authentication failed" in step["errorLog"]


def test_delete_removes_dag(api, airflow, pipelines):
    p = pipelines["meta"]
    api.delete(f"/services/ingestionPipelines/{p['id']}", hardDelete="true")
    pipelines["created"].remove(p)
    assert wait_for(lambda: dag(airflow, p["name"]) is None or None, timeout=60, interval=2, what="dag gone")
    rc, out = docker_exec(f"ls /opt/airflow/dags/{p['name']}.py /opt/airflow/dag_generated_configs/{p['name']}.json 2>&1")
    assert rc != 0 or "No such file" in out


def test_internal_apps(api):
    """내장 앱(SearchIndexing 등) 은 Airflow 없이 서버 안(Quartz) 에서 돈다."""
    installed = {a["name"]: a for a in api.get("/apps", limit=50)["data"]}
    assert {"SearchIndexingApplication", "DataInsightsApplication", "DataRetentionApplication"} <= set(installed)
    assert set(installed) <= {a["name"] for a in api.get("/apps/marketplace", limit=50)["data"]}  # marketplace 정의 중 설치된 것
    app = api.get("/apps/name/SearchIndexingApplication", fields="*")
    assert app["appType"] == "internal" and app["scheduleType"] == "ScheduledOrManual" and app["className"].endswith(".SearchIndexApp") and app["bot"]["name"] == "SearchIndexingApplicationBot"
    assert app["appSchedule"] == {"scheduleTimeline": "Custom", "cronExpression": "30 0 * * 0"} and app["appConfiguration"]["entities"] == ["all"]
    before = int(time.time() * 1000)
    api.post("/apps/trigger/SearchIndexingApplication", {"entities": ["tag", "classification"], "recreateIndex": False})  # 설정 일부를 이번 실행에만 덮어쓴다
    run = wait_for(lambda: (r := api.get("/apps/name/SearchIndexingApplication/status", limit=1)["data"]) and r[0]["startTime"] >= before and r[0]["status"] in ("success", "failed") and r[0] or None,
                   timeout=120, interval=2, what="app run")
    assert run["status"] == "success" and run["runType"] == "OnDemandJob" and run["triggeredBy"] == ADMIN_CLAIM and run["config"]["entities"] == ["tag", "classification"]
    stats = run["successContext"]["stats"]["jobStats"]
    assert stats["totalRecords"] == stats["successRecords"] > 0 and stats["failedRecords"] == 0
    assert api.get("/apps/name/SearchIndexingApplication/runs/latest")["startTime"] == run["startTime"] and api.get("/apps/name/SearchIndexingApplication/logs")["startTime"] == run["startTime"]  # logs 는 로그가 아니라 마지막 실행 기록
    # POST /apps/schedule/{name} 은 200 이지만 appSchedule 을 바꾸지 않는다(Quartz 잡을 다시 거는 것). 스케줄 변경은 PATCH
    r = api.req("POST", "/apps/schedule/SearchIndexingApplication", json={"scheduleTimeline": "Custom", "cronExpression": "0 3 * * *"}, raw=True)
    assert r.status_code == 200 and r.text == "App is Scheduled." and api.get("/apps/name/SearchIndexingApplication")["appSchedule"] == app["appSchedule"]
    api.patch(f"/apps/{app['id']}", [{"op": "replace", "path": "/appSchedule/cronExpression", "value": "0 3 * * *"}])
    try:
        assert api.get("/apps/name/SearchIndexingApplication")["appSchedule"]["cronExpression"] == "0 3 * * *"
    finally:
        api.patch(f"/apps/{app['id']}", [{"op": "replace", "path": "/appSchedule/cronExpression", "value": app["appSchedule"]["cronExpression"]}])
    assert api.get("/apps/name/SearchIndexingApplication")["appSchedule"] == app["appSchedule"]
    with pytest.raises(OMError) as e:
        api.post("/apps", {"name": "CacheWarmupApplication", "appSchedule": {"scheduleTimeline": "Custom", "cronExpression": "0 4 * * *"}})
    assert e.value.status == 400 and "App is not enabled" in e.value.message  # marketplace 에 있어도 서버 설정에서 켜야 설치된다
