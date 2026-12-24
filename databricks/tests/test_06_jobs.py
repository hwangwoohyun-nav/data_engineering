"""notes/06-jobs.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.
앞부분은 SDK 의 jobs 모델과 실행 수명주기(mock REST), 뒷부분은 bundle 로 정의한 다중 태스크 잡이 API JSON 으로 바뀌는 모습."""
import dataclasses
import json
import os
import subprocess
import textwrap

import pytest
from databricks.sdk import WorkspaceClient, errors
from databricks.sdk.core import Config
from databricks.sdk.service import jobs
from databricks.sdk.service.compute import ClusterSpec

from test_05_bundles import BundleWorkspace


def etl_settings():
    cluster = ClusterSpec(spark_version="16.4.x-scala2.12", node_type_id="i3.xlarge", num_workers=2)
    tasks = [
        jobs.Task(task_key="extract", job_cluster_key="shared",
                  notebook_task=jobs.NotebookTask(notebook_path="/Repos/x/extract", base_parameters={"day": "{{job.parameters.day}}"})),
        jobs.Task(task_key="load", job_cluster_key="shared", depends_on=[jobs.TaskDependency(task_key="extract")],
                  spark_python_task=jobs.SparkPythonTask(python_file="/Workspace/x/load.py"),
                  max_retries=2, min_retry_interval_millis=10_000, retry_on_timeout=True, timeout_seconds=600),
        jobs.Task(task_key="check", depends_on=[jobs.TaskDependency(task_key="load")],
                  condition_task=jobs.ConditionTask(op=jobs.ConditionTaskOp.GREATER_THAN, left="{{tasks.load.values.rows}}", right="0")),
        jobs.Task(task_key="notify", depends_on=[jobs.TaskDependency(task_key="check", outcome="true")],
                  sql_task=jobs.SqlTask(warehouse_id="wh1", query=jobs.SqlTaskQuery(query_id="q1"))),
    ]
    return jobs.JobSettings(name="etl", tasks=tasks, job_clusters=[jobs.JobCluster(job_cluster_key="shared", new_cluster=cluster)],
                            parameters=[jobs.JobParameterDefinition(name="day", default="2026-01-01")],
                            schedule=jobs.CronSchedule(quartz_cron_expression="0 0 2 * * ?", timezone_id="UTC"), max_concurrent_runs=1)


def test_job_settings_serialize_to_the_api_json_and_dict_roundtrip_is_exact_but_dataclass_is_not():
    settings = etl_settings()
    d = settings.as_dict()
    assert sorted(d) == ["job_clusters", "max_concurrent_runs", "name", "parameters", "schedule", "tasks"]      # None 필드는 빠진다
    assert d["tasks"][1] == {"depends_on": [{"task_key": "extract"}], "job_cluster_key": "shared", "max_retries": 2, "min_retry_interval_millis": 10000,
                             "retry_on_timeout": True, "spark_python_task": {"python_file": "/Workspace/x/load.py"}, "task_key": "load", "timeout_seconds": 600}
    assert d["tasks"][2]["condition_task"] == {"left": "{{tasks.load.values.rows}}", "op": "GREATER_THAN", "right": "0"}   # enum → 문자열
    assert d["tasks"][3]["depends_on"] == [{"outcome": "true", "task_key": "check"}]
    back = jobs.JobSettings.from_dict(d)
    assert back.as_dict() == d
    assert back != settings                                                                                      # from_dict 는 리스트 필드를 None 대신 [] 로 채운다
    assert (settings.environments, back.environments) == (None, [])
    with pytest.raises(ValueError):
        jobs.ConditionTaskOp("NOPE")


@pytest.fixture
def ws(mock_ws):
    client = WorkspaceClient(config=Config(host=mock_ws.host, token="t", retry_timeout_seconds=1, http_timeout_seconds=2))
    return mock_ws, client


def test_run_now_returns_a_wait_and_a_failed_result_state_does_not_raise(ws):
    m, w = ws
    seen = {"create": None, "run_now": None, "polls": 0}
    m.route("POST", "/api/2.2/jobs/create", lambda r: (seen.__setitem__("create", json.loads(r["body"])), (200, {"job_id": 42}))[1])
    m.route("POST", "/api/2.2/jobs/run-now", lambda r: (seen.__setitem__("run_now", json.loads(r["body"])), (200, {"run_id": 7, "number_in_job": 7}))[1])

    def runs_get(r):
        seen["polls"] += 1
        state = [{"life_cycle_state": "PENDING"}, {"life_cycle_state": "RUNNING"},
                 {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS", "state_message": ""}][min(seen["polls"], 3) - 1]
        return 200, {"run_id": 7, "job_id": 42, "state": state, "run_page_url": "http://x/run/7"}

    m.route("GET", "/api/2.2/jobs/runs/get", runs_get)
    s = etl_settings()
    assert w.jobs.create(name=s.name, tasks=s.tasks, job_clusters=s.job_clusters, parameters=s.parameters, schedule=s.schedule).job_id == 42
    assert seen["create"]["tasks"][1]["depends_on"] == [{"task_key": "extract"}] and "max_concurrent_runs" not in seen["create"]   # 넘긴 것만 보낸다

    wait = w.jobs.run_now(job_id=42, job_parameters={"day": "2026-02-02"})
    assert type(wait).__name__ == "Wait" and wait.run_id == 7 and seen["polls"] == 0
    assert seen["run_now"] == {"job_id": 42, "job_parameters": {"day": "2026-02-02"}}
    run = wait.result()
    assert (run.state.life_cycle_state, run.state.result_state, seen["polls"]) == (jobs.RunLifeCycleState.TERMINATED, jobs.RunResultState.SUCCESS, 3)

    m.route("GET", "/api/2.2/jobs/runs/get", lambda r: (200, {"run_id": 7, "state": {"life_cycle_state": "TERMINATED", "result_state": "FAILED", "state_message": "Task load failed"}}))
    run = w.jobs.run_now_and_wait(job_id=42)                                   # 예외가 아니다: 수명주기는 끝났으니까
    assert run.state.result_state == jobs.RunResultState.FAILED and run.state.state_message == "Task load failed"
    m.route("GET", "/api/2.2/jobs/runs/get", lambda r: (200, {"run_id": 7, "state": {"life_cycle_state": "INTERNAL_ERROR", "state_message": "cluster died"}}))
    with pytest.raises(errors.OperationFailed, match="failed to reach TERMINATED or SKIPPED, got RunLifeCycleState.INTERNAL_ERROR"):
        w.jobs.run_now_and_wait(job_id=42)


def test_one_time_submit_and_run_output(ws):
    m, w = ws
    seen = {}
    m.route("POST", "/api/2.2/jobs/runs/submit", lambda r: (seen.__setitem__("submit", json.loads(r["body"])), (200, {"run_id": 8}))[1])
    m.route("GET", "/api/2.2/jobs/runs/get-output", {"metadata": {"run_id": 71}, "notebook_output": {"result": "42", "truncated": False}, "logs": "hello"})
    task = jobs.SubmitTask(task_key="t", spark_python_task=jobs.SparkPythonTask(python_file="/x.py"), new_cluster=etl_settings().job_clusters[0].new_cluster)
    assert w.jobs.submit(run_name="adhoc", tasks=[task]).run_id == 8 and sorted(seen["submit"]) == ["run_name", "tasks"]   # 잡을 만들지 않는 일회성 실행
    out = w.jobs.get_run_output(71)
    assert (out.notebook_output.result, out.logs) == ("42", "hello")              # dbutils.notebook.exit("42") 의 값


BUNDLE = textwrap.dedent("""
    bundle:
      name: wf
    variables:
      warehouse_id:
        default: wh-dev
    resources:
      pipelines:
        silver:
          name: silver_${bundle.target}
          catalog: main
          schema: silver
          serverless: true
          libraries:
            - file:
                path: ./src/pipe.py
      jobs:
        etl:
          name: etl
          trigger:
            file_arrival:
              url: /Volumes/main/raw/landing/
          environments:
            - environment_key: py
              spec:
                client: "2"
                dependencies: ["requests==2.32.3"]
          tasks:
            - task_key: extract
              environment_key: py
              spark_python_task:
                python_file: ./src/etl.py
            - task_key: refresh
              depends_on: [{task_key: extract}]
              pipeline_task:
                pipeline_id: ${resources.pipelines.silver.id}
            - task_key: gate
              depends_on: [{task_key: refresh}]
              condition_task:
                op: GREATER_THAN
                left: "{{tasks.extract.values.rows}}"
                right: "0"
            - task_key: report
              depends_on: [{task_key: gate, outcome: "true"}]
              sql_task:
                warehouse_id: ${var.warehouse_id}
                file:
                  path: ./src/report.sql
            - task_key: fanout
              depends_on: [{task_key: gate, outcome: "true"}]
              for_each_task:
                inputs: '["a","b","c"]'
                concurrency: 2
                task:
                  task_key: fanout_iteration
                  environment_key: py
                  spark_python_task:
                    python_file: ./src/etl.py
                    parameters: ["--part", "{{input}}"]
    targets:
      dev:
        mode: development
        default: true
      prod:
        mode: production
        variables:
          warehouse_id: wh-prod
        run_as:
          service_principal_name: sp-etl
""")


@pytest.fixture
def bundle(mock_ws, cli, tmp_path, monkeypatch):
    ws = BundleWorkspace(mock_ws)
    mock_ws.route("POST", "/api/2.0/pipelines", lambda r: (ws.jobs.__setitem__("pipeline", json.loads(r["body"])), (200, {"pipeline_id": "pipe-123"}))[1])
    mock_ws.route_prefix("GET", "/api/2.0/pipelines/", lambda r: (200, {"pipeline_id": "pipe-123", "state": "IDLE", "spec": ws.jobs.get("pipeline", {})}))
    root = tmp_path / "wf"
    (root / "src").mkdir(parents=True)
    for name in ("etl.py", "pipe.py", "report.sql"):
        (root / "src" / name).write_text("-- or python\n")
    (root / "databricks.yml").write_text(BUNDLE)
    monkeypatch.setenv("DATABRICKS_HOST", mock_ws.host)
    monkeypatch.setenv("DATABRICKS_TOKEN", "t")

    def run(*args):
        r = subprocess.run([cli, *args], cwd=root, env=os.environ, capture_output=True, text=True, timeout=120)
        return r.returncode, r.stdout, r.stderr

    def validate(*args):
        rc, out, err = run("bundle", "validate", "-o", "json", *args)
        assert rc == 0, err
        return json.loads(out)

    return ws, run, validate


def test_bundle_renders_task_types_references_and_mode_specific_fields(bundle):
    ws, run, validate = bundle
    j = validate()
    job = j["resources"]["jobs"]["etl"]
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert job["trigger"] == {"file_arrival": {"url": "/Volumes/main/raw/landing/"}, "pause_status": "PAUSED"}                 # dev: 트리거도 정지
    assert j["resources"]["pipelines"]["silver"]["name"] == "[dev me] silver_dev"
    assert tasks["refresh"]["pipeline_task"]["pipeline_id"] == "${resources.pipelines.silver.id}"                             # validate 단계엔 아직 id 가 없다
    assert tasks["report"]["sql_task"] == {"file": {"path": "/Workspace/Users/me@example.com/.bundle/wf/dev/files/src/report.sql"}, "warehouse_id": "wh-dev"}
    assert tasks["fanout"]["for_each_task"]["task"]["spark_python_task"]["parameters"] == ["--part", "{{input}}"]
    assert job["environments"] == [{"environment_key": "py", "spec": {"client": "2", "dependencies": ["requests==2.32.3"]}}]   # 서버리스 환경
    assert "run_as" not in job

    j = validate("-t", "prod")
    job = j["resources"]["jobs"]["etl"]
    assert job["trigger"]["pause_status"] == "UNPAUSED" and job["run_as"] == {"service_principal_name": "sp-etl"}
    assert {t["task_key"]: t for t in job["tasks"]}["report"]["sql_task"]["warehouse_id"] == "wh-prod"
    rc, out, err = run("bundle", "validate", "-t", "prod")
    assert 'Warning: run_as identity "sp-etl" is not in bundle top-level permissions' in out + err


def test_deploy_creates_the_pipeline_first_and_substitutes_its_id_into_the_job(bundle):
    ws, run, validate = bundle
    rc, out, err = run("bundle", "deploy", "-t", "dev")
    assert rc == 0, err
    assert "Created pipelines.silver" in out + err and "Created jobs.etl" in out + err and "Resources: 2 created" in out + err
    order = [c[1] for c in ws.api_calls() if c[1] in ("/api/2.0/pipelines", "/api/2.2/jobs/create")]
    assert order == ["/api/2.0/pipelines", "/api/2.2/jobs/create"]                                               # 참조되는 리소스부터
    job = [v for k, v in ws.jobs.items() if k != "pipeline"][0]
    assert [t["pipeline_task"] for t in job["tasks"] if "pipeline_task" in t] == [{"pipeline_id": "pipe-123"}]   # 생성된 id 로 치환
    assert sorted(ws.jobs["pipeline"]) == ["catalog", "channel", "deployment", "development", "edition", "libraries", "name", "schema", "serverless", "tags"]
    assert ws.jobs["pipeline"]["development"] is True and ws.jobs["pipeline"]["name"] == "[dev me] silver_dev"
