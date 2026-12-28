"""notes/16-dbt-airflow.md 의 증거. prefect-dbt 0.8 PrefectDbtRunner(dbt-core 1.12 + DuckDB) 와 Airflow 개념 비교."""
import json
import os
from datetime import datetime, timezone

import pytest
from conftest import api, flow_run, load_flows, task_runs, unique, wait_for
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings

F = load_flows("16_dbt_airflow")


@pytest.fixture
def dbt_env(tmp_path):
    """모듈 안 테스트마다 새 DuckDB 파일과 target 디렉터리."""
    db = tmp_path / "learn.duckdb"
    os.environ["LEARN_DUCKDB_PATH"] = str(db)
    return {"db": str(db), "target": str(tmp_path / "target")}


def asset_events(since, n=1):
    """since(UTC ISO) 이후의 duckdb 자산 이벤트 (저장은 비동기라 n 개까지 기다린다). related 에 flow-run/task-run 도 붙으므로 related.id 로 걸러도 된다."""
    def fetch():
        rows = api("POST", "/events/filter", json={"filter": {"event": {"prefix": ["prefect.asset."]}, "resource": {"id_prefix": ["duckdb://"]}, "occurred": {"since": since}}, "limit": 50})["events"]
        return rows if len(rows) >= n else None
    return wait_for(fetch, timeout=30, what="asset events")


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def test_settings_defaults_and_env_prefix(monkeypatch):
    """PrefectDbtSettings: project_dir 기본 cwd, profiles_dir 기본 ~/.dbt(없으면 cwd), target_path 기본 target, log_level info. 환경 변수 접두사 DBT_."""
    s = PrefectDbtSettings()
    assert s.project_dir == os.getcwd() or str(s.project_dir) == os.getcwd()
    assert str(s.target_path) == "target" and s.log_level.value == "info"
    monkeypatch.setenv("DBT_PROJECT_DIR", "/tmp/x")
    monkeypatch.setenv("DBT_LOG_LEVEL", "warn")
    s2 = PrefectDbtSettings()
    assert str(s2.project_dir) == "/tmp/x" and s2.log_level.value == "warn"


def test_runner_outside_flow_runs_dbt_without_task_runs(dbt_env):
    """플로우 밖에서 invoke() 하면 그냥 dbt 가 돈다: 태스크 런/자산 이벤트 없이 dbtRunnerResult 만 돌려준다 (manifest 는 project_dir 에서 파싱)."""
    before = len(api("POST", "/task_runs/filter", json={"task_runs": {"name": {"like_": "model "}}, "limit": 200}))
    runner = F.make_runner(dbt_env["target"])
    res = runner.invoke(["build"])
    assert res.success and len(res.result.results) == 6 and {str(r.status) for r in res.result.results} == {"success", "pass"}
    assert runner.project_name == "learn_prefect_dbt" and len(runner.manifest.nodes) == 6
    assert len(api("POST", "/task_runs/filter", json={"task_runs": {"name": {"like_": "model "}}, "limit": 200})) == before
    assert (os.path.join(dbt_env["target"], "run_results.json")) and os.path.exists(os.path.join(dbt_env["target"], "run_results.json"))


def test_runner_in_flow_creates_task_per_node_and_assets(dbt_env):
    """플로우 안에서는 dbt 노드마다 태스크 런('<resource_type> <name>', NO_CACHE) 이 생기고 seed/model 은 자산(materialize, by=dbt) 이 된다.
    자산 키 = '<adapter>://<database>/<schema>/<name>', 상류는 ref 그래프(seed→stg→fct), properties name/description/owners(meta.owner), payload 에 node_info."""
    since = now_iso()
    s = F.dbt_build(dbt_env["db"], dbt_env["target"], return_state=True)
    assert s.is_completed()
    r = s.result()
    assert r["success"] and set(r["statuses"].values()) == {"success", "pass"}
    trs = task_runs(str(s.state_details.flow_run_id), 6)
    names = sorted(t["name"] for t in trs)
    assert names == ["model fct_orders", "model stg_orders", "seed orders", "test not_null_fct_orders_customer", "test not_null_stg_orders_order_id", "test unique_stg_orders_order_id"]
    assert all(t["state"]["type"] == "COMPLETED" and t["cache_key"] is None for t in trs)
    evs = asset_events(since, n=5)                                                        # 3 materialization + 2 referenced (orders, stg)
    by_key = {}
    for e in evs:
        by_key.setdefault(e["resource"]["prefect.resource.id"], []).append(e)
    fct = next(e for e in by_key["duckdb://learn/main/fct_orders"] if e["event"] == "prefect.asset.materialization.succeeded")
    assert {r["prefect.resource.id"] for r in fct["related"] if r["prefect.resource.role"] == "asset"} == {"duckdb://learn/main/stg_orders"}
    assert [r["prefect.resource.id"] for r in fct["related"] if r["prefect.resource.role"] == "asset-materialized-by"] == ["dbt"]
    assert fct["resource"]["prefect.resource.name"] == "learn.main.fct_orders" and fct["resource"]["prefect.asset.owners"] == '["data-team"]'
    assert "고객별 결제 합계" in fct["resource"]["prefect.asset.description"]
    assert fct["payload"]["unique_id"] == "model.learn_prefect_dbt.fct_orders" and fct["payload"]["node_status"] == "success"
    stg = next(e for e in by_key["duckdb://learn/main/stg_orders"] if e["event"].endswith("succeeded"))
    assert {r["prefect.resource.id"] for r in stg["related"] if r["prefect.resource.role"] == "asset"} == {"duckdb://learn/main/orders"}
    assert {r["prefect.resource.role"] for r in fct["related"]} == {"asset", "asset-materialized-by", "flow-run", "task-run", "flow"}


def test_failure_marks_task_failed_and_raises(dbt_env):
    """모델이 실패하면 그 태스크 런은 Failed, 하류 테스트는 skipped(태스크 런 없음 또는 Completed?) → 아래 assert 로 확인. raise_on_failure=True 면 플로우도 실패,
    False 면 플로우는 Completed 이고 res.success 는 False."""
    since = now_iso()
    s = F.dbt_build(dbt_env["db"], dbt_env["target"], break_fct=True, return_state=True)
    assert s.is_failed()
    with pytest.raises(Exception, match="fct_orders|Failures detected|failed"):
        s.result()
    trs = task_runs(str(s.state_details.flow_run_id), 4)
    st = {t["name"]: t["state"]["name"] for t in trs}
    assert st["model fct_orders"] == "Failed" and st["model stg_orders"] == "Completed" and st["seed orders"] == "Completed"
    assert "test not_null_fct_orders_customer" not in st or st["test not_null_fct_orders_customer"] != "Completed"
    evs = asset_events(since, n=5)
    assert any(e["event"] == "prefect.asset.materialization.failed" and e["resource"]["prefect.resource.id"] == "duckdb://learn/main/fct_orders" for e in evs)

    s2 = F.dbt_build(dbt_env["db"], dbt_env["target"], break_fct=True, raise_on_failure=False, return_state=True)
    assert s2.is_completed()
    r = s2.result()
    assert r["success"] is False and r["statuses"]["model.learn_prefect_dbt.fct_orders"] == "error"
    assert [k for k, v in r["statuses"].items() if v == "skipped"] == [k for k in r["statuses"] if k.startswith("test.learn_prefect_dbt.not_null_fct_orders_customer")]


def test_hooks_on_run_start_post_model_on_run_end(dbt_env):
    """on_run_start(runner 에선 node_ids 비어 있음) / post_model(select=, 모델만, status) / on_run_end(run_results). 훅 예외는 삼켜진다. on_run_start(select=) 는 TypeError."""
    r = F.dbt_build(dbt_env["db"], dbt_env["target"], with_hooks=True)
    h = r["hooks"]
    assert h["run_start"] == [{"event": "run_start", "command": "build", "node_ids": []}]                     # runner 의 run_start 엔 node_ids 가 비어 있다
    assert h["post_model"] == [{"node_id": "model.learn_prefect_dbt.fct_orders", "status": "success", "error": None}]   # seed/test 는 안 온다
    assert h["run_end"][0]["status"] == "success" and h["run_end"][0]["results"] == sorted(r["statuses"]) and h["run_end"][0]["error"] is None
    assert r["success"]
    runner = F.make_runner(dbt_env["target"])
    with pytest.raises(TypeError):
        runner.on_run_start(select="tag:x")


def test_select_and_cli_flags(dbt_env):
    """invoke(['run', '--select', ...]) 처럼 dbt CLI 인자를 그대로 쓴다. --target-path 같은 플래그는 settings 보다 우선한다."""
    F.dbt_build(dbt_env["db"], dbt_env["target"], args=["seed"])
    s = F.dbt_build(dbt_env["db"], dbt_env["target"], args=["run", "--select", "stg_orders", "--target-path", dbt_env["target"] + "-cli"], return_state=True)
    r = s.result()
    assert list(r["statuses"]) == ["model.learn_prefect_dbt.stg_orders"]
    assert os.path.exists(os.path.join(dbt_env["target"] + "-cli", "run_results.json"))
    assert [t["name"] for t in task_runs(str(s.state_details.flow_run_id), 1)] == ["model stg_orders"]


def test_airflow_comparison_branching_mapping_flow_retry():
    """Airflow 비교: 분기는 if/else(안 탄 가지는 런 없음, Skipped 없음), expand() 대신 map(), XCom 대신 반환값, 플로우 수준 retries."""
    s = F.branching(100, return_state=True)
    assert s.result() == 6
    assert sorted(t["name"].split("-")[0] for t in task_runs(str(s.state_details.flow_run_id), 2)) == ["extract", "small_path"]   # big_path 런 없음
    assert F.fan_out(4) == [0, 1, 4, 9]
    key = unique("retry")
    s3 = F.flaky_flow(key, return_state=True)
    assert s3.result() == 2 and flow_run(str(s3.state_details.flow_run_id))["run_count"] == 2
    assert [x["name"] for x in api("GET", f"/flow_run_states/?flow_run_id={s3.state_details.flow_run_id}")] == ["Pending", "Running", "AwaitingRetry", "Running", "Completed"]      # 플로우 재시도는 Retrying 이름 없이 Running
