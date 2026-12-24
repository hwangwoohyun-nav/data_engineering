"""notes/10-hooks.md 의 증거. hooks 의 실행 시점, run-operation, 아티팩트 구조, dbt retry."""
import json
import shutil

import pytest


def models(res):
    """1.12 부터 dbtRunner 결과에 on-run-start/end hook 노드가 함께 온다. 모델만 고른다."""
    return {r.node.name: r.status for r in res.result.results if r.node.resource_type == "model"}


@pytest.fixture(scope="module", autouse=True)
def seeded(dbt):
    dbt.run("seed")


def test_pre_and_post_hooks_wrap_the_model_and_see_this(dbt):
    dbt.run("run", "--select", "audited")
    audit = dbt.query("select phase, logged_at from main.model_audit where model = 'audited' order by logged_at")
    assert [p for p, _ in audit] == ["pre", "post"]
    (built_at,) = dbt.query("select built_at from audited")[0]
    assert audit[0][1] <= built_at <= audit[1][1]                                     # pre → 모델 → post
    run_sql = (dbt.target / "run/learn_dbt/models/10_hooks/audited.sql").read_text()
    assert "model_audit" not in run_sql                                               # hook 은 run SQL 파일에 안 들어간다 (별도 statement)


def test_on_run_end_receives_results_of_every_node(dbt):
    res = dbt.run("run", "--select", "audited", "hello")
    inv = json.loads((dbt.target / "run_results.json").read_text())["metadata"]["invocation_id"]
    rows = dbt.query(f"select node, status from main.run_log where invocation_id = '{inv}' order by node")
    assert rows == [("audited", "success"), ("hello", "success")]                     # hook 노드 자신은 results 에 없다
    assert [r.node.name for r in res.result.results] == ["learn_dbt-on-run-start-0", "audited", "hello", "learn_dbt-on-run-end-0"]   # dbtRunner 결과에는 있다
    assert dbt.query("select count(distinct invocation_id) from main.run_log") == [(3,)]   # seed + run 두 번


def test_run_operation_calls_a_macro_without_any_model(dbt):
    res = dbt.run("run-operation", "create_marker", "--args", "{name: ten}")
    assert res.success
    assert dbt.query("select count(*) from main.marker_ten") == [(1,)]
    assert dbt.query("select count(*) from main.run_log where node = 'create_marker'") == [(0,)]   # 노드가 아니라 results 에 없다


def test_run_results_and_manifest_artifacts(dbt):
    rr = json.loads((dbt.target / "run_results.json").read_text())
    assert set(rr) >= {"metadata", "results", "elapsed_time", "args"}
    assert rr["metadata"]["dbt_version"].startswith("1.12.")
    assert rr["args"]["which"] == "run-operation"                                     # 가장 최근 명령 (run-operation 도 run_results 를 쓴다)
    dbt.run("run", "--select", "+order_summary")
    rr = json.loads((dbt.target / "run_results.json").read_text())
    r = next(x for x in rr["results"] if x["unique_id"] == "model.learn_dbt.order_summary")
    assert set(r) >= {"status", "timing", "execution_time", "adapter_response", "message", "failures", "unique_id", "relation_name"}
    assert [t["name"] for t in r["timing"]] == ["compile", "execute"]
    m = json.loads((dbt.target / "manifest.json").read_text())
    assert set(m) >= {"nodes", "sources", "macros", "docs", "parent_map", "child_map", "selectors", "metadata"}
    assert "model.learn_dbt.order_summary" in m["child_map"]["model.learn_dbt.orders"]
    assert m["parent_map"]["model.learn_dbt.orders"] == ["seed.learn_dbt.raw_orders"]
    assert "macro.learn_dbt.to_cents" in m["macros"] and "macro.dbt_utils.generate_surrogate_key" in m["macros"]


def test_retry_reruns_only_the_failed_and_skipped_nodes(dbt):
    dbt.exec("drop table if exists raw.flag")
    res = dbt.run("run", "--select", "flaky+", "hello", ok=False)
    assert models(res) == {"hello": "success", "flaky": "error", "after_flaky": "skipped"}
    assert dbt.query("select node, status from main.run_log where status <> 'success' order by node") == [("after_flaky", "skipped"), ("flaky", "error")]   # on-run-end 는 실패해도 돈다

    state = dbt.workdir / "last_state"
    shutil.copytree(dbt.target, state, dirs_exist_ok=True)
    assert sorted(dbt.run("ls", "--output", "name", "--select", "result:error+", "--state", str(state)).result) == ["after_flaky", "flaky"]   # retry 의 원리

    dbt.exec("create schema if not exists raw")
    dbt.exec("create table raw.flag as select 1 as ok")
    res = dbt.run("retry")
    assert models(res) == {"flaky": "success", "after_flaky": "success"}             # hello 는 다시 안 돈다
    assert dbt.query("select n from after_flaky") == [(1,)]
