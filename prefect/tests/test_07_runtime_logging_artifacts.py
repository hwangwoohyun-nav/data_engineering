"""notes/07-runtime-logging-artifacts.md 의 증거. prefect.runtime / run context, 로그 API 전송, 아티팩트 버전/조회."""
import logging
import os
import subprocess
import sys
import time

import pytest
from conftest import ROOT, api, flow_run, load_flows, prefect_cli, task_runs, unique, wait_for
from prefect.context import FlowRunContext, TaskRunContext, get_run_context
from prefect.exceptions import MissingContextError
from prefect.logging import disable_run_logger, get_run_logger
from prefect.runtime import deployment, flow_run as rt_flow_run, task_run as rt_task_run

F = load_flows("07_runtime_logging_artifacts")


def logs_for(flow_run_id, n=None, timeout=20):
    def fetch():
        body = {"logs": {"flow_run_id": {"any_": [flow_run_id]}}, "limit": 200, "sort": "TIMESTAMP_ASC"}
        rows = api("POST", "/logs/filter", json=body)
        return rows if (n is None or len(rows) >= n) else None
    return wait_for(fetch, timeout=timeout, what=f"{n} logs of {flow_run_id}")


def test_runtime_outside_run_has_defaults():
    """런 밖에서는 runtime 속성이 기본값(None/0/[]) 이고 get_run_context() 는 MissingContextError. 하위 Context.get() 은 None."""
    assert rt_flow_run.name is None and rt_flow_run.id is None and rt_flow_run.parameters == {}
    assert rt_task_run.run_count == 0 and rt_task_run.tags == [] and deployment.name is None
    assert FlowRunContext.get() is None and TaskRunContext.get() is None
    with pytest.raises(MissingContextError):
        get_run_context()
    with pytest.raises(MissingContextError):
        get_run_logger()


def test_runtime_inside_flow_and_task():
    """플로우 안: flow_run.name/id/parameters/flow_name/run_count=1, deployment 는 None, root == 자기 id, 컨텍스트는 FlowRunContext(= EngineContext 별칭).
    태스크 안: task_run.* 과 flow_run.* 둘 다 보이고 get_run_context() 는 TaskRunContext 를 우선 돌려준다(스레드 풀에서도 FlowRunContext 가 보인다)."""
    s = F.learn_runtime(7, return_state=True)
    r = s.result()
    fr = flow_run(s.state_details.flow_run_id)
    assert r["name"] == fr["name"] and r["id"] == fr["id"] and r["flow_name"] == "learn-runtime"
    assert r["params"] == {"x": 7} and r["run_count"] == 1 and r["tags"] == [] and r["scheduled"] is not None
    assert r["parent"] is None and r["root"] == r["id"] and r["deployment"] is None and r["deployment_id"] is None
    assert r["api_url"].endswith(f"/flow-runs/flow-run/{r['id']}") and "127.0.0.1:14200" in r["ui_url"]
    assert r["ctx_type"] == "EngineContext" and r["task_ctx_in_flow"] is False and len(r["version"]) == 32
    t = r["task"]
    assert t["task_name"] == "runtime_in_task" and t["task_params"] == {"y": 2} and t["task_run_count"] == 1
    assert t["task_run_name"].startswith("runtime_in_task-") and t["ctx_type"] == "TaskRunContext"
    assert t["flow_run_name_from_task"] == fr["name"] and t["flow_params_from_task"] == {"x": 7}
    assert t["flow_ctx_in_task"] is True and t["task_ctx_in_task"] is True
    (tr,) = task_runs(s.state_details.flow_run_id, n=1)
    assert t["task_id"] == tr["id"]


def test_runtime_in_subflow_sees_parent():
    """서브플로우 안에서는 parent_flow_run_id 가 부모 id, root_flow_run_id 도 부모 id."""
    r = F.learn_runtime_child()
    assert r["child"]["parent"] == r["parent_id"] and r["child"]["root"] == r["parent_id"] and r["child"]["id"] != r["parent_id"]


def test_runtime_mock_via_env(monkeypatch):
    """PREFECT__RUNTIME__FLOW_RUN__<KEY> 환경 변수로 런타임 값을 흉내 낼 수 있다 (런 밖에서). 런 안에서도 그 값이 이긴다."""
    monkeypatch.setenv("PREFECT__RUNTIME__FLOW_RUN__NAME", "mocked-name")
    monkeypatch.setenv("PREFECT__RUNTIME__FLOW_RUN__RUN_COUNT", "9")
    monkeypatch.setenv("PREFECT__RUNTIME__FLOW_RUN__MADE_UP", "x")
    assert rt_flow_run.name == "mocked-name" and rt_flow_run.run_count == 9 and rt_flow_run.made_up == "x"
    r = F.learn_runtime(1)
    assert r["name"] == "mocked-name" and r["run_count"] == 9
    monkeypatch.delenv("PREFECT__RUNTIME__FLOW_RUN__NAME")
    assert rt_flow_run.name is None
    with pytest.raises(AttributeError):
        rt_flow_run.made_up_too


def test_logs_are_sent_to_api_with_run_ids():
    """get_run_logger 로그는 API 에 flow_run_id(+task_run_id) 와 함께 저장된다. 기본 레벨 INFO 라 debug 는 안 간다.
    log_prints=True 는 print 를 INFO 로그로 보내고 태스크에 상속되며 태스크의 log_prints=False 로 끌 수 있다.
    extra={"send_to_api": False} 는 콘솔만. 다른 라이브러리 로거는 기본으로 안 간다."""
    s = F.learn_logging(return_state=True)
    fid = str(s.state_details.flow_run_id)
    (tr_logging, tr_quiet) = sorted(task_runs(fid, n=2), key=lambda t: t["name"])
    logs = logs_for(fid, n=8)
    msgs = {l["message"]: l for l in logs}
    assert {"flow info", "flow error", "flow print", "task info ok", "task warning", "task print"} <= msgs.keys()
    assert "task debug" not in msgs and "local only" not in msgs and "quiet print" not in msgs
    assert "lib info from task" not in msgs and "lib warning from flow" not in msgs
    assert msgs["flow error"]["level"] == logging.ERROR and msgs["flow print"]["level"] == logging.INFO
    assert msgs["flow info"]["task_run_id"] is None and msgs["flow info"]["flow_run_id"] == fid
    assert msgs["task info ok"]["task_run_id"] == tr_logging["id"] and msgs["task info ok"]["flow_run_id"] == fid
    assert msgs["task print"]["task_run_id"] == tr_logging["id"]
    assert msgs["flow info"]["name"] == "prefect.flow_runs" and msgs["task info ok"]["name"] == "prefect.task_runs"
    assert msgs["flow print"]["name"] == "prefect.flow_runs"
    assert any(l["message"].startswith("Finished in state Completed") for l in logs)        # 엔진 로그도 같이 온다


def _flow_run_id_in_subprocess(env):
    code = ("import sys; sys.path.insert(0, 'tests')\nfrom conftest import load_flows\n"
            "s = load_flows('07_runtime_logging_artifacts').learn_logging(return_state=True)\nprint('FRID', s.state_details.flow_run_id)")
    r = subprocess.run([sys.executable, "-c", code], env={**os.environ, **env}, capture_output=True, text=True, timeout=120, cwd=ROOT)
    assert r.returncode == 0, r.stderr[-800:]
    return [l for l in r.stdout.splitlines() if l.startswith("FRID")][0].split()[1]


def test_logging_settings_apply_at_process_start():
    """로깅 설정은 프로세스가 로거를 구성할 때 읽히므로 temporary_settings 로는 안 바뀐다 → 환경 변수를 준 새 프로세스로 확인.
    PREFECT_LOGGING_LEVEL=DEBUG 면 debug(+엔진 debug) 도 전송, PREFECT_LOGGING_EXTRA_LOGGERS 로 다른 라이브러리 로거 포함
    (단 그 로거의 유효 레벨은 루트 WARNING 이라 info 는 빠진다), PREFECT_LOGGING_TO_API_ENABLED=false 면 아무 로그도 안 간다."""
    fid = _flow_run_id_in_subprocess({"PREFECT_LOGGING_LEVEL": "DEBUG", "PREFECT_LOGGING_EXTRA_LOGGERS": "learnlib"})
    msgs = {l["message"]: l for l in logs_for(fid, n=12)}
    assert "task debug" in msgs and msgs["task debug"]["level"] == logging.DEBUG
    assert any(m.startswith("Executing task 'logging_task'") for m in msgs)
    assert "lib warning from flow" in msgs and msgs["lib warning from flow"]["name"] == "learnlib"
    assert "lib info from task" not in msgs

    fid = _flow_run_id_in_subprocess({"PREFECT_LOGGING_TO_API_ENABLED": "false"})
    time.sleep(2)
    assert api("POST", "/logs/filter", json={"logs": {"flow_run_id": {"any_": [fid]}}}) == []


def test_disable_run_logger_for_plain_function_calls():
    """태스크 함수를 .fn() 으로 직접 부르면 런 컨텍스트가 없어 get_run_logger 가 실패한다. disable_run_logger() 안에서는 된다."""
    with pytest.raises(MissingContextError):
        F.logging_task.fn()
    with disable_run_logger():
        assert F.logging_task.fn() is None


def test_artifacts_versions_and_lookup():
    """key 가 있으면 같은 key 로 만들 때마다 새 버전(별도 id), Artifact.get(key) 는 최신. key 없는 아티팩트는 latest 목록에 안 보이지만
    run 의 아티팩트 목록에는 있다. 진행 아티팩트는 update 가 제자리 갱신(같은 id, data 는 숫자). 타입은 markdown/link/image/table/progress."""
    key = unique("art").replace("-", "")[:16]
    r = F.learn_artifacts(key)
    ids, fid = r["ids"], r["flow_run_id"]
    assert ids["md1"] != ids["md2"] and r["latest_md"] == "# v2" and r["latest_id"] == ids["md2"]

    rows = api("POST", "/artifacts/filter", json={"artifacts": {"flow_run_id": {"any_": [fid]}}, "limit": 50})
    by_id = {a["id"]: a for a in rows}
    assert set(by_id) == set(ids.values())
    assert by_id[ids["md1"]]["type"] == "markdown" and by_id[ids["md1"]]["description"] == "first" and by_id[ids["md1"]]["data"] == "# v1"
    assert by_id[ids["nokey"]]["key"] is None and by_id[ids["nokey"]]["task_run_id"] is None
    assert by_id[ids["link"]]["type"] == "markdown" and by_id[ids["link"]]["data"] == "[docs](https://docs.prefect.io)"   # 링크는 markdown 타입
    assert by_id[ids["image"]]["type"] == "image" and by_id[ids["image"]]["data"] == "https://example.com/a.png"
    assert by_id[ids["table"]]["type"] == "table" and by_id[ids["table"]]["data"] == '[{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]'   # JSON 문자열
    assert by_id[ids["table"]]["task_run_id"] is not None and by_id[ids["table"]]["key"] == f"{key}-table"
    assert by_id[ids["progress"]]["type"] == "progress" and by_id[ids["progress"]]["data"] == 100 and by_id[ids["progress"]]["key"] is None

    latest = api("POST", "/artifacts/latest/filter", json={"artifacts": {"flow_run_id": {"any_": [fid]}}, "limit": 50})
    assert {a["key"] for a in latest} == {f"{key}-md", f"{key}-link", f"{key}-img", f"{key}-table"}
    md = [a for a in latest if a["key"] == f"{key}-md"]
    assert md[0]["latest_id"] == ids["md2"] and md[0]["data"] == "# v2"

    out = prefect_cli("artifact", "inspect", f"{key}-md").stdout
    assert "# v1" in out and "# v2" in out
    out = prefect_cli("artifact", "ls").stdout
    assert f"{key}-md" in out and f"{key}-table" in out
    prefect_cli("artifact", "delete", f"{key}-md", input="y\n")
    assert api("POST", "/artifacts/filter", json={"artifacts": {"key": {"any_": [f"{key}-md"]}}}) == []


def test_artifact_key_validation_and_outside_run():
    """key 는 소문자/숫자/대시만 (대문자·밑줄은 422). 런 밖에서도 만들 수 있고 flow_run_id 가 None."""
    from prefect.artifacts import create_markdown_artifact
    with pytest.raises(Exception, match="key"):
        create_markdown_artifact(key="Bad_Key", markdown="x")
    key = unique("outside")
    aid = create_markdown_artifact(key=key, markdown="outside")
    try:
        a = api("GET", f"/artifacts/{aid}")
        assert a["flow_run_id"] is None and a["task_run_id"] is None and a["data"] == "outside"
    finally:
        api("DELETE", f"/artifacts/{aid}")
