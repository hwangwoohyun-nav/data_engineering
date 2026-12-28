"""13장: Dagster Pipes — 외부 프로세스(dagster_pipes)와 오케스트레이션(PipesSubprocessClient/open_pipes_session) 사이의 프로토콜."""
import json
import subprocess
import sys

import dagster as dg
import dagster_pipes
import pytest

from .conftest import chapter

m = chapter("13_pipes.pipes")


@pytest.fixture(scope="module")
def resources():
    return {"pipes_subprocess_client": dg.PipesSubprocessClient()}


def meta(event):
    return {k: v.value for k, v in event.materialization.metadata.items()}


def user_logs(instance, run_id):
    return [(e.level, e.user_message) for e in instance.all_logs(run_id) if not e.is_dagster_event]


def failures(result):
    return [(f.step_key, f.event_specific_data.error.message + (f.event_specific_data.error.cause.message if f.event_specific_data.error.cause else "")) for f in result.get_step_failure_events()]


def test_subprocess_client_materialization_and_custom_message(instance, resources):
    r = dg.materialize([m.ch13_single, m.ch13_summary], resources=resources, instance=instance)
    mats = {e.asset_key.path[0]: e for e in r.get_asset_materialization_events()}
    single = mats["ch13_single"]
    assert r.success and meta(single) == {"rows": 3, "pid": meta(single)["pid"], "env_seen": "from-dagster", "url": "http://example.com", "cols": ["a", "b"]}   # env= 로 준 변수, rich metadata({"type","raw_value"})
    assert {k: type(v).__name__ for k, v in single.materialization.metadata.items()} == {"rows": "IntMetadataValue", "pid": "IntMetadataValue", "env_seen": "TextMetadataValue", "url": "UrlMetadataValue", "cols": "JsonMetadataValue"}
    assert single.materialization.tags == {"dagster/code_version": "v3", "dagster/data_version": "v1", "dagster/data_version_is_user_provided": "true"}   # data_version 은 외부에서 보고
    assert r.output_for_node("ch13_summary") == [1, 2, 3] and meta(mats["ch13_summary"])["rows"] == 3   # custom message → Output 값
    logs = user_logs(instance, r.run_id)
    assert (20, "[pipes] external process successfully opened dagster pipes.") in logs and (20, "external process started mode=single") in logs   # ctx.log 는 이벤트 로그로
    assert "stdout from external process" not in {msg for _, msg in logs}                               # print 는 compute log(stdout) 로만


def test_context_payload_reaches_external_process(instance, resources):
    r = dg.materialize([m.ch13_context_probe], resources=resources, instance=instance)
    probe = r.output_for_node("ch13_context_probe")
    assert probe == {"asset_key": "ch13_context_probe", "run_id": r.run_id, "job_name": "__ephemeral_asset_job__", "retry_number": 0, "code_version": "ctx-1", "is_partition_step": False,
                     "extras": {"mode": "context", "foo": "bar"}, "env": {"DAGSTER_PIPES_CONTEXT": True, "DAGSTER_PIPES_MESSAGES": True}}   # bootstrap 은 env var 두 개
    r = dg.materialize([m.ch13_daily], resources=resources, instance=instance, partition_key="2026-01-03")
    assert r.output_for_node("ch13_daily") == {"partition_key": "2026-01-03", "range": {"start": "2026-01-03", "end": "2026-01-03"}, "window": {"start": "2026-01-03T00:00:00+00:00", "end": "2026-01-04T00:00:00+00:00"}}
    assert (r.get_asset_materialization_events()[0].partition, meta(r.get_asset_materialization_events()[0])["partition"]) == ("2026-01-03", "2026-01-03")


def test_multi_asset_and_asset_check(instance, resources):
    r = dg.materialize([m.ch13_multi], resources=resources, instance=instance)
    assert [(e.asset_key.path[0], meta(e)) for e in r.get_asset_materialization_events()] == [("ch13_orders", {"count": 10}), ("ch13_users", {"count": 4})]   # asset_key 를 명시해 각각 보고
    r = dg.materialize([m.ch13_single, m.ch13_single_positive], resources=resources, instance=instance)
    assert [(e.check_name, e.passed, e.severity.value, {k: v.value for k, v in e.metadata.items()}) for e in r.get_asset_check_evaluations()] == [("ch13_single_positive", True, "WARN", {"rows": 3})]


def test_external_failures(instance, resources):
    run = lambda mode: dg.materialize([m.ch13_misbehaving], resources=resources, instance=instance, run_config=dg.RunConfig({"ch13_misbehaving": m.ModeConfig(mode=mode)}), raise_on_error=False)
    r = run("crash")
    assert not r.success and failures(r)[0][1].endswith("dagster._core.errors.DagsterPipesExecutionError: External execution process failed with code 1\n")   # 외부 예외 내용은 이벤트에 없다 (stderr/compute log 에만)
    assert (30, "about to fail") in user_logs(instance, r.run_id)                                     # 죽기 전 로그는 도착
    r = run("twice")
    assert not r.success and "failed with code 1" in failures(r)[0][1]                                  # 같은 키 materialization 두 번 → 외부 프로세스가 DagsterPipesError 로 죽는다
    r = run("silent")
    assert r.success and len(r.get_asset_materialization_events()) == 1 and meta(r.get_asset_materialization_events()[0]) == {}   # 아무 보고가 없어도 get_materialize_result 는 빈 결과를 만든다


def test_open_pipes_session_manually(instance, resources):
    r = dg.materialize([m.ch13_manual_session], resources=resources, instance=instance)
    assert r.success and meta(r.get_asset_materialization_events()[0])["rows"] == 3
    logs = {msg.split(" ", 1)[0]: msg.split(" ", 1)[1] for _, msg in user_logs(instance, r.run_id) if msg.startswith(("bootstrap ", "payload ", "external exit"))}
    bootstrap = json.loads(logs["bootstrap"])
    assert sorted(bootstrap) == ["DAGSTER_PIPES_CONTEXT", "DAGSTER_PIPES_MESSAGES"] and sorted(bootstrap["DAGSTER_PIPES_CONTEXT"]) == ["path"] and sorted(bootstrap["DAGSTER_PIPES_MESSAGES"]) == ["include_stdio_in_messages", "path"]   # temp file injector/reader 는 둘 다 경로
    assert json.loads(logs["payload"]) == ["asset_keys", "code_version_by_asset_key", "extras", "job_name", "partition_key", "partition_key_range", "partition_time_window", "provenance_by_asset_key", "retry_number", "run_id"]
    assert logs["external"] == "exit 0: stdout from external process"                               # 직접 띄우면 stdout 도 내 손에


def test_external_script_outside_dagster_is_a_noop():
    out = subprocess.run([sys.executable, m.SCRIPT], capture_output=True, text=True)
    assert out.returncode == 0 and out.stdout.strip() == "stdout from external process"
    assert "DagsterPipesWarning: This process was not launched by a Dagster orchestration process" in out.stderr   # 컨텍스트는 MagicMock 이라 보고가 모두 no-op
    assert dagster_pipes.PipesEnvVarParamsLoader().is_dagster_pipes_process() is False
