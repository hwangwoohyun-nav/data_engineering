"""11장: 실행 모델 — executor, 동시성(executor 한도/태그/pool), run queue daemon, 재시도."""
import json
import logging
import os
import pathlib
import subprocess
import sys
import time

import dagster as dg
import pytest
from dagster._core.definitions.reconstruct import ReconstructableRepository
from dagster._core.test_utils import create_test_daemon_workspace_context
from dagster._core.workspace.load_target import ModuleTarget
from dagster._daemon.auto_run_reexecution.auto_run_reexecution import consume_new_runs_for_automatic_reexecution
from dagster._daemon.run_coordinator.queued_run_coordinator_daemon import QueuedRunCoordinatorDaemon

from .conftest import chapter

m = chapter("11_execution.execution")
MODULE = "learn_dagster.definitions"


@pytest.fixture(scope="module")
def defs():
    from learn_dagster.definitions import defs
    return defs()


@pytest.fixture(scope="module")
def repo():
    return ReconstructableRepository.for_module(MODULE, "defs", working_directory=os.getcwd())


def rel(starts):
    return [round(s - starts[0], 1) for s in starts]


def test_executor_choice_and_in_process_override(defs):
    assert dg.multi_or_in_process_executor.name == "multi_or_in_process_executor"                       # job 기본
    assert [defs.resolve_job_def(n).executor_def.name for n in ["ch11_inprocess_job", "ch11_multiprocess_job", "ch04_graph_job", "__ASSET_JOB"]] == ["in_process", "multiprocess", "multiprocess", "multiprocess"]   # executor_def 가 없는 job 은 코드 위치 기본(executor.py) 을 받는다
    assert list(dg.multi_or_in_process_executor.config_schema.config_type.fields) == ["multiprocess", "in_process"]
    assert list(dg.multiprocess_executor.config_schema.config_type.fields) == ["max_concurrent", "tag_concurrency_limits", "start_method", "retries", "step_dependency_config"]
    assert list(dg.multiprocess_executor.config_schema.config_type.fields["start_method"].config_type.fields) == ["spawn", "forkserver"]
    res = defs.resolve_job_def("ch11_multiprocess_job").execute_in_process()
    join = res.output_for_node("ch11_join")
    assert res.success and res.job_def.executor_def.name == "execute_in_process_executor"                  # execute_in_process 는 executor 를 무시하고 같은 프로세스에서 직렬로
    assert join["pids"] == [os.getpid()] and rel(join["starts"]) == [0.0, 0.3, 0.6]


def test_multiprocess_vs_in_process(instance, defs, repo):
    val = lambda key: defs.load_asset_value(key, instance=instance)
    with dg.execute_job(repo.get_reconstructable_job("ch11_multiprocess_job"), instance=instance) as res:
        join = val(m.ch11_join.key)
        assert res.success and len(join["pids"]) == 3 and os.getpid() not in join["pids"]               # step 마다 자식 프로세스
        assert max(rel(join["starts"])) < 1.0                                                            # max_concurrent 3 → 동시에
        assert {e.event_type_value for e in res.all_events if "WORKER" in e.event_type_value} == {"STEP_WORKER_STARTING", "STEP_WORKER_STARTED"}
        assert [e.message[:50] for e in res.all_events if e.event_type_value == "ENGINE_EVENT"][0] == "Executing steps using multiprocess executor: paren"
    with dg.execute_job(repo.get_reconstructable_job("ch11_serial_job"), instance=instance) as res:
        starts = rel(val(m.ch11_join.key)["starts"])
        assert res.success and starts[1] >= 0.3 and starts[2] >= starts[1] + 0.3                        # max_concurrent 1 → 직렬 (spawn 비용으로 2초 넘게 벌어진다)
    with dg.execute_job(repo.get_reconstructable_job("ch11_inprocess_job"), instance=instance) as res:
        join = val(m.ch11_join.key)
        assert res.success and join["pids"] == [os.getpid()] and rel(join["starts"]) == [0.0, 0.3, 0.6]
        assert not [e for e in res.all_events if "WORKER" in e.event_type_value]
    with dg.execute_job(repo.get_reconstructable_job("ch11_pool_job"), instance=instance, run_config={"execution": {"config": {"max_concurrent": 1}}}) as res:
        assert res.success and abs(val(m.ch11_pooled_1.key)["start"] - val(m.ch11_pooled_2.key)["start"]) >= 0.3   # configured 하지 않은 executor 는 run_config execution.config 로 조정
    with pytest.raises(dg.DagsterInvalidConfigError, match='unexpected config entry "bogus" at path root:execution:config'):
        dg.execute_job(repo.get_reconstructable_job("ch11_pool_job"), instance=instance, run_config={"execution": {"config": {"bogus": 1}}})
    assert dg.execute_job(repo.get_reconstructable_job("ch11_multiprocess_job"), instance=instance, run_config={"execution": {"config": {"bogus": 1}}}).success   # .configured() 한 executor 는 execution.config 를 검사하지 않고 무시한다


def test_tag_concurrency_limits_within_a_run(instance, defs, repo):
    with dg.execute_job(repo.get_reconstructable_job("ch11_tag_limited_job"), instance=instance) as res:
        starts = defs.load_asset_value(m.ch11_wh_report.key, instance=instance)
        assert res.success and starts[1] - starts[0] >= 0.3                                               # database=warehouse 태그 step 은 한 번에 하나


def test_concurrency_pools(instance, defs, repo, monkeypatch):
    monkeypatch.setenv("DAGSTER_HOME", instance.root_directory)
    cli = lambda *a: subprocess.run([sys.executable, "-m", "dagster", "instance", "concurrency", *a], capture_output=True, text=True, check=True).stdout.strip()
    assert m.ch11_pooled_1.op.pool == "ch11_db" and m.ch11_pooled_1.op.tags == {}                        # pool 은 태그가 아니라 op 속성
    assert instance.event_log_storage.get_concurrency_info("ch11_db").slot_count == 0                      # 한도를 안 주면 제한 없음
    assert cli("set", "ch11_db", "1") == "Set concurrency limit for ch11_db to 1."
    assert cli("get", "ch11_db") == '"ch11_db": 0 / 1 slots occupied'
    val = lambda key: defs.load_asset_value(key, instance=instance)
    with dg.execute_job(repo.get_reconstructable_job("ch11_pool_job"), instance=instance) as res:
        assert res.success and abs(val(m.ch11_pooled_1.key)["start"] - val(m.ch11_pooled_2.key)["start"]) >= 0.3
        assert "Step blocked by limit for pool ch11_db" in {e.message for e in res.all_events}
    instance.event_log_storage.set_concurrency_slots("ch11_db", 2)
    with dg.execute_job(repo.get_reconstructable_job("ch11_pool_job"), instance=instance) as res:
        assert res.success and abs(val(m.ch11_pooled_1.key)["start"] - val(m.ch11_pooled_2.key)["start"]) < 0.3
    info = instance.event_log_storage.get_concurrency_info("ch11_db")
    assert (info.slot_count, info.active_slot_count, info.pending_step_count) == (2, 0, 0)                # 끝나면 슬롯 반납
    instance.event_log_storage.delete_concurrency_limit("ch11_db")
    assert instance.event_log_storage.get_concurrency_keys() == set()


def test_step_retries(instance, defs):
    policy = m.ch11_flaky.op.retry_policy
    assert (policy.max_retries, policy.delay, policy.backoff, policy.jitter) == (3, 0.1, dg.Backoff.EXPONENTIAL, dg.Jitter.PLUS_MINUS)
    job = defs.resolve_job_def("ch11_retry_job")
    res = job.execute_in_process(instance=instance, run_config=dg.RunConfig({"ch11_flaky": m.FlakyConfig(fail_times=2)}))
    assert res.success and res.output_for_node("ch11_flaky") == 2 and res.output_for_node("ch11_explicit_retry") == 1   # retry_number 가 오른다
    assert [(e.step_key, e.event_type_value) for e in res.all_events if e.event_type_value in ("STEP_UP_FOR_RETRY", "STEP_RESTARTED") and e.step_key == "ch11_flaky"] == [("ch11_flaky", "STEP_UP_FOR_RETRY"), ("ch11_flaky", "STEP_RESTARTED")] * 2
    assert sorted((s.step_key, s.attempts) for s in instance.get_run_step_stats(res.run_id)) == [("ch11_explicit_retry", 2), ("ch11_flaky", 3)]
    res = job.execute_in_process(instance=instance, run_config=dg.RunConfig({"ch11_flaky": m.FlakyConfig(fail_times=5)}), raise_on_error=False)
    assert not res.success
    assert sorted((s.step_key, s.attempts, s.status.value) for s in instance.get_run_step_stats(res.run_id)) == [("ch11_explicit_retry", 2, "SUCCESS"), ("ch11_flaky", 4, "FAILURE")]   # 1 + max_retries 3
    assert instance.get_run_by_id(res.run_id).tags == {"dagster/failure_reason": "STEP_FAILURE", "dagster/max_retries": "2", "dagster/priority": "3", "dagster/retry_strategy": "FROM_FAILURE"}   # run 재시도 태그는 daemon 이 쓴다 (execute_in_process 는 안 함)


@pytest.fixture(scope="module")
def queue_home(tmp_path_factory):
    home = tmp_path_factory.mktemp("queue")
    (home / "dagster.yaml").write_text("""
run_coordinator:
  module: dagster._core.run_coordinator
  class: QueuedRunCoordinator
  config:
    max_concurrent_runs: 2
    tag_concurrency_limits:
      - key: team
        value: data
        limit: 1
run_retries:
  enabled: true
  max_retries: 0
telemetry:
  enabled: false
""")
    return home


@pytest.fixture(scope="module")
def queue(queue_home, monkeypatch_module):
    monkeypatch_module.setenv("DAGSTER_HOME", str(queue_home))
    monkeypatch_module.setenv("CH11_MARKER", str(queue_home / "marker"))
    with dg.DagsterInstance.get() as inst:
        with create_test_daemon_workspace_context(ModuleTarget(module_name=MODULE, attribute="defs", working_directory=os.getcwd(), location_name=None), inst) as ctx:
            yield inst, ctx


@pytest.fixture(scope="module")
def monkeypatch_module():
    mp = pytest.MonkeyPatch()
    yield mp
    mp.undo()


def launch(job, tags):
    out = subprocess.run([sys.executable, "-m", "dagster", "job", "launch", "-m", MODULE, "-a", "defs", "-j", job, "--tags", json.dumps(tags)], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr[-500:]


def wait_idle(inst, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if all(r.status.value in ("SUCCESS", "FAILURE", "CANCELED", "QUEUED") for r in inst.get_runs()):
            return
        time.sleep(0.5)
    raise TimeoutError([(r.tags.get("who"), r.status.value) for r in inst.get_runs()])


def test_run_queue_daemon_priority_and_tag_limits(queue):
    inst, ctx = queue
    state = lambda: sorted((r.tags.get("who"), r.status.value) for r in inst.get_runs())
    launch("ch11_queue_job", {"team": "data", "who": "low"})                                             # job 태그 dagster/priority -1
    launch("ch11_queue_job", {"team": "data", "who": "low2"})
    launch("ch11_inprocess_job", {"dagster/priority": "5", "who": "high"})
    assert state() == [("high", "QUEUED"), ("low", "QUEUED"), ("low2", "QUEUED")]                       # job launch 는 QueuedRunCoordinator 에 넣기만 한다
    assert inst.get_runs()[0].tags["dagster/priority"] == "5"
    daemon = QueuedRunCoordinatorDaemon(interval_seconds=1)
    list(daemon.run_iteration(ctx))
    assert state() == [("high", "STARTING"), ("low", "STARTING"), ("low2", "QUEUED")]                   # max 2: 우선순위 높은 high 먼저, low2 는 team=data 한도에 막힘
    wait_idle(inst)
    assert state() == [("high", "SUCCESS"), ("low", "SUCCESS"), ("low2", "QUEUED")]                      # daemon 을 다시 돌려야 다음 run 이 뜬다
    list(daemon.run_iteration(ctx))
    wait_idle(inst)
    assert state() == [("high", "SUCCESS"), ("low", "SUCCESS"), ("low2", "SUCCESS")]
    low2 = [r for r in inst.get_runs() if r.tags["who"] == "low2"][0]
    assert [e.message[:30] for e in inst.all_logs(low2.run_id) if e.is_dagster_event and e.dagster_event.event_type_value == "ENGINE_EVENT"][:2] == ["Started process for run (pid: ", "Executing steps using multipro"]   # DefaultRunLauncher 가 run 마다 프로세스
    assert low2.remote_job_origin.location_name == "learn_dagster.definitions:defs"


def test_run_retries_by_daemon(queue):
    inst, ctx = queue
    launch("ch11_fail_once_job", {"who": "retry"})                                                      # job 태그 dagster/max_retries 1
    list(QueuedRunCoordinatorDaemon(interval_seconds=1).run_iteration(ctx))
    wait_idle(inst)
    failed = [r for r in inst.get_runs() if r.tags.get("who") == "retry"][0]
    assert (failed.status.value, failed.tags["dagster/failure_reason"]) == ("FAILURE", "STEP_FAILURE")
    records = inst.get_run_records(filters=dg.RunsFilter(statuses=[dg.DagsterRunStatus.FAILURE]))
    for _ in range(2):
        list(consume_new_runs_for_automatic_reexecution(ctx, records, logging.getLogger("retry")))     # 두 번 불러도 재시도 run 은 하나
    retries = [r for r in inst.get_runs() if "dagster/parent_run_id" in r.tags]
    assert len(retries) == 1 and retries[0].status.value == "QUEUED" and retries[0].step_keys_to_execute == ["ch11_fail_once"]   # FROM_FAILURE: 실패한 step 만
    assert {k: v for k, v in retries[0].tags.items() if k.startswith("dagster/")} == {"dagster/parent_run_id": failed.run_id, "dagster/root_run_id": failed.run_id, "dagster/retry_number": "1", "dagster/max_retries": "1", "dagster/retry_strategy": "FROM_FAILURE", "dagster/is_resume_retry": "true", "dagster/code_location": "learn_dagster.definitions:defs"}
    list(QueuedRunCoordinatorDaemon(interval_seconds=1).run_iteration(ctx))
    wait_idle(inst)
    assert [r.status.value for r in inst.get_runs() if "dagster/parent_run_id" in r.tags] == ["SUCCESS"]
