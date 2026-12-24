"""notes/03-failures.md 의 증거. 각 DAG 를 dag.test() 로 돌리고 태스크 상태·시도 횟수·콜백/실행 흔적 파일을 본다."""
import pytest
from airflow.models import DagBag

from conftest import DAGS


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


def run(bag, dag_id, state_dir):
    dagrun = bag.get_dag(dag_id).test(run_conf={"state_dir": str(state_dir)})
    tis = {ti.task_id: ti for ti in dagrun.get_task_instances()}
    return dagrun, tis


def lines(path):
    return path.read_text().splitlines() if path.exists() else []


def test_retries_rerun_the_task_until_it_succeeds_and_fire_callbacks(bag, tmp_path):
    dagrun, tis = run(bag, "retry_then_succeed", tmp_path)
    assert dagrun.state == "success"
    assert tis["flaky"].state == "success"
    assert tis["flaky"].try_number == 3                       # 실패 2번 + 성공 1번
    assert tis["flaky"].max_tries == 2                        # retries=2 → 최대 3번 시도
    assert (tmp_path / "flaky.count").read_text() == "3"      # 함수가 정말 3번 실행됐다
    assert lines(tmp_path / "callbacks.log") == [
        "retry flaky try=1 exc=RuntimeError",                 # on_retry_callback 은 재시도 "직전" 실패마다
        "retry flaky try=2 exc=RuntimeError",
        "success flaky try=3 exc=-",                          # on_success_callback 은 마지막 성공에만
    ]


def test_trigger_rules_decide_what_runs_after_a_failure(bag, tmp_path):
    dagrun, tis = run(bag, "trigger_rules", tmp_path)
    assert dagrun.state == "failed"                           # 태스크 하나라도 failed 면 DagRun 은 failed
    states = {t: ti.state for t, ti in tis.items()}
    assert states == {
        "ok": "success",
        "boom": "failed",
        "after_default": "upstream_failed",                   # all_success(기본): 실행조차 안 됨
        "cleanup": "success",                                 # all_done: 실패해도 끝났으니 실행
        "alert": "success",                                   # one_failed: 실패가 있으니 실행
        "after_ok_only": "success",                           # 실패한 upstream 과 무관한 가지는 그대로 진행
    }
    assert tis["after_default"].try_number == 0               # upstream_failed 는 시도 자체가 없다
    assert lines(tmp_path / "callbacks.log") == ["failure boom try=1 exc=RuntimeError"]
    assert set(lines(tmp_path / "order.log")) == {"ok", "after_ok_only", "cleanup", "alert"}


def test_skip_propagates_through_default_rule_but_not_none_failed(bag, tmp_path):
    dagrun, tis = run(bag, "skip_and_branch", tmp_path)
    assert dagrun.state == "success"                          # skipped 는 실패가 아니다
    assert tis["maybe_skip"].state == "skipped" and tis["maybe_skip"].try_number == 1      # 실행은 됐고 스스로 skip
    assert tis["after_skip"].state == "skipped" and tis["after_skip"].try_number == 0      # 전파된 skip: 실행 안 됨
    assert tis["after_skip_none_failed"].state == "success"


def test_branch_skips_the_other_path_and_join_needs_the_right_rule(bag, tmp_path):
    dagrun, tis = run(bag, "skip_and_branch", tmp_path)
    assert tis["choose"].state == "success"
    assert tis["path_a"].state == "success" and tis["path_b"].state == "skipped"
    assert tis["join"].state == "success"                     # none_failed_min_one_success
    assert tis["join_default"].state == "skipped"             # all_success: path_b 가 skipped 라 같이 skipped
    order = lines(tmp_path / "order.log")
    assert set(order) == {"after_skip_none_failed", "path_a", "join"}   # 독립된 두 가지의 상대 순서는 정해져 있지 않다
    assert order.index("path_a") < order.index("join")                  # 같은 가지 안에서는 순서대로


def test_fail_exception_skips_retries_and_timeout_fails_the_task(bag, tmp_path):
    dagrun, tis = run(bag, "fail_fast", tmp_path)
    assert dagrun.state == "failed"
    assert tis["fatal"].state == "failed"
    assert (tis["fatal"].try_number, tis["fatal"].max_tries) == (1, 2)   # retries=2 인데 1번만 시도
    assert tis["slow"].state == "failed"                                 # execution_timeout=1s, sleep 5s
    assert tis["slow"].try_number == 1
