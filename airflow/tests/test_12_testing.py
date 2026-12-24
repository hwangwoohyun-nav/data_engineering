"""notes/12-testing.md 의 증거. CI 에서 돌릴 만한 검사들을 그대로 테스트로 둔다."""
import json
import os
import subprocess
import time
from pathlib import Path

import pytest
from airflow.models import DagBag

from conftest import DAGS

BAD = Path(__file__).parent / "fixtures" / "bad_dags"


@pytest.fixture(scope="module")
def bag():
    return DagBag(dag_folder=str(DAGS))


def test_every_dag_file_parses_without_errors_and_fast(bag):
    assert bag.import_errors == {}, bag.import_errors
    slow = {s.file: s.duration.total_seconds() for s in bag.dagbag_stats if s.duration.total_seconds() > 2.0}
    assert slow == {}, f"파싱이 2초를 넘는 파일: {slow}"          # dag-processor 는 이 시간을 30초마다 쓴다
    assert sum(s.dag_num for s in bag.dagbag_stats) == len(bag.dags) >= 30


def test_repo_policy_tags_catchup_and_start_date(bag):
    """팀 규칙을 파싱 결과로 강제한다. 위반하면 CI 가 떨어진다."""
    assert all("learn" in dag.tags for dag in bag.dags.values()), [d for d, dag in bag.dags.items() if "learn" not in dag.tags]
    assert all(dag.catchup is False for dag in bag.dags.values()), [d for d, dag in bag.dags.items() if dag.catchup]
    for dag_id, dag in bag.dags.items():
        if dag.start_date is None:                                 # @asset 으로 만든 DAG 만 start_date 가 없을 수 있다
            [t] = dag.tasks
            assert t.outlets, f"{dag_id}: start_date 없음"


def test_bad_dag_folder_isolates_import_errors_and_shows_slow_parse():
    bad = DagBag(dag_folder=str(BAD))
    [(path, msg)] = bad.import_errors.items()
    assert path.endswith("broken_import.py") and "this_module_does_not_exist" in msg
    assert list(bad.dags) == ["slow_parse"]                       # 깨진 파일만 빠지고 나머지는 로드된다
    [stat] = [s for s in bad.dagbag_stats if s.file.endswith("slow_parse.py")]
    assert stat.duration.total_seconds() >= 1.5                     # 최상위 sleep 이 파싱 시간에 그대로 나타난다


def test_task_function_is_a_plain_callable_you_can_unit_test(bag):
    normalize = bag.get_dag("ci_demo").get_task("normalize").python_callable
    assert normalize([{"name": " Alice ", "score": "10"}, {"name": "bob", "score": "7"}]) == [
        {"name": "Alice", "score": 10}, {"name": "Bob", "score": 7}]
    assert normalize([]) == []                                      # Airflow 없이, DB 없이, 밀리초에 끝난다
    transform = bag.get_dag("hello").get_task("transform").python_callable   # 01장 함수도 마찬가지
    assert transform([1, 2, 3]) == 6


def test_mark_success_pattern_skips_slow_tasks_and_variable_file_injects_config(bag, tmp_path):
    var_file = tmp_path / "vars.json"
    var_file.write_text(json.dumps({"learn_ci_label": "ci"}))
    t0 = time.time()
    run = bag.get_dag("ci_demo").test(mark_success_pattern=r"slow_.*", variable_file_path=str(var_file))
    elapsed = time.time() - t0
    tis = {ti.task_id: ti for ti in run.get_task_instances()}
    assert run.state == "success" and elapsed < 8                   # 10초 sleep 을 건너뛰었다
    assert (tis["slow_fetch"].state, tis["slow_fetch"].try_number) == ("success", 1)   # 실행 없이 success 로 표시 (try_number 는 1)
    assert tis["slow_fetch"].xcom_pull(task_ids="slow_fetch") is None                   # 건너뛴 태스크는 XCom 이 없다
    assert tis["normalize"].state == "failed"                                            # 그래서 XCom 을 쓰는 downstream 은 깨진다
    assert tis["summarize"].xcom_pull(task_ids="summarize") == "ci:ok"               # 파일의 Variable 을 읽었다


def test_cli_dags_test_is_the_same_entry_point():
    env = {**os.environ, "AIRFLOW_VAR_LEARN_CI_LABEL": "cli"}
    r = subprocess.run(["airflow", "dags", "test", "ci_demo", "--mark-success-pattern", "slow_.*"],
                       capture_output=True, text=True, env=env, timeout=120)
    assert r.returncode == 0, r.stderr[-800:]
