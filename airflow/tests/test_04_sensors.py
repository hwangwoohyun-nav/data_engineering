"""notes/04-sensors.md 의 증거."""
import threading
import time

import pendulum
import pytest
from airflow.models import DagBag

from conftest import DAGS


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


def run(bag, dag_id, state_dir, **kw):
    dagrun = bag.get_dag(dag_id).test(run_conf={"state_dir": str(state_dir)}, **kw)
    return dagrun, {ti.task_id: ti for ti in dagrun.get_task_instances()}


def pokes(state_dir, name) -> int:
    f = state_dir / f"{name}.pokes"
    return int(f.read_text()) if f.exists() else 0


def after_n_pokes(state_dir, name, n, action):
    """센서가 n 번 poke 한 뒤에 action 을 실행하는 백그라운드 스레드 (시간이 아니라 poke 횟수 기준이라 결정적)."""
    def _wait():
        while pokes(state_dir, name) < n:
            time.sleep(0.05)
        action()
    threading.Thread(target=_wait, daemon=True).start()


def test_poke_sensor_waits_for_the_condition_and_passes_a_value_downstream(bag, tmp_path):
    after_n_pokes(tmp_path, "file_ready", 2, lambda: (tmp_path / "ready.flag").write_text("payload-123\n"))
    dagrun, tis = run(bag, "wait_for_file", tmp_path)
    assert dagrun.state == "success"
    assert tis["file_ready"].state == "success" and tis["file_ready"].try_number == 1
    assert pokes(tmp_path, "file_ready") >= 2                                   # 최소 한 번은 "아직" 이었다
    assert (tmp_path / "consumed.txt").read_text() == "payload-123"            # PokeReturnValue.xcom_value 가 downstream 으로


def test_soft_fail_timeout_skips_the_sensor_and_its_downstream(bag, tmp_path):
    dagrun, tis = run(bag, "sensor_soft_fail", tmp_path)
    assert dagrun.state == "success"                                            # skipped 는 실패가 아니다 (03장)
    assert tis["never_soft"].state == "skipped"
    assert tis["after_soft"].state == "skipped" and not (tmp_path / "after_soft.txt").exists()
    assert pokes(tmp_path, "never_soft") >= 3                                   # timeout 3s / poke_interval 1s


def test_hard_timeout_fails_the_sensor_without_using_retries(bag, tmp_path):
    dagrun, tis = run(bag, "sensor_hard_fail", tmp_path)
    assert dagrun.state == "failed"
    assert tis["never_hard"].state == "failed"
    assert (tis["never_hard"].try_number, tis["never_hard"].max_tries) == (1, 2)   # AirflowSensorTimeout 은 재시도하지 않는다


def test_reschedule_mode_pokes_in_separate_runs_but_keeps_try_number(bag, tmp_path):
    dagrun, tis = run(bag, "sensor_reschedule", tmp_path)
    assert dagrun.state == "success"
    assert pokes(tmp_path, "ready_on_third_poke") == 3
    assert tis["ready_on_third_poke"].try_number == 1                           # poke 마다 재시도가 아니라 "재스케줄"


def test_file_sensor_needs_a_connection_which_dag_test_can_inject(bag, tmp_path):
    (tmp_path / "data.csv").write_text("a,b\n")
    dagrun, tis = run(bag, "file_sensor", tmp_path)
    assert tis["wait_csv"].state == "failed"                                    # fs_default 연결이 없다

    conns = tmp_path / "connections.yaml"
    conns.write_text('fs_default:\n  conn_type: fs\n  extra: \'{"path": "/"}\'\n')
    dagrun, tis = run(bag, "file_sensor", tmp_path, conn_file_path=str(conns))
    assert dagrun.state == "success" and tis["wait_csv"].state == "success"


def test_external_task_sensor_waits_for_the_other_dag_at_the_same_logical_date(bag, tmp_path):
    ld = pendulum.now("UTC").replace(microsecond=0)        # 메타데이터 DB 가 세션 간에 남으므로 매번 새 logical_date
    dagrun, tis = run(bag, "consumer", tmp_path, logical_date=ld)
    assert tis["wait_producer"].state == "failed"           # producer 의 해당 run 이 없다 → timeout
    assert tis["use"].state == "upstream_failed"

    assert run(bag, "producer", tmp_path, logical_date=ld)[0].state == "success"

    dagrun, tis = run(bag, "consumer", tmp_path, logical_date=ld)
    assert dagrun.state == "success"
    assert tis["wait_producer"].state == "success" and (tmp_path / "used.txt").read_text() == "ok"
