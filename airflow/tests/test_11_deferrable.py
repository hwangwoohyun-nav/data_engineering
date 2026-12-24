"""notes/11-deferrable.md 의 증거. 09장 스택에 triggerer 를 더해 띄우고, 같은 FileSensor 를 deferrable 유무만 다르게 돌려 비교한다.
각 DAG 는 slots=1 인 자기 풀을 쓴다 (센서와 quick 이 슬롯 하나를 다툰다)."""
import json
import time

import pytest
from airflow import settings
from airflow.models.pool import Pool
from airflow.models.taskinstance import TaskInstance as TI
from airflow.models.trigger import Trigger

from conftest import start_airflow_stack

DAG_IDS = ["deferrable_sensor", "blocking_sensor"]
POOLS = {"learn_defer": 1, "learn_block": 1}


def tis(dag_id):
    with settings.Session() as s:
        return {t.task_id: t for t in s.query(TI).filter_by(dag_id=dag_id).all()}


def pool_stats():
    with settings.Session() as s:
        return {k: {kk: v[kk] for kk in ("running", "queued", "deferred", "open")}
                for k, v in Pool.slots_stats(session=s).items() if k in POOLS}


def wait_for(pred, timeout, what):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = pred()
        if v:
            return v
        time.sleep(0.5)
    raise AssertionError(f"timeout {timeout}s: {what}")


@pytest.fixture(scope="module")
def observed(tmp_path_factory):
    """두 DAG 를 트리거 → 센서가 기다리는 동안(파일 없음) 상태를 관찰 → 파일 생성 → 끝까지 기다린다."""
    logs = tmp_path_factory.mktemp("logs")
    files = tmp_path_factory.mktemp("flags")
    env, cli, stop = start_airflow_stack(["api", "dagproc", "sched", "triggerer"], logs, pools=POOLS, dag_ids=DAG_IDS,
                                         connections=[("fs_default", "fs", '{"path": "/"}')])
    try:
        for d in DAG_IDS:
            cli("dags", "trigger", d, "--conf", json.dumps({"file": str(files / f"{d}.flag")}))
        wait_for(lambda: tis("deferrable_sensor").get("quick") is not None and tis("deferrable_sensor")["quick"].state == "success"
                 and tis("blocking_sensor").get("wait_file") is not None and tis("blocking_sensor")["wait_file"].state == "running",
                 60, "deferrable 쪽 quick 성공 + blocking 센서 running")
        time.sleep(3)                                                     # blocking 쪽 quick 이 정말 못 도는지 잠시 더 본다
        with settings.Session() as s:
            triggers = [(t.classpath, t.triggerer_id, t.kwargs) for t in s.query(Trigger).all()]
        during = {"defer": {k: (t.state, t.next_method, t.trigger_id) for k, t in tis("deferrable_sensor").items()},
                  "block": {k: (t.state, t.next_method, t.trigger_id) for k, t in tis("blocking_sensor").items()},
                  "pools": pool_stats(), "triggers": triggers}
        t_file = time.time()
        for d in DAG_IDS:
            (files / f"{d}.flag").write_text("x")
        wait_for(lambda: all(t.state == "success" for d in DAG_IDS for t in tis(d).values()) and all(len(tis(d)) == 3 for d in DAG_IDS),
                 90, "모든 태스크 성공")
        after = {d: {k: (t.start_date.timestamp(), t.end_date.timestamp()) for k, t in tis(d).items()} for d in DAG_IDS}
        return {"during": during, "after": after, "t_file": t_file, "pools_after": pool_stats()}
    finally:
        stop()


def test_deferred_sensor_releases_its_pool_slot_so_the_other_task_runs(observed):
    d = observed["during"]
    assert d["defer"]["wait_file"][0] == "deferred"                        # 워커를 떠나 triggerer 에 맡겨진 상태
    assert d["defer"]["quick"][0] == "success"                              # 같은 1슬롯 풀의 다른 태스크가 그동안 돌았다
    assert d["pools"]["learn_defer"] == {"running": 0, "queued": 0, "deferred": 1, "open": 1}   # deferred 는 슬롯을 안 센다
    assert observed["after"]["deferrable_sensor"]["quick"][1] < observed["t_file"]   # 파일이 생기기 전에 끝났다


def test_blocking_sensor_holds_the_slot_until_it_finishes(observed):
    d = observed["during"]
    assert d["block"]["wait_file"][0] == "running"                          # poke 모드: 기다리는 내내 running
    assert d["block"]["quick"][0] in ("scheduled", "queued")                 # 슬롯이 없어 못 돈다
    assert d["pools"]["learn_block"] == {"running": 1, "queued": 0, "deferred": 0, "open": 0}
    a = observed["after"]["blocking_sensor"]
    assert a["quick"][0] >= a["wait_file"][1]                               # quick 은 센서가 끝난 뒤에야 시작


def test_deferral_is_recorded_as_a_trigger_row_and_a_resume_method(observed):
    d = observed["during"]
    state, next_method, trigger_id = d["defer"]["wait_file"]
    assert next_method == "execute_complete" and trigger_id is not None    # 이벤트가 오면 이 메서드로 이어서 실행
    [(classpath, triggerer_id, kwargs)] = d["triggers"]                        # trigger 테이블에 딱 한 줄
    assert classpath.endswith(".FileTrigger") and triggerer_id is not None   # triggerer 프로세스가 집어갔다
    assert set(kwargs) >= {"filepath", "poke_interval"}                     # 센서 인자가 trigger 로 넘어간다
    assert d["block"]["wait_file"][1] is None and d["block"]["wait_file"][2] is None   # 일반 센서는 trigger 가 없다


def test_both_finish_successfully_after_the_file_appears(observed):
    a = observed["after"]
    assert set(a["deferrable_sensor"]) == set(a["blocking_sensor"]) == {"wait_file", "quick", "after"}
    assert a["deferrable_sensor"]["after"][0] >= observed["t_file"]         # 이어서 실행된 downstream
    assert observed["pools_after"]["learn_defer"]["deferred"] == 0          # 끝나면 trigger/deferred 모두 정리
