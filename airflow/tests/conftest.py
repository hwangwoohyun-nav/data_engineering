"""Airflow 를 이 폴더 안(.airflow/)에 격리해서 돌린다. ~/airflow 를 건드리지 않는다."""
import os
import subprocess
from pathlib import Path

import pytest

TOPIC = Path(__file__).resolve().parent.parent
DAGS = TOPIC / "dags"
HOME = TOPIC / ".airflow"

os.environ["AIRFLOW_HOME"] = str(HOME)
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS)
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
# UNIT_TEST_MODE 는 쓰지 않는다: unit_tests.cfg 가 운영 기본값과 다른 설정(예: create_cron_data_intervals=True)을 켠다
os.environ["AIRFLOW__LOGGING__LOGGING_LEVEL"] = "WARNING"


@pytest.fixture(scope="session", autouse=True)
def metadata_db():
    """dag.test() 는 메타데이터 DB(SQLite)가 필요하다. 세션마다 한 번 마이그레이션."""
    HOME.mkdir(exist_ok=True)
    r = subprocess.run(["airflow", "db", "migrate"], capture_output=True, text=True, env=os.environ)
    assert r.returncode == 0, r.stderr[-2000:]


def pytest_sessionfinish(session, exitstatus):
    """dag.test() 가 연 비동기 SQLite 엔진을 명시적으로 닫는다. 안 닫으면 종료 시 MissingGreenlet 소음이 난다."""
    import asyncio

    from airflow import settings

    asyncio.run(settings.dispose_async_engine())     # 코루틴 함수라 그냥 부르면 아무 일도 안 일어난다


# ---- 실제 스케줄러 스택 (09, 11장) ----
def start_airflow_stack(components, logs_dir, pools=None, dag_ids=(), connections=()):
    """api-server + dag-processor + scheduler(+ triggerer) 를 빈 포트에 띄운다. stop() 이 전부 되돌린다.
    8080 은 이 머신에서 다른 서비스가 쓰므로 빈 포트를 잡고, 워커가 보는 실행 API URL 도 같이 바꾼다."""
    import socket
    import time

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = {**os.environ,
           "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"http://localhost:{port}/execution/",
           "AIRFLOW__API__PORT": str(port), "AIRFLOW__API__BASE_URL": f"http://localhost:{port}",
           "AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL": "5"}

    def cli(*args, check=True):
        r = subprocess.run(["airflow", *args], capture_output=True, text=True, env=env)
        assert not check or r.returncode == 0, r.stderr[-800:]
        return r.stdout

    def wait_for(pred, timeout, what):
        t0 = time.time()
        while time.time() - t0 < timeout:
            if pred():
                return
            time.sleep(1)
        raise AssertionError(f"timeout {timeout}s: {what}")

    for name, slots in (pools or {}).items():
        cli("pools", "set", name, str(slots), "learn")
    for conn_id, conn_type, extra in connections:
        cli("connections", "add", conn_id, "--conn-type", conn_type, "--conn-extra", extra)
    cmds = {"api": ["api-server", "--port", str(port)], "dagproc": ["dag-processor"], "sched": ["scheduler"], "triggerer": ["triggerer"]}
    procs = {c: subprocess.Popen(["airflow", *cmds[c]], env=env, stdout=open(logs_dir / f"{c}.log", "w"), stderr=subprocess.STDOUT)
             for c in components}

    def stop():
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
        for d in dag_ids:
            cli("dags", "pause", d, check=False)
        for name in (pools or {}):
            cli("pools", "delete", name, check=False)
        for conn_id, _, _ in connections:
            cli("connections", "delete", conn_id, check=False)

    try:
        wait_for(lambda: subprocess.run(["curl", "-sf", f"http://localhost:{port}/api/v2/version"], capture_output=True).returncode == 0,
                 60, "api-server 기동")
        wait_for(lambda: all(d in cli("dags", "list", "-o", "plain") for d in dag_ids), 60, "DAG 등록")
        for d in dag_ids:
            cli("dags", "unpause", d)
    except Exception:
        stop()
        raise
    return env, cli, stop
