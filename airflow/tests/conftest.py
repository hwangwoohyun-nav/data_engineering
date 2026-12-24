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
