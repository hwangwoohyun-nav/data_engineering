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
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
os.environ["AIRFLOW__LOGGING__LOGGING_LEVEL"] = "WARNING"


@pytest.fixture(scope="session", autouse=True)
def metadata_db():
    """dag.test() 는 메타데이터 DB(SQLite)가 필요하다. 세션마다 한 번 마이그레이션."""
    HOME.mkdir(exist_ok=True)
    r = subprocess.run(["airflow", "db", "migrate"], capture_output=True, text=True, env=os.environ)
    assert r.returncode == 0, r.stderr[-2000:]
