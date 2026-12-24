"""공용 헬퍼: fakesnow(in-process patch / HTTP 서버) 와 실 계정(.env) 전환, 모듈마다 전용 데이터베이스 LEARN_NN."""
import os
import re
import shutil
from pathlib import Path

import fakesnow
import pytest
import snowflake.connector
from dotenv import load_dotenv

TOPIC = Path(__file__).resolve().parent.parent
SCRATCH = TOPIC / ".snowflake"          # 로컬 산출물 (gitignore)
load_dotenv(TOPIC / ".env")

pytest_plugins = "fakesnow.fixtures"    # `fakesnow_server` 세션 픽스처 (connection kwargs dict)

FAKE_KWARGS = dict(user="fake", password="snow", account="fakesnow")   # fakesnow 는 아무 값이나 받는다


def module_db(request) -> str:
    """tests/test_03_types.py -> LEARN_03"""
    m = re.match(r"test_(\d+)_", request.module.__name__)
    return f"LEARN_{m.group(1)}"


def real_account_configured() -> bool:
    env = os.environ
    return bool(env.get("SNOWFLAKE_ACCOUNT") and env.get("SNOWFLAKE_USER")
                and (env.get("SNOWFLAKE_PASSWORD") or env.get("SNOWFLAKE_PRIVATE_KEY_FILE")))


def snow_cli() -> str | None:
    return os.environ.get("SNOW_CLI") or shutil.which("snow")


@pytest.fixture(scope="module")
def fake():
    """이 모듈 동안 snowflake.connector.connect 를 fakesnow(DuckDB in-memory) 로 바꾼다.
    모듈 스코프인 이유: 뒤 장(10~11)은 진짜 커넥터로 fakesnow HTTP 서버에 붙어야 해서 patch 가 남아 있으면 안 된다."""
    with fakesnow.patch():
        yield


@pytest.fixture(scope="module")
def conn(fake, request):
    """모듈 전용 데이터베이스 LEARN_NN.PUBLIC (fakesnow 가 connect 시 만든다). 모듈 안 테스트는 상태를 공유한다."""
    c = snowflake.connector.connect(**FAKE_KWARGS, database=module_db(request), schema="PUBLIC")
    yield c
    c.close()


@pytest.fixture(scope="module")
def cur(conn):
    return conn.cursor()


@pytest.fixture(scope="module")
def real_conn():
    """12장: 실 계정. .env 가 없으면 skip."""
    if not real_account_configured():
        pytest.skip(".env 에 SNOWFLAKE_ACCOUNT/USER/PASSWORD 없음 (README 참고)")
    env = os.environ
    kwargs = dict(account=env["SNOWFLAKE_ACCOUNT"], user=env["SNOWFLAKE_USER"],
                  role=env.get("SNOWFLAKE_ROLE"), warehouse=env.get("SNOWFLAKE_WAREHOUSE"))
    if env.get("SNOWFLAKE_PASSWORD"):
        kwargs["password"] = env["SNOWFLAKE_PASSWORD"]
    else:
        kwargs["private_key_file"] = env["SNOWFLAKE_PRIVATE_KEY_FILE"]
    c = snowflake.connector.connect(**{k: v for k, v in kwargs.items() if v})
    yield c
    c.close()


@pytest.fixture(scope="module")
def cli():
    path = snow_cli()
    if path is None:
        pytest.skip("Snowflake CLI 없음: uv tool install snowflake-cli==3.36.0 (README 참고)")
    return path


@pytest.fixture(scope="module")
def server_conn(fakesnow_server, request):
    """진짜 커넥터로 fakesnow HTTP 서버에 붙은 연결 (커서/바인딩/pandas 변환은 진짜 커넥터 코드가 돈다).
    서버는 세션 동안 하나의 in-memory DuckDB 를 공유하므로 모듈 전용 DB 이름 LEARN_NN 으로 나눈다."""
    c = snowflake.connector.connect(**fakesnow_server, database=module_db(request), schema="PUBLIC")
    yield c
    c.close()


@pytest.fixture(scope="module")
def server_cur(server_conn):
    return server_conn.cursor()
