"""notes/00-setup.md 의 증거."""
import socket
import subprocess
import time
from importlib.metadata import version

import fakesnow
import pytest
import snowflake.connector
import snowflake.snowpark
from snowflake.connector.errors import OperationalError

from conftest import FAKE_KWARGS, real_account_configured, snow_cli


def test_pinned_versions():
    assert snowflake.connector.__version__ == "4.8.1"
    assert snowflake.snowpark.__version__ == "1.60.0"
    assert version("fakesnow") == "0.14.2"
    assert version("dbt-snowflake") == "1.12.6"
    assert version("duckdb") == "2.0.1"        # fakesnow 의 실제 엔진


def test_cli_is_available_and_reports_its_version(cli):
    out = subprocess.run([cli, "--version"], capture_output=True, text=True, timeout=60)
    assert out.returncode == 0 and out.stdout.strip() == "Snowflake CLI version: 3.36.0"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_connect_logs_in_immediately_and_fails_without_a_server():
    # connect() 는 늦게 실패하지 않는다: 생성 시점에 HTTP 로그인 요청을 보내고, 못 붙으면 OperationalError 250001.
    started = time.monotonic()
    with pytest.raises(OperationalError) as e:
        snowflake.connector.connect(**FAKE_KWARGS, host="127.0.0.1", port=_free_port(), protocol="http",
                                    login_timeout=3, network_timeout=3)
    assert e.value.errno == 250001
    assert "Could not connect to Snowflake backend" in e.value.msg
    assert time.monotonic() - started < 30


def test_fakesnow_patch_replaces_connect_in_process():
    with fakesnow.patch():
        conn = snowflake.connector.connect(**FAKE_KWARGS, database="LEARN_00", schema="PUBLIC")
        assert type(conn).__name__ == "FakeSnowflakeConnection"      # 진짜 SnowflakeConnection 이 아니다
        cur = conn.cursor()
        cur.execute("create table t (a int)")
        cur.execute("insert into t values (1), (2)")
        # 같은 patch 안의 두 번째 연결은 같은 DuckDB 를 본다
        other = snowflake.connector.connect(**FAKE_KWARGS, database="LEARN_00", schema="PUBLIC")
        assert other.cursor().execute("select count(*) from t").fetchone() == (2,)
    # patch 를 벗어나면 다음 patch 는 빈 상태에서 시작한다 (in-memory)
    with fakesnow.patch():
        conn = snowflake.connector.connect(**FAKE_KWARGS, database="LEARN_00", schema="PUBLIC")
        with pytest.raises(snowflake.connector.errors.ProgrammingError, match="does not exist"):
            conn.cursor().execute("select count(*) from t")
    # patch 밖에서는 원래 connect (서버가 없으니 실패)
    with pytest.raises(OperationalError):
        snowflake.connector.connect(**FAKE_KWARGS, host="127.0.0.1", port=_free_port(), protocol="http",
                                    login_timeout=3, network_timeout=3)


def test_fakesnow_server_speaks_the_real_connector_protocol(fakesnow_server):
    # 서버 모드: 진짜 snowflake-connector-python 이 HTTP 로 로그인하고 쿼리를 보낸다 (patch 없음)
    assert fakesnow_server["protocol"] == "http" and fakesnow_server["host"] == "127.0.0.1"
    with snowflake.connector.connect(**fakesnow_server, database="LEARN_00", schema="PUBLIC") as conn:
        assert type(conn).__name__ == "SnowflakeConnection"
        cur = conn.cursor()
        assert cur.execute("select 1 as v").fetchall() == [(1,)]
        assert cur.sfqid                                            # 서버가 query id 도 돌려준다
        assert cur.execute("select current_database(), current_schema()").fetchone() == ("LEARN_00", "PUBLIC")


def test_local_substitutes_are_reported():
    # 어떤 장이 돌 수 있는지 한눈에: skip 사유를 미리 확인하는 용도
    print({"snow_cli": snow_cli(), "real_account": real_account_configured()})


def test_unknown_account_is_answered_by_snowflake_edge_with_404():
    # 없는 account 라도 DNS 는 *.snowflakecomputing.com 와일드카드로 풀리고, 엣지가 로그인 요청에 404 를 돌려준다.
    host = "learn-no-such-acct.snowflakecomputing.com"
    try:
        socket.getaddrinfo(host, 443)
    except socket.gaierror:
        pytest.skip("네트워크 없음")
    with pytest.raises(snowflake.connector.errors.HttpError) as e:
        snowflake.connector.connect(account="learn-no-such-acct", user="u", password="p", login_timeout=10, network_timeout=10)
    assert e.value.errno == 290404 and "/session/v1/login-request" in e.value.msg
