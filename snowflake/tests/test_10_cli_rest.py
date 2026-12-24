"""notes/10-cli-rest.md 의 증거. snow CLI 와 requests 가 fakesnow HTTP 서버에 붙는다 (진짜 REST 프로토콜)."""
import json
import os
import subprocess
import uuid

import pytest
import requests


@pytest.fixture(scope="module")
def data(server_cur):
    server_cur.execute("create table o as select * from values (1, 'ann'), (2, 'bob') as t(id, cust)")


@pytest.fixture(scope="module")
def snow(cli, fakesnow_server, tmp_path_factory, data):
    """SNOWFLAKE_HOME/config.toml 에 [connections.fakesnow] 를 쓰고 snow 를 그 환경으로 실행하는 함수."""
    home = tmp_path_factory.mktemp("snowflake-home")
    cfg = home / "config.toml"
    cfg.write_text(f'''[connections.fakesnow]
host = "{fakesnow_server['host']}"
port = {fakesnow_server['port']}
account = "fakesnow"
user = "fake"
password = "snow"
protocol = "http"
database = "LEARN_10"
schema = "PUBLIC"
''')
    cfg.chmod(0o600)
    env = {**os.environ, "SNOWFLAKE_HOME": str(home)}

    def run(*args):
        p = subprocess.run([cli, *args, "-c", "fakesnow"] if args[0] != "connection" else [cli, *args],
                           capture_output=True, text=True, env=env, timeout=120)
        return p.returncode, p.stdout, p.stderr
    run.home = home
    return run


def test_connection_test_and_list(snow):
    rc, out, _ = snow("connection", "test", "-c", "fakesnow")
    assert rc == 0 and "| Status          | OK" in out and "| Database        | LEARN_10" in out
    rc, out, _ = snow("connection", "list", "--format", "json")
    listed = json.loads(out)[0]
    assert listed["connection_name"] == "fakesnow" and listed["parameters"]["password"] == "****"   # 비밀번호는 가린다


def test_sql_formats(snow):
    rc, out, _ = snow("sql", "-q", "select id, cust from o order by id")
    assert rc == 0 and "| ID | CUST |" in out                                   # 기본은 표
    rc, out, _ = snow("sql", "-q", "select id, cust from o order by id", "--format", "json")
    assert json.loads(out) == [{"ID": 1, "CUST": "ann"}, {"ID": 2, "CUST": "bob"}]   # 열 이름이 키
    rc, out, _ = snow("sql", "-q", "select id, cust from o order by id", "--format", "csv")
    assert out.strip().splitlines() == ["ID,CUST", "1,ann", "2,bob"]


def test_sql_file_with_template_variables(snow):
    f = snow.home / "q.sql"
    f.write_text("select id from o where cust = '<% who %>';\nselect count(*) as n from o;\n")
    rc, out, _ = snow("sql", "-f", str(f), "-D", "who=bob", "--format", "json")
    assert rc == 0 and json.loads(out) == [[{"ID": 2}], [{"N": 2}]]                # 문장마다 결과 배열 하나
    rc, out, _ = snow("sql", "-q", "select '<% x %>' as v", "-D", "x=hi", "--format", "json")
    assert json.loads(out) == [{"V": "hi"}]


def test_sql_error_exits_nonzero(snow):
    rc, out, err = snow("sql", "-q", "select * from nope")
    assert rc == 1 and "does not exist" in out + err


def test_object_commands_wrap_show_and_describe(snow):
    rc, out, _ = snow("object", "list", "table", "--format", "json")
    assert [t["name"] for t in json.loads(out)] == ["O"] and json.loads(out)[0]["kind"] == "TABLE"   # SHOW TABLES 의 열들
    rc, out, _ = snow("object", "describe", "table", "o", "--format", "json")
    assert [(c["name"], c["type"]) for c in json.loads(out)] == [("ID", "INTEGER"), ("CUST", "VARCHAR(16777216)")]


def test_stage_copy_is_put_without_compression(snow, server_cur):
    f = snow.home / "x.csv"
    f.write_text("id,cust\n3,cat\n")
    server_cur.execute("create stage st")
    rc, out, _ = snow("stage", "copy", str(f), "@st", "--format", "json")
    put = json.loads(out)[0]
    assert (put["source"], put["target"], put["target_compression"], put["status"]) == ("x.csv", "x.csv", "NONE", "UPLOADED")   # 04장 PUT 과 달리 gzip 안 함
    rc, out, _ = snow("stage", "list-files", "@st", "--format", "json")
    assert [x["name"] for x in json.loads(out)] == ["st/x.csv"]


# ---- 커넥터가 쓰는 REST 프로토콜을 requests 로 직접 ----------------------------------

def test_connector_protocol_is_login_then_query_request(fakesnow_server, data):
    base = f"http://{fakesnow_server['host']}:{fakesnow_server['port']}"
    login = requests.post(f"{base}/session/v1/login-request", params={"databaseName": "LEARN_10", "schemaName": "PUBLIC"},
                          json={"data": {"ACCOUNT_NAME": "fakesnow", "LOGIN_NAME": "fake", "PASSWORD": "snow",
                                         "CLIENT_APP_ID": "PythonConnector", "CLIENT_APP_VERSION": "4.8.1", "SESSION_PARAMETERS": {}}}).json()
    assert login["success"] and {"token", "masterToken", "sessionId", "parameters"} <= set(login["data"])
    token = login["data"]["token"]
    q = requests.post(f"{base}/queries/v1/query-request", params={"requestId": str(uuid.uuid4())},
                      headers={"Authorization": f'Snowflake Token="{token}"'},
                      json={"sqlText": "select id, cust from o order by id", "sequenceId": 1}).json()
    assert q["success"] and [(c["name"], c["type"]) for c in q["data"]["rowtype"]] == [("ID", "fixed"), ("CUST", "text")]
    assert q["data"]["queryResultFormat"] == "arrow" and q["data"]["rowsetBase64"] and q["data"]["queryId"]   # 결과는 Arrow(base64)


# ---- SQL API v2 ------------------------------------------------------------------

def test_sql_api_v2_statements(fakesnow_server, data):
    base = f"http://{fakesnow_server['host']}:{fakesnow_server['port']}"
    h = {"Authorization": "Bearer any-token", "Content-Type": "application/json"}
    r = requests.post(f"{base}/api/v2/statements", headers=h, json={"statement": "select id, cust from o order by id", "database": "LEARN_10", "schema": "PUBLIC"})
    body = r.json()
    assert r.status_code == 200 and body["code"] == "090001" and body["statementHandle"]
    assert body["data"] == [["1", "ann"], ["2", "bob"]]                             # 값은 전부 문자열
    assert [(c["name"], c["type"]) for c in body["resultSetMetaData"]["rowType"]] == [("ID", "fixed"), ("CUST", "text")]
    assert requests.get(f"{base}{body['statementStatusUrl']}", headers=h).json()["statementHandle"] == body["statementHandle"]
    r = requests.post(f"{base}/api/v2/statements", headers=h, json={"statement": "select ? as a", "bindings": {"1": {"type": "FIXED", "value": "7"}}})
    assert r.json()["data"] == [["7"]]
    assert requests.post(f"{base}/api/v2/statements", json={"statement": "select 1"}).status_code == 401   # Bearer 없으면 거절
    r = requests.post(f"{base}/api/v2/statements", headers=h, json={"statement": "select * from nope"})
    assert r.status_code == 422 and r.json()["code"] and r.json()["sqlState"]
