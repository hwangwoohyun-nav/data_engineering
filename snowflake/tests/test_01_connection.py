"""notes/01-connection.md 의 증거. 식별자/컨텍스트는 fakesnow patch(conn), connections.toml 은 진짜 커넥터 + fakesnow 서버."""
import json
import os
import subprocess
import sys

import pytest
import snowflake.connector
from snowflake.connector.errors import ProgrammingError

from conftest import FAKE_KWARGS


# ---- 세션 컨텍스트 -------------------------------------------------------------

def test_connect_parameters_become_the_session_context(conn, cur):
    # connect(database=, schema=) 가 CURRENT_DATABASE()/CURRENT_SCHEMA() 가 되고, 커넥션 속성에도 보인다
    assert cur.execute("select current_database(), current_schema()").fetchone() == ("LEARN_01", "PUBLIC")
    assert (conn.database, conn.schema) == ("LEARN_01", "PUBLIC")


def test_use_changes_both_server_context_and_connection_attributes(conn, cur):
    cur.execute("create schema LEARN_01.S2")
    cur.execute("use schema LEARN_01.S2")
    assert cur.execute("select current_schema()").fetchone() == ("S2",)
    assert conn.schema == "S2"                                   # 커넥터가 서버 응답으로 속성을 갱신한다
    cur.execute("use schema LEARN_01.PUBLIC")
    assert conn.schema == "PUBLIC"


def test_lowercase_connect_parameters_are_uppercased_like_identifiers(fake):
    c = snowflake.connector.connect(**FAKE_KWARGS, database="learn_01", schema="public")
    assert c.cursor().execute("select current_database(), current_schema()").fetchone() == ("LEARN_01", "PUBLIC")
    c.close()


# ---- 식별자 ------------------------------------------------------------------

def test_unquoted_identifiers_are_stored_uppercase(cur):
    cur.execute("create table lower_t (a int)")
    assert cur.execute("show tables like 'LOWER_T'").fetchall()[0][1] == "LOWER_T"
    assert cur.execute("select count(*) from LOWER_T").fetchone() == (0,)       # 대소문자 상관없이 같은 것
    assert cur.execute("select count(*) from Lower_T").fetchone() == (0,)
    with pytest.raises(ProgrammingError, match="does not exist"):
        cur.execute('select count(*) from "lower_t"')                        # 따옴표를 치면 소문자 그대로 찾는다


def test_quoted_identifiers_keep_case_and_need_quotes_forever(cur):
    cur.execute('create table "Mixed" ("Col" int, plain int)')
    assert cur.execute("show tables like 'Mixed'").fetchall()[0][1] == "Mixed"
    assert cur.execute('select "Col", plain, PLAIN from "Mixed"').fetchall() == []
    for bad in ('select * from Mixed', 'select Col from "Mixed"', 'select col from "Mixed"'):
        with pytest.raises(ProgrammingError, match="does not exist|not found"):
            cur.execute(bad)
    # 결과 열 이름도 같은 규칙: 별칭을 따옴표 없이 주면 대문자
    cur.execute('select 1 as a, 2 as "b"')
    assert [d.name for d in cur.description] == ["A", "b"]


def test_three_part_names_reach_across_databases(fake, cur):
    other = snowflake.connector.connect(**FAKE_KWARGS, database="LEARN_01_OTHER", schema="PUBLIC")
    other.cursor().execute("create table t (v varchar)")
    other.cursor().execute("insert into t values ('from other db')")
    # 현재 컨텍스트는 LEARN_01 이지만 db.schema.table 로 다른 DB 를 읽는다
    assert cur.execute("select v from LEARN_01_OTHER.PUBLIC.t").fetchone() == ("from other db",)
    # 두 부분 이름은 현재 DB 기준 (schema.table)
    with pytest.raises(ProgrammingError, match="does not exist"):
        cur.execute("select v from PUBLIC.t")
    other.close()


# ---- connections.toml --------------------------------------------------------
# SNOWFLAKE_HOME 은 snowflake.connector 를 import 하는 순간 읽혀 CONNECTIONS_FILE 경로가 굳는다 (constants.py).
# 그래서 환경변수를 바꿔 가며 검증하려면 새 프로세스에서 import 해야 한다. (한 프로세스 안에서 monkeypatch 로는 안 바뀐다.)

def _write_connections_toml(path, fakesnow_server):
    lines = ["[learn]"]                     # connections.toml 은 섹션 이름이 곧 연결 이름 (config.toml 의 [connections.learn] 과 다르다)
    for k, v in {**fakesnow_server, "database": "LEARN_01_TOML", "schema": "PUBLIC"}.items():
        if k == "session_parameters":
            continue
        lines.append(f'{k} = "{v}"' if isinstance(v, str) else f"{k} = {v}")
    path.write_text("\n".join(lines) + "\n")
    path.chmod(0o600)                       # 커넥터는 0600 이 아니면 경고한다
    return path


def _connect_in_new_process(env: dict, kwargs: dict) -> tuple[int, str]:
    """새 프로세스에서 SnowflakeConnection(**kwargs) 를 만들고 current_database() 를 찍는다."""
    code = (
        "import json, sys, pathlib, snowflake.connector\n"
        "kw = json.loads(sys.argv[1])\n"
        "if 'connections_file_path' in kw:\n"
        "    kw['connections_file_path'] = pathlib.Path(kw['connections_file_path'])   # str 을 주면 AttributeError ('str' has no 'exists')\n"
        "try:\n"
        "    c = snowflake.connector.SnowflakeConnection(**kw)\n"
        "    print(c.cursor().execute('select current_database()').fetchone()[0])\n"
        "except Exception as e:\n"
        "    print('ERR', type(e).__name__, e)\n"
    )
    p = subprocess.run([sys.executable, "-c", code, json.dumps(kwargs)], capture_output=True, text=True,
                       env={**os.environ, **env}, timeout=120)
    return p.returncode, p.stdout.strip()


def test_connection_name_loads_connections_toml_and_kwargs_override_it(tmp_path, fakesnow_server):
    _write_connections_toml(tmp_path / "connections.toml", fakesnow_server)
    env = {"SNOWFLAKE_HOME": str(tmp_path)}
    assert _connect_in_new_process(env, {"connection_name": "learn"}) == (0, "LEARN_01_TOML")
    # 같은 키를 인자로도 주면 인자가 이긴다
    assert _connect_in_new_process(env, {"connection_name": "learn", "database": "LEARN_01"}) == (0, "LEARN_01")
    # 모르는 이름이면 아는 이름 목록과 함께 실패
    assert _connect_in_new_process(env, {"connection_name": "nope"})[1].startswith("ERR Error Invalid connection_name 'nope', known ones are ['learn']")


def test_default_connection_name_env_selects_the_section(tmp_path, fakesnow_server):
    _write_connections_toml(tmp_path / "connections.toml", fakesnow_server)
    env = {"SNOWFLAKE_HOME": str(tmp_path)}
    # 인자 없이 connect 하면 'default' 섹션을 찾는다. 없으면 실패
    assert _connect_in_new_process(env, {})[1].startswith("ERR Error Default connection with name 'default' cannot be found")
    env["SNOWFLAKE_DEFAULT_CONNECTION_NAME"] = "learn"
    assert _connect_in_new_process(env, {}) == (0, "LEARN_01_TOML")


def test_connections_file_path_argument_beats_snowflake_home(tmp_path, fakesnow_server):
    (tmp_path / "empty-home").mkdir()
    explicit = _write_connections_toml(tmp_path / "elsewhere.toml", fakesnow_server)
    env = {"SNOWFLAKE_HOME": str(tmp_path / "empty-home")}
    assert _connect_in_new_process(env, {"connection_name": "learn"})[1].startswith("ERR Error Invalid connection_name 'learn', known ones are []")
    assert _connect_in_new_process(env, {"connection_name": "learn", "connections_file_path": str(explicit)}) == (0, "LEARN_01_TOML")


def test_snowflake_home_is_read_at_import_time(tmp_path, monkeypatch):
    # 이미 import 된 프로세스에서 SNOWFLAKE_HOME 을 바꿔도 경로는 그대로다
    from snowflake.connector import constants
    before = constants.CONNECTIONS_FILE
    monkeypatch.setenv("SNOWFLAKE_HOME", str(tmp_path))
    assert constants.CONNECTIONS_FILE == before
    code = "import snowflake.connector.constants as c; print(c.CONNECTIONS_FILE)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                         env={**os.environ, "SNOWFLAKE_HOME": str(tmp_path)}, timeout=60).stdout.strip()
    assert out == str(tmp_path / "connections.toml")
