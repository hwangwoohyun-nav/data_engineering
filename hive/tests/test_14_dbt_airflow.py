"""notes/14-dbt-airflow.md 의 증거. dbt-hive(별도 venv, subprocess) 가 보내는 HiveQL 과 Airflow Hive provider 의 훅."""
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from conftest import HMS_PORT, HOST, PORT, describe_formatted, run, unique

ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT = ROOT / "dbt_project"
SCRATCH = Path(os.environ.get("PYTEST_SCRATCH", "/tmp")) / "learn-hive-14"
SCRATCH.mkdir(parents=True, exist_ok=True)

# Airflow 는 import 때 AIRFLOW_HOME 과 연결 env 를 읽는다
os.environ.setdefault("AIRFLOW_HOME", str(SCRATCH / "airflow_home"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ["AIRFLOW_CONN_LEARN_HIVE"] = f"hiveserver2://learn@{HOST}:{PORT}/default"
os.environ["AIRFLOW_CONN_LEARN_HIVE_EXTRA"] = f"hiveserver2://learn@{HOST}:{PORT}/default?auth_mechanism=NONE"
os.environ["AIRFLOW_CONN_LEARN_HIVE_PW"] = f"hiveserver2://learn:secret@{HOST}:{PORT}/default"
os.environ["AIRFLOW_CONN_LEARN_HMS"] = '{"conn_type": "hive_metastore", "host": "%s", "port": %d}' % (HOST, HMS_PORT)
os.environ["AIRFLOW_CONN_LEARN_HMS_URI"] = f"hive_metastore://{HOST}:{HMS_PORT}"


# ---------- dbt-hive ----------

@pytest.fixture(scope="module")
def dbt(hive):
    if not shutil.which("uv"):
        pytest.skip("uv 가 없다 (dbt_project 는 uv run --project 로 돌린다)")
    schema = unique("14dbt")
    prof = SCRATCH / f"profiles-{schema}"
    prof.mkdir(parents=True, exist_ok=True)
    (prof / "profiles.yml").write_text(f"""learn_hive:
  target: dev
  outputs:
    dev:
      type: hive
      host: {HOST}
      port: {PORT}
      schema: {schema}
      auth_type: ldap          # 서버 NONE 이어도 LDAP = PLAIN SASL 로 사용자/비밀번호를 보낸다 (13장)
      user: learn
      password: x
      use_ssl: false           # 기본 true (Cloudera 기준)
      use_http_transport: false
      threads: 1
""")
    logs = SCRATCH / f"logs-{schema}"
    target = SCRATCH / f"target-{schema}"

    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}                        # 본 venv 가 아니라 dbt_project 의 venv
    env.update({"DBT_LOG_PATH": str(logs), "DBT_TARGET_PATH": str(target), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})

    def _dbt(*args, profile_dir=prof):
        cmd = ["uv", "run", "--project", str(DBT_PROJECT), "dbt", *args, "--profiles-dir", str(profile_dir), "--project-dir", str(DBT_PROJECT)]
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=600, cwd=DBT_PROJECT, env=env)
        return p.returncode, p.stdout + p.stderr

    _dbt.schema = schema
    _dbt.log = logs / "dbt.log"
    yield _dbt
    run(hive, f"DROP DATABASE IF EXISTS {schema} CASCADE")


def statements(log_path):
    text = log_path.read_text()
    return [l.strip().lower() for l in text.splitlines() if re.match(r"^\s*(create|insert|alter|drop|show|describe|use|set)\b", l, re.I)]


def test_dbt_profile_defaults_assume_ssl_and_insecure_is_not_an_auth_type(dbt):
    bad = SCRATCH / f"profiles-bad-{dbt.schema}"
    bad.mkdir(exist_ok=True)
    (bad / "profiles.yml").write_text(f"learn_hive:\n  target: dev\n  outputs:\n    dev:\n      type: hive\n      host: {HOST}\n      port: {PORT}\n      schema: {dbt.schema}\n      auth_type: insecure\n")
    code, out = dbt("debug", profile_dir=bad)
    assert code != 0 and "Invalid auth_type insecure provided" in out                         # auth_type 은 없음/LDAP/GSSAPI|KERBEROS/JWT 뿐
    (bad / "profiles.yml").write_text(f"learn_hive:\n  target: dev\n  outputs:\n    dev:\n      type: hive\n      host: {HOST}\n      port: {PORT}\n      schema: {dbt.schema}\n      auth_type: ldap\n      user: learn\n      password: x\n")
    code, out = dbt("debug", profile_dir=bad)
    assert code != 0 and "SSL" in out                                                          # use_ssl 기본 true 라 평문 HS2 에 붙지 못한다
    code, out = dbt("debug")
    assert code == 0 and "Connection test: [OK connection ok]" in re.sub(r"\x1b\[[0-9;]*m", "", out)


def test_dbt_seed_and_table_model_use_tmp_table_then_rename(dbt, hive):
    code, out = dbt("seed")
    assert code == 0, out
    code, out = dbt("run")
    assert code == 0, out
    s = statements(dbt.log)
    assert f"create schema if not exists {dbt.schema}" in s
    assert any(l.startswith(f"create table {dbt.schema}.raw_orders (`id` bigint,`name` string,`amt` bigint)") for l in s)   # seed: CSV 타입 추론 + INSERT VALUES
    assert any(l.startswith(f"insert into {dbt.schema}.raw_orders values") for l in s)
    assert any(l.startswith(f"create table {dbt.schema}.orders_table__dbt_tmp") for l in s)   # table: __dbt_tmp 에 CTAS
    assert f"alter table {dbt.schema}.orders_table__dbt_tmp rename to {dbt.schema}.orders_table" in s   # 이름 바꾸기
    assert f"drop table if exists {dbt.schema}.orders_table" not in s                           # 첫 실행엔 지울 게 없다
    assert f"create or replace view {dbt.schema}.orders_view" in s                             # view 는 바로 교체
    before = dbt.log.read_text()
    code, out = dbt("run", "--select", "orders_table")
    assert code == 0, out
    again = statements(Path(dbt.log))[len(s):]
    assert f"drop table if exists {dbt.schema}.orders_table" in again and f"drop view if exists {dbt.schema}.orders_table" in again   # 두 번째: 임시 테이블 → 옛것 drop → rename (원자적이지 않다)
    assert again.index(f"drop table if exists {dbt.schema}.orders_table") < again.index(f"alter table {dbt.schema}.orders_table__dbt_tmp rename to {dbt.schema}.orders_table")
    text = dbt.log.read_text()
    assert re.search(rf"create table {dbt.schema}\.orders_table__dbt_tmp\s+stored as orc", text)   # file_format 설정
    info = describe_formatted(hive, f"{dbt.schema}.orders_table")
    assert info["Table Type:"] == "EXTERNAL_TABLE" and info["InputFormat:"].endswith("OrcInputFormat")   # 01장 번역이 dbt 테이블에도
    assert describe_formatted(hive, f"{dbt.schema}.orders_view")["Table Type:"] == "VIRTUAL_VIEW"
    assert run(hive, f"SELECT * FROM {dbt.schema}.orders_view ORDER BY id") == [(1, 20), (2, 40), (3, 60)]


def test_dbt_incremental_append_inserts_only_new_rows(dbt, hive):
    before = dbt.log.read_text()
    assert run(hive, f"SELECT count(*) FROM {dbt.schema}.orders_incr") == [(3,)]
    run(hive, f"INSERT INTO {dbt.schema}.orders_table VALUES (4, 'd', 40)")
    code, out = dbt("run", "--select", "orders_incr")
    assert code == 0, out
    new = dbt.log.read_text()[len(before):]
    s = [l.strip().lower() for l in new.splitlines() if re.match(r"^\s*(create|insert|drop)\b", l, re.I)]
    assert any(l.startswith(f"create table {dbt.schema}.orders_incr__dbt_tmp") for l in s)    # 새 행만 임시 테이블에
    assert f"insert into {dbt.schema}.orders_incr (`id`, `name`, `amt`)" in s                  # 그리고 INSERT INTO ... SELECT
    assert "where id > (select max(id) from" in new.lower()
    assert run(hive, f"SELECT id FROM {dbt.schema}.orders_incr ORDER BY id") == [(1,), (2,), (3,), (4,)]
    code, out = dbt("test")
    assert code == 0 and "PASS=2" in out


# ---------- Airflow provider ----------

airflow_hive = pytest.importorskip("airflow.providers.apache.hive.hooks.hive", reason="uv sync --group airflow")
HiveServer2Hook = airflow_hive.HiveServer2Hook
HiveMetastoreHook = airflow_hive.HiveMetastoreHook


@pytest.fixture(scope="module")
def hook(hive):
    return HiveServer2Hook(hiveserver2_conn_id="learn_hive")


def test_hiveserver2_hook_runs_queries_over_pyhive(hook, db):
    assert hook.get_records("SELECT 1 AS x, 'a' AS y") == [(1, "a")]
    res = hook.get_results("SELECT count(*) FROM (SELECT 1) t", schema="default")
    assert res["data"] == [(1,)] and res["header"][0][:2] == ("_c0", "BIGINT_TYPE")
    assert hook.get_records("SELECT logged_in_user(), current_user()") == [("learn", "hive")]
    df = hook.get_df("SELECT 1 AS x")                                                         # SQLAlchemy(hive://) 경로
    assert df.to_dict("records") == [{"x": 1}] and hook.get_uri() == f"hive://learn@{HOST}:{PORT}/default"
    assert HiveServer2Hook(hiveserver2_conn_id="learn_hive_extra").get_records("SELECT 1") == [(1,)]   # extra 의 auth_mechanism 은 PyHive 의 auth 로
    with pytest.raises(ValueError, match="Password should be set if and only if in LDAP or CUSTOM mode"):
        HiveServer2Hook(hiveserver2_conn_id="learn_hive_pw").get_records("SELECT 1")         # NONE 인증에 비밀번호를 주면 PyHive 가 거부


def test_hiveserver2_hook_session_settings_and_airflow_context(hook, monkeypatch):
    assert hook.get_results("SET hive.exec.reducers.max", hive_conf={"hive.exec.reducers.max": "7"})["data"] == [("hive.exec.reducers.max=7",)]
    assert hook.get_records("SET hive.exec.reducers.max") == [("hive.exec.reducers.max=1009",)]   # 호출마다 새 연결(세션)
    with pytest.raises(StopIteration):
        hook.get_records("SET hive.exec.reducers.max=5")                                       # 결과 집합이 없는 문장은 get_records 로 못 돌린다
    assert hook.get_records("SET airflow.ctx.dag_id") == [("airflow.ctx.dag_id=",)]           # 훅이 세션마다 airflow.ctx.* 를 SET 한다
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "my_dag")
    assert hook.get_records("SET airflow.ctx.dag_id") == [("airflow.ctx.dag_id=my_dag",)]     # 태스크 안에서는 DAG/태스크 ID 가 HS2 로그에 남는다
    with pytest.raises(Exception, match="Server-side error|OperationalError|TExecuteStatementResp"):
        hook.get_results("SELECT 2; SELECT 3")                                                 # 여러 문장은 안 된다
    out = SCRATCH / "orders.csv"
    hook.to_csv("SELECT 1 AS id, 'a' AS name", str(out), schema="default")
    assert out.read_text() == "id,name\n1,a\n"


def test_metastore_hook_against_hms4(hive, db):
    run(hive, f"CREATE TABLE {db}.t (id INT) PARTITIONED BY (dt STRING)")
    run(hive, f"INSERT INTO {db}.t VALUES (1, '2024-01-01')")
    with pytest.raises(Exception, match="Failed to locate the valid server"):
        HiveMetastoreHook(metastore_conn_id="learn_hms_uri")                                   # hive_metastore:// URI 는 host 가 비어 파싱된다 (스킴의 _)
    m = HiveMetastoreHook(metastore_conn_id="learn_hms")                                       # JSON 형식 연결은 된다
    assert m.get_databases(db) == [db]
    assert m.check_for_partition(db, "t", "dt='2024-01-01'") is True                           # get_partitions_by_filter 는 HMS 4 에 남아 있다
    assert m.check_for_partition(db, "t", "dt='2024-01-02'") is False
    with pytest.raises(Exception, match="Invalid method name: 'get_table'"):
        m.get_table("t", db=db)                                                                # hmsclient 도 옛 Thrift (10장)
    assert m.table_exists("t", db=db) is False                                                 # 예외를 삼켜 "없다" 고 답한다 — 믿으면 안 된다
    with pytest.raises(Exception, match="Invalid method name"):
        m.get_partitions(db, "t")
