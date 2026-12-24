"""notes/13-dbt.md 의 증거. dbt-trino 가 dbt_project/ 를 Iceberg 카탈로그 위에 빌드한다. 프로필은 tmp 에 만들고 모듈마다 새 schema 를 쓴다."""
import pytest
from dbt.cli.main import dbtRunner

from conftest import HERE, HOST, PORT, run, unique

PROJECT = HERE / "dbt_project"
pytest.importorskip("dbt.adapters.trino", reason="uv sync --group dbt")


@pytest.fixture(scope="module")
def dbt(trino_conn, tmp_path_factory):
    schema = unique("dbt")
    run(trino_conn, f"CREATE SCHEMA iceberg.{schema}")
    run(trino_conn, f"CREATE TABLE iceberg.{schema}.raw_orders (id bigint, cust varchar, amt double, updated_at timestamp(6))")
    run(trino_conn, f"INSERT INTO iceberg.{schema}.raw_orders VALUES (1, 'ann', 10.0, TIMESTAMP '2024-01-01 00:00:00'), (2, 'bob', 20.0, TIMESTAMP '2024-01-02 00:00:00')")
    work = tmp_path_factory.mktemp("dbt")
    (work / "profiles.yml").write_text(f"""learn_trino:
  target: dev
  outputs:
    dev:
      type: trino
      method: none
      host: {HOST}
      port: {PORT}
      user: learn
      database: iceberg
      schema: {schema}
      threads: 2
      session_properties:
        query_max_execution_time: 5m
""")
    target = work / "target"

    def invoke(*args):
        return dbtRunner().invoke([*args, "--project-dir", str(PROJECT), "--profiles-dir", str(work),
                                   "--target-path", str(target), "--log-path", str(work / "logs")])
    invoke.schema = schema
    invoke.target = target
    invoke.log = work / "logs" / "dbt.log"
    yield invoke
    run(trino_conn, f"DROP SCHEMA iceberg.{schema} CASCADE")


def run_sql(dbt, model):
    return (dbt.target / "run" / "learn_trino" / "models" / "marts" / f"{model}.sql").read_text().lower()


def test_run_builds_view_table_and_incremental(dbt, conn):
    res = dbt("run")
    assert res.success and {r.node.name: r.status for r in res.result} == {
        "stg_nation": "success", "fct_nation": "success", "inc_orders": "success", "replace_nation": "success"}
    kinds = dict(run(conn, f"SELECT table_name, table_type FROM iceberg.information_schema.tables WHERE table_schema = '{dbt.schema}'"))
    assert kinds == {"raw_orders": "BASE TABLE", "stg_nation": "VIEW", "fct_nation": "BASE TABLE", "inc_orders": "BASE TABLE", "replace_nation": "BASE TABLE"}
    assert run(conn, f"SELECT count(*), count(DISTINCT region) FROM iceberg.{dbt.schema}.fct_nation") == [[25, 5]]
    ddl = run(conn, f"SHOW CREATE TABLE iceberg.{dbt.schema}.fct_nation")[0][0]
    assert "partitioning = ARRAY['region']" in ddl and "format = 'PARQUET'" in ddl                 # config(properties=...) 가 WITH (...) 로
    assert "__dbt_tmp" not in run_sql(dbt, "fct_nation") and "merge into" not in run_sql(dbt, "inc_orders")   # 첫 실행은 둘 다 그냥 CTAS


def test_incremental_merge_only_new_rows(dbt, conn):
    run(conn, f"INSERT INTO iceberg.{dbt.schema}.raw_orders VALUES (2, 'bob', 25.0, TIMESTAMP '2024-01-03 00:00:00'), (3, 'cy', 30.0, TIMESTAMP '2024-01-04 00:00:00')")
    res = dbt("run", "--select", "inc_orders")
    assert res.success
    sql = run_sql(dbt, "inc_orders")
    assert "merge into" in sql and "dbt_internal_source.id = dbt_internal_dest.id" in sql and "when matched then update" in sql
    assert run(conn, f"SELECT id, amt FROM iceberg.{dbt.schema}.inc_orders ORDER BY id") == [[1, 10.0], [2, 25.0], [3, 30.0]]   # 2 는 갱신, 3 은 추가
    ops = [r[0] for r in run(conn, f'SELECT operation FROM iceberg.{dbt.schema}."inc_orders$snapshots" ORDER BY committed_at')]
    assert ops == ["append", "overwrite"]                                                            # MERGE 가 Iceberg 스냅샷 하나


def test_on_table_exists_rename_vs_replace(dbt, conn):
    def location(table):
        return run(conn, f"SHOW CREATE TABLE iceberg.{dbt.schema}.{table}")[0][0].split("location = '")[1].split("'")[0]
    before = location("fct_nation"), location("replace_nation")
    assert dbt("run", "--select", "fct_nation", "replace_nation").success
    after = location("fct_nation"), location("replace_nation")
    assert after[0] != before[0] and after[1] == before[1]                                           # rename 은 새 테이블(새 위치), replace 는 같은 테이블의 새 스냅샷
    assert "__dbt_tmp" in run_sql(dbt, "fct_nation")                                                 # run 파일엔 CTAS 만 있고
    log = dbt.log.read_text().lower()
    assert 'rename to "iceberg".' in log and "__dbt_backup" in log                                   # rename/drop 은 어댑터가 따로 실행한다 (로그에만)
    assert "create or replace table" in run_sql(dbt, "replace_nation")
    assert len(run(conn, f'SELECT * FROM iceberg.{dbt.schema}."replace_nation$snapshots"')) == 2
    assert run(conn, f"SHOW TABLES FROM iceberg.{dbt.schema} LIKE '%dbt_%'") == []                  # 임시/백업 테이블은 정리된다


def test_seed_and_tests(dbt, conn):
    assert dbt("seed").success
    assert run(conn, f"SELECT column_name, data_type FROM iceberg.information_schema.columns WHERE table_schema = '{dbt.schema}' AND table_name = 'region_codes' ORDER BY ordinal_position") == [
        ["region", "varchar"], ["code", "varchar"], ["is_emea", "boolean"]]                           # 타입 추론
    res = dbt("test")
    assert res.success and {r.node.name: r.status for r in res.result} == {
        "unique_fct_nation_nationkey": "pass", "not_null_fct_nation_nationkey": "pass",
        "accepted_values_fct_nation_region__AFRICA__AMERICA__ASIA__EUROPE__MIDDLE_EAST": "pass",
        "unique_inc_orders_id": "pass", "not_null_inc_orders_id": "pass"}
    run(conn, f"INSERT INTO iceberg.{dbt.schema}.inc_orders VALUES (3, 'dup', 1.0, TIMESTAMP '2024-01-05 00:00:00')")   # dbt 바깥에서 중복
    res = dbt("test", "--select", "inc_orders")
    assert not res.success and {r.node.name: r.status for r in res.result}["unique_inc_orders_id"] == "fail"
