"""notes/01-project.md 의 증거. dbt run/compile 이 DuckDB 와 target/ 에 무엇을 만드는지 확인한다."""
import json

from conftest import PROJECT


def compiled(dbt, name: str) -> str:
    return (dbt.target / "compiled" / "learn_dbt" / "models" / "01_project" / f"{name}.sql").read_text()


def run_sql(dbt, name: str) -> str:
    return (dbt.target / "run" / "learn_dbt" / "models" / "01_project" / f"{name}.sql").read_text()


def table_type(dbt, name: str) -> str:
    rows = dbt.query(f"select table_type from information_schema.tables where table_schema='main' and table_name='{name}'")
    return rows[0][0] if rows else "MISSING"


def test_compile_renders_sql_into_target_but_touches_no_relation(dbt):
    res = dbt.run("compile", "--select", "01_project")
    assert sorted(r.node.name for r in res.result.results) == ["hello", "hello_upper"]
    assert compiled(dbt, "hello").strip() == (PROJECT / "models/01_project/hello.sql").read_text().strip()
    assert 'from "learn"."main"."hello"' in compiled(dbt, "hello_upper")      # ref() → database.schema.identifier
    assert "{{" not in compiled(dbt, "hello_upper")                             # Jinja 는 모두 평가됨
    assert table_type(dbt, "hello") == "MISSING" and table_type(dbt, "hello_upper") == "MISSING"


def test_run_wraps_the_select_in_a_ddl_and_builds_in_dependency_order(dbt):
    res = dbt.run("run", "--select", "01_project")
    assert [(r.node.name, r.status) for r in res.result.results] == [("hello", "success"), ("hello_upper", "success")]
    assert table_type(dbt, "hello") == "VIEW"                                   # dbt_project.yml 의 +materialized: view
    assert table_type(dbt, "hello_upper") == "BASE TABLE"                       # config(materialized='table')
    assert dbt.query("select greeting from hello_upper") == [("HELLO",)]
    assert run_sql(dbt, "hello").lstrip().lower().startswith("create view")     # run SQL = DDL 로 감싼 compiled SQL
    import re
    assert re.search(r'create\s+table\s+"learn"\."main"\."hello_upper__dbt_tmp"', run_sql(dbt, "hello_upper"))   # 임시 이름으로 만들고 rename
    assert table_type(dbt, "hello_upper__dbt_tmp") == "MISSING"


def test_manifest_records_nodes_and_ref_dependencies(dbt):
    manifest = json.loads((dbt.target / "manifest.json").read_text())
    node = manifest["nodes"]["model.learn_dbt.hello_upper"]
    assert node["depends_on"]["nodes"] == ["model.learn_dbt.hello"]
    assert node["config"]["materialized"] == "table"
    assert manifest["nodes"]["model.learn_dbt.hello"]["config"]["materialized"] == "view"
    assert node["relation_name"] == '"learn"."main"."hello_upper"'


def test_selecting_nothing_is_a_success_with_zero_results(dbt):
    res = dbt.run("run", "--select", "no_such_model")
    assert res.success and res.result.results == []                            # 함정: 오타여도 실패하지 않는다


def test_a_second_run_rebuilds_both_relations_from_scratch(dbt):
    before = dbt.query("select count(*) from hello_upper")
    res = dbt.run("run", "--select", "01_project")
    assert all(r.status == "success" for r in res.result.results)
    assert dbt.query("select count(*) from hello_upper") == before == [(1,)]
    assert table_type(dbt, "hello_upper") == "BASE TABLE"


def test_dbt_duckdb_keeps_its_connection_so_a_read_only_reopen_fails(dbt):
    import duckdb
    import pytest
    with pytest.raises(duckdb.ConnectionException, match="different configuration"):
        duckdb.connect(str(dbt.db), read_only=True)
    assert duckdb.connect(str(dbt.db)).execute("select count(*) from hello").fetchone() == (1,)
