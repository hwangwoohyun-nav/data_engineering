"""notes/09-config.md 의 증거. 설정 우선순위, custom schema/alias, target 객체."""
import json

import pytest


def table_type(dbt, schema, name):
    rows = dbt.query(f"select table_type from information_schema.tables where table_schema='{schema}' and table_name='{name}'")
    return rows[0][0] if rows else "MISSING"


@pytest.fixture(scope="module", autouse=True)
def built(dbt):
    dbt.run("run", "--select", "09_config")


def test_config_precedence_file_over_yml_over_project(dbt):
    assert table_type(dbt, "main", "cfg_project") == "BASE TABLE"        # dbt_project.yml 폴더 설정
    assert table_type(dbt, "main", "cfg_yml") == "VIEW"                  # yml 이 project 를 덮음
    assert table_type(dbt, "main", "cfg_file") == "BASE TABLE"           # config() 가 yml 을 덮음
    manifest = json.loads((dbt.target / "manifest.json").read_text())
    nodes = manifest["nodes"]
    assert nodes["model.learn_dbt.cfg_project"]["config"]["meta"] == {"owner": "data-eng"}
    assert nodes["model.learn_dbt.cfg_file"]["config"]["meta"] == {"owner": "analytics"}
    assert nodes["model.learn_dbt.cfg_file"]["unrendered_config"]["materialized"] == "table"


def test_custom_schema_is_prefixed_with_target_schema_in_dev(dbt):
    assert table_type(dbt, "main_mart", "renamed_cfg") == "BASE TABLE"   # schema='mart' → main_mart, alias → renamed_cfg
    assert table_type(dbt, "main", "cfg_schema") == "MISSING"
    sql = (dbt.target / "compiled/learn_dbt/models/09_config/uses_alias.sql").read_text()
    assert 'from "learn"."main_mart"."renamed_cfg"' in sql               # ref('cfg_schema') 가 alias 로 풀린다
    assert dbt.query("select this_schema, this_identifier from uses_alias") == [("main_mart", "renamed_cfg")]


def test_target_object_exposes_the_active_profile_output(dbt):
    assert dbt.query("select target_name, target_schema, target_type, target_threads from uses_alias") == [("dev", "main", "duckdb", 1)]


def test_overridden_generate_schema_name_drops_the_prefix_in_prod(dbt):
    dbt.run("run", "--select", "09_config", "--target", "prod")
    assert table_type(dbt, "mart", "renamed_cfg") == "BASE TABLE"        # prod: custom schema 그대로
    assert table_type(dbt, "prod", "cfg_project") == "BASE TABLE"        # custom 없음 → target.schema
    assert dbt.query("select target_name, target_threads from prod.uses_alias") == [("prod", 2)]


def test_debug_checks_the_profile_connection(dbt):
    assert dbt.run("debug").success and dbt.run("debug", "--target", "prod").success
    assert dbt.run("debug", "--target", "nope", ok=False).success is False
