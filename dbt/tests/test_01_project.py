"""notes/01-project.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""


def test_dbt_run_builds_the_hello_model_in_duckdb(dbt):
    res = dbt.run("run", "--select", "hello")
    assert [r.status for r in res.result.results] == ["success"]
    assert dbt.query("select id, greeting from hello") == [(1, "hello")]
    assert (dbt.target / "compiled" / "learn_dbt" / "models" / "01_project" / "hello.sql").exists()
