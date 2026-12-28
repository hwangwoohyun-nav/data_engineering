"""notes/01-assets.md 의 증거. asset 정의 규칙, materialize() 결과, 메타데이터, multi/graph asset, 선택 문법."""
import dagster as dg
import pytest

from .conftest import chapter

m = chapter("01_assets.assets")
ASSETS = [m.raw_orders, m.order_total, m.order_report, m.dim_customer, m.fact_sales, m.split, m.ch01_graph_backed]


def mats(result):
    """{asset key 문자열: AssetMaterialization}"""
    return {e.event_specific_data.materialization.asset_key.to_user_string(): e.event_specific_data.materialization
            for e in result.get_asset_materialization_events()}


@pytest.fixture(scope="module")
def result():
    return dg.materialize(ASSETS)


# ---- 정의 ----
def test_spec_carries_key_group_kinds_owners_tags_and_docstring():
    spec = m.raw_orders.get_asset_spec()
    assert spec.key == dg.AssetKey(["raw_orders"]) and spec.group_name == "ch01"
    assert spec.kinds == {"python"} and spec.tags["dagster/kind/python"] == ""      # kind 는 예약 태그로 저장된다
    assert spec.owners == ["team:learn", "learn@example.com"]
    assert spec.description.startswith("주문 원본.")                                  # docstring 이 설명이 된다
    assert m.dim_customer.key == dg.AssetKey(["ch01", "warehouse", "dim_customer"])
    assert m.fact_sales.key.to_user_string() == "ch01/warehouse/fact_sales"
    assert dg.AssetKey.from_user_string("a/b").path == ["a", "b"]
    assert dg.AssetKey("a/b").path == ["a/b"]                                        # 문자열 하나는 통째로 한 세그먼트


def test_definition_rules():
    def f():
        return 1

    assert dg.asset(f).get_asset_spec().group_name == "default"
    assert dg.asset(group_name="ch01/sub")(f).get_asset_spec().group_name == "ch01/sub"      # 중첩 그룹은 / 로
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="not a valid asset group name"):
        dg.asset(group_name="ch-01")(f)
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Owner must be an email address or a team name"):
        dg.asset(owners=["bob"])(f)
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Tag values must be strings"):
        dg.asset(tags={"n": 1})(f)
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Cannot specify compute_kind and kinds"):
        dg.asset(compute_kind="duckdb", kinds={"x"})(f)
    assert dg.asset(kinds={"a", "b", "c", "d"})(f).get_asset_spec().kinds == {"a", "b", "c", "d"}   # 4개도 정의는 된다 (UI 는 3개까지)
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="not a valid name"):
        dg.asset(key="a/b")(f)                                                                      # 문자열 key 는 세그먼트 하나라 / 불가
    hyphen = dg.asset(name="my-asset")(f)
    assert hyphen.key == dg.AssetKey(["my-asset"]) and hyphen.op.name == "my_asset"               # key 는 그대로, op 이름만 정리


def test_deps_accept_objects_strings_keys_and_lists():
    assert sorted(k.to_user_string() for k in m.order_report.dependency_keys) == ["ch01_upstream_system_table", "order_total"]

    @dg.asset(deps=[m.raw_orders, "s", dg.AssetKey(["p", "q"]), ["x", "y"]])
    def d():
        return 1

    assert sorted(k.to_user_string() for k in d.dependency_keys) == ["p/q", "raw_orders", "s", "x/y"]


def test_unknown_string_dep_becomes_external_non_executable_asset():
    graph = dg.Definitions(assets=ASSETS).resolve_asset_graph()
    node = graph.get(dg.AssetKey("ch01_upstream_system_table"))
    assert not node.is_executable
    assert dg.AssetKey("ch01_upstream_system_table") in graph.external_asset_keys
    assert dg.AssetKey("raw_orders") not in graph.external_asset_keys


# ---- materialize() ----
def test_materialize_runs_all_assets_in_dependency_order_and_returns_values(result):
    assert result.success
    assert result.asset_value("raw_orders")[1] == {"id": 2, "amount": 25}
    assert result.asset_value("order_total") == 42
    assert result.asset_value(["ch01", "warehouse", "fact_sales"]) == 20
    assert result.asset_value("ch01_graph_backed") == 42
    steps = [e.step_key for e in result.get_step_success_events()]
    assert steps.index("raw_orders") < steps.index("order_total") < steps.index("order_report")
    assert steps.index("ch01_graph_backed.fetch") < steps.index("ch01_graph_backed.double")   # graph asset 은 op 마다 step
    assert "ch01__warehouse__dim_customer" in steps                                              # 다중 키는 __ 로 이어 step 이름
    assert "ch01_upstream_system_table" not in steps                                             # 외부 asset 은 실행하지 않는다


def test_materialization_events_carry_metadata_and_version_tags(result):
    ms = mats(result)
    assert set(ms) == {"raw_orders", "order_total", "order_report", "ch01/warehouse/dim_customer", "ch01/warehouse/fact_sales",
                       "ch01_split_a", "ch01_split_b", "ch01_graph_backed"}
    assert type(ms["raw_orders"].metadata["path"]).__name__ == "PathMetadataValue"              # 기본 IO manager 가 저장 경로를 남긴다
    assert ms["order_total"].metadata["num_orders"].value == 3 and ms["order_total"].metadata["total"].value == 42
    report = {k: (type(v).__name__, v.value) for k, v in ms["order_report"].metadata.items()}
    assert report == {"rows": ("IntMetadataValue", 3), "ratio": ("FloatMetadataValue", 0.5), "note": ("TextMetadataValue", "done"),
                      "cols": ("JsonMetadataValue", ["id", "amount"]), "extra": ("JsonMetadataValue", {"a": 1})}
    assert "path" not in ms["order_report"].metadata                                           # MaterializeResult 는 IO manager 를 안 거친다
    assert ms["order_report"].tags["dagster/code_version"] == "v1"
    assert ms["order_report"].tags["dagster/input_data_version/ch01_upstream_system_table"] == "INITIAL"
    assert len(ms["raw_orders"].tags["dagster/code_version"]) == 36                             # code_version 을 안 주면 run 마다 uuid
    assert ms["order_total"].tags["dagster/input_data_version/raw_orders"] == ms["raw_orders"].tags["dagster/data_version"]


def test_materialize_result_upstream_cannot_feed_a_value_argument():
    @dg.asset
    def up() -> dg.MaterializeResult:
        return dg.MaterializeResult(metadata={"x": 1})

    @dg.asset
    def down(up):
        return up

    with pytest.raises(FileNotFoundError):            # 저장된 값이 없어 IO manager 가 못 읽는다. deps=[up] 로 바꿔야 한다
        dg.materialize([up, down])


def test_selection_subset_needs_stored_upstream_only_when_used_as_argument():
    @dg.asset
    def src():
        return 1

    @dg.asset(deps=[src])
    def by_dep():
        return 2

    @dg.asset
    def by_arg(src):
        return src

    assert dg.materialize([src, by_dep], selection=[by_dep]).success
    with pytest.raises(FileNotFoundError):
        dg.materialize([src, by_arg], selection=[by_arg])


def test_failure_raises_original_exception_unless_raise_on_error_false():
    @dg.asset
    def bad():
        raise ValueError("nope")

    with pytest.raises(ValueError, match="nope"):
        dg.materialize([bad])
    r = dg.materialize([bad], raise_on_error=False)
    assert not r.success
    fail = r.get_step_failure_events()[0]
    assert fail.step_key == "bad" and fail.event_specific_data.error.cls_name == "DagsterExecutionStepExecutionError"
    assert [e.event_type_value for e in r.all_events if "FAIL" in e.event_type_value] == ["STEP_FAILURE", "PIPELINE_FAILURE"]


def test_return_annotation_is_type_checked():
    @dg.asset
    def typed() -> int:
        return "x"

    with pytest.raises(dg.DagsterTypeCheckDidNotPass, match='expected type "Int"'):
        dg.materialize([typed])


def test_context_exposes_key_run_and_job():
    @dg.asset
    def ctx(context: dg.AssetExecutionContext):
        return {"key": context.asset_key.to_user_string(), "job": context.job_name, "op": context.op_def.name,
                "partitioned": context.has_partition_key, "run_len": len(context.run.run_id)}

    assert dg.materialize([ctx]).asset_value("ctx") == {"key": "ctx", "job": "__ephemeral_asset_job__", "op": "ctx", "partitioned": False, "run_len": 36}


# ---- multi_asset / graph_asset ----
def test_multi_asset_subset_requires_can_subset_and_sees_selected_keys():
    r = dg.materialize(ASSETS, selection=[dg.AssetKey("ch01_split_a")])
    assert list(mats(r)) == ["ch01_split_a"]

    @dg.multi_asset(specs=[dg.AssetSpec("ch01_na"), dg.AssetSpec("ch01_nb")])
    def no_subset():
        yield dg.MaterializeResult(asset_key="ch01_na")
        yield dg.MaterializeResult(asset_key="ch01_nb")

    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Failed to resolve asset job"):
        dg.materialize([no_subset], selection=["ch01_na"])


def test_multi_asset_with_specs_treats_missing_results_as_materialized_but_outs_do_not():
    @dg.multi_asset(specs=[dg.AssetSpec("ch01_mc"), dg.AssetSpec("ch01_md")])
    def partial_specs():
        yield dg.MaterializeResult(asset_key="ch01_mc")

    r = dg.materialize([partial_specs])
    assert r.success and sorted(mats(r)) == ["ch01_mc", "ch01_md"]        # md 는 yield 안 했는데도 기록된다

    @dg.multi_asset(outs={"ch01_oa": dg.AssetOut(), "ch01_ob": dg.AssetOut()})
    def partial_outs():
        yield dg.Output(1, "ch01_oa")

    r = dg.materialize([partial_outs], raise_on_error=False)
    assert not r.success and list(mats(r)) == ["ch01_oa"]


def test_graph_asset_hides_intermediate_ops(result):
    graph = dg.Definitions(assets=ASSETS).resolve_asset_graph()
    assert dg.AssetKey("fetch") not in graph.get_all_asset_keys()
    assert mats(result)["ch01_graph_backed"].metadata["path"].value.endswith("/storage/ch01_graph_backed")


# ---- 선택 문법 ----
@pytest.mark.parametrize("query, expected", [
    ('key:"raw_orders"+', ["order_report", "order_total", "raw_orders"]),
    ('key:"raw_orders"+1', ["order_total", "raw_orders"]),
    ('1+key:"order_report"', ["order_report", "order_total"]),            # 외부(source) asset 은 기본적으로 빠진다
    ('key:"ch01/warehouse/*"', ["ch01/warehouse/dim_customer", "ch01/warehouse/fact_sales"]),
    ('roots(group:"ch01")', ["ch01/warehouse/dim_customer", "ch01_graph_backed", "ch01_split_a", "ch01_split_b", "raw_orders"]),
    ('sinks(group:"ch01")', ["ch01/warehouse/fact_sales", "ch01_graph_backed", "ch01_split_a", "ch01_split_b", "order_report"]),
    ('tag:"pii"', ["raw_orders"]),
    ('owner:"team:learn"', ["raw_orders"]),
    ('kind:"python"', ["raw_orders"]),
    ('group:"ch01" and not kind:"python"', ["ch01/warehouse/dim_customer", "ch01/warehouse/fact_sales", "ch01_graph_backed",
                                            "ch01_split_a", "ch01_split_b", "order_report", "order_total"]),
])
def test_selection_syntax(query, expected):
    graph = dg.Definitions(assets=ASSETS).resolve_asset_graph()
    assert sorted(k.to_user_string() for k in dg.AssetSelection.from_string(query).resolve(graph)) == expected


def test_selection_python_api_composes_with_operators():
    graph = dg.Definitions(assets=ASSETS).resolve_asset_graph()
    sel = dg.AssetSelection.groups("ch01") - dg.AssetSelection.assets(m.raw_orders).downstream()
    assert dg.AssetKey("order_total") not in sel.resolve(graph) and dg.AssetKey("ch01_split_a") in sel.resolve(graph)
    assert sorted(k.to_user_string() for k in dg.AssetSelection.assets(m.order_report).upstream(include_self=False).resolve(graph)) == ["order_total", "raw_orders"]
