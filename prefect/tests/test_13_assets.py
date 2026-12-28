"""notes/13-assets.md 의 증거. 자산은 셀프호스트 서버에 API 가 없고 이벤트(prefect.asset.*) 로만 남는다."""
import time

import pytest
from conftest import api, load_flows, task_runs, unique, wait_for
from prefect.assets import Asset, AssetProperties, add_asset_metadata, materialize
from prefect.tasks import MaterializingTask, Task

F = load_flows("13_assets")


def asset_events(prefix, n, timeout=30):
    def fetch():
        rows = api("POST", "/events/filter", json={"filter": {"event": {"prefix": ["prefect.asset."]}, "resource": {"id_prefix": [f"file://{prefix}", f"s3://{prefix}", f"postgres://{prefix}", f"snowflake://{prefix}"]}}, "limit": 50})["events"]
        return rows if len(rows) >= n else None
    return wait_for(fetch, timeout=timeout, what=f"{n} asset events {prefix}")


def by_key(rows):
    out = {}
    for e in rows:
        out.setdefault(e["resource"]["prefect.resource.id"], []).append(e)
    return out


def related(e, role):
    return sorted(r["prefect.resource.id"] for r in e["related"] if r["prefect.resource.role"] == role)


def test_materialize_is_a_task_and_server_has_no_asset_api():
    """@materialize 는 MaterializingTask(Task 하위) 를 만든다. assets/asset_deps/materialized_by 속성. 셀프호스트 서버엔 /assets API 가 없다."""
    @materialize("s3://b/x", "s3://b/y", asset_deps=["s3://b/in"], by="spark", retries=2)
    def t():
        return 1
    assert isinstance(t, MaterializingTask) and isinstance(t, Task)
    assert [a.key for a in t.assets] == ["s3://b/x", "s3://b/y"] and [a.key for a in t.asset_deps] == ["s3://b/in"]
    assert t.materialized_by == "spark" and t.retries == 2
    with pytest.raises(TypeError, match="at least one asset"):
        materialize()(lambda: 1)
    paths = api("GET", "/openapi.json")["paths"]
    assert not [p for p in paths if "asset" in p]
    with pytest.raises(RuntimeError, match="AssetContext"):
        add_asset_metadata("s3://b/x", {"rows": 1})


def test_asset_key_rules():
    """키는 반드시 scheme:// 가 있는 URI. 공백/#/?/제어문자 등 금지, 512자 제한. Asset 은 frozen 이고 key 로 해시된다."""
    with pytest.raises(ValueError, match="valid URI"):
        Asset(key="not-a-uri")
    assert Asset(key="anything://x").key == "anything://x"
    for bad in ["s3://b/a b", "s3://b/a#1", "s3://b/a?x=1", "s3://b/a\n"]:
        with pytest.raises(ValueError, match="cannot contain"):
            Asset(key=bad)
    with pytest.raises(ValueError, match="512"):
        Asset(key="s3://" + "x" * 512)
    a = Asset(key="s3://b/a", properties=AssetProperties(name="A"))
    assert hash(a) == hash(Asset(key="s3://b/a")) and a == Asset(key="s3://b/a", properties=AssetProperties(name="A"))
    with pytest.raises(Exception):
        a.key = "s3://b/c"


def test_lineage_events_and_inferred_dependencies():
    """성공하면 자산마다 prefect.asset.materialization.succeeded 가 나고 related 에 상류 자산(role asset) 과 by(role asset-materialized-by) 가 붙는다.
    상류는 태스크 그래프로 추론되며 일반 @task 를 거쳐도 전파된다. asset_deps 는 명시 상류. 상류 자산마다 prefect.asset.referenced 가 난다.
    두 자산을 한 번에 materialize 하면 각각 이벤트가 난다. 메타데이터는 payload 로 누적된다. flow-run/flow 는 related 로 붙는다."""
    p = unique("lin")
    k = F.keys(p)
    F.lineage(p)
    ev = by_key(asset_events(p, n=4 + 3))
    assert set(ev) == {k["raw"], k["clean"], k["report"], k["detail"], k["external"]}
    assert [e["event"] for e in ev[k["raw"]]] == ["prefect.asset.materialization.succeeded", "prefect.asset.referenced"] or \
           sorted(e["event"] for e in ev[k["raw"]]) == ["prefect.asset.materialization.succeeded", "prefect.asset.referenced"]
    clean = next(e for e in ev[k["clean"]] if e["event"].endswith("succeeded"))
    assert related(clean, "asset") == sorted([k["raw"], k["external"]])
    assert related(clean, "asset-materialized-by") == ["dbt"]
    assert clean["payload"] == {"rows": 1, "bytes": 17}
    assert related(clean, "flow") and related(clean, "flow-run") and related(clean, "task-run")
    assert [e["event"] for e in ev[k["external"]]] == ["prefect.asset.referenced"]
    for key in (k["report"], k["detail"]):
        (e,) = [e for e in ev[key] if e["event"].endswith("succeeded")]
        assert related(e, "asset") == [k["clean"]] and e["payload"] == {}
    assert all(e["event"] == "prefect.asset.referenced" for e in ev[k["clean"]] if not e["event"].endswith("succeeded"))


def test_properties_become_resource_labels_and_metadata_merges():
    """AssetProperties(name/description/owners/url) 는 이벤트 resource 라벨(prefect.resource.name, prefect.asset.description/url/owners JSON) 로 간다.
    add_metadata 는 dict merge (같은 키 덮어씀)."""
    p = unique("prop")
    key = F.with_properties(p)
    (e,) = asset_events(p, n=1)
    r = e["resource"]
    assert r["prefect.resource.id"] == key and r["prefect.resource.name"] == "Sales"
    assert r["prefect.asset.description"] == "daily sales" and r["prefect.asset.url"] == "https://example.com/sales"
    assert r["prefect.asset.owners"] == '["data-team", "alice@example.com"]'
    assert e["payload"] == {"rows": 12, "partitions": 3}


def test_failed_materialization_still_references_upstream():
    """태스크가 Failed 면 materialization.failed 가 나고 상류의 referenced 도 난다 (성공 여부와 무관). 플로우도 Failed."""
    p = unique("fail")
    k = F.keys(p)
    s = F.failing(p, fail=True, return_state=True)
    assert s.is_failed()
    ev = by_key(asset_events(p, n=3))
    assert [e["event"] for e in ev[k["clean"]]] == ["prefect.asset.materialization.failed"]
    assert sorted(e["event"] for e in ev[k["raw"]]) == ["prefect.asset.materialization.succeeded", "prefect.asset.referenced"]
    assert related(ev[k["clean"]][0], "asset") == [k["raw"]]


def test_retry_emits_only_final_state_event():
    """재시도 중(AwaitingRetry→Retrying) 엔 이벤트가 안 나고 최종 Completed 에서 succeeded 하나만 난다."""
    p = unique("retry")
    assert F.retrying(p) == 2
    time.sleep(3)
    rows = asset_events(p, n=1)
    assert [e["event"] for e in rows] == ["prefect.asset.materialization.succeeded"]


def test_cached_run_emits_nothing():
    """Cached 상태로 끝난 태스크 런은 자산 이벤트를 내지 않는다 (상태 변화가 아니므로)."""
    p = unique("cache")
    s = F.cached(p, time.time(), return_state=True)
    assert s.result() == [int(s.result()[0])] * 2
    trs = task_runs(str(s.state_details.flow_run_id), 2)
    assert sorted(t["state"]["name"] for t in trs) == ["Cached", "Completed"]
    time.sleep(3)
    rows = asset_events(p, n=1)
    assert len(rows) == 1 and rows[0]["event"].endswith("succeeded")


def test_with_options_changes_assets_dynamically():
    """with_options(assets=, asset_deps=) 로 런타임에 키를 바꾼다 (환경/날짜별 파티션)."""
    p = unique("dyn")
    assert F.dynamic(p, "prod") == "prod"
    ev = by_key(asset_events(p, n=2))
    assert set(ev) == {f"s3://{p}/prod/clean.parquet", f"s3://{p}/prod/raw.csv"}
    assert related(ev[f"s3://{p}/prod/clean.parquet"][0], "asset") == [f"s3://{p}/prod/raw.csv"]


def test_submit_futures_also_infer_lineage():
    """submit() 으로 넘긴 future 도 task_inputs 로 잡혀 상류 자산이 추론된다."""
    p = unique("sub")
    k = F.keys(p)
    assert F.submitted(p) == "data"
    ev = by_key(asset_events(p, n=3))
    clean = next(e for e in ev[k["clean"]] if e["event"].endswith("succeeded"))
    assert related(clean, "asset") == [k["raw"]]


def test_metadata_only_for_own_assets():
    """add_asset_metadata 는 그 @materialize 의 자산 키에만 된다. 다른 키면 ValueError."""
    @materialize("s3://meta/own")
    def t():
        add_asset_metadata("s3://meta/other", {"x": 1})

    from prefect import flow

    @flow
    def f():
        return t(return_state=True)

    s = f(return_state=True)
    assert s.is_failed()
    with pytest.raises(ValueError, match="arguments to @materialize"):
        s.result()
