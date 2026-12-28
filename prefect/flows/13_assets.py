"""13장: Asset / @materialize. 키는 실행마다 바뀌도록 prefix 인자로 받는다 (이벤트를 격리하려고)."""
import time

from prefect import flow, task
from prefect.assets import Asset, AssetProperties, add_asset_metadata, materialize


def keys(p: str) -> dict[str, str]:
    return {"raw": f"file://{p}/raw.csv", "clean": f"s3://{p}/clean.parquet", "report": f"s3://{p}/report.csv",
            "detail": f"s3://{p}/detail.csv", "external": f"postgres://{p}/users", "config": f"s3://{p}/config.json"}


@flow(persist_result=True)
def lineage(p: str) -> list[str]:
    """raw(materialize) → passthrough(plain task) → clean(materialize, asset_deps 추가) → report+detail(두 자산 한 번에)."""
    k = keys(p)

    @materialize(k["raw"])
    def extract() -> str:
        return "name,age\nchris,21"

    @task
    def passthrough(data: str) -> str:
        return data.upper()

    @materialize(k["clean"], asset_deps=[k["external"]], by="dbt")
    def transform(data: str) -> str:
        add_asset_metadata(k["clean"], {"rows": 1})
        add_asset_metadata(k["clean"], {"bytes": len(data)})
        return data

    @materialize(k["report"], k["detail"])
    def load(data: str) -> int:
        return len(data)

    raw = extract()
    mid = passthrough(raw)
    cleaned = transform(mid)
    return [str(load(cleaned)), raw, mid]


@flow(persist_result=True)
def with_properties(p: str) -> str:
    asset = Asset(key=f"snowflake://{p}/sales", properties=AssetProperties(
        name="Sales", description="daily sales", owners=["data-team", "alice@example.com"], url="https://example.com/sales"))

    @materialize(asset)
    def build() -> str:
        asset.add_metadata({"rows": 10})
        asset.add_metadata({"rows": 12, "partitions": 3})          # 같은 키는 덮어쓰고 새 키는 합쳐진다
        return asset.key

    return build()


@flow(persist_result=True)
def failing(p: str, fail: bool) -> str:
    k = keys(p)

    @materialize(k["raw"])
    def extract() -> str:
        return "x"

    @materialize(k["clean"])
    def transform(data: str) -> str:
        if fail:
            raise ValueError("boom")
        return data

    return transform(extract())


@flow(persist_result=True)
def retrying(p: str) -> int:
    k = keys(p)
    calls = {"n": 0}

    @materialize(k["raw"], retries=1, retry_delay_seconds=0)
    def flaky() -> int:
        calls["n"] += 1
        if calls["n"] == 1:
            raise ValueError("first try fails")
        return calls["n"]

    return flaky()


@flow(persist_result=True)
def cached(p: str, x: float) -> list[int]:
    k = keys(p)

    @materialize(k["raw"], cache_key_fn=lambda ctx, params: f"{params['x']}")
    def build(x: float) -> int:
        return int(x)

    return [build(x), build(x)]                                     # 두 번째는 Cached


@flow(persist_result=True)
def dynamic(p: str, env: str) -> str:
    k = keys(p)

    @materialize(k["clean"], asset_deps=[k["raw"]])
    def process() -> str:
        return env

    return process.with_options(assets=[f"s3://{p}/{env}/clean.parquet"], asset_deps=[f"s3://{p}/{env}/raw.csv"])()


@flow(persist_result=True)
def submitted(p: str) -> str:
    """MaterializingTask 도 Task 라 submit/future 가 된다. 자산 의존은 future 로도 추론된다."""
    k = keys(p)

    @materialize(k["raw"])
    def extract() -> str:
        return "data"

    @materialize(k["clean"])
    def transform(data: str) -> str:
        return data

    f = extract.submit()
    return transform.submit(f).result()
