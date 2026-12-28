"""01장. asset 정의의 재료: key/deps/group/metadata, 반환값 vs MaterializeResult, multi_asset, graph_asset, 외부 상류."""
import dagster as dg


@dg.asset(group_name="ch01", kinds={"python"}, owners=["team:learn", "learn@example.com"], tags={"domain": "sales", "pii": ""})
def raw_orders(context: dg.AssetExecutionContext) -> list[dict]:
    """주문 원본. 반환값은 IO manager 가 저장하고 하류가 인자로 받는다."""
    context.log.info("loading %d orders", 3)
    return [{"id": 1, "amount": 10}, {"id": 2, "amount": 25}, {"id": 3, "amount": 7}]


@dg.asset(group_name="ch01", metadata={"docs": dg.MetadataValue.url("https://example.com/orders"), "owner_note": "01장"})
def order_total(context: dg.AssetExecutionContext, raw_orders: list[dict]) -> int:
    """인자 이름 == 상류 asset key. 값을 반환하면서 메타데이터도 남기려면 context.add_output_metadata."""
    total = sum(o["amount"] for o in raw_orders)
    context.add_output_metadata({"num_orders": len(raw_orders), "total": total})
    return total


@dg.asset(group_name="ch01", deps=[order_total, "ch01_upstream_system_table"], code_version="v1")
def order_report() -> dg.MaterializeResult:
    """deps 만 있고 인자가 없으면 값을 받지 않는다 (순서 의존만). 문자열 deps 는 정의되지 않은 외부 키도 된다."""
    return dg.MaterializeResult(metadata={"rows": 3, "ratio": 0.5, "note": "done", "cols": ["id", "amount"], "extra": {"a": 1}})


@dg.asset(key_prefix=["ch01", "warehouse"], group_name="ch01")
def dim_customer() -> int:
    return 2


@dg.asset(key=["ch01", "warehouse", "fact_sales"], group_name="ch01", ins={"dim_customer": dg.AssetIn(key_prefix=["ch01", "warehouse"])})
def fact_sales(dim_customer: int) -> int:
    """다중 키 상류를 인자로 받으려면 ins 로 전체 키를 알려줘야 한다 (인자 이름만으로는 ['dim_customer'] 를 찾는다)."""
    return dim_customer * 10


@dg.multi_asset(specs=[dg.AssetSpec("ch01_split_a", group_name="ch01"), dg.AssetSpec("ch01_split_b", group_name="ch01")], can_subset=True)
def split(context: dg.AssetExecutionContext):
    """한 함수가 asset 둘을 만든다. can_subset=True 면 선택된 것만 만들 수 있다 (selected_asset_keys 로 분기)."""
    for key in sorted(context.selected_asset_keys):
        yield dg.MaterializeResult(asset_key=key, metadata={"made_by": "split"})


@dg.op
def fetch() -> int:
    return 21


@dg.op
def double(n: int) -> int:
    return n * 2


@dg.graph_asset(group_name="ch01")
def ch01_graph_backed():
    """op 여러 개로 asset 하나. 중간 단계는 asset 이 아니다."""
    return double(fetch())
