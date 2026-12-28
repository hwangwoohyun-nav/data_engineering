"""09장: asset check. asset 과 짝지어 데이터 품질을 검사하고 결과(passed/severity/metadata) 를 이벤트 로그에 남긴다."""
from collections.abc import Iterable

import dagster as dg

GROUP = "ch09"


class OrdersConfig(dg.Config):
    rows: int = 4


@dg.asset(group_name=GROUP)
def ch09_orders(config: OrdersConfig) -> list[int]:
    return list(range(config.rows))


@dg.asset(group_name=GROUP)
def ch09_items() -> list[int]:
    return [10, 20]


@dg.asset(group_name=GROUP, deps=[ch09_orders])
def ch09_summary() -> str:
    return "ok"


@dg.asset_check(asset=ch09_orders, description="주문이 비어 있지 않다")
def ch09_orders_not_empty(ch09_orders: list[int]) -> dg.AssetCheckResult:
    """asset 이름의 파라미터로 값을 받는다 (IO manager 로 로드). 기본 severity 는 ERROR."""
    return dg.AssetCheckResult(passed=len(ch09_orders) > 0, metadata={"rows": len(ch09_orders)})


@dg.asset_check(asset=ch09_orders)
def ch09_orders_small(ch09_orders: list[int]) -> dg.AssetCheckResult:
    """severity 는 결과에 붙인다 (데코레이터 인자가 아니다)."""
    return dg.AssetCheckResult(passed=len(ch09_orders) < 100, severity=dg.AssetCheckSeverity.WARN, description=f"{len(ch09_orders)} rows")


@dg.asset_check(asset=ch09_orders, blocking=True)
def ch09_orders_even(ch09_orders: list[int]) -> dg.AssetCheckResult:
    """blocking: ERROR 로 실패하면 하류(ch09_summary) 가 실행되지 않는다. WARN 실패는 막지 않는다."""
    n = len(ch09_orders)
    return dg.AssetCheckResult(passed=n % 2 == 0, severity=dg.AssetCheckSeverity.WARN if n % 5 == 0 else dg.AssetCheckSeverity.ERROR)


class Threshold(dg.ConfigurableResource):
    min_rows: int


@dg.asset_check(asset=ch09_orders, additional_deps=[ch09_items])
def ch09_orders_enough(context: dg.AssetCheckExecutionContext, ch09_orders: list[int], threshold: Threshold) -> dg.AssetCheckResult:
    """리소스와 추가 의존성. context 로 어떤 검사가 선택됐는지 본다."""
    return dg.AssetCheckResult(passed=len(ch09_orders) >= threshold.min_rows,
                               description=f"{context.job_def.name}: {sorted(k.name for k in context.selected_asset_check_keys)}")


@dg.multi_asset_check(
    specs=[dg.AssetCheckSpec("ch09_orders_ints", asset=ch09_orders), dg.AssetCheckSpec("ch09_items_ints", asset=ch09_items)],
    can_subset=True,
)
def ch09_bulk(context: dg.AssetCheckExecutionContext, ch09_orders: list[int], ch09_items: list[int]) -> Iterable[dg.AssetCheckResult]:
    """여러 검사를 한 op 에서. can_subset 이면 선택된 것만 yield 한다."""
    values = {ch09_orders_key: ch09_orders, ch09_items_key: ch09_items}
    for key in context.selected_asset_check_keys:
        yield dg.AssetCheckResult(check_name=key.name, asset_key=key.asset_key, passed=all(isinstance(v, int) for v in values[key.asset_key]), metadata={"from": "bulk"})


ch09_orders_key, ch09_items_key = ch09_orders.key, ch09_items.key


@dg.asset(group_name=GROUP, check_specs=[dg.AssetCheckSpec("ch09_inline_positive", asset="ch09_inline")])
def ch09_inline():
    """asset 본문에서 검사까지: Output 뒤에 AssetCheckResult 를 yield (check_specs 에 선언한 것은 반드시 내야 한다)."""
    value = 5
    yield dg.Output(value)
    yield dg.AssetCheckResult(passed=value > 0, check_name="ch09_inline_positive", metadata={"value": value})


@dg.asset(group_name=GROUP, check_specs=[dg.AssetCheckSpec("ch09_gate_ok", asset="ch09_gate", blocking=True)])
def ch09_gate(config: OrdersConfig):
    return dg.MaterializeResult(metadata={"rows": config.rows},
                                check_results=[dg.AssetCheckResult(passed=config.rows > 0, check_name="ch09_gate_ok")])


@dg.asset(group_name=GROUP, deps=[ch09_gate])
def ch09_after_gate() -> int:
    return 1


daily = dg.DailyPartitionsDefinition(start_date="2026-12-20", end_date="2026-12-23")


@dg.asset(group_name=GROUP, partitions_def=daily)
def ch09_daily(context: dg.AssetExecutionContext) -> str:
    return context.partition_key


@dg.asset_check(asset=ch09_daily, partitions_def=daily)
def ch09_daily_matches(context: dg.AssetCheckExecutionContext, ch09_daily: str) -> dg.AssetCheckResult:
    """파티션 검사(preview): asset 과 같은 partitions_def, 파티션마다 결과."""
    return dg.AssetCheckResult(passed=ch09_daily == context.partition_key, metadata={"partition": context.partition_key})


class PeopleConfig(dg.Config):
    columns: dict[str, str] = {"id": "int", "name": "string"}
    rows: int = 10


@dg.asset(group_name=GROUP)
def ch09_people(config: PeopleConfig):
    """내장 검사 팩토리가 보는 메타데이터: dagster/column_schema(TableSchema) 와 숫자 메타데이터."""
    return dg.MaterializeResult(metadata={
        "dagster/column_schema": dg.TableSchema(columns=[dg.TableColumn(n, t) for n, t in config.columns.items()]),
        "rows": config.rows,
    })


ch09_schema_checks = dg.build_column_schema_change_checks(assets=[ch09_people])                       # 직전 materialization 과 스키마 비교 (기본 WARN)
ch09_bounds_checks = dg.build_metadata_bounds_checks(assets=[ch09_people], metadata_key="rows", min_value=1, max_value=100,
                                                     severity=dg.AssetCheckSeverity.ERROR)

ch09_external = dg.AssetSpec("ch09_external", group_name=GROUP)


@dg.asset_check(asset="ch09_external")
def ch09_external_registered() -> dg.AssetCheckResult:
    """외부 asset 에도 검사를 붙일 수 있다 (실행은 검사만 따로 선택)."""
    return dg.AssetCheckResult(passed=True)


ch09_orders_job = dg.define_asset_job("ch09_orders_job", selection=dg.AssetSelection.assets(ch09_orders, ch09_summary).without_checks())
ch09_checks_job = dg.define_asset_job("ch09_checks_job", selection=dg.AssetSelection.checks_for_assets(ch09_orders))


@dg.definitions
def resources():
    return dg.Definitions(resources={"threshold": Threshold(min_rows=1)})
