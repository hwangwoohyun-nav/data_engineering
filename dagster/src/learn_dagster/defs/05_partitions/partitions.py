"""05장. 파티션: asset 을 날짜/범주/조합/동적 키로 쪼개 키마다 따로 materialize 하고 상태를 추적한다.
- 시간(Daily/Hourly, timezone/offset/fmt), Static, Multi(2차원), Dynamic(런타임에 키 추가)
- 파티션 간 의존: 같은 정의면 같은 키, 시간-시간이면 겹치는 창, PartitionMapping 으로 덮어쓰기
- backfill: 키마다 run 하나(기본) 또는 BackfillPolicy.single_run 으로 범위 한 run
"""
import dagster as dg

daily = dg.DailyPartitionsDefinition(start_date="2026-12-20", end_date="2026-12-23")      # end_date 는 배타: 12-20 ~ 12-22
hourly = dg.HourlyPartitionsDefinition(start_date="2026-12-20-00:00", end_date="2026-12-23-00:00")   # daily 와 같은 범위 (짧으면 하류가 invalid partitions 오류)
regions = dg.StaticPartitionsDefinition(["us", "eu", "jp"])
daily_region = dg.MultiPartitionsDefinition({"date": daily, "region": regions})
dynamic_regions = dg.DynamicPartitionsDefinition(name="ch05_regions")


@dg.asset(group_name="ch05", partitions_def=hourly)
def ch05_hourly_events(context: dg.AssetExecutionContext) -> str:
    return context.partition_key


@dg.asset(group_name="ch05", partitions_def=daily)
def ch05_daily_events(context: dg.AssetExecutionContext, ch05_hourly_events: dict[str, str]) -> list[str]:
    """daily ← hourly: 같은 날의 24 개 hourly 파티션이 dict 로 들어온다."""
    return sorted(ch05_hourly_events)


@dg.asset(group_name="ch05", partitions_def=daily,
          ins={"ch05_daily_events": dg.AssetIn(partition_mapping=dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=-1))})
def ch05_yesterday_count(context: dg.AssetExecutionContext, ch05_daily_events) -> dict:
    """전날 파티션에 의존. 첫 파티션은 상류가 없어 None 이 들어온다."""
    return {"date": context.partition_key, "upstream": context.asset_partition_keys_for_input("ch05_daily_events"),
            "count": None if ch05_daily_events is None else len(ch05_daily_events)}


@dg.asset(group_name="ch05")
def ch05_all_days(ch05_daily_events: dict[str, list]) -> list[str]:
    """파티션 없는 하류는 상류의 모든 파티션을 dict 로 받는다."""
    return sorted(ch05_daily_events)


@dg.asset(group_name="ch05", ins={"ch05_daily_events": dg.AssetIn(partition_mapping=dg.LastPartitionMapping())})
def ch05_latest_day(ch05_daily_events: list) -> list:
    return ch05_daily_events


@dg.asset(group_name="ch05", partitions_def=daily, backfill_policy=dg.BackfillPolicy.single_run())
def ch05_daily_range(context: dg.AssetExecutionContext) -> None:
    """범위 backfill 을 한 run 으로. 기본 fs IO manager 는 여러 파티션 출력을 못 저장하므로 -> None (직접 쓰는 패턴)."""
    context.log.info("range %s..%s keys=%s", context.partition_key_range.start, context.partition_key_range.end, context.partition_keys)


@dg.asset(group_name="ch05", partitions_def=daily_region)
def ch05_sales(context: dg.AssetExecutionContext) -> dict:
    key: dg.MultiPartitionKey = context.partition_key
    return dict(key.keys_by_dimension)


@dg.asset(group_name="ch05", partitions_def=daily,
          ins={"ch05_sales": dg.AssetIn(partition_mapping=dg.MultiToSingleDimensionPartitionMapping(partition_dimension_name="date"))})
def ch05_sales_by_day(ch05_sales: dict[str, dict]) -> list[str]:
    return sorted(ch05_sales)


@dg.asset(group_name="ch05", partitions_def=dynamic_regions)
def ch05_dynamic_region(context: dg.AssetExecutionContext) -> str:
    return context.partition_key


class DateConfig(dg.Config):
    date: str


@dg.op
def ch05_process_date(config: DateConfig) -> str:
    return config.date


@dg.daily_partitioned_config(start_date="2026-12-20")
def ch05_daily_config(start, _end):
    """op job 의 파티션: 키 → run config 함수."""
    return {"ops": {"ch05_process_date": {"config": {"date": start.strftime("%Y-%m-%d")}}}}


@dg.job(config=ch05_daily_config)
def ch05_partitioned_job():
    ch05_process_date()


ch05_daily_job = dg.define_asset_job("ch05_daily_job", selection=[ch05_daily_events])   # partitions_def 는 선택에서 추론. hourly 와 섞으면 로드 실패
