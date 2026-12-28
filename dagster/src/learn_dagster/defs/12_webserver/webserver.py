"""12장: 웹서버/GraphQL 실험용 정의. 외부에서 REST 로 보고할 외부 asset, GraphQL 로 띄울 job, 종료 실험용 느린 job."""
import time

import dagster as dg

GROUP = "ch12"


class GreetConfig(dg.Config):
    name: str = "world"


@dg.asset(group_name=GROUP)
def ch12_greeting(config: GreetConfig) -> str:
    return f"hello {config.name}"


@dg.asset(group_name=GROUP)
def ch12_shout(ch12_greeting: str) -> str:
    return ch12_greeting.upper()


ch12_greet_job = dg.define_asset_job("ch12_greet_job", selection=[ch12_greeting, ch12_shout])

ch12_landing = dg.AssetSpec("ch12_landing", group_name=GROUP, description="외부 cron 이 적재하고 REST 로 보고한다")
ch12_landing_daily = dg.AssetSpec("ch12_landing_daily", group_name=GROUP, partitions_def=dg.DailyPartitionsDefinition(start_date="2026-01-01"))
ch12_landing_check = dg.AssetCheckSpec("ch12_landing_fresh", asset="ch12_landing")   # AssetSpec 객체를 주면 CheckError


@dg.op
def ch12_sleep(context: dg.OpExecutionContext):
    for i in range(60):
        time.sleep(1)
        context.log.info(f"tick {i}")


@dg.job
def ch12_slow_job():
    ch12_sleep()
