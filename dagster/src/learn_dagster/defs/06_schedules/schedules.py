"""06장. 스케줄: cron 으로 job/asset 선택을 실행한다. 평가 함수(@schedule) 는 RunRequest/SkipReason 을 돌려주고 daemon 이 run 을 낸다.
- ScheduleDefinition(target=, cron_schedule=, execution_timezone=) 과 @schedule(context) → RunRequest(run_key, run_config, tags, partition_key)
- build_schedule_from_partitioned_job: 파티션 정의에서 cron 을 만들고 "직전 파티션" 으로 RunRequest
- 테스트: 함수 직접 호출(build_schedule_context) 또는 evaluate_tick
"""
import dagster as dg


class DayConfig(dg.Config):
    day: str


@dg.asset(group_name="ch06")
def ch06_daily_report(context: dg.AssetExecutionContext, config: DayConfig) -> str:
    return f"report for {config.day}"


@dg.asset(group_name="ch06")
def ch06_cleanup() -> None:
    pass


# 1) 가장 단순: target(asset 선택) + cron. job 은 자동 생성, 이름 __anonymous_asset_job_<schedule>
ch06_basic_schedule = dg.ScheduleDefinition(
    name="ch06_basic_schedule", cron_schedule="0 3 * * *", target=[ch06_cleanup],
    execution_timezone="Asia/Seoul", tags={"team": "learn"},
    default_status=dg.DefaultScheduleStatus.STOPPED,        # RUNNING 이면 코드 로드만으로 켜진다
)


# 2) 평가 함수: 실행 시각으로 config/tag 를 만들고, 조건에 따라 건너뛴다
class DateFormatter(dg.ConfigurableResource):
    fmt: str = "%Y-%m-%d"

    def format(self, t) -> str:
        return t.strftime(self.fmt)


@dg.schedule(target=[ch06_daily_report], cron_schedule="0 1 * * *", execution_timezone="Asia/Seoul")
def ch06_report_schedule(context: dg.ScheduleEvaluationContext, formatter: DateFormatter):
    t = context.scheduled_execution_time
    if t.weekday() == 6:
        return dg.SkipReason("일요일은 건너뜀")
    day = formatter.format(t)
    context.log.info("scheduling report for %s", day)
    return dg.RunRequest(run_key=day, run_config=dg.RunConfig({"ch06_daily_report": DayConfig(day=day)}), tags={"date": day})


# 3) 여러 RunRequest (yield)
@dg.schedule(target=[ch06_daily_report], cron_schedule="0 2 * * *")
def ch06_fanout_schedule(context: dg.ScheduleEvaluationContext):
    for region in ["kr", "us"]:
        yield dg.RunRequest(run_key=f"{context.scheduled_execution_time:%Y-%m-%d}-{region}",
                            run_config=dg.RunConfig({"ch06_daily_report": DayConfig(day=region)}), tags={"region": region})


# 4) 파티션 job 에서 스케줄 만들기: cron 은 파티션 정의에서, RunRequest 는 "방금 끝난 파티션"
daily_kst = dg.DailyPartitionsDefinition(start_date="2026-12-20", end_date="2026-12-23", timezone="Asia/Seoul", hour_offset=6)


@dg.asset(group_name="ch06", partitions_def=daily_kst)
def ch06_daily_sales(context: dg.AssetExecutionContext) -> str:
    return context.partition_key


ch06_sales_job = dg.define_asset_job("ch06_sales_job", selection=[ch06_daily_sales])
ch06_sales_schedule = dg.build_schedule_from_partitioned_job(ch06_sales_job)                        # cron "0 6 * * *", tz Asia/Seoul
ch06_sales_late_schedule = dg.build_schedule_from_partitioned_job(ch06_sales_job, name="ch06_sales_late_schedule", hour_of_day=8, minute_of_hour=30)


@dg.definitions
def resources():
    return dg.Definitions(resources={"formatter": DateFormatter()})
