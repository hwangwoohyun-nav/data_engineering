"""08장: 선언적 자동화. 스케줄/센서 대신 asset 에 '언제 실행돼야 하는지' 조건을 붙이고 AutomationConditionSensor 가 tick 마다 평가한다."""
import dagster as dg

AC = dg.AutomationCondition
GROUP = "ch08"


@dg.asset(group_name=GROUP)
def ch08_source():
    return 1


@dg.asset(group_name=GROUP)
def ch08_dim():
    return 1


@dg.asset(group_name=GROUP, deps=[ch08_source], automation_condition=AC.eager())
def ch08_eager():
    """상류가 갱신되면 바로. 자기가 missing 이어도 (상류가 다 있으면) 요청된다."""
    return 2


@dg.asset(group_name=GROUP, deps=[ch08_eager], automation_condition=AC.eager())
def ch08_eager_chain():
    """eager 체인: ch08_eager 가 '이번 tick 에 요청될 예정' 이면 같은 run 으로 묶인다."""
    return 3


@dg.asset(group_name=GROUP, deps=[ch08_source, ch08_dim], automation_condition=AC.on_cron("0 9 * * *"))
def ch08_daily_report():
    """cron tick 이 지난 뒤, 모든 상류가 그 tick 이후 갱신됐을 때 한 번."""
    return 4


@dg.asset(group_name=GROUP, deps=[ch08_source, ch08_dim],
          automation_condition=AC.on_cron("0 9 * * *").ignore(dg.AssetSelection.assets("ch08_dim")))
def ch08_daily_report_lenient():
    """ch08_dim 은 기다리지 않는다."""
    return 4


@dg.asset(group_name=GROUP, deps=[ch08_source, ch08_dim],
          automation_condition=AC.eager().replace("any_deps_missing", AC.any_deps_missing().ignore(dg.AssetSelection.assets("ch08_dim"))))
def ch08_eager_lenient():
    """eager 는 상류가 하나라도 missing 이면 멈추는데, ch08_dim 의 missing 은 무시한다."""
    return 5


daily = dg.DailyPartitionsDefinition(start_date="2026-12-20")


@dg.asset(group_name=GROUP, partitions_def=daily)
def ch08_daily_raw(context: dg.AssetExecutionContext):
    return context.partition_key


@dg.asset(group_name=GROUP, partitions_def=daily, deps=[ch08_daily_raw], automation_condition=AC.on_missing())
def ch08_daily_clean(context: dg.AssetExecutionContext):
    """새 파티션이 생기고 상류 파티션이 채워지면 (최신 파티션만) 한 번."""
    return context.partition_key


rebuild_when_stale = ((AC.missing() | AC.code_version_changed()) & ~AC.in_progress()).with_label("ch08_rebuild_when_stale")


@dg.asset(group_name=GROUP, code_version="v1", automation_condition=rebuild_when_stale)
def ch08_versioned():
    """직접 조합한 조건: 없거나 코드 버전이 바뀌면, 실행 중이 아닐 때."""
    return 1


@dg.asset_check(asset=ch08_eager, automation_condition=AC.eager())
def ch08_eager_positive():
    """asset check 에도 조건을 붙일 수 있다: 대상이 갱신되면 검사."""
    return dg.AssetCheckResult(passed=True)


@dg.asset(group_name=GROUP, deps=[ch08_source])
def ch08_job_root():
    return 1


@dg.asset(group_name=GROUP, deps=[ch08_job_root])
def ch08_job_leaf():
    return 1


ch08_auto_job = dg.define_asset_job(
    "ch08_auto_job", selection=[ch08_job_root, ch08_job_leaf],
    automation_condition=AC.all_job_root_assets_match(AC.eager()),   # job 단위 자동화 (preview): 루트 asset 만 평가하고 job 전체를 한 run 으로
)

ch08_automation_sensor = dg.AutomationConditionSensorDefinition(
    "ch08_automation_sensor", target=dg.AssetSelection.groups(GROUP), run_tags={"team": GROUP}, minimum_interval_seconds=60,
)
