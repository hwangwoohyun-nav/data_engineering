"""08장: freshness. 정책(FreshnessPolicy, daemon 이 상태를 계산) 과 검사(freshness check, run 으로 평가) 두 가지."""
from datetime import timedelta

import dagster as dg

GROUP = "ch08"
DEFAULT_POLICY = dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=48))


@dg.asset(group_name=GROUP, freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=24), warn_window=timedelta(hours=12)))
def ch08_hourly_metrics():
    return 1


@dg.asset(group_name=GROUP, freshness_policy=dg.FreshnessPolicy.cron(deadline_cron="0 9 * * *", lower_bound_delta=timedelta(hours=1), timezone="Asia/Seoul"))
def ch08_morning_snapshot():
    """매일 08:00~09:00 KST 사이에 materialize 돼야 fresh."""
    return 1


@dg.asset(group_name=GROUP)
def ch08_no_policy():
    return 1


ch08_freshness_checks = dg.build_last_update_freshness_checks(assets=[ch08_hourly_metrics], lower_bound_delta=timedelta(hours=1))
ch08_freshness_sensor = dg.build_sensor_for_freshness_checks(freshness_checks=ch08_freshness_checks, name="ch08_freshness_sensor")


@dg.definitions
def freshness_defs():
    base = dg.Definitions(assets=[ch08_hourly_metrics, ch08_morning_snapshot, ch08_no_policy],
                          asset_checks=ch08_freshness_checks, sensors=[ch08_freshness_sensor])
    return base.map_asset_specs(func=lambda spec: dg.apply_freshness_policy(spec, DEFAULT_POLICY, overwrite_existing=False))   # 정책 없는 asset 에만 기본 정책
