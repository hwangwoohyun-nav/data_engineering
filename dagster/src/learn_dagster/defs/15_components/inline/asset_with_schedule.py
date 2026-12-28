"""인라인(단일 용도) 컴포넌트: defs 폴더 안에 두고 type 에 전체 경로를 적는다. 레지스트리에는 안 뜬다."""
from random import randint

import dagster as dg


class AssetWithSchedule(dg.Component, dg.Model, dg.Resolvable):
    asset_key: list[str]
    cron_schedule: str

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        @dg.asset(key=dg.AssetKey(self.asset_key), group_name="ch15")
        def asset():
            return randint(1, 100)

        schedule = dg.ScheduleDefinition(name=f"{'_'.join(self.asset_key)}_schedule", cron_schedule=self.cron_schedule, target=asset)
        return dg.Definitions(assets=[asset], schedules=[schedule])
