"""파이썬 형식 인스턴스(dg scaffold defs ... --format python): YAML 대신 @component_instance 함수가 컴포넌트 객체를 돌려준다.
(이 폴더는 15_components 라 YAML 의 type 으로는 못 가리킨다: type 은 파이썬 식별자여야 한다.)"""
import dagster as dg

from .asset_with_schedule import AssetWithSchedule


@dg.component_instance
def fast(context: dg.ComponentLoadContext) -> AssetWithSchedule:
    return AssetWithSchedule(asset_key=["ch15_inline_fast"], cron_schedule="*/10 * * * *")


@dg.component_instance
def slow(context: dg.ComponentLoadContext) -> AssetWithSchedule:
    return AssetWithSchedule(asset_key=["ch15_inline_slow"], cron_schedule="0 3 * * *")
