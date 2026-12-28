"""00장. 코드 로케이션에 올라가는 가장 작은 정의 묶음: asset 2개, job, schedule, sensor, resource.
load_from_defs_folder 가 이 모듈의 최상위 Dagster 객체를 자동으로 줍는다 (Definitions 객체를 직접 만들 필요가 없다)."""
import dagster as dg


class Greeter(dg.ConfigurableResource):
    greeting: str = "hello"


@dg.asset(group_name="ch00")
def hello_world(greeter: Greeter) -> str:
    return f"{greeter.greeting}, world"


@dg.asset(group_name="ch00")
def hello_length(hello_world: str) -> int:
    return len(hello_world)


hello_job = dg.define_asset_job("hello_job", selection=[hello_world, hello_length])
hello_schedule = dg.ScheduleDefinition(job=hello_job, cron_schedule="0 9 * * *")


@dg.sensor(job=hello_job)
def hello_sensor():
    return dg.SkipReason("00장 예제: 아무것도 안 한다")
