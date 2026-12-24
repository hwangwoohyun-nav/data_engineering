"""02. 스케줄과 논리 날짜. 같은 @daily 라도 timetable 종류에 따라 logical_date 와 data interval 이 다르다.
모든 DAG 는 catchup=False (catchup=True 를 실제로 켜면 start_date 부터 밀린 실행이 전부 생긴다. 효과는 테스트에서 timetable 로 계산)."""
import pendulum

from airflow.sdk import DAG, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

START = pendulum.datetime(2026, 1, 1, tz="UTC")


def make_dag(dag_id, schedule):
    with DAG(dag_id=dag_id, schedule=schedule, start_date=START, catchup=False, tags=["learn"]) as dag:

        @task
        def report() -> dict:
            """이 실행이 받은 시간 정보를 그대로 돌려준다 (XCom 으로 확인용)."""
            ctx = get_current_context()
            iso = lambda v: v.isoformat() if v is not None else None
            return {
                "logical_date": iso(ctx.get("logical_date")),
                "data_interval_start": iso(ctx.get("data_interval_start")),
                "data_interval_end": iso(ctx.get("data_interval_end")),
                "ds": ctx.get("ds"),
                "run_type": ctx["dag_run"].run_type,
            }

        report()
    return dag


daily_trigger = make_dag("daily_trigger", "@daily")                                           # 3.x 기본: CronTriggerTimetable
daily_interval = make_dag("daily_interval", CronDataIntervalTimetable("@daily", timezone="UTC"))  # 2.x 방식: 구간 기반
weekday_6am = make_dag("weekday_6am", "0 6 * * 1-5")                                          # 평일 06:00 UTC
manual_only = make_dag("manual_only", None)
