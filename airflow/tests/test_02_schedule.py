"""notes/02-schedule.md 의 증거. 스케줄러 없이 timetable 로 실행 계획을 계산하고, dag.test() 로 태스크가 받는 시간 정보를 확인한다."""
import pendulum
from airflow.models import DagBag
from airflow.timetables.base import TimeRestriction
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.timetables.trigger import CronTriggerTimetable

from conftest import DAGS

START = pendulum.datetime(2026, 1, 1, tz="UTC")


def plan(timetable, n=1, catchup=True, earliest=START):
    """스케줄러가 하는 일을 흉내 낸다: 직전 실행 구간을 넘겨 가며 다음 실행 n개를 계산."""
    restriction = TimeRestriction(earliest=earliest, latest=None, catchup=catchup)
    infos, last = [], None
    for _ in range(n):
        info = timetable.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
        infos.append(info)
        last = info.data_interval
    return infos


def report_of(dag_id, **test_kwargs) -> dict:
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}, bag.import_errors
    run = bag.get_dag(dag_id).test(**test_kwargs)
    assert run.state == "success"
    ti = next(t for t in run.get_task_instances() if t.task_id == "report")
    return ti.xcom_pull(task_ids="report")


def test_cron_string_means_trigger_timetable_in_airflow_3():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    kinds = {d: type(bag.get_dag(d).timetable).__name__ for d in ("daily_trigger", "daily_interval", "weekday_6am", "manual_only")}
    assert kinds == {"daily_trigger": "CronTriggerTimetable",        # "@daily" 문자열의 3.x 기본
                     "daily_interval": "CronDataIntervalTimetable",  # 2.x 방식은 명시해야 한다
                     "weekday_6am": "CronTriggerTimetable",
                     "manual_only": "NullTimetable"}


def test_config_switch_restores_2x_interval_behaviour_for_cron_strings(monkeypatch):
    """[scheduler] create_cron_data_intervals=True 면 cron 문자열이 2.x 처럼 CronDataIntervalTimetable 이 된다."""
    monkeypatch.setenv("AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS", "True")
    bag = DagBag(dag_folder=str(DAGS))
    assert type(bag.get_dag("daily_trigger").timetable).__name__ == "CronDataIntervalTimetable"


def test_trigger_timetable_runs_at_the_cron_time_with_a_point_interval():
    first, second = plan(CronTriggerTimetable("@daily", timezone="UTC"), n=2)
    assert first.logical_date == START
    assert first.data_interval.start == first.data_interval.end == START      # 구간이 아니라 "시각"
    assert first.run_after == START                                             # 그 시각에 바로 실행
    assert second.logical_date == START.add(days=1)


def test_data_interval_timetable_runs_after_the_interval_ends():
    first, second = plan(CronDataIntervalTimetable("@daily", timezone="UTC"), n=2)
    assert first.logical_date == START                                          # logical_date = 구간 시작
    assert (first.data_interval.start, first.data_interval.end) == (START, START.add(days=1))
    assert first.run_after == START.add(days=1)                                 # 구간이 끝난 뒤(하루 "늦게") 실행
    assert second.logical_date == START.add(days=1)


def test_catchup_false_skips_the_backlog_and_starts_from_the_latest_schedule():
    today = pendulum.today("UTC")
    trigger_true, = plan(CronTriggerTimetable("@daily", timezone="UTC"), catchup=True)
    trigger_false, = plan(CronTriggerTimetable("@daily", timezone="UTC"), catchup=False)
    assert trigger_true.logical_date == START                   # 2026-01-01 부터 전부 (수백 개가 밀려서 돈다)
    assert trigger_false.logical_date == today                  # 가장 최근 스케줄 시각 하나만

    interval_false, = plan(CronDataIntervalTimetable("@daily", timezone="UTC"), catchup=False)
    assert interval_false.logical_date == today.subtract(days=1)   # 가장 최근에 "끝난" 구간 = 어제
    assert interval_false.run_after == today


def test_weekday_cron_skips_weekends():
    runs = plan(CronTriggerTimetable("0 6 * * 1-5", timezone="UTC"), n=7)      # 2026-01-01 은 목요일
    dates = [r.logical_date.format("MM-DD ddd HH:mm") for r in runs]
    assert dates == ["01-01 Thu 06:00", "01-02 Fri 06:00", "01-05 Mon 06:00", "01-06 Tue 06:00",
                     "01-07 Wed 06:00", "01-08 Thu 06:00", "01-09 Fri 06:00"]


def test_timetable_timezone_shifts_the_utc_run_time():
    seoul, = plan(CronTriggerTimetable("0 9 * * *", timezone="Asia/Seoul"))
    assert seoul.logical_date.in_tz("Asia/Seoul").hour == 9
    assert seoul.logical_date.in_tz("UTC") == START                   # 09:00 KST = 00:00 UTC


def test_task_context_reflects_the_timetable_kind():
    ld = pendulum.datetime(2026, 3, 10, tz="UTC")
    trig = report_of("daily_trigger", logical_date=ld)
    assert trig["ds"] == "2026-03-10"
    assert trig["data_interval_start"] == trig["data_interval_end"] == "2026-03-10T00:00:00+00:00"

    interval = report_of("daily_interval", logical_date=ld)
    assert interval["ds"] == "2026-03-10"                                           # ds 는 같지만
    assert interval["data_interval_start"] == "2026-03-09T00:00:00+00:00"           # 처리할 데이터는 3/9 하루치
    assert interval["data_interval_end"] == "2026-03-10T00:00:00+00:00"


def test_manual_run_without_logical_date_uses_now():
    before = pendulum.now("UTC")
    manual = report_of("manual_only")
    assert manual["run_type"] == "manual"
    assert pendulum.parse(manual["logical_date"]) >= before.subtract(seconds=1)
    assert manual["ds"] == before.to_date_string()
