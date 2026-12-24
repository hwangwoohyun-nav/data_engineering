# 02. 스케줄, logical_date, data interval, catchup

**한 줄 요약**: Airflow 3 에서 `schedule="@daily"` 는 "매일 00:00 에 그 시각을 logical_date 로 실행" 이다(CronTriggerTimetable). 2.x 의 "구간이 끝난 뒤 구간 시작을 logical_date 로 실행" 은 `CronDataIntervalTimetable` 을 명시하거나 설정으로 켜야 한다.

## 핵심 개념
- **timetable**: `schedule=` 에 준 값이 변환되는 "다음 실행 계산기". 스케줄러는 `next_dagrun_info(last_automated_data_interval, restriction)` 를 반복 호출해 DagRun 을 만든다.
  - cron 문자열/프리셋(`@daily`) → **CronTriggerTimetable** (3.x 기본). `logical_date` = cron 시각, data interval 은 길이 0 (`start == end`), `run_after` = 그 시각.
  - **CronDataIntervalTimetable** (2.x 방식) → `logical_date` = 구간 시작, interval = [시작, 다음 cron), `run_after` = 구간 끝. 즉 "하루 늦게" 돈다. "어제 데이터를 오늘 처리" 하는 배치에 맞는 모델.
  - `None` → NullTimetable (수동/트리거만). `timedelta(hours=6)` → DeltaDataIntervalTimetable.
- **`[scheduler] create_cron_data_intervals`**: True 면 cron 문자열도 2.x 처럼 CronDataIntervalTimetable 이 된다. 3.x 기본은 False.
- **catchup**: `start_date` 부터 지금까지 밀린 스케줄을 전부 만들지(True), 가장 최근 것 하나부터 시작할지(False). 학습/개발은 항상 False.
- **태스크가 받는 컨텍스트**: `logical_date`, `data_interval_start/end`, `ds`(logical_date 의 YYYY-MM-DD), `dag_run.run_type`. 수동 실행(`dag.test()`, UI 트리거)은 logical_date 를 안 주면 "지금" 이 된다.
- **timezone**: timetable 의 timezone 이 cron 을 해석한다. `start_date` 에 `tz="Asia/Seoul"` 을 주면 그 timezone 이 기본이 된다.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_02_schedule.py -v

# UI 에서 보기 (DAG 는 생성 시 paused 상태. catchup=False 라 켜도 최근 1개만 돈다)
AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags uv run airflow standalone
# http://localhost:8080 → daily_trigger / daily_interval 의 "Next Run" 과 Run 의 Data interval 비교
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) `AIRFLOW__CORE__UNIT_TEST_MODE=True` 가 동작을 바꿨다.** 01장에서 격리용으로 켜 둔 이 모드는 `unit_tests.cfg` 를 읽는데, 거기엔 `create_cron_data_intervals=True`, `dags_are_paused_at_creation=False` 같은 운영 기본값과 다른 값이 들어 있다. 같은 DAG 가 pytest 에서는 CronDataIntervalTimetable, 일반 실행에서는 CronTriggerTimetable 로 나와 한참 헤맸다. conftest 에서 제거했다. 격리는 `AIRFLOW_HOME` 만으로 충분하다.
- DagBag 이 돌려주는 `airflow.sdk` DAG 의 `timetable` 은 종류만 알려 주는 껍데기다(`next_dagrun_info` 없음). 실행 계획을 계산하려면 `airflow.timetables.trigger.CronTriggerTimetable` 등 스케줄러 쪽 클래스를 직접 만들어 `next_dagrun_info` 를 호출한다 (테스트의 `plan()`).
- `dag.test()` 를 여러 번 부른 프로세스는 종료 시 `sqlalchemy.exc.MissingGreenlet` 을 찍는다. 비동기 SQLite 엔진이 GC 시점에 닫혀서 그렇고 테스트 결과(종료 코드 0)와 무관하다. `pytest_sessionfinish` 에서 `asyncio.run(airflow.settings.dispose_async_engine())` 을 부르면 사라진다 (코루틴 함수라 `asyncio.run` 없이 부르면 아무 일도 안 일어난다).
- `catchup=True` 를 dags 폴더의 DAG 에 실제로 켜 두면 UI 에서 unpause 하는 순간 `start_date` 부터 수백 개의 run 이 생긴다. 효과는 테스트에서 `TimeRestriction(catchup=...)` 으로만 계산했다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `@daily` DAG 는 "어제 하루치" 를 처리하며 logical_date 는 어제다 (2.x 지식).
  **실제 (3.x)**: logical_date = 오늘 00:00, data interval 은 그 한 점, 바로 실행된다. 2.x 동작은 `CronDataIntervalTimetable` 을 명시해야 나온다. (`test_cron_string_means_trigger_timetable_in_airflow_3`, `test_trigger_timetable_runs_at_the_cron_time_with_a_point_interval`, `test_data_interval_timetable_runs_after_the_interval_ends`)
- **오해**: `logical_date=2026-03-10` 으로 실행하면 어느 timetable 이든 같은 데이터 구간을 본다.
  **실제**: `ds` 는 둘 다 `2026-03-10` 이지만 CronDataInterval 은 `data_interval_start=2026-03-09`, CronTrigger 는 `2026-03-10`. 구간 기반 ETL 은 `ds` 가 아니라 `data_interval_start/end` 를 써야 한다. (`test_task_context_reflects_the_timetable_kind`)
- **오해**: `catchup=False` 면 과거 run 이 하나도 안 생긴다.
  **실제**: 가장 최근 스케줄 하나는 생긴다. CronTrigger 는 오늘 00:00, CronDataInterval 은 어제 구간(run_after 오늘 00:00). (`test_catchup_false_skips_the_backlog_and_starts_from_the_latest_schedule`)
- **오해**: `start_date` 가 2026-01-01 이고 `catchup=True` 면 1월 1일 하루치만 밀린다.
  **실제**: 첫 run 이 2026-01-01 이고 그 뒤 매일 하나씩, 오늘까지 전부 생긴다. (같은 테스트, `plan(n=2)` 로 연속 계산)
- **오해**: cron 의 timezone 은 서버 시간이다.
  **실제**: timetable 의 `timezone` 인자가 정한다. `0 9 * * *` + `Asia/Seoul` 은 UTC 00:00 에 돈다. (`test_timetable_timezone_shifts_the_utc_run_time`)

## 스스로 답해볼 질문
1. "매일 02:00 에 전날 00:00~24:00 로그를 집계" 하는 DAG 는 어떤 timetable 과 어떤 컨텍스트 변수를 써야 하나?
2. 평일 06:00 DAG 가 월요일에 돌 때, CronDataIntervalTimetable 이면 data interval 은 어디부터 어디까지인가? (금요일 06:00 부터?)
3. 운영 중인 DAG 의 `start_date` 를 과거로 바꾸면 무슨 일이 생기나? `catchup` 과 어떻게 얽히나?

## 대응 테스트
- [tests/test_02_schedule.py](../tests/test_02_schedule.py) · DAG: [dags/02_schedule.py](../dags/02_schedule.py)

## 참고
- Timetables (3.x, CronTriggerTimetable 기본): https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html
- DAG Runs / logical date / data interval: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html
- catchup / backfill: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html#catchup
- 설정 create_cron_data_intervals: https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html#create-cron-data-intervals
- Timezone: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timezone.html
