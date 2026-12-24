# 05. Asset 기반 데이터 스케줄링

**한 줄 요약**: Asset 은 "이 데이터" 의 이름표다. 생산 태스크가 `outlets=[asset]` 으로 갱신을 알리면 AssetEvent 가 생기고, `schedule=[asset]` 인 DAG 가 스케줄러에 의해 트리거된다. 시간이 아니라 데이터가 DAG 를 깨운다.

## 핵심 개념
- **Asset(name, uri)**: 데이터의 논리적 이름. `name` 과 `uri` 각각 유일해야 하고 `name` 만 주면 `uri = name`. (2.x 의 Dataset 이 3.x 에서 Asset 으로 바뀌었다.)
- **outlets / inlets**: 태스크가 "만드는 것" / "쓰는 것". `outlets` 의 Asset 은 태스크 성공 시 **AssetEvent** 가 기록된다. `context["outlet_events"][asset].extra = {...}` 로 메타데이터(행 수, 경로 등)를 실을 수 있다.
- **inlet_events**: `context["inlet_events"][asset]` 은 그 Asset 의 이벤트 이력(DB 전체). `[-1]` 이 가장 최근. 생산자가 실은 extra 를 여기서 읽는다.
- **schedule=[a]**, `a & b` (**AssetAll**: 둘 다 갱신돼야), `a | b` (**AssetAny**: 하나라도). timetable 은 `AssetTriggeredTimetable`. 스케줄러 쪽(Serialized) 조건이 `all`/`any` 로 집계한다. `[a]` 하나만 줘도 AssetAll 로 감싸진다.
- **@asset**: "Asset 이 곧 DAG". 함수 이름이 asset 이름 = dag_id = task_id. `schedule`, `tags` 같은 인자만 받고 `start_date`/`catchup` 은 없다.
- **스케줄러의 역할**: AssetEvent 가 생기면 `DagScheduleAssetReference`(누가 이 Asset 을 기다리나)를 보고 `AssetDagRunQueue` 에 적재, 조건이 충족되면 DagRun 을 만든다. `dag.test()` 는 이벤트와 참조까지만 남기고 큐/트리거는 하지 않는다.
- Sensor(04장) 와의 차이: Sensor 는 소비자가 폴링, Asset 은 생산자가 이벤트. 같은 Airflow 안의 DAG 간 의존은 Asset 이 기본. 외부 시스템 도착은 Sensor 또는 AssetWatcher(트리거 기반).

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_05_assets.py -v

# 실제 트리거를 보려면 스케줄러가 필요하다
AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags uv run airflow standalone
# UI: Assets 메뉴에서 raw_orders → 소비 DAG 그래프 확인
# produce_raw 를 unpause + trigger (conf: {"state_dir": "/tmp/x"}) → clean_on_raw 가 자동 실행(run_type asset_triggered)
# → clean_orders 이벤트 → report_when_any 실행, report_when_both 는 raw 와 clean 둘 다 갱신됐으므로 실행
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) `@asset` 은 DAG 인자를 다 받지 않는다.** `start_date=`, `catchup=` 을 넘겼더니 `TypeError: asset.__init__() got an unexpected keyword argument 'start_date'`. 시그니처: `schedule, is_paused_upon_creation, dag_id, description, params, tags, name, uri, group, extra, watchers ...`.
- `dag.test()` 로는 "소비 DAG 가 자동으로 돈다" 를 볼 수 없다. 테스트는 DB 의 AssetEvent, DagScheduleAssetReference 까지 확인하고 큐가 비어 있음을 단언한다. 트리거 자체는 스케줄러를 띄워 UI 로 본다.
- `inlet_events` 는 "이번 실행을 트리거한 이벤트" 가 아니라 **전체 이력** 이다. 트리거 이벤트만 보려면 `context["triggering_asset_events"]`. 메타데이터 DB 가 세션 간에 남으니 `n_events` 는 계속 는다.
- `clean_on_raw` 처럼 `inlets` 와 `outlets` 를 모두 가진 태스크는 소비자이면서 생산자다. 체인(raw → clean → report)은 이렇게 이어진다.
- 조건 평가 메서드(`evaluate(statuses)`)는 3.4.1 에 없다. DAG 파일 쪽 `AssetAll/AssetAny` 는 구조(`objects`)만 들고 있고, 평가는 스케줄러의 `SerializedAssetAll/Any`(`agg_func = all/any`) 가 DB 질의로 한다. `AssetEvent` 와 `AssetModel` 을 join 할 때는 ON 절을 명시해야 한다 (관계가 여러 개라 SQLAlchemy 가 모호하다고 거부).

## 오해 → 실제 (테스트로 확인)
- **오해**: `schedule=[asset]` 은 cron 처럼 시간 timetable 의 한 종류다.
  **실제**: `AssetTriggeredTimetable` 이고 시간과 무관하다. `next_dagrun_info` 로 계산되는 게 아니라 이벤트로만 돈다. (`test_schedule_with_assets_becomes_an_asset_triggered_timetable`)
- **오해**: `outlets` 는 UI 의 lineage 표시용일 뿐이다.
  **실제**: 태스크 성공 시 `AssetEvent(source_dag_id, source_task_id, extra)` 가 DB 에 기록되고 이것이 소비 DAG 트리거의 근거다. (`test_producer_run_records_an_asset_event_with_extra`)
- **오해**: 생산자가 만든 정보를 소비자에게 넘기려면 XCom 이나 파일이 필요하다.
  **실제**: `outlet_events[...].extra` → `inlet_events[...][-1].extra` 로 DAG 경계를 넘어 전달된다 (XCom 은 DAG 안에서만). (`test_consumer_reads_the_latest_producer_extra_via_inlet_events`)
- **오해**: `[raw, clean]` 과 `raw | clean` 은 같다.
  **실제**: 리스트는 AssetAll(둘 다), `|` 는 AssetAny(하나라도). (`test_and_or_conditions_become_asset_all_and_asset_any`)
- **오해**: `dag.test()` 로 생산자를 돌리면 소비자도 따라 돈다.
  **실제**: 이벤트와 참조만 남고 큐는 비어 있다. 트리거는 스케줄러의 일이다. (`test_dag_test_registers_dependencies_but_only_the_scheduler_queues_consumers`)

## 스스로 답해볼 질문
1. `report_when_both` 가 한 번 돈 뒤 raw 만 다시 갱신되면 다시 도나? (AssetAll 의 "소비된 이벤트" 는 어떻게 리셋되나)
2. 외부 시스템(S3) 에 파일이 떨어졌을 때 Asset 이벤트를 만들려면 어떤 선택지가 있나? (REST API 로 이벤트 생성, AssetWatcher, Sensor + outlets)
3. Asset 이름을 바꾸면 기존 이벤트 이력과 소비자 참조는 어떻게 되나?

## 대응 테스트
- [tests/test_05_assets.py](../tests/test_05_assets.py) · DAG: [dags/05_assets.py](../dags/05_assets.py)

## 참고
- Assets (데이터 기반 스케줄링): https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html
- @asset 데코레이터: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-definitions.html
- outlet_events / inlet_events / extra: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html#attaching-extra-information-to-an-emitting-asset-event
- 조건 조합 (AssetAll/AssetAny): https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html#advanced-asset-scheduling-with-conditional-expressions
