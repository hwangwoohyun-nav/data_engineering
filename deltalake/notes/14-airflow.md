# 14. Airflow 와 연결: 멱등 쓰기 → Asset 이벤트 → CDF 증분 소비

**한 줄 요약**: 생산 DAG 는 배치 번호를 `app_transactions` 로 기록해 재시도에도 두 번 쓰지 않고(08장), 성공하면 Asset 이벤트의 `extra` 에 "이번에 만든 버전 범위" 를 싣는다(airflow 05장). 소비 DAG 는 그 Asset 으로 스케줄되어 `inlet_events` 의 범위만큼 `load_cdf` 로 읽는다(11장). 테이블 전체를 다시 읽지도, 파일 도착을 폴링하지도 않는다.

코드는 airflow 주제에 있다 (deltalake 의존성을 airflow 환경에 추가했다):
- DAG: [airflow/dags/13_delta_pipeline.py](../../airflow/dags/13_delta_pipeline.py)
- 테스트: [airflow/tests/test_13_delta_pipeline.py](../../airflow/tests/test_13_delta_pipeline.py)

## 핵심 개념
- **생산자 (`delta_producer`)**: `dag_run.conf` 로 테이블 경로·배치 번호·행을 받는다. `transaction_version(APP) >= batch` 면 쓰지 않는다. 첫 배치는 `delta.enableChangeDataFeed=true` 로 생성, 이후는 MERGE(upsert). 끝나면 `outlet_events[orders].extra = {table, from_version, to_version}`.
- **소비자 (`delta_consumer`)**: `schedule=[orders]` → `AssetTriggeredTimetable`. `inlet_events[orders][-1].extra` 의 범위로 `load_cdf(starting_version, ending_version)` 를 읽고 `insert/update_postimage/delete` 를 상태에 반영한다.
- **빈 범위**: 생산자가 멱등 재실행(Airflow retry, 수동 재실행)되면 쓰지 않지만 **Asset 이벤트는 그래도 난다**(태스크가 성공했으므로). 그래서 `from_version > to_version` 인 빈 범위를 소비자가 처리해야 한다.
- **버전 범위를 이벤트에 싣는 이유**: 소비자가 "마지막으로 본 버전" 을 따로 저장(Variable 등)하지 않아도 된다. 이벤트가 곧 커서. 단 이벤트를 놓치면(소비 DAG 가 꺼져 있던 동안 여러 번 생산) `[-1]` 만 보면 중간 범위를 잃는다 → 운영에서는 `inlet_events[orders]` 전부를 순회하거나 "마지막 처리 버전" 을 저장하는 쪽이 안전하다.
- **배치 번호**: Airflow 에서는 `logical_date`(airflow 02장) 나 외부 소스의 배치 id 를 쓴다. `run_id` 는 재실행마다 바뀌므로 멱등 키로 부적합하다.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_13_delta_pipeline.py -v
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) XCom 은 JSON 이라 dict 의 int 키가 str 이 된다.** 소비자가 `{2: 25}` 를 반환했는데 테스트에서 `{"2": 25}` 로 읽혔다. 키를 문자열로 설계하거나 downstream 에서 변환한다.
- 소비자의 `inlet_events` 는 `dag.test()` 에서도 채워진다(05장과 같이 DB 의 AssetEvent 를 읽는다). 단 Asset 트리거 자체(소비 DAG 가 자동으로 도는 것)는 스케줄러의 일이라 테스트는 소비 DAG 를 직접 `test()` 한다.
- 생산자가 `DeltaTable(path)` 로 "테이블이 있나" 를 판단할 때 예외 타입이 `TableNotFoundError` 다. 경로 오타도 같은 예외라 "없으면 새로 만든다" 로직은 경로 검증과 같이 둔다.
- deltalake 를 airflow 환경에 넣을 때 pyarrow 버전을 같이 고정했다(`pyarrow==27.0.0`). Airflow 자체는 pyarrow 를 요구하지 않는다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 멱등 재실행이면 아무것도 안 바뀌었으니 Asset 이벤트도 안 난다.
  **실제**: 이벤트는 난다. 범위가 비어 있을 뿐이고, 소비자는 0건 처리로 끝난다. (`test_rerunning_a_batch_writes_nothing_but_still_emits_an_event`)
- **오해**: 소비자는 테이블을 처음부터 읽어야 상태를 만들 수 있다.
  **실제**: 이벤트가 준 범위 `[1, 1]` 만 읽어 3행(pre/post image + insert)으로 변경분을 반영한다. 버전 0 은 읽지 않는다. (`test_consumer_reads_only_the_announced_cdf_range`)

## 스스로 답해볼 질문
1. 소비 DAG 가 하루 꺼져 있다가 켜지면 이벤트 5개가 쌓여 있다. `[-1]` 만 보는 지금 코드는 무엇을 놓치고 어떻게 고치나?
2. 생산자가 S3(13장) 에 쓰고 소비자가 다른 워커에서 읽는다면 `extra` 에 무엇을 더 실어야 하나? (storage_options 는 싣지 않는다 — 왜?)
3. 배치 번호를 `logical_date` 로 만들 때 CronTrigger 와 CronDataInterval(airflow 02장) 중 어느 쪽이 "같은 배치 = 같은 번호" 를 보장하나?

## 대응 테스트
- [airflow/tests/test_13_delta_pipeline.py](../../airflow/tests/test_13_delta_pipeline.py)

## 참고
- Airflow Assets (outlet_events / inlet_events): https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html
- delta-rs: CommitProperties / Transaction, load_cdf — https://delta-io.github.io/delta-rs/api/delta_writer/ , https://delta-io.github.io/delta-rs/usage/read-cdf/
- 이 레포 노트: [08 멱등 쓰기](08-idempotent-writes.md), [11 CDF](11-cdf.md), [airflow 05 Asset](../../airflow/notes/05-assets.md)
