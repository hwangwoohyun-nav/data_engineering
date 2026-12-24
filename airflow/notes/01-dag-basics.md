# 01. DAG 기본과 TaskFlow

**한 줄 요약**: DAG 는 "태스크들과 그 순서" 를 파이썬 파일로 선언한 것이고, TaskFlow API(`@task`)에서는 함수 호출이 곧 의존성이며 반환값이 XCom 으로 다음 태스크에 전달된다.

## 핵심 개념
- **DAG**: `dag_id`, `schedule`, `start_date`, `catchup` 을 가진 워크플로 정의. 파일이 `dags/` 폴더에 있으면 Airflow 가 주기적으로 파싱한다.
  - `schedule=None`: 스케줄 없이 수동/트리거/테스트로만 실행.
  - `catchup=False`: `start_date` 부터 지금까지 밀린 실행을 만들지 않는다. 학습 중에는 항상 False.
- **Task**: DAG 안의 실행 단위. 예전엔 Operator 객체(`PythonOperator(...)`)를 만들고 `>>` 로 이었지만, **TaskFlow API** 는 `@task` 함수를 호출하는 것만으로 태스크와 의존성이 생긴다.
- **XCom**: 태스크 간 작은 값 전달 통로. `@task` 함수의 반환값이 자동으로 XCom 에 저장되고, 다음 함수의 인자로 들어간다. 큰 데이터(DataFrame 등)는 XCom 이 아니라 외부 저장소로.
- **`dag.test()`**: 스케줄러·워커 없이 현재 프로세스에서 DagRun 하나를 끝까지 실행한다. 메타데이터 DB(SQLite 면 충분)만 있으면 된다. 학습/단위 테스트에 딱 맞는다.
- **DagBag**: 폴더의 DAG 파일을 전부 import 해 보는 객체. `import_errors` 가 비어 있어야 UI 에도 정상적으로 뜬다. "DAG 가 UI 에 안 보인다" 의 1차 진단.
- Airflow 3: DAG/`@task` 는 `airflow.sdk` 에서 import 한다 (`from airflow.sdk import DAG, task`). 2.x 의 `from airflow import DAG`, `from airflow.decorators import task` 는 호환용.

## 헷갈렸던 점 / 함정
- **(2026-12-24) `DagBag(include_examples=False)` 는 3.x 에 없다.** 2.x 지식으로 쓴 인자라 `TypeError`. 예제 DAG 는 환경변수 `AIRFLOW__CORE__LOAD_EXAMPLES=False` 로 끈다. 3.4.1 의 시그니처는 `DagBag(dag_folder, safe_mode, load_op_links, collect_dags, known_pools, bundle_path, bundle_name, parse_lang_sdk_files)`.
- `import airflow` 만 해도 `$AIRFLOW_HOME`(기본 `~/airflow`)에 `airflow.cfg` 를 만든다. 레포 안에 격리하려면 **import 전에** `AIRFLOW_HOME` 을 환경변수로 잡아야 한다 (`tests/conftest.py` 참고).
- `dag.test()` 는 메타데이터 DB 가 마이그레이션돼 있어야 한다. `airflow db migrate` 를 세션당 한 번 돌린다.
- `dag.test()` 실행 시 Cadwyn(내부 API 버전 관리 라이브러리) DeprecationWarning 이 하나 뜬다. Airflow 내부 문제이고 내 코드와 무관하다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `@task` 함수를 호출하면 그 자리에서 파이썬 함수가 실행된다.
  **실제**: 호출은 태스크와 의존성(extract → transform → load)을 "등록" 할 뿐이고, 실행은 `dag.test()`(또는 스케줄러)가 한다. DAG 파일을 파싱해도 `print` 는 찍히지 않는다. (`test_taskflow_calls_define_dependencies`)
- **오해**: 태스크 간 값 전달은 전역 변수나 파일로 직접 해야 한다.
  **실제**: 반환값이 XCom 으로 저장되고(`xcom_pull(task_ids="transform") == 6`), 다음 태스크 인자로 자동 주입된다. (`test_dag_test_runs_all_tasks_in_order_and_passes_xcom`)
- **오해**: DAG 를 돌려 보려면 웹서버와 스케줄러를 띄워야 한다.
  **실제**: `dag.test()` 하나로 SQLite 위에서 끝까지 돈다. 태스크는 순서대로(`extract.end_date <= transform.start_date`) 실행된다.

## 스스로 답해볼 질문
1. `start_date` 가 과거이고 `schedule="@daily"`, `catchup=True` 면 처음 켰을 때 무슨 일이 일어나나?
2. XCom 에 100MB DataFrame 을 넣으면 어디에 저장되고 왜 문제인가?
3. `dag.test()` 와 `airflow dags test` CLI 의 차이는? 스케줄러로 돌릴 때와 무엇이 다른가(재시도, 풀, 큐)?

## 대응 테스트
- [tests/test_01_dag_basics.py](../tests/test_01_dag_basics.py) · DAG: [dags/01_hello.py](../dags/01_hello.py)

## 참고
- TaskFlow 튜토리얼: https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html
- DAG 개념: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html
- XCom: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html
- DAG 테스트 (dag.test): https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/debug.html
- Airflow 3 Task SDK: https://airflow.apache.org/docs/task-sdk/stable/
