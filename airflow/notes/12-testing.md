# 12. DAG 테스트와 CI 전략

**한 줄 요약**: DAG 테스트는 세 층이다. (1) **파싱**: 모든 파일이 에러 없이, 빠르게 로드되고 팀 규칙을 지키는가 (2) **함수**: 태스크의 Python 함수를 Airflow 없이 직접 호출 (3) **실행**: `dag.test()` 로 끝까지 돌리되 느린 태스크는 `mark_success_pattern` 으로 건너뛰고 설정은 파일로 주입. 이 레포의 01~11장이 전부 이 패턴이다.

## 핵심 개념
- **DagBag(dag_folder=...)**: 폴더를 파싱해 `dags`, `import_errors`(파일→메시지), `dagbag_stats`(파일별 duration/dag_num/task_num) 를 준다. 깨진 파일은 `import_errors` 에만 잡히고 나머지는 로드된다. CI 의 첫 관문: `assert bag.import_errors == {}`.
- **파싱 시간**: dag-processor 는 모든 파일을 `min_file_process_interval`(30초)마다 다시 실행한다. 최상위 코드의 1.5초 sleep 은 `dagbag_stats` 에 그대로 1.5초로 나타나고, 파일 100개면 스케줄 지연이 된다. 최상위에는 import 와 DAG 선언만.
- **정책 테스트**: `dag.tags`, `dag.catchup`, `dag.start_date`, `dag.owner`, `default_args["retries"]` 같은 속성을 모든 DAG 에 대해 단언한다. 코드 리뷰 대신 CI 가 거른다.
- **함수 단위 테스트**: `@task` 로 감싼 함수는 `dag.get_task(id).python_callable` 로 꺼내 그냥 호출한다. DB 도 컨텍스트도 필요 없다. 그러려면 함수가 `get_current_context()` 에 덜 의존하고 인자로 받도록 쓴다.
- **dag.test() 옵션**: `run_conf`, `conn_file_path`, `variable_file_path`(JSON/YAML 로 Connection/Variable 주입), `mark_success_pattern`(정규식에 맞는 태스크는 실행 없이 success), `logical_date`, `use_executor`. CLI 는 `airflow dags test <dag_id> --mark-success-pattern ...`.
- **CI 구성(이 레포)**: `.github/workflows/weekly-tests.yml` 이 `uv run --frozen pytest`(`locked`: 고정 버전) 와 최신 버전 재설치(`latest`) 두 매트릭스로 매주 돈다. `latest` 가 깨지면 라이브러리 변경 시점을 알 수 있다. 스케줄러 스택이 필요한 09/11장은 빈 포트를 잡으므로 러너에서도 돈다. 10장(kind)은 skip.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_12_testing.py -v
# 나쁜 예를 직접 파싱해 보기
uv run python -c "
from airflow.models import DagBag; b = DagBag(dag_folder='tests/fixtures/bad_dags')
print(b.import_errors); print([(s.file, s.duration) for s in b.dagbag_stats])"
# CLI 로 느린 태스크 건너뛰고 돌리기
AIRFLOW_VAR_LEARN_CI_LABEL=cli uv run airflow dags test ci_demo --mark-success-pattern 'slow_.*'
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) `mark_success_pattern` 으로 건너뛴 태스크는 XCom 이 없다.** `slow_fetch` 를 건너뛰자 그 반환값을 받는 `normalize` 가 `None` 을 받아 실패했다. 건너뛸 태스크의 downstream 이 XCom 을 쓰면 그 downstream 도 패턴에 넣거나, 테스트 전용 conf 로 입력을 대신 넣어야 한다. 이 DAG 의 `summarize` 는 `all_done` 이라 그래도 돌았다.
- 건너뛴 태스크의 `try_number` 는 0 이 아니라 **1** 이다 (03장 skipped 전파는 0). "실행된 것처럼" 기록된다.
- `python_callable` 직접 호출은 `get_current_context()` 를 쓰는 함수에서는 실패한다. 테스트하고 싶은 로직은 컨텍스트에서 값을 꺼내는 얇은 태스크와 순수 함수로 나눈다.
- `dagbag_stats` 의 duration 은 **첫 import** 시간이다. 같은 프로세스에서 두 번째 DagBag 은 모듈 캐시 때문에 빠르다. 파싱 시간 테스트는 모듈 단위 fixture 로 한 번만 잰다.
- `tests/fixtures/bad_dags` 는 `dags/` 밖에 있어야 한다. 안에 두면 다른 모든 테스트의 `import_errors == {}` 가 깨진다.
- `airflow dags test` CLI 에는 `--conn-file`/`--variable-file` 이 없다. 환경변수(`AIRFLOW_VAR_*`, `AIRFLOW_CONN_*`, 07장)로 준다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `mark_success_pattern` 으로 건너뛴 태스크는 03장의 skipped 처럼 `try_number 0` 이고 downstream 은 그냥 돈다.
  **실제**: `try_number 1`, XCom 없음. XCom 을 쓰는 downstream 은 `failed`. (`test_mark_success_pattern_skips_slow_tasks_and_variable_file_injects_config`)
- **오해**: 파일 하나가 깨지면 DagBag 전체가 실패한다.
  **실제**: 그 파일만 `import_errors` 에 들어가고 다른 DAG 는 로드된다. 운영에서도 UI 상단에 import error 배너만 뜨고 나머지는 돈다. (`test_bad_dag_folder_isolates_import_errors_and_shows_slow_parse`)
- **오해**: `@task` 함수를 테스트하려면 `dag.test()` 가 필요하다.
  **실제**: `python_callable` 로 꺼내 일반 함수처럼 호출된다. (`test_task_function_is_a_plain_callable_you_can_unit_test`)
- **오해**: 최상위 코드는 DAG 실행 때만 느리게 한다.
  **실제**: 파싱 시간에 바로 더해진다. 실행 안 해도 30초마다 비용을 낸다. (`test_bad_dag_folder_isolates_import_errors_and_shows_slow_parse`)

## 스스로 답해볼 질문
1. 이 레포의 테스트 63개 중 PR 마다 돌릴 것과 주 1회 돌릴 것을 나눈다면 기준은? (파싱/함수 vs 스택/클러스터)
2. 외부 API 를 호출하는 태스크를 `dag.test()` 로 돌릴 때 호출을 막는 방법 세 가지는? (mark_success_pattern, conn_file_path 로 가짜 호스트, monkeypatch)
3. DAG 파일이 300개일 때 파싱 시간 예산은 얼마가 적당하고, `dag_processor.parsing_processes` 는 무엇을 바꾸나?

## 대응 테스트
- [tests/test_12_testing.py](../tests/test_12_testing.py) · DAG: [dags/12_testing.py](../dags/12_testing.py) · 나쁜 예: [tests/fixtures/bad_dags/](../tests/fixtures/bad_dags/)

## 참고
- Testing DAGs (best practices): https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#testing-a-dag
- Top-level code 피하기: https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#top-level-python-code
- dag.test() / airflow dags test: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/debug.html
- DagBag: https://airflow.apache.org/docs/apache-airflow/stable/_api/airflow/models/dagbag/index.html
- DAG 파싱 설정 (min_file_process_interval, parsing_processes): https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html#dag-processor
