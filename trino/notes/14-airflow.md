# 14. Airflow 연계 (airflow 주제 15장)

**한 줄 요약**: `apache-airflow-providers-trino` 의 `TrinoHook` 은 Airflow 연결(extra 의 `catalog`/`source`/`session_properties`/`impersonate_as_owner`)로 trino-python-client 를 만들고, **쿼리마다 `X-Trino-Client-Info` 에 dag_id/task_id/run_id/owner 를 실어** 보낸다. 그래서 Trino 쪽(`/v1/query/{id}`, `system.runtime.queries`)에서 "어느 DAG 가 보낸 쿼리인지" 가 보이고, `source` 로 리소스 그룹에 태울 수 있다. 적재는 common-sql 의 `SQLExecuteQueryOperator`, 품질 검사는 `SQLColumnCheckOperator`/`SQLTableCheckOperator` 로 한다.

코드는 airflow 주제에 있다 (airflow venv 로 실행): DAG [../../airflow/dags/15_trino_pipeline.py](../../airflow/dags/15_trino_pipeline.py), 테스트 [../../airflow/tests/test_15_trino_pipeline.py](../../airflow/tests/test_15_trino_pipeline.py).

## 핵심 개념
- **연결**: `AIRFLOW_CONN_LEARN_TRINO` 환경변수에 JSON 으로 `{"conn_type": "trino", "host", "port", "login", "extra": {...}}`. catalog 는 URI 경로가 아니라 **extra 의 `catalog`**(기본 `hive`!). `source`(기본 `airflow`), `session_properties`, `client_tags`, `timezone`, `protocol`(https), 인증은 `auth: jwt|certs|kerberos`. `impersonate_as_owner: true` 면 쿼리 사용자가 **DAG owner**(`AIRFLOW_CTX_DAG_OWNER`) 가 된다 (`test_pipeline_loads_checks_and_summarizes`: `session.user = data-team`, `session.source = learn-limited-airflow` → `resourceGroupId = [global, limited]`, `clientInfo` 에 `dag_id/task_id/dag_owner`, `systemProperties` 에 세션 속성).
- **멱등 적재**: `SQLExecuteQueryOperator(sql=[DELETE ... WHERE batch = conf, INSERT ... SELECT ...])` 처럼 문장 목록을 주면 차례로 실행한다. 같은 batch 를 두 번 돌려도 150 행 그대로, 새 batch 는 추가된다. Iceberg 라 DELETE/INSERT 가 각각 스냅샷으로 남는다(빈 DELETE 도 스냅샷) (`test_rerunning_the_same_batch_is_idempotent_and_new_batch_adds`).
- **품질 검사**: `SQLColumnCheckOperator(column_mapping={"id": {"null_check": {"equal_to": 0}, "unique_check": ...}, "amt": {"min": {"greater_than": 0}}})` 와 `SQLTableCheckOperator(checks={"has_rows": {"check_statement": "COUNT(*) >= 100"}})` 가 Trino SQL 로 돈다. 음수 금액 배치는 `column_checks` 가 `failed`, 병렬 `table_checks` 는 `success`, 하류 `summarize` 는 `upstream_failed`, 런은 `failed`. 적재 자체는 이미 끝난 뒤라 검사가 "막는" 게 아니라 "알리는" 것이다 (`test_column_check_fails_the_run_on_bad_data`).
- **읽기**: `@task` 안에서 `TrinoHook(trino_conn_id=...).get_first(sql)`/`get_records`/`get_pandas_df`. 결과는 XCom(JSON) 으로.

## 헷갈렸던 점 / 함정
- 연결 URI 의 `/schema` 는 schema 고 catalog 는 extra 다. 빼먹으면 `hive` 카탈로그로 간다.
- `INSERT ... SELECT` 는 열 타입이 정확히 맞아야 한다 (`custkey` bigint → varchar 열에 넣으려면 CAST). Trino 는 묵시 변환을 안 한다 (03장).
- check 연산자는 적재 뒤에 돈다. 적재 전에 막으려면 staging 테이블 → 검사 → swap 패턴이 필요하다.
- `impersonate_as_owner` 는 인증 없는 클러스터에선 헤더만 바뀌는 것이고, 11장 보안 노드에선 `impersonation` 규칙이 있어야 통과한다.

## 오해 → 실제
- **오해**: 연결 URI 의 경로(`trino://host:port/iceberg/schema`) 가 catalog/schema 다.
  **실제**: 경로는 schema 만. catalog 는 extra `catalog`(기본 hive). (`test_pipeline_loads_checks_and_summarizes`)
- **오해**: `SQLColumnCheckOperator` 가 실패하면 적재가 롤백된다.
  **실제**: 이미 적재된 뒤라 데이터는 남고 런만 실패한다. (`test_column_check_fails_the_run_on_bad_data`)
- **예측 (맞음)**: clientInfo 에 DAG 문맥, impersonate_as_owner 로 user 변경, source 로 리소스 그룹 라우팅, 같은 batch 재실행 멱등.

## 대응 테스트
- [../../airflow/tests/test_15_trino_pipeline.py](../../airflow/tests/test_15_trino_pipeline.py) (`cd airflow && uv run pytest tests/test_15_trino_pipeline.py`)

## 참고
- Trino provider: https://airflow.apache.org/docs/apache-airflow-providers-trino/stable/connections/trino.html
- `TrinoHook`: https://airflow.apache.org/docs/apache-airflow-providers-trino/stable/_api/airflow/providers/trino/hooks/trino/index.html
- common-sql 연산자: https://airflow.apache.org/docs/apache-airflow-providers-common-sql/stable/operators.html
