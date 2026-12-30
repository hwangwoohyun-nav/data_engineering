# Apache Airflow

한 줄 요약: 워크플로(DAG)를 파이썬 코드로 정의하고 스케줄·실행·재시도·모니터링하는 오케스트레이터. 데이터 파이프라인의 표준 도구.

- 버전: apache-airflow 3.4.1 + providers-sqlite 4.3.4, providers-cncf-kubernetes 12.1.0, astronomer-cosmos 1.16.1 + dbt-core 1.12.8/dbt-duckdb 1.12.0 (14장), providers-trino 7.0.1 (15장), providers-hashicorp 4.8.6 + hvac 2.4.0 (17장) (`pyproject.toml`, uv.lock 으로 고정), Python 3.12
- 설치/실행: `uv sync && uv run pytest`
- 테스트는 `.airflow/`(gitignore) 에 SQLite 메타데이터 DB 를 만들어 격리 실행한다. `~/airflow` 를 건드리지 않는다. `UNIT_TEST_MODE` 는 쓰지 않는다 (운영 기본값과 다른 설정을 켠다).
- UI 로 보고 싶을 때: `AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__API__PORT=18793 AIRFLOW__API__BASE_URL=http://localhost:18793 AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://localhost:18793/execution/ uv run airflow standalone` → http://localhost:18793
- 공식 문서: https://airflow.apache.org/docs/apache-airflow/stable/

## 노트

| 번호 | 노트 | DAG | 테스트 |
|---|---|---|---|
| 01 | [DAG 기본과 TaskFlow](notes/01-dag-basics.md) | [dags/01_hello.py](dags/01_hello.py) | [test_01_dag_basics.py](tests/test_01_dag_basics.py) |
| 02 | [스케줄, logical_date, data interval, catchup](notes/02-schedule.md) | [dags/02_schedule.py](dags/02_schedule.py) | [test_02_schedule.py](tests/test_02_schedule.py) |
| 03 | [실패 처리: retries, 콜백, trigger_rule, Skip, 분기](notes/03-failures.md) | [dags/03_failures.py](dags/03_failures.py) | [test_03_failures.py](tests/test_03_failures.py) |
| 04 | [Sensor 와 외부 의존성](notes/04-sensors.md) | [dags/04_sensors.py](dags/04_sensors.py) | [test_04_sensors.py](tests/test_04_sensors.py) |
| 05 | [Asset 기반 데이터 스케줄링](notes/05-assets.md) | [dags/05_assets.py](dags/05_assets.py) | [test_05_assets.py](tests/test_05_assets.py) |
| 06 | [동적 태스크 매핑](notes/06-mapping.md) | [dags/06_mapping.py](dags/06_mapping.py) | [test_06_mapping.py](tests/test_06_mapping.py) |
| 07 | [Connection / Variable / Hook / 템플릿](notes/07-connections.md) | [dags/07_connections.py](dags/07_connections.py) | [test_07_connections.py](tests/test_07_connections.py) |
| 08 | [DAG 구조화: TaskGroup / default_args / Params](notes/08-structure.md) | [dags/08_structure.py](dags/08_structure.py) | [test_08_structure.py](tests/test_08_structure.py) |
| 09 | [실행 구조: executor / pool / 동시성](notes/09-concurrency.md) | [dags/09_concurrency.py](dags/09_concurrency.py) | [test_09_concurrency.py](tests/test_09_concurrency.py) |
| 10 | [KubernetesPodOperator](notes/10-kubernetes-pod.md) | [dags/10_kubernetes_pod.py](dags/10_kubernetes_pod.py) | [test_10_kubernetes_pod.py](tests/test_10_kubernetes_pod.py) (kind 필요, 없으면 skip) |
| 11 | [Deferrable 연산자와 triggerer](notes/11-deferrable.md) | [dags/11_deferrable.py](dags/11_deferrable.py) | [test_11_deferrable.py](tests/test_11_deferrable.py) |
| 12 | [DAG 테스트와 CI 전략](notes/12-testing.md) | [dags/12_testing.py](dags/12_testing.py) | [test_12_testing.py](tests/test_12_testing.py) |
| 13 | [Delta Lake 연결 (deltalake 14장)](../deltalake/notes/14-airflow.md) | [dags/13_delta_pipeline.py](dags/13_delta_pipeline.py) | [test_13_delta_pipeline.py](tests/test_13_delta_pipeline.py) |
| 14 | [dbt 연결 (dbt 13장)](../dbt/notes/13-airflow.md) | [dags/14_dbt_pipeline.py](dags/14_dbt_pipeline.py) | [test_14_dbt_pipeline.py](tests/test_14_dbt_pipeline.py) |
| 15 | [Trino 연결 (trino 14장)](../trino/notes/14-airflow.md) | [dags/15_trino_pipeline.py](dags/15_trino_pipeline.py) | [test_15_trino_pipeline.py](tests/test_15_trino_pipeline.py) (trino 주제의 클러스터가 없으면 skip) |
| 16 | [DataHub 계보 플러그인 (datahub 14장)](../datahub/notes/14-openlineage-spark-airflow.md) | [dags/16_datahub_lineage.py](dags/16_datahub_lineage.py) | [test_16_datahub_lineage.py](tests/test_16_datahub_lineage.py) (datahub 주제의 GMS 가 없으면 skip) |
| 17 | [Vault secrets backend (vault 14장)](../vault/notes/14-data-engineering.md) | [dags/17_vault_secrets.py](dags/17_vault_secrets.py) | [test_17_vault_secrets.py](tests/test_17_vault_secrets.py) (vault 주제의 서버가 없으면 skip) |
