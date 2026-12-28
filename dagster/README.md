# Dagster

한 줄 요약: **asset(데이터 산출물) 중심** 오케스트레이터. "어떤 태스크를 언제 돌릴까"(Airflow) 가 아니라 "어떤 데이터가 있어야 하고 무엇에서 만들어지는가" 를 선언하면 실행 그래프·계보·자동화가 따라온다. Airflow 를 이미 아는 상태에서 차이를 중심으로 배운다.

- 버전: dagster 1.13.35 (dagster-webserver/graphql/dg-cli/pipes 동일), 통합 라이브러리 0.29.35 (dagster-duckdb(-pandas), dagster-dbt + dbt-core 1.12.8/dbt-duckdb 1.12.0), Python 3.12 (`pyproject.toml`, uv.lock 으로 고정)
- 설치/실행: `uv sync && uv run pytest`
- 이 폴더 자체가 `dg` 프로젝트다 (`create-dagster project` 와 같은 구조): `src/learn_dagster/definitions.py` 가 진입점이고 장마다 `src/learn_dagster/defs/NN_제목/` 에 정의를 둔다. `uv run dg list defs` / `uv run dg check defs` 로 전체를 확인한다.
- UI 로 보고 싶을 때: `DAGSTER_HOME=$PWD/.dagster uv run dg dev --port 13030` → http://localhost:13030 (`.dagster/` 는 gitignore, 인스턴스 저장소)
- 테스트는 서버 없이 `DagsterInstance.ephemeral()` 또는 `tmp_path` 의 `DAGSTER_HOME` 으로 격리 실행한다. 웹서버/데몬이 필요한 장(11, 12)은 테스트가 빈 포트에 subprocess 로 띄우고 끝나면 내린다.
- 공식 문서: https://docs.dagster.io/ (API: https://docs.dagster.io/api/dagster)

## 노트

| 번호 | 노트 | 정의 (src/learn_dagster/defs) | 테스트 |
|---|---|---|---|
| 00 | [설치, 프로젝트 구조, dg CLI, Definitions/코드 로케이션](notes/00-project-structure.md) | [00_project](src/learn_dagster/defs/00_project) | [test_00_project_structure.py](tests/test_00_project_structure.py) |
| 01 | [Asset 기본: @asset, deps, key, 메타데이터, materialize](notes/01-assets.md) | [01_assets](src/learn_dagster/defs/01_assets) | [test_01_assets.py](tests/test_01_assets.py) |
| 02 | [Asset 간 데이터 전달과 IO manager (파일/메모리/DuckDB)](notes/02-io-managers.md) | [02_io_managers](src/learn_dagster/defs/02_io_managers) | [test_02_io_managers.py](tests/test_02_io_managers.py) |
| 03 | [Resource, Config, 환경 변수](notes/03-resources-config.md) | [03_resources_config](src/learn_dagster/defs/03_resources_config) | [test_03_resources_config.py](tests/test_03_resources_config.py) |
| 04 | [Op / Graph / Job: 태스크 중심 모델과 asset job, 선택 문법](notes/04-ops-graphs-jobs.md) | [04_ops_graphs_jobs](src/learn_dagster/defs/04_ops_graphs_jobs) | [test_04_ops_graphs_jobs.py](tests/test_04_ops_graphs_jobs.py) |
| 05 | [Partition 과 backfill](notes/05-partitions.md) | [05_partitions](src/learn_dagster/defs/05_partitions) | [test_05_partitions.py](tests/test_05_partitions.py) |
| 06 | [Schedule: cron, 시간대, 파티션 스케줄, tick 평가](notes/06-schedules.md) | [06_schedules](src/learn_dagster/defs/06_schedules) | [test_06_schedules.py](tests/test_06_schedules.py) |
| 07 | [Sensor: cursor, run_key, asset sensor, run status sensor](notes/07-sensors.md) | [07_sensors](src/learn_dagster/defs/07_sensors) | [test_07_sensors.py](tests/test_07_sensors.py) |
| 08 | [선언적 자동화: AutomationCondition 과 freshness](notes/08-declarative-automation.md) | [08_automation](src/learn_dagster/defs/08_automation) | [test_08_declarative_automation.py](tests/test_08_declarative_automation.py) |
| 09 | [Asset check: 데이터 품질 검사, severity/blocking, 내장 검사](notes/09-asset-checks.md) | [09_asset_checks](src/learn_dagster/defs/09_asset_checks) | [test_09_asset_checks.py](tests/test_09_asset_checks.py) |
| 10 | [Instance 와 이벤트 로그: 저장소, materialization 이력, 코드/데이터 버전, 외부 asset](notes/10-instance-event-log.md) | [10_instance](src/learn_dagster/defs/10_instance) | [test_10_instance_event_log.py](tests/test_10_instance_event_log.py) |
| 11 | [실행 모델: executor, 동시성(pool/tag), run queue 와 daemon, 재시도](notes/11-execution.md) | [11_execution](src/learn_dagster/defs/11_execution) | [test_11_execution.py](tests/test_11_execution.py) |
| 12 | [웹서버와 GraphQL API, 코드 서버/workspace](notes/12-webserver-graphql.md) | [12_webserver](src/learn_dagster/defs/12_webserver) | [test_12_webserver_graphql.py](tests/test_12_webserver_graphql.py) |
| 13 | [Dagster Pipes: 외부 프로세스에서 로그/메타데이터/검사 보고](notes/13-pipes.md) | [13_pipes](src/learn_dagster/defs/13_pipes) | [test_13_pipes.py](tests/test_13_pipes.py) |
| 14 | [dbt 연계: @dbt_assets, DbtProject, 키/그룹 매핑, 선택](notes/14-dbt.md) | [14_dbt](src/learn_dagster/defs/14_dbt) + [dbt_project/](dbt_project) | [test_14_dbt.py](tests/test_14_dbt.py) |
| 15 | [Components: defs.yaml, dg scaffold, 커스텀 Component](notes/15-components.md) | [15_components](src/learn_dagster/defs/15_components) + [components/](src/learn_dagster/components) | [test_15_components.py](tests/test_15_components.py) |

범위 밖: Dagster+(Serverless/Hybrid), Kubernetes/Helm 배포, Airlift(Airflow 마이그레이션). Airflow 와의 개념 대응은 각 노트의 "Airflow 와 비교" 에 적는다.
