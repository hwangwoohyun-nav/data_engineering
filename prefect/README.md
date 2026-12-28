# Prefect

한 줄 요약: 파이썬 함수에 `@flow`/`@task` 를 붙이면 그대로 워크플로가 되는 오케스트레이터. 실행 중 동적으로 그래프가 생기고(정적 DAG 아님), 상태·결과·재시도·캐시·동시성·배포·이벤트를 서버(API) 가 기록·조정한다.

- 버전: prefect 3.9.9 + prefect-docker 0.8.1 / prefect-kubernetes 0.8.4 / prefect-dbt 0.8.3 (dbt-core 1.12.8 + dbt-duckdb 1.12.0) (`pyproject.toml`, uv.lock 으로 고정), Python 3.12
- 설치/실행: `uv sync && uv run pytest`
- 서버: 테스트가 `tests/conftest.py` 에서 로컬 Prefect 서버(`prefect server start`, `http://127.0.0.1:14200`, SQLite) 를 세션 동안 띄우고 끝나면 내린다. 모든 로컬 상태는 `.prefect/`(gitignore, `PREFECT_HOME`) 아래에 둔다. `~/.prefect` 를 건드리지 않는다.
  - 이미 14200 에 서버가 있으면 그것을 쓴다. UI 로 보고 싶을 때: `scripts/server.sh up` → http://127.0.0.1:14200 (내리기 `scripts/server.sh down`). 다른 서버는 `LEARN_PREFECT_API_URL` 로 지정한다 (실제 운영 서버에 절대 돌리지 않는다).
  - 14장(Docker/Kubernetes 워커): Docker 컨테이너는 `network_mode: host` 로 이 서버에 붙고, Kubernetes 파드는 kind `kind-learn` 안에 띄운 Prefect 서버(`manifests/14-docker-kubernetes/prefect-server.yaml`, 호스트에선 `kubectl port-forward` 14201) 에 붙는다. 이미지는 `flow.deploy(image=…)` 가 `.dockerignore` 기준으로 굽고 `kind load` 로 올린다. docker 가 없으면 그 장 전체, kind 가 없으면 k8s 부분만 skip.
  - 15장 태스크 워커는 `flows/15_background_tasks.py` 를 subprocess 로 띄운다. 16장은 `dbt_project/`(DuckDB, profiles.yml 포함) 를 prefect-dbt 로 돌린다.
- 상태: 00~16 노트+테스트 완료 (2026-12-29)
- 공식 문서: https://docs.prefect.io/v3/ (API 레퍼런스 https://reference.prefect.io/)

## 노트

| 번호 | 노트 | 플로우 | 테스트 |
|---|---|---|---|
| 00 | [아키텍처, 설치, 서버, 설정/프로필](notes/00-architecture-setup.md) | - | [test_00_architecture_setup.py](tests/test_00_architecture_setup.py) |
| 01 | [Flow 와 Task 기본: 호출 방식, 파라미터, 서브플로우](notes/01-flows-tasks.md) | [flows/01_flows_tasks.py](flows/01_flows_tasks.py) | [test_01_flows_tasks.py](tests/test_01_flows_tasks.py) |
| 02 | [상태(State) 모델과 최종 상태 판정](notes/02-states.md) | [flows/02_states.py](flows/02_states.py) | [test_02_states.py](tests/test_02_states.py) |
| 03 | [재시도, 타임아웃, 상태 변경 훅](notes/03-retries-hooks.md) | [flows/03_retries_hooks.py](flows/03_retries_hooks.py) | [test_03_retries_hooks.py](tests/test_03_retries_hooks.py) |
| 04 | [결과(Result) 영속화와 직렬화](notes/04-results.md) | [flows/04_results.py](flows/04_results.py) | [test_04_results.py](tests/test_04_results.py) |
| 05 | [캐싱: cache_policy, 키, 만료, 격리](notes/05-caching.md) | [flows/05_caching.py](flows/05_caching.py) | [test_05_caching.py](tests/test_05_caching.py) |
| 06 | [동시 실행: task runner, futures, 동시성/속도 제한](notes/06-concurrency.md) | [flows/06_concurrency.py](flows/06_concurrency.py) | [test_06_concurrency.py](tests/test_06_concurrency.py) |
| 07 | [런타임 컨텍스트, 로깅, 아티팩트, 태그](notes/07-runtime-logging-artifacts.md) | [flows/07_runtime_logging_artifacts.py](flows/07_runtime_logging_artifacts.py) | [test_07_runtime_logging_artifacts.py](tests/test_07_runtime_logging_artifacts.py) |
| 08 | [트랜잭션: commit/rollback 훅, 멱등성 키](notes/08-transactions.md) | [flows/08_transactions.py](flows/08_transactions.py) | [test_08_transactions.py](tests/test_08_transactions.py) |
| 09 | [배포(Deployment) 와 스케줄: serve/deploy/prefect.yaml](notes/09-deployments-schedules.md) | [flows/09_deployments_schedules.py](flows/09_deployments_schedules.py) | [test_09_deployments_schedules.py](tests/test_09_deployments_schedules.py) |
| 10 | [Work pool 과 Worker: 큐, job template, 코드 저장소](notes/10-work-pools-workers.md) | [flows/10_work_pools_workers.py](flows/10_work_pools_workers.py) | [test_10_work_pools_workers.py](tests/test_10_work_pools_workers.py) |
| 11 | [Blocks, Variables, Secrets](notes/11-blocks-variables.md) | [flows/11_blocks_variables.py](flows/11_blocks_variables.py) | [test_11_blocks_variables.py](tests/test_11_blocks_variables.py) |
| 12 | [이벤트와 자동화(Automation), 배포 트리거](notes/12-events-automations.md) | [flows/12_events_automations.py](flows/12_events_automations.py) | [test_12_events_automations.py](tests/test_12_events_automations.py) |
| 13 | [Assets: materialize, 의존성, 메타데이터, 리니지](notes/13-assets.md) | [flows/13_assets.py](flows/13_assets.py) | [test_13_assets.py](tests/test_13_assets.py) |
| 14 | [Docker / Kubernetes 워커](notes/14-docker-kubernetes.md) | [flows/14_docker_kubernetes.py](flows/14_docker_kubernetes.py), [manifests/14-docker-kubernetes/](manifests/14-docker-kubernetes/) | [test_14_docker_kubernetes.py](tests/test_14_docker_kubernetes.py) (docker / kind 없으면 skip) |
| 15 | [백그라운드 태스크(delay/serve), 테스트 도구](notes/15-background-tasks-testing.md) | [flows/15_background_tasks.py](flows/15_background_tasks.py) | [test_15_background_tasks_testing.py](tests/test_15_background_tasks_testing.py) |
| 16 | [통합: prefect-dbt, Airflow 와 비교](notes/16-dbt-airflow.md) | [flows/16_dbt_airflow.py](flows/16_dbt_airflow.py), [dbt_project/](dbt_project/) | [test_16_dbt_airflow.py](tests/test_16_dbt_airflow.py) |
