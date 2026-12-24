# 09. 실행 구조: executor / pool / priority_weight / 동시성 제한

**한 줄 요약**: "무엇을 언제" 는 스케줄러가, "실제로 몇 개를 어디서" 는 executor 와 pool 이 정한다. 동시성은 전역(`parallelism`) → pool(`slots`) → DAG(`max_active_tasks`, `max_active_runs`) 순으로 좁혀지고, 같은 슬롯을 다투면 `priority_weight` 가 순서를 정한다.

## 핵심 개념
- **구성 요소 (3.x)**: `dag-processor`(DAG 파일 파싱 → DB 직렬화), `scheduler`(DagRun/TI 상태 전이, executor 에 큐잉), `api-server`(UI + **실행 API**: 워커가 TI 시작/하트비트/XCom 을 이걸로 한다), `triggerer`(deferrable). 워커는 메타데이터 DB 에 직접 붙지 않는다.
- **executor**: 태스크를 "어디서" 돌리나. `LocalExecutor`(같은 머신 프로세스 풀, 기본값), `CeleryExecutor`(워커 노드), `KubernetesExecutor`(TI 마다 Pod). 2.x 의 `SequentialExecutor` 는 3.x 에서 제거됐다.
- **parallelism** `[core]` 기본 32: 이 executor 가 동시에 돌릴 TI 총량.
- **pool**: 이름 붙은 슬롯 묶음. 태스크에 `pool="x"`, `pool_slots=n`. 지정 안 하면 `default_pool`(128). 외부 자원(DB 커넥션 수, API 쿼터)을 보호하는 도구. CLI `airflow pools set <name> <slots> <desc>`.
- **priority_weight**: 같은 pool 을 다툴 때 큰 값이 먼저. 기본 1. `weight_rule`(downstream/upstream/absolute) 로 하류 태스크 수를 가중치에 더할 수 있다.
- **max_active_tasks** (DAG): 이 DAG 의 모든 run 을 합쳐 동시에 도는 TI 수 (기본 `[core] max_active_tasks_per_dag` 16). **max_active_runs** (DAG): 동시에 running 인 DagRun 수 (기본 `[core] max_active_runs_per_dag` 16). 넘치면 run 이 `queued` 상태로 기다린다.
- **max_active_tis_per_dag** (태스크): 한 태스크의 TI(매핑 인스턴스 포함)가 모든 run 을 합쳐 동시에 도는 수. 06장 매핑 수백 개를 묶는 손잡이.

## 실습 순서
```bash
cd airflow
export AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
# 이 머신은 8080 을 다른 서비스가 쓰므로 포트를 바꾼다 (실행 API URL 도 같이)
export AIRFLOW__API__PORT=18793 AIRFLOW__API__BASE_URL=http://localhost:18793 AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://localhost:18793/execution/
uv run airflow pools set learn_pool 2 learn; uv run airflow pools set learn_serial 1 learn
uv run airflow standalone          # api-server + scheduler + dag-processor + triggerer
# UI http://localhost:18793 → Admin → Pools 에서 learn_pool 의 running/queued 슬롯이 움직이는 것을 본다
# pool_limited 를 trigger (conf {"dir": "/tmp/x"}) → Gantt 에서 2개씩 두 단계로 도는 것 확인
uv run pytest tests/test_09_concurrency.py -v      # 테스트는 스택을 스스로 띄우고 내린다 (약 1분)
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) LocalExecutor 도 api-server 가 필요하다.** scheduler + dag-processor 만 띄우니 워커가 `http://localhost:8080/execution/...` 에 PATCH 하다 `405` 로 죽었다 (8080 은 이 머신의 다른 서비스). 3.x 워커는 실행 API 로만 DB 와 대화하므로 `[core] execution_api_server_url` 이 가리키는 api-server 가 떠 있어야 한다. `dag.test()` 는 in-process 실행 API 를 쓰기 때문에 지금까지는 몰랐다.
- 포트를 바꿀 때 `AIRFLOW__API__PORT` 만 바꾸면 안 된다. 워커가 보는 `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` 을 같이 바꿔야 한다.
- `dags_are_paused_at_creation=True`(기본) 덕분에 스케줄러를 띄워도 02장의 `catchup=True` DAG 이 백필을 시작하지 않는다. 실습에서 unpause 할 DAG 만 골라서 한다.
- pool 이 넉넉해도 `max_active_tasks=1` 이면 하나씩 돈다. 반대로 DAG 제한이 넉넉해도 pool 이 1 이면 하나씩. **가장 작은 제한이 이긴다.**
- `priority_weight` 는 같은 pool 안에서만 의미 있다. 다른 pool 의 태스크와는 경쟁하지 않는다.
- 상태 관찰에 CLI 를 쓰면 호출마다 2~3초 걸린다. 테스트는 `settings.Session` 으로 `DagRun` 테이블을 직접 읽어 0.5초 간격으로 스냅샷을 모았다.
- 메타데이터 DB 가 SQLite 라 LocalExecutor 가 경고를 낸다. 실습은 되지만 운영은 Postgres.

## 오해 → 실제 (테스트로 확인)
- **오해**: scheduler 와 executor 만 있으면 태스크가 돈다 (2.x 처럼).
  **실제**: api-server(실행 API) 없이는 TI 가 시작조차 못 한다. (`stack` fixture 가 3개를 띄운다; 위 함정)
- **오해**: `priority_weight` 는 DAG 안 태스크의 실행 순서를 바꾸지 못한다 (의존성이 없으면 선언 순서).
  **실제**: 1 슬롯 pool 에서 선언 순서 low, high, mid 가 아니라 high(10), mid(5), low(1) 순으로 돌았다. (`test_priority_weight_decides_who_gets_the_single_slot_first`)
- **오해**: `max_active_runs=1` 에서 두 번째 trigger 는 거부된다.
  **실제**: 만들어지고 `queued` 상태로 기다렸다가 첫 run 이 끝나면 running 이 된다. (`test_max_active_runs_queues_the_second_run_until_the_first_ends`)
- **오해**: pool 은 UI 설정일 뿐 실제 실행 수는 parallelism 이 정한다.
  **실제**: parallelism 32 에서도 `learn_pool`(2) 의 4개 태스크는 2개씩 두 단계로 돌았고, default_pool 의 4개는 한 번에 돌았다. (`test_pool_slots_cap_concurrency_across_the_pool`)

## 스스로 답해볼 질문
1. 외부 API 가 "동시 5 요청" 제한이면 pool 과 `max_active_tis_per_dag` 중 무엇을 쓰나? DAG 이 여러 개일 때는?
2. 매일 새벽 백필 100 run 이 몰릴 때 `max_active_runs` 를 1 로 두면 무엇이 좋아지고 무엇이 느려지나?
3. `KubernetesExecutor` 에서 pool 은 여전히 의미가 있나? Pod 수 제한과 무엇이 다른가?

## 대응 테스트
- [tests/test_09_concurrency.py](../tests/test_09_concurrency.py) · DAG: [dags/09_concurrency.py](../dags/09_concurrency.py)

## 참고
- Architecture (3.x 구성 요소): https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html
- Executors: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/index.html
- Pools: https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html
- Priority weights: https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/priority-weight.html
- Concurrency 설정 (parallelism, max_active_tasks, max_active_runs): https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#concurrency-controls
- Execution API / Task SDK: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/taskflow.html
