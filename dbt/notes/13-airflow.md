# 13. 오케스트레이션: Airflow 에서 dbt 실행

**한 줄 요약**: dbt 는 스케줄러가 없다. Airflow 가 "언제" 를 맡고 dbt 가 "무엇을 어떤 순서로" 를 맡는데, 경계를 어디에 두느냐가 설계다. (A) **태스크 하나가 `dbt build`** 를 통째로 돌리면 단순하고 dbt 의 DAG/retry 를 그대로 쓰지만 Airflow 에서는 "dbt 가 실패했다" 만 보인다. (B) **astronomer-cosmos** 로 dbt 노드마다 Airflow 태스크를 만들면 모델 단위 재시도·lineage·알림이 되지만 태스크마다 dbt 프로세스가 뜬다. 코드와 테스트는 airflow 주제에 있다: [airflow/dags/14_dbt_pipeline.py](../../airflow/dags/14_dbt_pipeline.py), [airflow/tests/test_14_dbt_pipeline.py](../../airflow/tests/test_14_dbt_pipeline.py).

## 핵심 개념
- **(A) 한 태스크 = `dbt build`** (`dbt_single_task` DAG): `@task build()` 가 `dbtRunner().invoke(["build", "--select", ...])` 를 호출하고, `run_results.json` 을 **run_id 별로 복사해 보관**한 뒤 (명령마다 덮어쓰므로) 상태별 노드 목록을 XCom 으로 돌려준다. `report()` 가 그걸 읽어 실패 노드 이름과 함께 `AirflowFailException`. Airflow 의 재시도는 `dag_run.conf` 의 `retry: true` 로 `dbt retry` 를 호출해 **실패/skip 된 노드만** 다시 돈다 (hello 는 안 돈다. dbt 10장).
  - 장점: 설정 한 줄, dbt 의 threads/DAG 가 그대로. 단점: Airflow UI 에서는 태스크 1개의 성공/실패뿐. 어느 모델이 깨졌는지는 XCom/아티팩트를 봐야 한다. `build` 태스크 자체는 success 고 `report` 가 failed 인 구조로 두면 결과를 잃지 않는다.
- **(B) cosmos `DbtDag`**: `ProjectConfig(경로, env_vars=...)`, `ProfileConfig(profile_name, target_name, profiles_yml_filepath)`, `ExecutionConfig(dbt_executable_path, invocation_mode)`, `RenderConfig(select, load_method, dbt_deps, should_detach_multiple_parents_tests)`. 파싱 때 `dbt ls --output json` 을 돌려 노드를 읽고, seed 는 `raw_orders_seed`, 모델은 TaskGroup `orders` 안의 `orders.run` → `orders.test`, 하류 모델은 상류의 **test 뒤**에 온다 (`order_summary.run <- {orders.test, customers.test}`). dbt 의 ref 그래프가 Airflow 의존성으로 그대로 옮겨진다.
  - 부모가 둘인 테스트(orders↔customers relationships)는 `should_detach_multiple_parents_tests=True` 로 별도 태스크 `relationships_..._test` 가 되어 두 부모의 test 뒤에 돈다. 안 그러면 `orders.test` 가 customers 보다 먼저 돌 때 실패한다 (순서 비결정).
  - 태스크마다 dbt 호출이 하나다: 9개 태스크 → `main.run_log` 에 invocation_id 9개 (dbt 10장 on-run-end).
- **dbtRunner (in-process) vs CLI (subprocess)**: cosmos 의 `invocation_mode` 기본 AUTOMATIC 은 dbt-core 가 import 되면 같은 프로세스의 dbtRunner 를 쓴다. 태스크마다 프로젝트를 임시 디렉터리에 복사(symlink)했다 지우는데, in-process 상태(partial parse 캐시)가 **이미 지워진 임시 디렉터리의 seed 경로**를 들고 있어 간헐적으로 `IO Error: No files found ... /tmp/tmpXXXX/seeds/raw_orders.csv`. `InvocationMode.SUBPROCESS` + `ProjectConfig(partial_parse=False)` 로 격리했다. 운영에서는 어차피 워커 프로세스가 분리되지만, 한 워커가 여러 dbt 호출을 하면 같은 문제가 난다.
- **어느 쪽을 고르나**: 모델 수가 적고 실패 시 전체 재실행이 싸면 (A). 모델이 많고 특정 모델만 자주 깨지거나, 팀별 알림/SLA 가 모델 단위면 (B). 중간안으로 (A) 를 `tag:` 별로 몇 개의 태스크로 쪼개는 방법도 있다 (dbt 07장 selector).

## 실습 순서
```bash
cd airflow && uv sync && uv run pytest tests/test_14_dbt_pipeline.py -v
# UI 로 보기 (airflow/README.md 의 standalone 명령) → dbt_cosmos DAG 의 그래프
```

## 헷갈렸던 점 / 함정
- cosmos 설정은 서로 배타적인 조합이 많고 **파싱 단계에서** 터진다 (DagBag import error):
  - `ProjectConfig.env_vars` 와 `operator_args['env']` 는 둘 중 하나만. `RenderConfig.env_vars` 는 deprecated.
  - `LoadMode.DBT_LS` + LOCAL 이면 `RenderConfig.dbt_deps` 와 `operator_args['install_deps']` 값이 같아야 한다.
- cosmos 는 `dbt ls` 결과를 **Airflow Variable** (`cosmos_cache__<dag_id>`) 에 캐시한다. 메타데이터 DB 가 없는 환경(마이그레이션 전)에서 DAG 를 import 하면 `no such table: variable` 로 실패한다. 테스트는 conftest 가 `airflow db migrate` 를 먼저 한다.
- DAG 파일의 `dbt ls` 는 `dbt_packages` 가 있어야 한다 (dbt 06장). airflow 주제만 체크아웃해 돌리는 CI 를 위해 DAG 파일이 없으면 `dbt deps` 를 한 번 돈다. 배포라면 이미지 빌드에서.
- `dbt build` 의 run_results 에는 on-run-start/end **hook 노드**도 `success` 로 들어 있다 (dbt 10장). 집계에서 `operation.` 접두를 뺐다.
- `airflow.exceptions.AirflowFailException` 은 deprecated, `airflow.sdk.exceptions` 에서 import.
- DuckDB 파일을 Airflow 워커 여럿이 동시에 쓰면 lock 충돌이 난다. 실험은 `dag.test()`(순차) 라 괜찮았고, 실제로는 서버형 웨어하우스를 쓴다.

## 오해 → 실제 (테스트로 확인)
- **오해**: cosmos 는 모델마다 `dbt` CLI 서브프로세스를 띄운다.
  **실제**: dbt-core 가 import 되면 기본은 **같은 프로세스**의 dbtRunner. 임시 디렉터리/partial parse 와 얽혀 간헐 실패 → SUBPROCESS 로 명시. (`test_cosmos_runs_each_node_as_its_own_dbt_subprocess`)
- **오해**: cosmos 는 테스트를 모델 TaskGroup 안에만 둔다.
  **실제**: 부모가 둘인 테스트는 옵션으로 떼어낼 수 있고, 떼어내지 않으면 순서에 따라 실패한다. (`test_cosmos_renders_one_task_group_per_model_with_dbt_dependencies`)
- **오해**: 한 태스크 방식에서 Airflow 재시도는 모든 모델을 다시 돌린다.
  **실제**: `dbt retry` 를 쓰면 실패/skip 노드만. 단 직전 run_results 와 같은 target-path 가 필요하다. (`test_single_task_failure_is_coarse_but_dbt_retry_reruns_only_the_failed_part`)

## 스스로 답해볼 질문
1. 모델 50개짜리 프로젝트를 cosmos 로 올리면 DAG 파싱 때마다 `dbt ls` 가 돈다. 파싱 비용을 줄이려면? (`LoadMode.DBT_MANIFEST` + CI 가 만든 manifest.json)
2. 어댑터를 Spark 로 바꾸면 Airflow 쪽 코드는 얼마나 바뀌나? (14장)

## 대응 테스트
- [airflow/tests/test_14_dbt_pipeline.py](../../airflow/tests/test_14_dbt_pipeline.py) (airflow 주제의 venv 로 실행)

## 참고
- Programmatic invocations (dbtRunner): https://docs.getdbt.com/reference/programmatic-invocations
- astronomer-cosmos: https://astronomer.github.io/astronomer-cosmos/
- cosmos 설정 (ProjectConfig/RenderConfig/ExecutionConfig): https://astronomer.github.io/astronomer-cosmos/configuration/index.html
- cosmos 테스트 동작 (TestBehavior, detach): https://astronomer.github.io/astronomer-cosmos/configuration/testing-behavior.html
- dbt retry: https://docs.getdbt.com/reference/commands/retry
