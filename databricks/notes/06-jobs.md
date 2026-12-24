# 06. Jobs 와 워크플로 정의: 태스크 종류·의존성·실행 수명주기, 그리고 bundle 이 만드는 API JSON

**한 줄 요약**: 잡(Job) 은 `tasks[]` 의 DAG 다 — 태스크마다 종류(notebook/spark_python/sql/pipeline/condition/for_each…) 와 `depends_on`(조건 태스크는 `outcome` 까지) 을 두고, 클러스터는 `job_clusters` 공유 또는 서버리스 `environments` 로 붙인다. SDK 의 dataclass 가 곧 API JSON 이고, `run_now` 는 `Wait` 를 돌려주며 `result_state=FAILED` 는 예외가 아니다. bundle 의 `resources.jobs` 는 같은 JSON 으로 바뀌고, 다른 리소스 참조(`${resources.pipelines.x.id}`) 는 deploy 때 실제 id 로 치환된다.

## 핵심 개념
- **모델 = JSON**: `jobs.JobSettings(name, tasks, job_clusters, parameters, schedule|trigger|continuous, max_concurrent_runs, email_notifications, run_as, environments…)`. `as_dict()` 는 None 필드를 빼고 enum 을 문자열로 바꾼다(`ConditionTaskOp.GREATER_THAN` → `"GREATER_THAN"`). `from_dict(as_dict())` 는 **dict 로는 같지만 dataclass 로는 다르다** — 리스트 필드가 None 대신 `[]` 로 채워진다. 비교는 `as_dict()` 끼리.
- **태스크 종류**: `notebook_task`(`base_parameters`, `{{job.parameters.day}}` 치환), `spark_python_task`(`python_file`, `parameters`), `sql_task`(`warehouse_id` + `query`/`file`), `pipeline_task`(`pipeline_id`, `full_refresh`), `condition_task`(`op/left/right`, 뒤 태스크가 `depends_on: [{task_key, outcome: "true"}]` 로 분기), `for_each_task`(`inputs` JSON 배열, `concurrency`, 안쪽 `task` 에서 `{{input}}`), `run_job_task`. 태스크 값 전달은 `{{tasks.<key>.values.<name>}}`.
- **재시도/타임아웃**: 태스크 단위 `max_retries`, `min_retry_interval_millis`, `retry_on_timeout`, `timeout_seconds`; 잡 단위 `timeout_seconds`, `max_concurrent_runs`, `queue`.
- **컴퓨트**: `job_clusters[{job_cluster_key, new_cluster}]` 를 여러 태스크가 `job_cluster_key` 로 공유, 또는 `environments[{environment_key, spec:{client, dependencies}}]` + 태스크의 `environment_key`(서버리스).
- **실행 수명주기**: `w.jobs.run_now(job_id, job_parameters={…})` → `POST /api/2.2/jobs/run-now` 한 번, `Wait(run_id)` 반환(폴링 0회). `.result()`/`run_now_and_wait()` 가 `runs/get` 을 폴링해 `life_cycle_state` 가 `TERMINATED`/`SKIPPED` 가 되면 `Run` 을 돌려준다. **`result_state == FAILED` 여도 예외가 아니다** — 직접 검사한다. `INTERNAL_ERROR` 만 `OperationFailed`. 일회성 실행은 `jobs.submit(run_name, tasks=[SubmitTask…])`(잡을 만들지 않음, `POST runs/submit`). 노트북의 `dbutils.notebook.exit("42")` 값은 `get_run_output(task_run_id).notebook_output.result`.
- **bundle → API**: `validate -o json` 의 `resources.jobs.etl` 이 그대로 `jobs/create` 본문. dev 모드는 `schedule` 뿐 아니라 `trigger.file_arrival` 도 `pause_status: PAUSED` 로 만들고 파이프라인 이름에도 `[dev me]` 를 붙인다(`development: true`). prod 의 `run_as: {service_principal_name}` 은 잡에 그대로 들어가며, 그 주체가 `permissions` 에 없으면 경고.
- **리소스 참조**: `pipeline_id: ${resources.pipelines.silver.id}` 는 validate 에선 문자열 그대로, deploy 가 **파이프라인을 먼저 만들고**(`POST /api/2.0/pipelines` → `pipe-123`) 잡 생성 본문에 치환한다. 리소스 그래프 순서를 CLI 가 정한다.

## 헷갈렸던 점 / 함정
- `jobs.create(name=…, tasks=…)` 는 **넘긴 인자만** 보낸다. `JobSettings` 를 통째로 넘기는 인자가 없으므로 필드를 빠뜨리기 쉽다(`max_concurrent_runs` 등). `w.jobs.reset(job_id, new_settings=JobSettings)` 는 통째로 받는다.
- `repair_run` 은 mock 에서 요청이 보이지 않아(지연 `Wait`) 테스트에서 뺐다.
- `for_each_task` 안쪽 태스크의 `task_key` 는 바깥과 달라야 한다.

## 오해 → 실제
- **오해**: `run_now_and_wait()` 는 잡이 실패하면 예외를 던진다.
  **실제**: `TERMINATED` + `result_state=FAILED` 는 정상 반환. `INTERNAL_ERROR` 같은 수명주기 실패만 `OperationFailed`. (`test_run_now_returns_a_wait_and_a_failed_result_state_does_not_raise`)
- **오해**: `from_dict(as_dict(x)) == x`.
  **실제**: dataclass 비교는 False(리스트 필드 `[]`), `as_dict` 비교는 True. (`test_job_settings_serialize_to_the_api_json_and_dict_roundtrip_is_exact_but_dataclass_is_not`)

## 스스로 답해볼 질문
1. 같은 DAG 를 Airflow 로 짠다면 `condition_task` 와 `for_each_task` 는 무엇에 대응하나? (BranchOperator, dynamic task mapping) 잡 안 DAG 와 Airflow DAG 를 언제 나눠 쓰나?
2. `max_retries` 는 태스크를 다시 돌리지만 `repair_run` 은 사람이 고른 태스크만 다시 돌린다. 둘의 상태(idempotency) 요구가 어떻게 다른가?
3. 서버리스 `environments` 에선 `node_type_id` 가 없다. 비용/성능을 무엇으로 조정하나? (`performance_target`)

## 대응 테스트
- [tests/test_06_jobs.py](../tests/test_06_jobs.py)

## 참고
- Jobs API (create/run-now/runs): https://docs.databricks.com/api/workspace/jobs
- 잡 태스크 종류와 조건/for each: https://docs.databricks.com/aws/en/jobs/
- 태스크 값과 동적 값 참조(`{{job.parameters}}`, `{{tasks.x.values}}`): https://docs.databricks.com/aws/en/jobs/dynamic-value-references
- bundle 의 jobs 리소스: https://docs.databricks.com/aws/en/dev-tools/bundles/resources#jobs
- 서버리스 환경(`environments`): https://docs.databricks.com/aws/en/compute/serverless/dependencies
