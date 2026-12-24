# 03. 실패 처리: retries, 콜백, trigger_rule, Skip, 분기

**한 줄 요약**: 태스크 실패는 예외가 아니라 설계 대상이다. `retries` 로 다시 돌리고, 콜백으로 알리고, `trigger_rule` 로 "앞이 실패/스킵돼도 돌 것" 을 정하고, `AirflowSkipException`/`@task.branch` 로 안 할 일을 건너뛴다.

## 핵심 개념
- **retries / retry_delay**: 예외가 나면 `retries` 번까지 `retry_delay` 뒤에 다시 실행. `try_number` 는 1 부터, `max_tries == retries`. 결국 성공하면 태스크는 `success` 고 DagRun 도 `success`.
- **콜백**: `on_retry_callback`(재시도 직전, 실패마다), `on_failure_callback`(최종 실패), `on_success_callback`(성공). `context["exception"]`, `context["ti"].try_number` 로 무엇이 왜 실패했는지 알 수 있다. Slack/메일 알림은 여기에 건다.
- **trigger_rule** (downstream 이 "언제 돌지" 를 upstream 상태 집합으로 정의)
  - `all_success`(기본): upstream 전부 success. 하나라도 failed 면 `upstream_failed`, 하나라도 skipped 면 `skipped` 로 **전파** (실행 자체가 없다, `try_number == 0`).
  - `all_done`: 상태 무관, 끝나기만 하면. 정리(cleanup) 용.
  - `one_failed`: 하나라도 failed 면. 알림 용.
  - `none_failed`: failed/upstream_failed 만 없으면 (skipped 는 OK).
  - `none_failed_min_one_success`: 위 + 최소 하나는 success. **분기 합류(join)의 정석**.
- **AirflowSkipException**: 태스크가 스스로 `skipped` 가 된다. 실패가 아니라 DagRun 은 success. 기본 규칙의 downstream 은 같이 skipped.
- **@task.branch**: 실행할 `task_id`(들)를 반환. 나머지 직접 downstream 은 skipped. 합류 태스크는 `none_failed_min_one_success` 로.
- **AirflowFailException**: `retries` 가 남아 있어도 즉시 `failed`. 재시도해도 소용없는 실패(설정 오류 등)에 쓴다.
- **execution_timeout**: 초과하면 `AirflowTaskTimeout` 으로 failed. (retries 가 있으면 재시도한다.)
- **DagRun 상태**: 태스크 하나라도 failed/upstream_failed 면 `failed`. skipped 만 있으면 `success`.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_03_failures.py -v          # 각 DAG 의 상태표를 테스트가 보여 준다

# UI 에서 색으로 보기
AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags uv run airflow standalone
# trigger_rules / skip_and_branch 를 trigger (Run with config: {"state_dir": "/tmp/x"}) → Graph 에서
# 빨강(failed), 주황(upstream_failed), 분홍(skipped), 초록(success) 확인
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) 예외는 `airflow.sdk.exceptions` 에서 import 한다.** 2.x 습관대로 `airflow.exceptions` 에서 가져왔더니 `UserWarning: ... is deprecated ... Use airflow.sdk.exceptions.AirflowSkipException instead` 가 DAG 파싱마다 떴다. 테스트 경고 수가 2 → 38 로 늘어난 것으로 알아챘다. DAG 코드가 쓰는 것(DAG, task, 컨텍스트, 예외)은 전부 `airflow.sdk` 아래에 있다고 생각하면 된다.
- 태스크가 파일 같은 바깥 상태를 남기게 하려면 경로를 `dag_run.conf` 로 넘기는 게 깔끔하다 (`dag.test(run_conf={...})`, UI 의 "Run with config"). 테스트는 `tmp_path` 를 넘긴다.
- `on_retry_callback` 은 "재시도할 실패" 마다 불리고 마지막 실패에는 `on_failure_callback` 이 불린다. 둘 다 걸면 실패 알림이 시도 횟수만큼 가지 않는다.
- `upstream_failed` 와 전파된 `skipped` 는 `try_number == 0` 이다. 로그가 없는 게 정상이고, 실행 안 된 이유는 upstream 을 봐야 한다.
- `dag.test()` 는 `retry_delay` 를 실제로 기다린다 (1초 × 2 = 테스트 5초). 긴 delay 를 DAG 에 두면 테스트도 느려진다.
- 분기 뒤 join 에 기본 규칙을 두면 조용히 skipped 된다. 에러가 안 나서 알아채기 어렵다.
- **(2026-12-24) 서로 의존이 없는 가지들의 실행 순서는 정해져 있지 않다.** skip 체인과 branch 체인을 한 DAG 에 뒀더니 실행마다 `order.log` 순서가 달랐다. 순서를 보장하려면 의존성을 걸어야 하고, 테스트는 같은 가지 안의 순서만 단언한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `retries=2` 면 2번 실행된다.
  **실제**: 최초 1 + 재시도 2 = 최대 3번. `try_number == 3`, `max_tries == 2`. (`test_retries_rerun_the_task_until_it_succeeds_and_fire_callbacks`)
- **오해**: upstream 이 실패하면 downstream 전부 멈춘다.
  **실제**: 실패한 가지만 `upstream_failed` 고, 무관한 가지(`after_ok_only`)와 `all_done`/`one_failed` 태스크는 그대로 돈다. (`test_trigger_rules_decide_what_runs_after_a_failure`)
- **오해**: Skip 은 실패의 일종이라 DagRun 이 failed 가 된다.
  **실제**: DagRun 은 success. 다만 기본 규칙 downstream 은 실행 없이 skipped 로 전파된다. (`test_skip_propagates_through_default_rule_but_not_none_failed`)
- **오해**: 분기 합류 태스크는 그냥 두면 선택된 경로 뒤에 돈다.
  **실제**: 기본 규칙이면 skipped 된 다른 경로 때문에 같이 skipped. `none_failed_min_one_success` 가 필요하다. (`test_branch_skips_the_other_path_and_join_needs_the_right_rule`)
- **오해**: 어떤 예외든 `retries` 만큼 재시도된다.
  **실제**: `AirflowFailException` 은 retries 가 남아도 1번 만에 failed. (`test_fail_exception_skips_retries_and_timeout_fails_the_task`)

## 스스로 답해볼 질문
1. DB 연결 끊김과 입력 파일 형식 오류, 각각 `retries` 로 다뤄야 하나 `AirflowFailException` 으로 다뤄야 하나?
2. `all_done` 정리 태스크 뒤에 또 태스크가 있으면 그 태스크의 기본 규칙은 어떻게 평가되나? (cleanup 이 success 라면?)
3. `@task.branch` 가 빈 리스트를 반환하면 무슨 일이 일어나나?

## 대응 테스트
- [tests/test_03_failures.py](../tests/test_03_failures.py) · DAG: [dags/03_failures.py](../dags/03_failures.py)

## 참고
- Trigger rules: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#trigger-rules
- Branching: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#branching
- Callbacks: https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/logging-monitoring/callbacks.html
- Task 상태/재시도 (BaseOperator 인자): https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html
- 예외 (airflow.sdk.exceptions): https://airflow.apache.org/docs/task-sdk/stable/api.html
