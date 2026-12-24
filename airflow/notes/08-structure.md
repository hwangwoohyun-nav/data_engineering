# 08. DAG 구조화: TaskGroup / default_args / 의존성 헬퍼 / Params

**한 줄 요약**: 태스크가 많아지면 `@task_group` 으로 묶어 UI 와 task_id 에 계층을 주고, `default_args` 로 공통 설정을 한곳에 두고, `params` 로 실행 입력의 스키마를 선언해 잘못된 conf 를 실행 전에 거른다.

## 핵심 개념
- **@task_group**: 안의 태스크 task_id 에 `그룹.` 접두사가 붙는다 (`extract.fetch`). 중첩 가능 (`transform.enrich.lookup`). UI Graph 에서 접히는 단위. 그룹 함수의 **반환값** 이 다음 그룹/태스크의 입력이 되고, 그것이 그룹 경계를 넘는 의존성 edge 가 된다.
- **default_args**: DAG 의 모든 operator 생성자에 주입되는 기본 인자(`retries`, `retry_delay`, `owner`, `email` …). 태스크에서 같은 키를 주면 그 태스크만 덮어쓴다. DAG 인자(`schedule`, `catchup`)와는 다르다.
- **chain(a, [b, c], d)**: `a >> [b, c] >> d`. **cross_downstream([a, b], [c, d])**: 앞 리스트 모두 → 뒤 리스트 모두 (4 edge). `>>` 는 리스트↔리스트가 안 되므로 이럴 때 쓴다.
- **params / Param**: `Param(기본값, type=..., minimum=..., enum=...)` (JSON Schema). `dag_run.conf` 가 이 위에 덮이고, 태스크는 `context["params"]["n"]` 으로 검증된 값을 읽는다. UI 의 trigger 폼이 이 선언으로 만들어진다.
- **검증 시점**: conf 가 스키마에 어긋나면 `ParamValidationError` 로 DagRun 자체가 안 만들어진다. 태스크 하나도 돌지 않는다.
- **doc_md**: DAG/태스크 설명 마크다운. UI 의 DAG 상세에 보인다.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_08_structure.py -v

AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags uv run airflow standalone
# structured_etl → Graph 에서 extract / transform 그룹을 펼치고 접기, transform 안에 enrich
# Trigger 버튼 → n, label 입력 폼이 Param 선언대로 생성 (n 에 0 을 넣으면 폼에서 막힘)
```

## 헷갈렸던 점 / 함정
- `task_group` 함수는 **호출해야** 그룹이 만들어진다 (`extract()`). `@task` 와 같은 규칙.
- 그룹 안에서 `task_id` 는 그룹 접두사가 붙은 전체 id 다. `dag.get_task("fetch")` 는 없다. `ExternalTaskSensor` 의 `external_task_id` 도 `extract.fetch` 로 써야 한다.
- `default_args` 는 "operator 생성자 kwargs 기본값" 이다. `start_date` 를 여기에 넣는 옛 습관이 있는데, DAG 인자로 주는 게 맞다. 3.x 에서 `start_date` 는 DAG 수준.
- `params` 에 `Param` 없이 `{"n": 5}` 만 주면 타입 검증은 없고 기본값만 된다. 폼과 검증을 원하면 `Param`.
- `ParamValidationError` 는 `airflow.exceptions` 에 있다 (DAG 코드가 쓰는 `airflow.sdk.exceptions` 가 아니라 서버 쪽 예외). 03장의 `AirflowFailException` 과 다른 패키지.
- `chain` 에 리스트를 연달아 두 개 주면 길이가 같아야 하고 1:1 로 연결된다 (`[a, b], [c, d]` → a→c, b→d). 모두↔모두 는 `cross_downstream`.

## 오해 → 실제 (테스트로 확인)
- **오해**: TaskGroup 은 UI 에서 묶어 보이는 장식일 뿐 task_id 는 그대로다.
  **실제**: task_id 가 `extract.fetch` 처럼 바뀐다. 중첩하면 `transform.enrich.lookup`. (`test_task_group_prefixes_task_ids_and_nests`)
- **오해**: 그룹끼리 의존성을 주려면 `group1 >> group2` 를 따로 써야 한다.
  **실제**: 그룹 함수의 반환값을 다음 그룹 인자로 넘기면 edge 가 생긴다 (`extract.validate → transform.clean`). (`test_group_return_value_wires_the_edge_between_groups`)
- **오해**: 태스크에서 `retries=0` 을 주면 `default_args` 가 통째로 무시된다.
  **실제**: 그 키만 덮이고 `retry_delay` 는 상속된다. (`test_default_args_apply_to_every_task_unless_overridden`)
- **오해**: 잘못된 conf 는 그 값을 쓰는 태스크가 실행될 때 실패한다.
  **실제**: DagRun 생성 시점에 `ParamValidationError`. 태스크는 하나도 안 돈다. (`test_invalid_conf_is_rejected_before_any_task_runs`)

## 스스로 답해볼 질문
1. 같은 그룹 구조를 DAG 세 개에서 재사용하려면 `@task_group` 함수를 어디에 두고 어떻게 import 하나? (dags 폴더의 모듈 import 규칙)
2. `Param(type=["null", "string"])` 처럼 null 을 허용해야 하는 경우는 언제인가? 기본값 없는 필수 Param 은 어떻게 선언하나?
3. `default_args` 에 `on_failure_callback` 을 넣는 것과 DAG 의 `on_failure_callback` 은 무엇이 다른가?

## 대응 테스트
- [tests/test_08_structure.py](../tests/test_08_structure.py) · DAG: [dags/08_structure.py](../dags/08_structure.py)

## 참고
- TaskGroups: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#taskgroups
- @task_group (TaskFlow): https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html#task-groups
- default_args: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#default-arguments
- chain / cross_downstream: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#task-dependencies
- Params: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/params.html
