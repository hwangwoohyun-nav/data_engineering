# 06. 동적 태스크 매핑 (expand / partial / expand_kwargs)

**한 줄 요약**: `task.expand(인자=리스트)` 는 실행 시점에 리스트 길이만큼 TaskInstance(`map_index 0..n-1`)를 만든다. 파일 N 개, 파티션 N 개처럼 "몇 개인지 돌려 봐야 아는" 작업을 DAG 파일을 안 고치고 처리한다.

## 핵심 개념
- **expand(k=iterable)**: 원소마다 인스턴스 하나. iterable 은 리터럴 리스트도, upstream 태스크의 XCom 도 된다 (그래서 "동적").
- **partial(k=값)**: 모든 인스턴스에 같은 값. `op.partial(prefix=...).expand(name=...)`.
- **expand_kwargs([{...}, {...}])**: 인자 묶음(dict) 단위로 펼친다. 인스턴스마다 여러 인자가 함께 달라질 때.
- **fan-in**: 매핑된 태스크의 출력을 일반 태스크 인자로 넘기면 리스트(lazy XCom sequence)로 들어온다. `sum(sizes)`.
- **map_index**: 매핑 인스턴스는 0..n-1, 매핑 안 된 태스크는 -1. `map_index_template="{{ task.op_kwargs['name'] }}"` 로 UI/DB 에 번호 대신 이름(`rendered_map_index`)을 보인다.
- **빈 리스트**: 인스턴스 0개. 자리표시 TI 하나(`map_index -1`)가 `skipped` 가 되고 기본 규칙 downstream 도 skipped. DagRun 은 success.
- **일부 실패**: 인스턴스는 독립적으로 돈다. 하나 실패해도 나머지는 success, 기본 규칙 fan-in 은 `upstream_failed`. `trigger_rule="all_done"` fan-in 은 돌고, 실패한 인스턴스의 값은 `None` 으로 온다.
- **연쇄 매핑**: `b.expand(x=a.expand(...))` 처럼 매핑된 출력 위에 다시 expand 하면 길이가 그대로 따라간다.
- 한도: `[core] max_map_length`(기본 1024). 그 이상은 배치로 묶어야 한다.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_06_mapping.py -v

AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags uv run airflow standalone
# fan_out_fan_in 을 conf {"files": ["a","b","c","d","e"]} 로 trigger → Graph 에서 size_of 가 [5] 로 표시, 클릭하면 인스턴스 목록
# conf {"files": []} → size_of, total 이 skipped / {"fail_on": "b"} → 하나만 빨강
```

## 헷갈렸던 점 / 함정
- `expand()` 에는 **키워드 인자만** 된다 (`expand("a")` 불가). TaskFlow 함수의 매개변수 이름으로 넘긴다.
- upstream XCom 을 expand 에 넘길 때 그 값은 리스트/딕셔너리여야 한다. 문자열을 돌려주면 글자 단위로 펼쳐지거나 에러가 난다.
- 빈 리스트일 때 fan-in 이 skipped 되는 것은 03장의 Skip 전파와 같은 규칙이다. "0건이어도 보고서는 만들어야" 하면 `all_done` 또는 `none_failed`.
- `all_done` fan-in 에서 실패한 인스턴스의 값은 `None`. 거르지 않으면 `sum()` 이 `TypeError` 로 죽는다.
- `rendered_map_index` 는 `map_index_template` 을 안 주면 그냥 번호 문자열("0", "1")이다.
- 매핑 인스턴스 수백 개를 한 워커에서 돌리면 느리다. 병렬성은 `max_active_tis_per_dag` 와 풀(pool)로 조절한다 (dag.test 는 순차).

## 오해 → 실제 (테스트로 확인)
- **오해**: 태스크 개수는 DAG 파일에 쓴 만큼 고정이다.
  **실제**: 같은 DAG 파일이 conf 에 따라 3개, 1개, 0개 인스턴스를 만들었다. (`test_expand_creates_one_task_instance_per_element_at_runtime`, `test_mapping_length_follows_runtime_data`)
- **오해**: 매핑 인스턴스 하나가 실패하면 나머지도 중단된다.
  **실제**: 나머지는 끝까지 돌아 success. 실패 영향은 fan-in 의 trigger_rule 이 정한다. (`test_one_failed_instance_does_not_stop_the_others`)
- **오해**: 빈 리스트면 에러가 난다.
  **실제**: 매핑 태스크와 downstream 이 skipped, DagRun 은 success. `all_done` fan-in 은 0 을 돌려준다. (`test_empty_list_skips_the_mapped_task_and_its_downstream`)
- **오해**: 매핑된 출력을 다시 expand 하려면 중간에 리스트로 모아야 한다.
  **실제**: `add_one.expand(value=multiply.expand_kwargs(...))` 가 바로 된다. (`test_expand_kwargs_and_mapping_over_mapped_output`)

## 스스로 답해볼 질문
1. 파일 10,000 개를 처리해야 한다면 `expand` 를 그대로 쓸 수 있나? `max_map_length` 와 배치 묶기는 어떻게 하나?
2. 매핑 인스턴스 중 하나만 재실행하려면 UI 에서 무엇을 clear 하나? 전체 clear 와 무엇이 다른가?
3. `expand` 로 펼친 태스크들이 같은 DB 에 동시에 쓰면 어떤 문제가 생기고 pool 로 어떻게 막나?

## 대응 테스트
- [tests/test_06_mapping.py](../tests/test_06_mapping.py) · DAG: [dags/06_mapping.py](../dags/06_mapping.py)

## 참고
- Dynamic Task Mapping: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html
- map_index_template: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html#named-mapping
- expand_kwargs: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html#mapping-over-multiple-parameters
- Trigger rules (fan-in): https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#trigger-rules
