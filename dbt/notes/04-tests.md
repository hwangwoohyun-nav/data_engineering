# 04. 데이터 테스트: generic / singular / 심각도 / build 전파

**한 줄 요약**: dbt 의 데이터 테스트는 "**실패한 행을 돌려주는 SELECT**" 다. 행이 0개면 pass. yml 에 한 줄로 붙이는 generic 테스트(unique/not_null/accepted_values/relationships + 직접 만든 것)와, `tests/*.sql` 에 SELECT 를 통째로 쓰는 singular 테스트가 있고, `severity`/`warn_if`/`error_if` 가 실패를 warn 으로 둘지 error 로 둘지 정한다. `dbt build` 는 error 테스트가 실패하면 그 모델의 하류를 skip 한다.

## 핵심 개념
- **generic 테스트**: 모델 yml 의 `columns: - name: x  data_tests: [unique, not_null]`. 인자가 있는 테스트는 `relationships: arguments: {to: ref('customers'), field: customer_id}` 처럼 **`arguments:` 아래**에 쓴다 (1.12 부터 바로 쓰는 옛 표기는 deprecation 경고. 07장 `--warn-error` 에서 발견). 내장 4종 외에 `tests/generic/*.sql` 에 `{% test positive(model, column_name) %} select ... {% endtest %}` 로 정의하면 같은 방식으로 붙인다. 테스트 이름은 `<테스트>_<모델>_<열>` 로 자동 생성 (`positive_orders_amount`, `relationships_orders_customer_id__customer_id__ref_customers_`).
- **singular 테스트**: `tests/**/*.sql` 하나가 테스트 하나. 파일명이 이름. `{{ config(severity=...) }}` 를 쓸 수 있다. 특정 비즈니스 규칙("pending 주문이 남아 있으면 안 된다")용.
- **실행 SQL**: compiled 는 실패 행 SELECT (`unique` 는 `group by order_id having count(*) > 1`), run 은 그것을 감싸 `count(*) as failures` 를 센다. 결과의 `failures` 가 그 수.
- **심각도**: `severity: error|warn` (기본 error). `warn_if: ">0"`, `error_if: ">2"` 처럼 실패 행 수에 따른 임계값도 된다. warn 만 있으면 `dbt test` 는 `success=True`.
- **`dbt build`**: run + test + seed + snapshot 을 DAG 순서로 섞어 실행한다. 모델 → 그 모델의 테스트 → 하류 모델 순. 상류 모델의 error 테스트가 fail 이면 하류 모델과 그 테스트는 **skipped**. warn 이면 계속 간다. "테스트 통과한 데이터만 다음 단계로" 가 build 의 의미.
- **store_failures**: `config: store_failures: true` 면 실패 행을 `<schema>_dbt_test__audit.<테스트이름>` 테이블로 남긴다. 열은 테스트 SELECT 의 결과 그대로다 (accepted_values 는 `value_field, n_records`). 켠 테스트만 테이블이 생긴다.
- **selector**: `dbt test --select orders` 는 orders 에 붙은 테스트만, `--select orders,test_name:positive` 는 교집합 (07장).

## 실습 순서
```bash
uv run pytest tests/test_04_tests.py -v
cd project && uv run dbt build --select +order_summary --vars '{pending_severity: error}'   # order_summary 가 SKIP 되는 것 확인
cat target/compiled/learn_dbt/models/04_tests/_04_tests.yml/unique_orders_order_id.sql
```

## 헷갈렸던 점 / 함정
- store_failures 테이블의 열은 원래 모델 열이 아니라 **테스트 SQL 의 출력** 이다. `status` 를 기대했는데 `value_field` 였다.
- 커스텀 generic 테스트 파일은 `tests/generic/` 에 두되 `{% test %}` 블록이 있으면 singular 로 취급되지 않는다 (매크로처럼 파싱). `macros/` 에 둬도 된다.
- `dbt test` 결과의 모델 이름이 길다 (`relationships_orders_customer_id__customer_id__ref_customers_`). 파일명 길이 제한이 있는 어댑터에서는 해시로 바뀐다.
- 테스트는 **모델이 만들어진 뒤** 돈다. `dbt run` 만 하면 테스트는 안 돌고, `dbt test` 만 하면 모델을 안 만든다. 둘을 순서대로 섞는 게 `build`.
- 데이터 테스트는 데이터가 **들어온 뒤**에 잡는다. 로직 자체의 검증은 05장 unit test.

## 오해 → 실제 (테스트로 확인)
- **오해**: 테스트가 하나라도 실패하면 `dbt test` 는 실패한다.
  **실제**: warn 심각도면 `success=True`. error 가 있어야 실패. (`test_a_test_is_a_select_that_returns_failing_rows`)
- **오해**: `dbt build` 에서 테스트가 실패해도 모델들은 다 만들어지고 마지막에 실패를 알려준다.
  **실제**: 실패한 테스트의 하류 모델은 `skipped`. 상류 `orders` 는 success 로 남는다. (`test_build_skips_downstream_when_an_error_test_fails_but_not_on_warn`)
- **오해**: store_failures 테이블에는 실패한 원본 행(모델 열 그대로)이 들어간다.
  **실제**: 테스트 SELECT 의 결과가 들어간다 (`value_field, n_records`). (`test_store_failures_writes_the_failing_rows_to_an_audit_schema`)

## 스스로 답해볼 질문
1. `order_summary` 의 집계 로직이 맞는지 데이터 없이 확인하려면? (05장)
2. 바뀐 모델의 테스트만 CI 에서 돌리려면? (07장 `state:modified+`)

## 대응 테스트
- [tests/test_04_tests.py](../tests/test_04_tests.py)

## 참고
- Data tests: https://docs.getdbt.com/docs/build/data-tests
- 테스트 config (severity, warn_if, store_failures): https://docs.getdbt.com/reference/data-test-configs
- 커스텀 generic 테스트: https://docs.getdbt.com/best-practices/writing-custom-generic-tests
- dbt build: https://docs.getdbt.com/reference/commands/build
