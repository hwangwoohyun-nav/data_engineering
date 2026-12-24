# 05. 단위 테스트 (unit tests)

**한 줄 요약**: unit test 는 모델의 **입력을 mock 한 행으로 바꿔치기**해서 모델 SQL 만 실행하고 `expect` 와 비교한다. 데이터 테스트(04장)가 "실제 데이터가 규칙을 지키나" 라면 unit test 는 "내 SQL 로직이 맞나" 다. 단, dbt-core 는 입력의 열 타입을 실제 relation 에서 가져오기 때문에 **상류 relation 이 DB 에 있어야** 한다.

## 핵심 개념
- **선언**: 모델 yml 의 `unit_tests:` 에 `model`, `given`(입력별 행), `expect`(기대 행). 행은 dict 목록(기본) 또는 `format: csv` 문자열, `format: sql`. 안 준 열은 null 로 채워진다.
- **실행 원리**: compiled SQL 을 보면 `ref('orders')` 자리가 `__dbt__cte__orders as (select try_cast(1 as INTEGER) as "order_id", ... union all ...)` 로 바뀌어 있다. 실제 relation 의 열 타입으로 `try_cast` 한다. 결과와 expect 를 비교해 다르면 fail, 틀린 셀만 diff 로 보여준다 (`silver→gold`).
- **incremental 모델**: `overrides: macros: is_incremental: true` 로 증분 분기를 강제하고, `given` 에 `input: this` 로 "지금 테이블에 있는 행" 을 mock 한다. `this` 입력을 쓰면 그 모델 자신의 relation 도 DB 에 있어야 한다 (빈 테이블이면 충분).
- **실행**: `dbt test --select test_type:unit`, 또는 `dbt build`. build 에서는 unit test 가 **모델을 만들기 전에** 돌고, 실패하면 모델은 `skipped` 다. 데이터 테스트(모델 뒤)와 순서가 반대다. 같은 모델에 unit test 가 여럿이면 하나가 실패한 뒤의 나머지는 `skipped` 이고, 그 **순서는 비결정적**이다 (세 번 돌려 두 번은 pass, 한 번은 skipped).
- **enabled 로 끄기**: `config: enabled: "{{ var('x', false) }}"`. 이 장은 일부러 틀린 unit test 를 var 로만 켠다.
- 언제 쓰나: case/when 경계값, 날짜 계산, 정규식, 조인 조건 같은 **로직** 검증. 데이터 품질은 데이터 테스트, 로직 회귀는 unit test.

## 실습 순서
```bash
uv run pytest tests/test_05_unit_tests.py -v
cd project && uv run dbt run --select orders events_inc_merge && uv run dbt test --select test_type:unit
uv run dbt build --select customer_tier --vars '{enable_failing_unit_test: true}'   # diff 출력 확인
cat "target/compiled/learn_dbt/models/05_unit_tests/_05_unit_tests.yml/models/05_unit_tests/tier_boundaries_and_refunds_are_excluded.sql"
```

## 헷갈렸던 점 / 함정
- "데이터 없이 돈다" 는 **행**이 필요 없다는 뜻이지 relation 이 필요 없다는 뜻이 아니다. `ref('orders')` 가 DB 에 없으면 `Not able to get columns ... because the relation doesn't exist`. CI 에서는 `dbt run --empty` 나 `--defer --state` 로 상류 스키마만 준비한다 (07장).
- 테스트 대상 모델 자신(`customer_tier`)은 없어도 된다. 만들지도 않는다. `this` 입력을 쓸 때만 자신도 필요하다.
- compiled 경로가 `target/compiled/learn_dbt/models/05_unit_tests/_05_unit_tests.yml/models/05_unit_tests/<unit test 이름>.sql` 로 yml 파일 아래 다시 `models/<폴더>` 가 붙는다.
- fail 메시지에 터미널 색 ANSI 코드가 들어 있다. 프로그램에서 읽을 때는 벗겨야 한다.
- `format: csv` 의 값은 전부 문자열로 파싱되지만 relation 타입으로 cast 되므로 결과는 같다.

## 오해 → 실제 (테스트로 확인)
- **오해**: unit test 는 입력을 mock 하니 DB 에 아무것도 없어도 돈다.
  **실제**: 입력 relation(`orders`)이 없으면 error. 열 타입을 거기서 가져온다. (`test_unit_test_needs_the_input_relations_to_exist_even_though_rows_are_mocked`)
- **오해**: `this` 를 mock 하면 모델 자신은 없어도 된다.
  **실제**: `this` 의 열 타입도 실제 relation 에서 가져오므로 `events_inc_merge` 가 있어야 한다. (`test_this_input_needs_the_model_itself_to_exist`)
- **오해**: build 에서 unit test 는 다른 테스트처럼 모델 뒤에 돈다.
  **실제**: 모델 앞에 돌고, 실패하면 모델이 skipped. (`test_failing_unit_test_shows_a_diff_and_build_skips_the_model`)
- **오해**: 한 모델의 unit test 들은 서로 독립이라 하나가 실패해도 나머지는 돈다.
  **실제**: 실패 뒤에 오는 같은 모델의 unit test 는 skipped. 순서가 매번 달라 전체 스위트에서만 드러났다. (`test_failing_unit_test_shows_a_diff_and_build_skips_the_model`)

## 스스로 답해볼 질문
1. 똑같은 "paid 만 집계" 규칙이 여러 모델에 흩어져 있다면 한 곳에 모을 방법은? (06장 macro)
2. CI 에서 상류 relation 을 만들지 않고 unit test 만 돌리려면? (07장 `--empty`, `--defer`)

## 대응 테스트
- [tests/test_05_unit_tests.py](../tests/test_05_unit_tests.py)

## 참고
- Unit tests: https://docs.getdbt.com/docs/build/unit-tests
- unit test 속성 (given/expect/overrides): https://docs.getdbt.com/reference/resource-properties/unit-tests
- incremental 모델 unit test: https://docs.getdbt.com/docs/build/unit-tests#unit-testing-incremental-models
