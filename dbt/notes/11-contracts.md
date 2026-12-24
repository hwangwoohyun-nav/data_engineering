# 11. model contracts, constraints, versions, group/access

**한 줄 요약**: 하류가 믿고 쓰는 모델은 yml 에 **열 이름과 타입을 계약**으로 적고(`contract: enforced`), 모델 SQL 이 그것과 다르면 dbt 가 **DDL 을 보내기 전에** 실패시킨다. 계약을 바꿔야 할 땐 새 **버전**(`versions`)을 만들어 옛 버전을 `deprecation_date` 까지 같이 두고, `group`/`access` 로 "누가 ref 해도 되는 모델인지" 를 코드로 정한다.

## 핵심 개념
- **contract**: `config: contract: enforced: true` + `columns: - name, data_type`. run 때 compiled SQL 을 `select ... limit 0` 로 실행해 열 이름/타입을 yml 과 비교하고, 다르면 `error` (어느 열이 `DOUBLE` 인데 `VARCHAR` 로 바뀌었는지 메시지에 나온다). **기존 테이블은 그대로** 남는다. 계약이 있으면 DDL 도 바뀐다: `create table (order_id integer not null, ... primary key (order_id))` 로 빈 테이블을 만든 뒤 `insert into ... select`.
- **constraints**: 열별 `constraints: - type: not_null | primary_key | unique | check | foreign_key`. DDL 에 들어가고 **어댑터(웨어하우스)가** 강제한다. DuckDB 는 `not_null` 을 실제로 검사해 null 이 들어오면 insert 가 실패하고, 이때도 기존 테이블은 보존된다. 04장 데이터 테스트가 "만든 뒤 검사" 라면 constraint 는 "만들면서 거부".
- **versions**: 한 yml 모델에 `versions: - v: 1  - v: 2` 를 두고 파일은 `dim_customers_v1.sql`, `dim_customers_v2.sql`. v2 의 열은 `include: all, exclude: [country]` + 새 열로 **차이만** 적는다. relation 이름 기본은 `<name>_v<n>`. `ref('dim_customers')` 는 `latest_version` (v2), `ref('dim_customers', v=1)` 은 v1. manifest 의 unique_id 는 `model.learn_dbt.dim_customers.v1` 처럼 버전이 붙는다.
- **deprecation_date**: 옛 버전에 날짜를 적으면 그 날짜가 지난 뒤 그 버전을 ref 하는 모델에 경고(`DeprecatedReference`), 모델 자체엔 `DeprecatedModel`. `--warn-error-options '{"error": ["DeprecatedModel", "DeprecatedReference"]}'` 로 **그 경고만** 에러로 올린다 (`--warn-error` 전체보다 안전).
- **group / access**: `groups:` 에 이름과 owner 를 선언하고 모델에 `config: group: finance, access: private|protected|public`. `private` 은 같은 group 만 ref 가능, `protected`(기본) 는 같은 프로젝트 안이면 가능, `public` 은 다른 프로젝트(dbt Mesh)에서도. 위반은 **parse 단계** 에러라 어떤 명령도 못 돈다.
- 셋의 관계: contract 가 "무엇을 약속하나", version 이 "약속을 어떻게 바꾸나", access 가 "누구에게 약속하나".

## 실습 순서
```bash
uv run pytest tests/test_11_contracts.py -v
cd project && uv run dbt run --select contracted_orders --vars '{break_contract: true}'    # 계약 위반 메시지
cat target/run/learn_dbt/models/11_contracts/contracted_orders.sql                        # 열 정의가 있는 DDL + insert
uv run dbt ls --select consumer_v1 --warn-error-options '{"error": ["DeprecatedReference"]}'
uv run dbt parse --vars '{enable_bad_consumer: true}'                                     # private 접근 에러
```

## 헷갈렸던 점 / 함정
- 계약 모델의 DDL 은 `create table as select` 가 아니다. 열 정의 + insert 두 단계라 run SQL 파일이 길어진다.
- `primary_key` 는 DDL 에 들어가지만 어댑터마다 **강제 여부가 다르다** (Snowflake/BigQuery 는 메타데이터뿐). `not_null` 만 DuckDB 에서 강제됨을 확인했다. 어댑터 문서의 "constraint support" 표를 본다.
- 버전 모델을 `--select dim_customers` 로 고르면 **모든 버전**이 걸린다. 특정 버전은 `dim_customers.v1`.
- `access: private` 위반 모델은 `enabled: false` 여도 파일이 있으면... → disabled 노드는 그래프에서 빠져 검사되지 않는다. 그래서 이 장은 var 로 켜서 실험했다.
- group 의 `owner` 는 `name` 또는 `email` 중 하나는 있어야 한다.

## 오해 → 실제 (테스트로 확인)
실행 전 예측(DDL 전 실패, latest/pinned ref, private 의 parse 에러)이 맞았다. 추가로 확인한 것:
- **오해**: 계약 위반이든 constraint 위반이든 모델 테이블이 지워지거나 비게 된다.
  **실제**: 둘 다 기존 테이블이 그대로 남는다 (타입 DOUBLE, 5행). (`test_contract_mismatch_fails_before_any_ddl`, `test_not_null_constraint_is_enforced_by_the_warehouse`)
- **오해**: deprecated 버전을 ref 하면 `dbt ls` 도 실패한다.
  **실제**: 기본은 경고일 뿐 성공. 지정한 경고만 `--warn-error-options` 로 에러화. (`test_referencing_a_deprecated_version_warns_and_can_be_made_an_error`)

## 스스로 답해볼 질문
1. 계약에 적은 `description` 과 owner 를 사람이 보려면? (12장 docs)
2. v1 을 지우는 시점에 하류가 아직 `v=1` 을 쓰고 있으면 어떻게 알 수 있나? (07장 `dbt ls --select dim_customers.v1+`)

## 대응 테스트
- [tests/test_11_contracts.py](../tests/test_11_contracts.py)

## 참고
- Model contracts: https://docs.getdbt.com/docs/mesh/govern/model-contracts
- constraints: https://docs.getdbt.com/reference/resource-properties/constraints
- Model versions: https://docs.getdbt.com/docs/mesh/govern/model-versions
- Model access / groups: https://docs.getdbt.com/docs/mesh/govern/model-access
- warn_error_options: https://docs.getdbt.com/reference/global-configs/warnings
