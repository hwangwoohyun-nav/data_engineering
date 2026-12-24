# 11. dbt-snowflake 연계

**한 줄 요약**: dbt-snowflake 는 커넥터 위에서 돌므로 `profiles.yml` 에 `host/port/protocol` 을 주면 fakesnow 서버에서도 `run/test` 가 된다. 어댑터의 Snowflake 전용 선택: `table` 은 기본 **transient**, incremental `merge` 전략은 임시 테이블 + `MERGE` 를 **트랜잭션** 으로, `cluster_by` 는 `ALTER TABLE ... CLUSTER BY`. PK 가 강제되지 않으니 유일성은 `unique` 테스트로 지킨다.

## 핵심 개념
- **profile** (`type: snowflake`): `account/user/password|private_key_path|authenticator`, `database/schema/warehouse/role`, `threads`. 테스트는 `host`/`port`/`protocol: http` 로 엔드포인트를 바꿔 fakesnow 에 붙였다 (커넥터의 같은 인자, 00장). 프로젝트는 `snowflake/dbt_project/` (source `raw.orders` = `LEARN_11.PUBLIC.ORDERS`).
- **materialization 이 내는 SQL** (`target/run/...` 에서 확인):
  - `view` → `create or replace view`.
  - `table` → `create or replace transient table ... as (select ...)`. **transient 가 기본** (Fail-safe 비용 절감; 매번 다시 만드니 Time Travel 이 덜 중요). `{{ config(transient=false) }}` 면 permanent.
  - `cluster_by=['cust']` → CTAS 뒤 `alter table ... cluster by (cust)`.
  - `incremental` + `incremental_strategy='merge'` + `unique_key='id'`: 첫 실행은 `create transient table ... as` (OR REPLACE 아님 — 있으면 안 만든다), 이후는 `create temporary table inc_orders__dbt_tmp as (select ... where updated_at > (select max(updated_at) from {{ this }}))` → `begin; merge into ... using ...__dbt_tmp on (id = id) when matched then update set ... when not matched then insert ...; commit;`. `is_incremental()` 분기는 컴파일된 SELECT(`target/compiled`) 에 들어간다. `--full-refresh` 는 다시 `create or replace transient table`.
- **dbt test**: `unique`/`not_null` 은 `select ... group by id having count(*) > 1` 류의 SELECT 라, 07장처럼 PK 가 있어도 중복이 들어가는 Snowflake 에선 이게 유일한 유일성 검증이다. 실패하면 `status = fail`, `failures = 행 수`, 러너 `success = False`.
- dbt 주제(`dbt/`)의 개념(ref/source/materialization/테스트)은 그대로이고 어댑터가 바꾸는 건 DDL 의 모양뿐이다.

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_11_dbt.py -v
# 수동: fakesnow 서버를 띄우고 profiles.yml 의 host/port 를 맞춘 뒤
uv run fakesnow -s -p 64616 &
cat > /tmp/profiles.yml <<'T'
learn_snowflake:
  target: dev
  outputs:
    dev: {type: snowflake, account: fakesnow, host: 127.0.0.1, port: 64616, protocol: http, user: fake, password: snow, database: LEARN_11, schema: PUBLIC, warehouse: WH, threads: 1}
T
uv run python -c "
import snowflake.connector; c = snowflake.connector.connect(user='fake', password='snow', account='fakesnow', host='127.0.0.1', port=64616, protocol='http', database='LEARN_11', schema='PUBLIC')
c.cursor().execute(\"create table orders as select * from values (1,'ann',10,'2024-01-01'::timestamp) as t(id, cust, amt, updated_at)\")"
cd dbt_project && uv run dbt run --profiles-dir /tmp && uv run dbt test --profiles-dir /tmp && grep -il "transient" target/run/learn_snowflake/models/marts/*.sql
```

## 헷갈렸던 점 / 함정
- incremental 의 첫 실행과 `--full-refresh` 는 다르다: 첫 실행은 `CREATE`(없을 때만), full refresh 는 `CREATE OR REPLACE`. 테이블이 이미 있는데 스키마가 바뀌면 `on_schema_change` 설정이 없으면 새 열이 무시된다.
- `merge` 의 `when matched then update set` 은 **모든 열** 을 덮어쓴다 (`merge_update_columns`/`merge_exclude_columns` 로 제한). 소스에 같은 `id` 가 두 번 있으면 Snowflake MERGE 가 nondeterministic 에러를 낸다 (08장).
- transient 기본값은 "dbt 가 다시 만들 수 있다" 는 가정이다. 되돌릴 수 없는 원천 데이터를 dbt 모델에 두면 안 된다.
- `information_schema.tables` 에 뷰가 안 보이면 (fakesnow) `SHOW VIEWS`/`information_schema.views` 를 본다.
- fakesnow 기준: `warehouse` 는 무시되고, `query_tag` 같은 `ALTER SESSION` 설정은 미지원이라 넣지 않았다.

## 오해 → 실제 (테스트로 확인)
- **오해**: incremental 의 `is_incremental()` 필터와 `MERGE` 가 한 문장에 들어 있다.
  **실제**: 필터는 임시 테이블 `__dbt_tmp` 를 만드는 SELECT 에 있고, MERGE 는 그 임시 테이블을 `USING` 한다. 둘을 `BEGIN ... COMMIT` 으로 묶는다. (`test_incremental_first_run_is_ctas_then_merge`)
- **오해**: incremental 첫 실행도 `create or replace`.
  **실제**: `create transient table` (REPLACE 없음). (`test_incremental_first_run_is_ctas_then_merge`)
- 맞은 예측: `table` 은 transient 기본 + `transient=false` 로 permanent, 두 번째 실행은 MERGE, 중복은 `unique` 테스트만 잡음, `cluster_by` 는 ALTER TABLE.

## 스스로 답해볼 질문
1. 원천 테이블에서 행이 **삭제** 되면 merge 전략 incremental 모델엔 무슨 일이 생기나? 어떻게 반영하나?
2. 1억 행 fact 테이블을 매일 `table` 로 다시 만드는 것과 incremental 로 하는 것의 비용 차이는 Snowflake 에서 어디서 나나?
3. dbt 모델에 `transient=false` 를 줘야 하는 경우는?

## 대응 테스트
- [tests/test_11_dbt.py](../tests/test_11_dbt.py) (프로젝트: [dbt_project/](../dbt_project/))

## 참고
- dbt-snowflake 설정 (profile, transient, cluster_by, query_tag): https://docs.getdbt.com/reference/resource-configs/snowflake-configs
- Snowflake profile: https://docs.getdbt.com/docs/core/connect-data-platform/snowflake-setup
- incremental 전략 (merge/delete+insert/append): https://docs.getdbt.com/docs/build/incremental-strategy
- dbt 주제 노트 (03 materialization, 04 테스트): ../../dbt/README.md
