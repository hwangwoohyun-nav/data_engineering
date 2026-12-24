# 13. dbt-trino 연계

**한 줄 요약**: dbt-trino 는 dbt 의 database 를 Trino 의 **catalog** 로 보고, 모델을 그 카탈로그(여기선 Iceberg) 의 뷰/테이블로 빌드한다. 테이블 재생성은 `on_table_exists`(기본 `rename`: `__dbt_tmp` 로 만들고 바꿔 끼움 → Iceberg 론 새 테이블) 이고, incremental `merge` 는 Trino `MERGE` 한 문장 → Iceberg 스냅샷 하나다. `config(properties=...)` 가 `WITH (...)` 로 가서 포맷/파티션을 정한다.

## 핵심 개념
- **프로필**: `type: trino`, `method: none`(인증 없음), `database: iceberg`(= catalog), `schema`, `session_properties`(예: `query_max_execution_time`). 테스트는 `profiles.yml` 을 tmp 에 쓰고 모듈마다 새 schema 를 만든다 (`dbt` 픽스처). 프로젝트는 [dbt_project/](../dbt_project/).
- **빌드 결과**(`test_run_builds_view_table_and_incremental`): staging 은 `VIEW`, marts 는 `BASE TABLE`(`information_schema.tables`). `{{ config(properties={"format": "'PARQUET'", "partitioning": "ARRAY['region']"}) }}` 가 `CREATE TABLE ... WITH (format = 'parquet', partitioning = array['region'])` 로 컴파일된다(값은 SQL 리터럴 그대로 써야 해서 따옴표가 두 겹). 첫 실행은 테이블/incremental 모두 그냥 CTAS.
- **incremental merge**(`test_incremental_merge_only_new_rows`): `incremental_strategy='merge', unique_key='id'` 면 두 번째 run 은 `is_incremental()` 필터(`updated_at > max(updated_at)`)로 새 행만 `__dbt_tmp` 에 모아 `MERGE INTO ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT`. Iceberg `$snapshots` 엔 `append`(첫 CTAS) 뒤 `overwrite`(MERGE) 하나가 붙는다. 다른 전략: `append`, `delete+insert`, `microbatch`.
- **on_table_exists**(`test_on_table_exists_rename_vs_replace`): `rename`(기본) 은 `CREATE TABLE x__dbt_tmp AS ...` → `ALTER TABLE x RENAME TO x__dbt_backup` → `ALTER TABLE x__dbt_tmp RENAME TO x` → `DROP x__dbt_backup`. Iceberg 에선 **새 테이블**(위치/uuid 가 바뀌고 스냅샷 이력이 끊긴다). `replace` 는 `CREATE OR REPLACE TABLE` 이라 같은 테이블의 새 스냅샷(이력 유지, 타임 트래블 가능). `drop`, `skip` 도 있다. `target/run/` 의 컴파일 파일엔 CTAS 만 있고 rename/drop 은 어댑터가 따로 실행해 `logs/dbt.log` 에만 남는다.
- **seed 와 test**(`test_seed_and_tests`): CSV seed 는 `varchar`/`boolean` 으로 타입 추론되어 Iceberg 테이블이 된다. `unique`/`not_null`/`accepted_values` 가 Trino SQL 로 돌고, dbt 바깥에서 중복을 넣으면 `fail`.

## 헷갈렸던 점 / 함정
- `source` 의 `database` 는 catalog 다. `{{ target.database }}`/`{{ target.schema }}` 로 프로필을 따라가게 하면 원본 테이블을 같은 schema 에 두고 쓸 수 있다.
- rename 전략은 Iceberg 테이블을 매번 새로 만든다. 스냅샷 기반 기능(타임 트래블, 증분 읽기)을 쓰는 하류가 있으면 `replace` 가 맞다.
- `properties` 값은 Jinja 문자열이 SQL 에 그대로 들어간다. `"'PARQUET'"` 처럼 리터럴 따옴표까지 써야 한다.
- 03장 dbt 주제의 `conftest.Dbt` 는 DuckDB 전용이라 여기선 dbtRunner 를 직접 부른다(snowflake 11장과 같은 방식).

## 오해 → 실제
- **오해**: 첫 `dbt run` 부터 `__dbt_tmp` 를 거친다.
  **실제**: 기존 테이블이 없으면 바로 CTAS. 두 번째부터 tmp/backup 을 쓴다. (`test_run_builds_view_table_and_incremental`)
- **오해**: `on_table_exists` 의 rename/drop 문장이 `target/run/*.sql` 에 들어 있다.
  **실제**: run 파일엔 CTAS 만. 나머지는 어댑터 호출이라 로그에만 있다. (`test_on_table_exists_rename_vs_replace`)
- **오해**: Iceberg `$properties` 에 `uuid` 가 있다.
  **실제**: 없다(`format-version`, `current-snapshot-id` 등만). 테이블 동일성은 `SHOW CREATE TABLE` 의 location 으로 봤다.
- **예측 (맞음)**: 뷰/테이블 구분, MERGE 가 스냅샷 하나, replace 는 이력 유지, seed 타입 추론, test fail.

## 대응 테스트
- [tests/test_13_dbt.py](../tests/test_13_dbt.py)

## 참고
- dbt-trino: https://docs.getdbt.com/reference/resource-configs/trino-configs (on_table_exists, incremental, properties)
- dbt-trino 설정: https://docs.getdbt.com/docs/core/connect-data-platform/trino-setup
- dbt 주제 노트: [../../dbt/notes/03-materialization.md](../../dbt/notes/03-materialization.md)
