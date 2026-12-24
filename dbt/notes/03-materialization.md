# 03. materialization: view / table / ephemeral / incremental

**한 줄 요약**: materialization 은 "모델의 SELECT 를 어떤 DDL/DML 로 감쌀 것인가" 다. view(매 조회마다 계산), table(매 run 마다 전체 재생성), ephemeral(DB 에 안 만들고 CTE 로 inline), incremental(처음엔 table, 이후엔 **새 행만** 골라 넣기). incremental 에서 "새 행을 어떻게 넣나" 가 `incremental_strategy`, "열이 바뀌면" 이 `on_schema_change` 다.

## 핵심 개념
- **ephemeral**: `{{ config(materialized='ephemeral') }}`. relation 이 생기지 않고 참조하는 모델의 compiled SQL 에 `with __dbt__cte__eph_paid_orders as (...)` 로 들어간다. 중간 단계를 DB 에 남기기 싫을 때. 대신 `dbt show`/디버깅이 불편하고 여러 모델이 참조하면 각자 다시 계산한다.
- **incremental 첫 run**: `is_incremental()` 이 False → 필터 없는 SELECT 로 `create table`. 두 번째부터 True → 보통 `where loaded_at > (select max(loaded_at) from {{ this }})` 로 새 행만 고른다. `{{ this }}` 는 지금 만드는 relation 자신.
- **incremental_strategy** (새 행을 넣는 방법):
  - `append`: 그냥 insert. 갱신된 행이 다시 오면 **중복**이 쌓인다 (이벤트 로그처럼 불변 데이터용).
  - `delete+insert`: `unique_key` 가 같은 기존 행을 지우고 insert. 갱신 행이 교체된다.
  - `merge`: `MERGE INTO ... WHEN MATCHED UPDATE / WHEN NOT MATCHED INSERT`. DuckDB 도 지원 (2.0). 결과는 delete+insert 와 같고 SQL 한 문장.
  - `microbatch`: `event_time` 열과 `begin`, `batch_size`(hour/day/month/year) 로 시간 구간을 잘라 **구간마다** 임시 테이블을 만들고 `delete 구간 + insert` 한다. 배치마다 compiled/run SQL 파일이 따로 생긴다 (`events_microbatch/events_microbatch_2025.sql`). source/ref 에 `event_time` config 가 있으면 그쪽도 자동으로 구간 필터가 붙는다 (`where loaded_at >= ... and loaded_at < ...`). `--event-time-start/--event-time-end` 로 특정 구간만 backfill.
- **`--full-refresh`**: incremental 을 table 처럼 처음부터 다시 만든다. 로직을 바꿨거나 append 로 중복이 쌓였을 때.
- **on_schema_change** (source 에 열이 늘었을 때): 기본 `ignore` 는 **새 열을 조용히 버린다**. `append_new_columns` 는 target 에 열을 추가하되 옛 행은 null (backfill 안 함). `sync_all_columns` 는 삭제된 열도 지운다. `fail` 은 실패.
- 선택 기준: 작으면 view, 조회가 잦고 무거우면 table, 커서 재생성이 비싸고 "새 행" 을 구분할 열이 있으면 incremental. incremental 은 **로직 변경이 과거 행에 반영되지 않는다** 는 점을 항상 염두에 둔다 (full-refresh 필요).

## 실습 순서
```bash
uv run pytest tests/test_03_materialization.py -v
cd project && uv run dbt run --select events_inc && uv run dbt run --select events_inc   # 두 번째 run 의 run SQL 비교
cat target/run/learn_dbt/models/03_materialization/events_inc.sql
```

## 헷갈렸던 점 / 함정
- `on_schema_change='append_new_columns'` 는 열만 추가한다. 기존 행의 새 열은 null 이다. 과거까지 채우려면 full-refresh.
- 기본 `ignore` 는 에러가 아니다. 원본에 열이 생겨도 아무 경고 없이 target 에는 없다. `select *` 를 쓰면 더 눈치채기 어렵다.
- microbatch 의 `begin` 부터 지금까지를 `batch_size` 로 나눈 만큼 쿼리가 나간다. `begin='2024-01-01', batch_size='day'` 면 첫 run 에 1,000 개 넘는 배치. 작은 실습에는 `year`.
- microbatch 는 모델 SQL 에 `is_incremental()` 필터를 쓰지 않는다. 구간 필터는 dbt 가 source/ref 를 감싸서 넣는다 (`from (select * from "learn"."raw"."events" where loaded_at >= ...)`).
- `delete+insert` 의 run SQL 은 임시 테이블 생성 → `delete from target where unique_key in (select ... from tmp)` → `insert into target select from tmp` 세 단계다. unique_key 가 없으면 delete 가 없어 append 와 같다.

## 오해 → 실제 (테스트로 확인)
- **오해**: incremental 두 번째 run 도 `create table` 을 다시 보낸다.
  **실제**: 임시 테이블 + `delete from` + `insert into`. compiled SQL 에 `where loaded_at >` 필터가 붙는다. (`test_second_run_filters_new_rows_and_strategy_decides_how_they_land`)
- **오해**: unique_key 를 줬으니 append 전략도 갱신 행을 교체한다.
  **실제**: append 는 unique_key 를 보지 않는다. event 1 이 두 번 들어가 5행/4 distinct. (`test_second_run_filters_new_rows_and_strategy_decides_how_they_land`)
- **오해**: 원본에 열이 추가되면 incremental 모델이 실패한다 (열 개수 불일치).
  **실제**: 기본 `ignore` 는 성공하고 새 열만 빠진다. (`test_on_schema_change_append_new_columns_vs_default_ignore`)
- **오해**: microbatch 는 compiled SQL 이 하나다.
  **실제**: 배치마다 `events_microbatch/events_microbatch_<구간>.sql` 이 따로 생긴다. (`test_microbatch_runs_one_batch_per_event_time_window`)

## 스스로 답해볼 질문
1. `events_inc_append` 에 중복이 쌓였는지 자동으로 잡으려면? (04장 unique 테스트)
2. `is_incremental()` 블록 안 로직을 데이터 없이 검증하려면? (05장 unit test 의 `overrides`)
3. 원본 행이 "바뀐 이력" 자체를 남기려면 incremental 로 충분한가? (08장 snapshot)

## 대응 테스트
- [tests/test_03_materialization.py](../tests/test_03_materialization.py)

## 참고
- Materializations: https://docs.getdbt.com/docs/build/materializations
- Incremental models: https://docs.getdbt.com/docs/build/incremental-models
- Incremental strategies: https://docs.getdbt.com/docs/build/incremental-strategy
- Microbatch: https://docs.getdbt.com/docs/build/incremental-microbatch
- on_schema_change: https://docs.getdbt.com/docs/build/incremental-models#what-if-the-columns-of-my-incremental-model-change
