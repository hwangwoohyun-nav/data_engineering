# 02. 벡터화 실행 모델

**한 줄 요약**: DuckDB 는 행 하나씩(튜플 단위 Volcano) 도 아니고 열 전체를 한 번에(materialization) 도 아닌, **2,048 행짜리 벡터(DataChunk)** 를 연산자 사이로 흘리는 "vectorized push-based" 실행기다. 쿼리는 파이프라인(스캔 → 필터 → 프로젝션 → 집계 …) 으로 쪼개지고 **row group(122,880 행) 단위로 스레드에 나눠** 돈다. Python UDF 는 그 흐름을 파이썬으로 끌어내므로 행마다(native) 든 벡터마다(arrow) 든 SQL 내장 연산보다 10 배는 느리다.

## 핵심 개념

### 벡터 = 2,048 행
- `res.fetch_df_chunk()` 는 벡터 하나(2,048 행), `fetch_df_chunk(2)` 는 4,096 행. 파일 헤더의 `vector_size` 도 2048 (01장).
- `type="arrow"` UDF 는 호출마다 pyarrow 배열 하나를 받는데 **길이 ≤ 2,048** 이다. 100 만 행을 넘기면 489 번 호출되고 조각 길이는 576~2,048 — 필터를 통과한 행을 다시 2,048 씩 묶어 넘기므로 row group 경계에서 짧은 조각이 생긴다.
- 결과도 벡터로 흘러나온다: `rel.to_arrow_reader(batch_size=2048)` 은 2,048 행 배치의 `RecordBatchReader`(기본 131,072). 1.x 의 `fetch_record_batch`/`fetch_arrow_table` 은 2.0 에서 `DeprecationWarning` 과 함께 `to_arrow_reader`/`to_arrow_table` 로 바뀌었다. 결과를 전부 메모리에 올리지 않고 소비할 수 있다 (04장).

### 프로파일 JSON (2.0 구조)
- `PRAGMA enable_profiling='json'` + `EXPLAIN ANALYZE` 의 두 번째 열. 최상위 키: `io`, `operator`(연산자 트리 리스트), `optimizer`(최적화 규칙별 시간), `physical_planner`, `planner`, `query`, `system`. 1.x 의 `operator_type/operator_cardinality/operator_timing` 은 **`type`/`intermediate_rows`/`timing`** 으로 바뀌었다 (`conftest.operators` 가 이 구조를 걷는다). `custom_profiling_settings` 는 없어지고 `tracked_metrics`(glob 패턴 리스트) 다.
- `select k, sum(f) from t where i > 100 group by k` 의 `TABLE_SCAN` 노드: `Filters: (i > 100)`(필터가 스캔까지 내려감), `Projections: ['k','f']`(필터 열 `i` 는 위로 안 올림), `intermediate_rows 4,999,899`. 집계는 `PERFECT_HASH_GROUP_BY` — 그룹 키가 작은 정수 범위(0~999, 통계로 안다) 면 해시 대신 배열 인덱싱.
- `duckdb_optimizers()` 에 규칙 이름(`filter_pushdown`, `join_order`, `late_materialization`...) 이 있고 `SET disabled_optimizers='a,b'` 로 끌 수 있다.

### 스레드와 row group
- 기본 `threads` = 코어 수. 병렬의 단위는 **row group** 이라 5M 행(41 row group) 집계는 1 → 16 스레드에서 2 배 이상 빨라지지만, 한 row group 안에서 끝나는 쿼리(`i < 100000`) 는 스레드 수와 무관하게 ~1 ms 다.
- 그래서 작은 테이블을 수백 개 스레드로 돌려도 이득이 없고, 큰 테이블은 row group 수 ≥ 스레드 수여야 다 쓴다. (`ROW_GROUP_SIZE` 를 줄이면 병렬도는 올라가지만 메타데이터/압축 효율은 내려간다.)

### Python UDF 비용
| 방식 | 호출 단위 | 100 만 행 `i + 1` | 비고 |
|---|---|---|---|
| SQL `i + 1` | 벡터, C++ | ~0.01 s | |
| `create_function(..., type="native")`(기본) | **행마다** 파이썬 `int` | ~0.1 s | 100 만 번 호출 |
| `type="arrow"` | 벡터(≤2048) 마다 `pyarrow.Array` | ~0.1 s | `pc.add` 같은 벡터 연산을 써야 의미 있음 |

- 둘 다 SQL 의 10 배쯤. 사칙연산처럼 가벼운 함수는 arrow 가 native 보다 빠르지 않다(호출 489 번 + 변환 비용 vs 100 만 번의 가벼운 호출). 행당 비용이 큰 함수(정규식, 외부 라이브러리) 라야 arrow 의 이득이 난다.
- 2.0 Python API: 타입 상수는 `duckdb.typing` 이 아니라 **`duckdb.sqltypes`** (`from duckdb import sqltypes as T; T.BIGINT`). `create_function(name, fn, [params], return_type, type=, null_handling=, exception_handling=, side_effects=)`.

### Late materialization
- `SELECT * FROM t ORDER BY f LIMIT 5` 의 계획: `f` 만 읽어 `Top N` → `rowid` 로 **SEMI JOIN** 해서 나머지 열을 가져온다. 스캔 쪽엔 `Dynamic Filter (f)` 가 붙어 Top N 이 찾은 경계보다 큰 값은 스캔에서 거른다. 넓은 테이블의 상위 N 을 뽑을 때 모든 열을 정렬에 태우지 않는다. `SET disabled_optimizers='late_materialization'` 이면 계획에서 `rowid` 가 사라지고 전체 열 정렬이 된다.

## 헷갈렸던 점 / 함정
- 시간을 재는 테스트는 결과를 파이썬으로 가져오는 비용이 지배할 수 있다. 500 만 그룹을 `fetchall()` 하면 스레드 수와 상관없이 0.8 s 가 나온다. `select count(*) from (…)` 로 감싸서 쟀다.
- DB-API 결과(`con.execute()`) 에서 `to_arrow_reader()` 를 부르면 "extra copy" `UserWarning` 이 난다. arrow 로 받을 거면 `con.sql(q).to_arrow_reader()`.
- `fetch_df_chunk()` 로 일부만 읽은 결과는 00장의 ResourceInUse 함정에 걸린다. `con.complete()` 로 정리한다.

## 오해 → 실제
- **오해**: arrow UDF 는 벡터 단위라 native 보다 수십 배 빠를 것이다.
  **실제**: `i + 1` 같은 가벼운 함수는 둘 다 SQL 의 ~10 배이고 arrow 가 더 빠르지 않다 (`test_python_udf_cost`). 호출 횟수(489 vs 100 만) 차이보다 행당 일이 작아서다.
- **오해**: 프로파일 JSON 의 연산자 키는 `operator_type`/`operator_cardinality`/`operator_timing` 이다.
  **실제**: 2.0 은 `type`/`intermediate_rows`/`timing` 이고 최상위가 `io/operator/optimizer/...` 섹션으로 나뉜다 (`test_profile_json_structure`).
- **오해**: `con.execute(...).fetch_record_batch()` 가 있다.
  **실제**: 연결 쪽은 `to_arrow_reader(batch_size)`(복사 경고), relation 쪽이 `fetch_record_batch(rows_per_batch)`/`to_arrow_reader(batch_size)` 다 (`test_streaming_results_as_arrow_batches`).
- **오해**: `duckdb.typing.BIGINT`.
  **실제**: `duckdb.sqltypes.BIGINT` (`test_python_udf_cost`).

## 대응 테스트
- [tests/test_02_vectorized_execution.py](../tests/test_02_vectorized_execution.py)

## 참고
- 실행 모델(벡터화): https://duckdb.org/docs/stable/internals/vector , 개요 https://duckdb.org/docs/stable/internals/overview
- 프로파일링: https://duckdb.org/docs/stable/dev/profiling , `EXPLAIN ANALYZE`: https://duckdb.org/docs/stable/guides/meta/explain_analyze
- Python UDF: https://duckdb.org/docs/stable/clients/python/function
- 병렬성/row group: https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads
- late materialization(1.2 공지): https://duckdb.org/2025/02/05/announcing-duckdb-120
