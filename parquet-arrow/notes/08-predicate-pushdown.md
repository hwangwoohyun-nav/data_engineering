# 08. predicate pushdown

**한 줄 요약**: pyarrow 의 `filters=` 는 (1) footer 의 row group 통계로 **row group 을 통째로 건너뛰고**, (2) 살아남은 row group 은 요청한 열 chunk 를 **전부** 읽은 뒤, (3) 메모리에서 잔여 필터를 적용한다. 페이지 단위 건너뛰기는 pyarrow 가 하지 않지만 DuckDB 는 page index 로 한다. 통계가 못 거르는 열(정렬 안 됨) 은 결과는 맞아도 I/O 는 전체다.

## 핵심 개념
- 실험 파일: 100 만 행, row group 10 만 행 × 10, 비압축 (row group 3.2 MB, 열 chunk 800 KB), `write_page_index=True`.
- **row group 프루닝** (`ReadTracker` 로 읽은 바이트):
  | 필터 | 결과 행 | 읽은 바이트 |
  |---|---|---|
  | `sorted = x` | 1 | row group 1 개 (3.2 MB) + footer |
  | `sorted in [x, x+1000)` | 97 | 같음 |
  | `sorted = -1` | 0 | **footer 만** (64 KiB) |
  | `rnd = x` (정렬 안 됨) | 1 | **파일 전체** (32 MB) |
  | `cat = 'c250'` (정렬 문자열) | 1966 | row group 2 개 (경계에 걸침) |
  | `cat in ['c001','c499']` | 3964 | 양 끝 2 개 |
  `write_statistics=False` 로 쓴 파일은 전부 읽는다.
- **잔여 필터**: 통계는 "이 row group 에 있을 수도" 까지만 말하므로, 읽은 뒤 Arrow compute 로 행을 거른다. 그래서 랜덤 열 필터도 결과는 정확히 1 행이다.
- **late materialization 없음**: 살아남은 row group 의 열 chunk 는 필터 열이든 아니든 전체를 읽는다. `columns=["payload"]` + `sorted` 필터면 `sorted`·`payload` 두 chunk(1.6 MB) 를 읽는다 (필터 열은 요청 열에 없어도 읽는다).
- **페이지 프루닝**: pyarrow 27 은 ColumnIndex 가 있어도 chunk 전체(800 KB) 를 읽는다. 같은 파일을 DuckDB 로 `where sorted = x` 하면 **200 KB**(페이지 1 개 + footer) 만 읽고 `EXPLAIN ANALYZE` 에 `Row Groups Scanned: 1 / 10` 이 찍힌다. page index 없는 파일은 DuckDB 도 chunk 전체를 읽는다. 랜덤 열은 DuckDB 도 전부 읽지만 필요한 열(8 MB) 만.
- **Dataset API 로 결정 보기**: `ds.dataset(path).get_fragments()` 의 fragment 는 `row_groups[i].statistics`(열 → `{min, max}`) 를 주고, `fragment.split_by_row_group(filter=expr)` 가 살아남는 row group 목록을 돌려준다 (`[5]`). `dataset.count_rows(filter=)` 도 통계 + 잔여 평가로 센다.
- **필터 표현**: DNF 리스트 `[("a","=",1), ("b",">",2)]` 는 AND, `[[...],[...]]` 는 OR (`pq.filters_to_expression`). `pc.field("a") == 1` 식도 된다. 없는 열은 `ArrowInvalid: No match for FieldRef.Name`. `ParquetFile` 엔 필터가 없다 (`read_row_groups([...])` 로 직접 고른다).
- DuckDB 가 읽은 양은 `EXPLAIN ANALYZE` 요약의 `Data Read` 로 본다 (`conftest.duckdb_data_read`). fsspec 파일시스템을 등록해 read 를 가로채는 방법도 되지만 DuckDB 의 Python 파일 브리지가 가끔 짧은 읽기 오류를 내서 버렸다.

## 헷갈렸던 점 / 함정
- `ReadTracker.touched` 로 "row group 을 건드렸나" 를 세면 footer prefetch(끝 64 KiB) 가 마지막 row group 과 겹쳐 하나 더 센다. 바이트 수로 비교한다.
- "pushdown 이 된다" 는 말은 엔진마다 깊이가 다르다: row group(pyarrow) vs 페이지(DuckDB, Spark 의 parquet-mr) vs 행(bloom/dictionary, 10장). 파일만 보고는 모른다.

## 오해 → 실제
- **오해**: `columns=["payload"]` 와 `sorted` 필터를 같이 주면 `payload` chunk 만 읽을 것이다.
  **실제**: 필터 평가를 위해 `sorted` chunk 도 읽는다 (두 chunk 1.6 MB). 요청 열 목록은 결과 열이지 읽는 열이 아니다. `test_surviving_row_group_is_read_whole_for_all_requested_columns`.
- **오해**: DuckDB 도 row group 단위로만 건너뛸 것이다.
  **실제**: page index 가 있으면 페이지 단위로 건너뛰어 chunk 의 1/4 만 읽는다. `test_duckdb_prunes_pages_with_the_page_index`.

## 대응 테스트
- [tests/test_08_predicate_pushdown.py](../tests/test_08_predicate_pushdown.py)

## 참고
- pyarrow `read_table(filters=)`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.read_table.html
- Dataset 필터/fragment: https://arrow.apache.org/docs/python/dataset.html#filtering-data , https://arrow.apache.org/docs/python/generated/pyarrow.dataset.ParquetFileFragment.html
- DuckDB parquet 읽기(필터/page index): https://duckdb.org/docs/stable/data/parquet/overview
