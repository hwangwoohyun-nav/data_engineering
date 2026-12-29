# 07. 통계와 page index

**한 줄 요약**: column chunk 통계(min/max/null_count) 는 **footer 안**에 있어 추가 I/O 없이 읽히고, page index(ColumnIndex/OffsetIndex) 는 `write_page_index=True` 일 때 **마지막 row group 과 footer 사이**에 따로 놓인다. 통계가 프루닝에 쓸모 있으려면 row group 사이 범위가 겹치지 않아야 하므로, 정렬이 곧 통계의 품질이다.

## 핵심 개념
- **`Statistics` (ColumnMetaData 필드 12)**: `min_value`/`max_value`(논리 타입 순서, 물리 바이트 그대로), `null_count`, `is_min_value_exact`/`is_max_value_exact`. 숫자 열은 옛 `min`/`max` 도 같이 쓰고, 문자열(BYTE_ARRAY) 은 옛 필드를 쓰지 않는다(옛 필드는 부호/바이트 순서가 모호해서 deprecated). `distinct_count` 는 pyarrow 가 쓰지 않는다 (`has_distinct_count False`).
- pyarrow `statistics.min/.max` 는 논리 타입으로 해석해 준다 (timestamp → `datetime`, string → `str`, double → `float`), `min_raw/max_raw` 가 물리 값(int64 ms 등).
- `Statistics.num_values` 는 **non-null 수**, `ColumnMetaData.num_values` 는 null 포함 수. 전부 null 이면 `has_min_max False` 에 `{"null_count": n}` 만 남는다.
- **NaN** 은 min/max 에서 무시된다. 전부 NaN 이면 min/max 없음(null_count 0). `-0.0` 과 `0.0` 은 min `-0.0`, max `0.0`.
- **문자열은 자르지 않는다**: 1005 바이트짜리 값이 chunk 통계와 page index 양쪽에 통째로 들어간다. 긴 문자열 열이 많으면 footer 가 커진다 (Spark/parquet-mr 은 truncate 옵션이 있다).
- `write_statistics=False` 면 `statistics` 필드 자체가 없고, `["col", …]` 로 열을 고를 수 있다. 통계를 끄고 page index 만 켜면 ColumnIndex 는 없고 OffsetIndex 만 생긴다.
- **정렬의 효과**: 25,000 행 row group 4 개에서 정렬 열은 [3..249891], [249893..500238], … 로 범위가 서로 겹치지 않고, 랜덤 열은 네 row group 모두 [≈0..≈999,999] 라 어떤 필터도 건너뛸 수 없다 (08장).
- **page index** (https://github.com/apache/parquet-format/blob/master/PageIndex.md): `write_page_index=True`.
  - 위치: `[row groups][모든 chunk 의 ColumnIndex][모든 chunk 의 OffsetIndex][footer]`. `ColumnChunk.column_index_offset/length`, `offset_index_offset/length` 가 가리킨다. 기본값(False) 이면 필드가 없다.
  - `ColumnIndex`: 페이지마다 `null_pages`, `min_values`/`max_values`, `null_counts`, `boundary_order`(ASCENDING/DESCENDING/UNORDERED — 정렬 열은 ASCENDING), `definition_level_histograms`(페이지마다 [level 0 수, level 1 수]).
  - `OffsetIndex`: 페이지마다 `(offset, compressed_page_size(헤더 포함), first_row_index)`. 페이지 헤더를 직접 걸은 결과와 정확히 같다 → 이걸로 페이지 하나만 골라 읽을 수 있다.
  - page index 를 켜면 **페이지 헤더 안의 statistics 는 빠진다** (중복 제거). 안 켜면 v2 데이터 페이지 헤더에 min/max/null_count 가 들어간다.
- **`sorting_columns`** 는 선언일 뿐이다. 정렬 안 된 데이터에 `SortingColumn(0)` 을 줘도 그대로 쓰고 `RowGroup.sorting_columns` 에 기록한다 (거짓 선언이 가능하니 읽는 쪽이 믿고 이진 탐색하면 틀린다). `SortingColumn.from_ordering(schema, [("col", "descending")])` 로 만든다.

## 헷갈렸던 점 / 함정
- "통계를 읽으려면 파일을 읽어야 한다" 가 아니다. `pq.read_metadata` 는 footer(64 KiB prefetch) 만 읽고 모든 row group 의 통계를 준다.
- Thrift 바이트의 `min_value` 는 물리 인코딩(int64 LE 8 바이트, double LE, 문자열 바이트) 이다. 해석은 논리 타입 몫.

## 오해 → 실제
- **오해**: page index 를 켜도 페이지 헤더의 통계는 그대로 남을 것이다.
  **실제**: 켜면 데이터 페이지 헤더의 `statistics` 가 사라지고 ColumnIndex 에만 있다. `test_offset_index_matches_walked_pages`.
- **오해**: 문자열 min/max 는 어느 정도 길이에서 잘릴 것이다.
  **실제**: pyarrow 27 은 chunk 통계도 page index 도 전체 값을 쓴다 (1005 바이트). `test_long_strings_are_stored_in_full`.

## 대응 테스트
- [tests/test_07_statistics_page_index.py](../tests/test_07_statistics_page_index.py)

## 참고
- Statistics (parquet.thrift): https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
- Page index: https://github.com/apache/parquet-format/blob/master/PageIndex.md
- pyarrow `write_statistics`/`write_page_index`/`sorting_columns`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
