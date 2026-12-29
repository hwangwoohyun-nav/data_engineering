# 02. Parquet 파일 구조

**한 줄 요약**: 파일은 `PAR1` 뒤에 row group 들이 **빈틈없이 순서대로** 놓이고, row group 안에는 column chunk 가 열 순서대로, column chunk 안에는 [dictionary page][data page …] 가 각각 **Thrift 헤더 + 본문** 으로 이어진다. footer 의 `FileMetaData` 는 이 모든 오프셋과 크기, 그리고 스키마(물리 타입 + 논리 타입) 를 담는다.

## 핵심 개념
- **오프셋 관계** (바이트로 확인한 것):
  - 첫 row group 의 `file_offset == 4`. 각 row group 은 앞 row group 의 마지막 chunk 가 끝나는 바이트에서 시작한다.
  - column chunk 의 시작은 `dictionary_page_offset`(dictionary 가 있으면) 아니면 `data_page_offset`, 끝은 시작 + `total_compressed_size`. 다음 열의 chunk 가 바로 거기서 시작한다.
  - page index/bloom filter 가 없으면 마지막 chunk 끝 == footer 시작. `len(file) == footer 시작 + footer 길이 + 8`.
  - `ColumnChunk.file_offset`(Thrift 필드 2) 은 deprecated 라 0 이다. `RowGroup.file_offset` 은 채워진다.
- **column chunk = 페이지 열**: `tests/parquet_bytes.pages()` 가 첫 페이지부터 헤더를 걷는다. 페이지마다 `PageHeader`(Thrift compact: type, uncompressed/compressed size, 종류별 서브헤더) 뒤에 본문이 온다. `total_compressed_size == Σ(헤더 길이 + compressed_page_size)` — 즉 **헤더 바이트도 chunk 크기에 들어간다**. `num_values` 는 data page 값 수의 합(dictionary page 제외).
- `use_dictionary=False` 면 dictionary page 가 없고 `dictionary_page_offset` 필드 자체가 빠진다 (`has_dictionary_page == False`).
- **row group 합계**: `total_byte_size == Σ total_uncompressed_size`, `total_compressed_size == Σ total_compressed_size`, 모든 chunk 의 `num_values == num_rows`(중첩/null 이 없을 때).
- **data page v1 vs v2** (`data_page_version`, 기본 `'2.0'`):
  - v1 `DataPageHeader`: `definition_level_encoding`/`repetition_level_encoding`(RLE=3) 을 적고 레벨이 본문과 함께 압축된다. gzip 으로 오히려 커져도 그대로 저장한다 (`compressed_page_size > uncompressed_page_size`).
  - v2 `DataPageHeaderV2`: `num_nulls`/`num_rows`, 레벨은 본문 앞에 **비압축**으로 두고 `definition_levels_byte_length` 로 길이를 적는다. 압축 이득이 없으면 **페이지 단위로 `is_compressed=False`** 를 적고 원본을 둔다 (06장 `min_compression_savings`).
- **스키마 = 평탄한 SchemaElement 목록**(깊이 우선). 0 번은 루트 `schema`(REQUIRED, `num_children`). 자식이 있는 요소(group) 는 `type` 이 없고, leaf 만 물리 타입이 있다. 중첩 타입은 group 으로 펼쳐진다: list → `lst(LIST) > list(REPEATED) > element`, map → `map(MAP) > key_value(REPEATED) > key(REQUIRED), value`, struct → 이름 그대로 group.
- **물리 타입은 7 개**(BOOLEAN/INT32/INT64/INT96/FLOAT/DOUBLE/BYTE_ARRAY/FIXED_LEN_BYTE_ARRAY) 이고 의미는 `logicalType`(Thrift union, 필드 번호가 종류) 이 붙인다. 옛 리더용 `converted_type` 도 같이 적는다 (https://github.com/apache/parquet-format/blob/master/LogicalTypes.md):
  | Arrow | 물리 | logicalType | converted_type |
  |---|---|---|---|
  | string / large_string / string_view / dictionary<string> | BYTE_ARRAY | STRING(1) | UTF8(0) |
  | binary | BYTE_ARRAY | 없음 | 없음 |
  | int8 | INT32 | INT(8, signed) | INT_8 |
  | uint64 | INT64 | INT(64, unsigned) | UINT_64 |
  | float16 | FIXED_LEN_BYTE_ARRAY(2) | FLOAT16(15) | 없음 |
  | timestamp[ns, tz] | INT64 | TIMESTAMP(adjustedToUTC, NANOS) | **없음**(나노초는 converted_type 에 없다) |
  | date32 | INT32 | DATE | DATE |
  | decimal128(5,2) | FIXED_LEN_BYTE_ARRAY(**3**) | DECIMAL(scale 2, precision 5) | DECIMAL |
  | bool | BOOLEAN | 없음 | 없음 |
  | null | INT32 | NULL(11) | 없음 |
  | duration | INT64 | 없음 | 없음 |
- **`ARROW:schema`** (key_value_metadata, `store_schema=True` 기본) 가 parquet 로 표현 못 하는 구분을 복원한다: large_string/string_view/dictionary/duration 은 이것이 없으면 string/string/string/int64 로 돌아온다. 논리 타입이 충분한 것(int8, uint64, float16, ns timestamp, date, decimal, null, struct…) 은 ARROW:schema 없이도 같다.
- `ParquetFile.metadata` 의 `row_group(i).column(j)` 는 footer 의 같은 필드를 돌려준다 (`path_in_schema`, 오프셋, 크기, `encodings`, `compression`). `metadata.schema.column(i)` 는 **leaf** 열 목록이라 중첩 leaf(`element`, `a`, `key`, `value`) 도 하나씩 센다.

## 헷갈렸던 점 / 함정
- `version='2.6'` 과 `data_page_version='2.0'` 은 다른 것이다. 전자는 논리 타입/인코딩 기능 수준(파일의 `version` 필드는 2), 후자는 data page 헤더 형식.
- `ParquetSchema` 는 leaf 만 나열하므로 `len(schema)` 가 Arrow 열 수보다 크다 (중첩 leaf 포함).

## 오해 → 실제
- **오해**: data page v1/v2 차이는 레벨 위치뿐일 것이다.
  **실제**: v2 는 페이지마다 `is_compressed` 를 가져 압축이 이득이 없으면 원본을 그대로 두고(`compressed == uncompressed`), v1 은 커져도 압축본을 저장한다(gzip 에서 1283 > 1260). `test_data_page_v1_vs_v2_headers`.
- **오해**: `timestamp[s]` 도 ARROW:schema 가 있으면 초 단위로 돌아올 것이다.
  **실제**: parquet 엔 초 단위가 없어 ms 로 저장되고, `store_schema=True` 여도 `timestamp[ms]` 로 돌아온다. ARROW:schema 는 타입 "이름" 을 복원하지 값 해상도를 되돌리진 않는다. `test_arrow_schema_metadata_restores_types_parquet_cannot_express`.
- **오해**: Arrow `list<item: int64>` 는 그대로 돌아올 것이다.
  **실제**: `use_compliant_nested_type=True`(기본) 가 자식 이름을 parquet 규격 `element` 로 바꿔 쓰고, ARROW:schema 가 있어도 `list<element: int64>` 로 돌아온다. map 의 항목 struct 이름도 바뀐다. 옛 이름을 유지하려면 `use_compliant_nested_type=False`(`item`). 다른 엔진(Spark 등) 과 섞어 쓸 땐 규격 이름이 맞다. 같은 테스트.

## 대응 테스트
- [tests/test_02_file_layout.py](../tests/test_02_file_layout.py)

## 참고
- 파일 포맷/메타데이터: https://parquet.apache.org/docs/file-format/ , https://parquet.apache.org/docs/file-format/metadata/
- 데이터 페이지: https://parquet.apache.org/docs/file-format/data-pages/
- 논리 타입: https://github.com/apache/parquet-format/blob/master/LogicalTypes.md
- pyarrow 쓰기 옵션: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
