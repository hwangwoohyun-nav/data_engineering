# 00. 환경과 첫 파일 해부

**한 줄 요약**: parquet 파일은 `PAR1` + [column chunk 들] + [Thrift FileMetaData] + [4 바이트 footer 길이] + `PAR1` 이다. 읽기는 **파일 끝에서 footer 를 먼저** 읽고, 그 안의 오프셋으로 필요한 column chunk 만 찾아간다. 그래서 열 하나를 읽으면 그 열의 바이트 + footer 만 읽는다.

## 핵심 개념
- 설치는 `pyarrow` 하나. `pyarrow.parquet.write_table(table, where)` / `read_table(where)` 이 기본 API 이고 `where` 는 경로나 파일 객체(`BytesIO`) 둘 다 된다. 같은 입력이면 바이트가 완전히 같다(결정적).
- 파일 레이아웃 (https://parquet.apache.org/docs/file-format/):
  ```
  PAR1 | row group 0: column chunk 0, 1, … | row group 1 … | FileMetaData (Thrift compact) | i32 footer 길이 | PAR1
  ```
  - 맨 끝 4 바이트가 매직, 그 앞 4 바이트(little-endian i32) 가 FileMetaData 의 직렬화 길이. pyarrow 의 `metadata.serialized_size` 가 정확히 그 값이다.
  - FileMetaData 는 Thrift **compact protocol** 로 직렬화된 구조체다. 이 주제의 `tests/parquet_bytes.py` 가 IDL 없이 필드 id → 값 트리로 디코딩한다 (`footer(data)`). 필드 번호는 [parquet.thrift](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift) 그대로: 1 version, 2 schema, 3 num_rows, 4 row_groups, 5 key_value_metadata, 6 created_by.
- `ParquetFile(...).metadata` (`FileMetaData`) 가 보여 주는 `num_rows`/`num_row_groups`/`created_by`/`schema` 는 바이트를 직접 디코딩한 것과 같다. `created_by` 는 `parquet-cpp-arrow version 27.0.0`.
- `key_value_metadata` 에 pyarrow 가 `ARROW:schema`(직렬화한 Arrow 스키마, base64) 를 넣는다. 그래서 parquet 물리 타입이 `BYTE_ARRAY` 여도 `string` 으로, 논리 타입만으로 표현 못 하는 Arrow 타입도 원래대로 돌아온다 (`store_schema=True` 기본).
- `version='2.6'` 은 파일 포맷 버전이 아니라 "어떤 논리 타입/인코딩까지 쓸 수 있나" 의 수준이다. 파일의 `FileMetaData.version` 필드는 2 다.
- **열 저장의 증거**: 5 열 × 20 만 행(열 하나 1.6 MB) 파일에서 `columns=["c2"]` 로 읽으면 읽은 바이트가 전체의 25% 미만이고, 실제로 읽은 범위는 c2 의 column chunk 구간과 footer 뿐이다 (`conftest.ReadTracker` 가 `pa.PythonFile` 아래에서 read 호출을 기록한다).
- **footer 를 먼저 읽는다**: `ParquetFile` 을 열면 첫 read 가 파일 끝 64 KiB 한 번이다. footer 길이를 모르니 끝을 넉넉히 읽고, 그 안에 footer 가 다 들어 있으면 추가 읽기가 없다. 작은 파일에서는 이 64 KiB 가 파일 전체를 덮으므로 "열 하나만 읽었는데 바이트가 줄지 않는다" 처럼 보인다.
- parquet 인지 판단은 확장자가 아니라 매직 바이트다. 확장자 없는 파일도 읽히고, `.parquet` 이름의 텍스트 파일은 `ArrowInvalid: Parquet magic bytes not found in footer` 다.

## 헷갈렸던 점 / 함정
- 작은 파일로 I/O 를 측정하면 footer prefetch(64 KiB) 에 데이터가 다 묻혀 아무 차이도 안 보인다. 열 하나가 수백 KB 는 되게 만들고 재야 한다 (이 주제의 I/O 테스트는 전부 그렇게 한다).
- `BytesIO` 에 쓰면 `getvalue()` 로 바이트를 꺼낸다. `ParquetFile(BytesIO)` 로 다시 열 수 있고, 파일 객체는 읽기 위치를 공유하므로 테스트마다 새로 만든다.

## 오해 → 실제
- **오해**: 빈 테이블(0 행) 을 쓰면 row group 이 0 개일 것이다.
  **실제**: 0 행짜리 row group 이 **1 개** 생긴다 (`num_row_groups == 1`, `row_group(0).num_rows == 0`, column chunk 의 `num_values == 0`). 값이 없는 dictionary page 하나(15 바이트) 까지 들어간다. `test_empty_table_is_a_valid_file`.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 파일 포맷: https://parquet.apache.org/docs/file-format/
- parquet.thrift: https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
- Thrift compact protocol: https://github.com/apache/thrift/blob/master/doc/specs/thrift-compact-protocol.md
- pyarrow parquet 읽기/쓰기: https://arrow.apache.org/docs/python/parquet.html
