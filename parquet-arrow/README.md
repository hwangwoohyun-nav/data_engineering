# Parquet + Apache Arrow (pyarrow)

한 줄 요약: Parquet 은 **디스크의 열 저장 포맷**(row group → column chunk → page, footer 에 Thrift 메타데이터), Arrow 는 **메모리의 열 저장 포맷**(버퍼 몇 개로 이뤄진 Array) 이다. Spark·Trino·Iceberg·Delta·DuckDB·polars 가 전부 이 둘 위에서 돌므로, 파일 바이트와 메모리 버퍼 수준에서 "왜 빠른가/왜 작은가/왜 건너뛰는가" 를 직접 확인한다. 서버 없이 pyarrow 만으로 배우고, 메타데이터는 pyarrow 가 말해 주는 것과 **파일 바이트를 직접 디코딩한 것**(`tests/parquet_bytes.py`, Thrift compact protocol) 을 대조한다.

- 버전: pyarrow 27.0.0 (Arrow C++ 27, `parquet-cpp-arrow`), numpy 2.6, pandas 3.1, polars 2.2, duckdb 2.0, xxhash 3.6 (bloom filter 검증), deltalake 1.7 / pyiceberg 0.12 (14장 다른 writer 비교) — `pyproject.toml`, uv.lock 으로 고정. Python 3.12
- 실행: `uv sync && uv run pytest` (전부 메모리/`tmp_path`. 외부 서비스 없음). 14장 Spark 비교만 `uv sync --group spark` + Java 17 이 필요하고 없으면 그 테스트만 skip
- 공식 문서: pyarrow https://arrow.apache.org/docs/python/ , Parquet 포맷 https://parquet.apache.org/docs/file-format/ , parquet.thrift https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift , Arrow 메모리 포맷 https://arrow.apache.org/docs/format/Columnar.html

## 목차 (00~15)

네 묶음으로 간다. **두 포맷의 뼈대** (00~02: 첫 파일 해부·Arrow 메모리 모델·Parquet 파일 구조) → **쓰기 쪽 결정** (03~07: row group/page 크기·인코딩·dictionary·압축·통계/page index) → **읽기 쪽 최적화** (08~11: predicate pushdown·컬럼 프루닝·bloom filter·중첩 타입) → **바깥과 연결** (12~15: 다중 파일 데이터셋·IPC/zero-copy·테이블 포맷의 바닥·무결성/암호화/운영).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 첫 파일 해부](notes/00-setup.md) | `write_table`/`read_table`, 매직 바이트 `PAR1`·footer 길이·Thrift footer 를 바이트로 읽기, `ParquetFile.metadata` 와 바이트 디코딩 대조, 열 하나만 읽으면 읽는 바이트가 주는지(`ReadTracker`) | 1 GB 파일에서 열 하나를 읽으려면 몇 바이트를 읽나? | ✅ |
| 01 | [Arrow 메모리 모델](notes/01-arrow-memory.md) | Array = validity bitmap + offsets + data 버퍼, `buffers()`/`nbytes`, null 비트맵, `slice` 는 zero-copy(오프셋만), ChunkedArray/RecordBatch/Table, list/struct/dictionary 레이아웃, numpy/pandas 변환의 복사 여부, 메모리 풀 | `table.slice(0, 1)` 은 몇 바이트를 복사하나? | ✅ |
| 02 | [Parquet 파일 구조](notes/02-file-layout.md) | row group → column chunk → page 의 바이트 위치, 페이지 헤더를 직접 걷기(dictionary page/data page v1·v2), footer `FileMetaData` 필드, 물리 타입 vs 논리 타입, `ARROW:schema`, `created_by`, 포맷 버전 | 열 chunk 하나는 파일 어디부터 어디까지인가? | ✅ |
| 03 | [row group 과 page 크기](notes/03-row-groups-pages.md) | `row_group_size`/`ParquetWriter.write_table`, `data_page_size`/`max_rows_per_page`/`write_batch_size`, row group 수와 footer 크기, `iter_batches`/`read_row_group` 단위, 작은 row group 의 비용, content-defined chunking | row group 을 작게 하면 무엇이 좋아지고 무엇이 나빠지나? | ✅ |
| 04 | [인코딩](notes/04-encodings.md) | PLAIN/RLE_DICTIONARY/DELTA_BINARY_PACKED/DELTA_BYTE_ARRAY/BYTE_STREAM_SPLIT, `column_encoding=`, 페이지 헤더의 encoding 과 `encoding_stats`, 데이터 성질(정렬/반복/실수) 별 크기, definition level 의 RLE, data page v1 vs v2 | 정렬된 정수 열은 어떤 인코딩이 가장 작나? | ✅ |
| 05 | [Dictionary 인코딩](notes/05-dictionary.md) | dictionary page 바이트(값 PLAIN 나열) + data page 의 인덱스(RLE/bit-packed), `dictionary_pagesize_limit` 초과 시 PLAIN fallback, row group 마다 별도 dictionary, `read_dictionary=` 로 `DictionaryArray` 읽기, 카디널리티와 크기 | 고유값이 100만 개인 문자열 열도 dictionary 가 되나? | ⬜ |
| 06 | [압축](notes/06-compression.md) | snappy/gzip/zstd/lz4/brotli/none 의 크기·시간, `compression_level`, 열마다 다른 codec, 페이지 단위 압축(헤더는 비압축, `is_compressed`), `min_compression_savings`, 인코딩이 먼저고 압축이 나중 | dictionary 로 이미 작아진 페이지에 snappy 는 얼마나 더 줄이나? | ⬜ |
| 07 | [통계와 page index](notes/07-statistics-page-index.md) | column chunk `statistics`(min/max/null_count, distinct 없음), `write_statistics=` 열 선택, 문자열/실수(NaN)/타임스탬프 통계, `write_page_index` 의 ColumnIndex/OffsetIndex 바이트, `boundary_order`, `sorting_columns`, 정렬이 통계 범위를 좁히는 정도 | 통계는 어디에 저장되고 읽을 때 추가 I/O 가 드나? | ⬜ |
| 08 | [predicate pushdown](notes/08-predicate-pushdown.md) | `filters=` 로 row group 건너뛰기를 읽은 바이트로 증명, 정렬 안 된 열은 못 거름, 통계 프루닝 + 잔여 필터 평가, page index 로 페이지 건너뛰기 여부, dataset 표현식/`to_batches`, DuckDB 의 같은 파일 프루닝 비교 | 필터가 row group 하나도 못 거르면 어떤 일이 일어나나? | ⬜ |
| 09 | [컬럼 프루닝](notes/09-column-pruning.md) | `columns=` 로 읽은 바이트 범위, 중첩 열 일부 선택, footer 만 읽기(`read_metadata`), `pre_buffer`/범위 병합, 열 폭이 I/O 에 미치는 영향, 행 저장(CSV/JSON) 과 비교 | 100 열 중 1 열을 읽을 때 footer 외에 무엇을 더 읽나? | ⬜ |
| 10 | [Bloom filter](notes/10-bloom-filter.md) | `bloom_filter_options`, BloomFilterHeader/split block bloom filter 바이트 해부, xxHash64 로 멤버십을 직접 계산, 통계가 못 거르는 랜덤 값을 bloom 이 거르는지(pyarrow 읽기 경로 vs DuckDB), ndv/fpp 와 크기 | 통계로 못 거르는 `id = 12345` 를 bloom filter 로 거를 수 있나? | ⬜ |
| 11 | [중첩 타입과 레벨](notes/11-nested-levels.md) | list/struct/map 의 Parquet 스키마(3-level list), definition/repetition level 의 의미와 페이지 바이트(RLE), null vs 빈 리스트 구분, `use_compliant_nested_type`, 중첩 열 통계/프루닝, Dremel | `[]` 과 `null` 은 파일에서 어떻게 구별되나? | ⬜ |
| 12 | [다중 파일 데이터셋](notes/12-datasets.md) | `pyarrow.dataset`, hive 파티션 디렉터리(파티션 열은 파일에 없음), 파티션 프루닝, 스키마 병합/진화(열 추가·타입 다름), `write_dataset`(`max_rows_per_file`/`basename_template`), `_metadata`, 파일 fragment 와 row group fragment | 파티션 열은 parquet 파일 안에 들어 있나? | ⬜ |
| 13 | [Arrow IPC 와 zero-copy 상호운용](notes/13-ipc-interop.md) | IPC stream/file 포맷 바이트(continuation·flatbuffer), Feather, memory map 으로 zero-copy 읽기, Parquet vs IPC 읽기 비용, pandas/polars/duckdb 와 Arrow C data interface(`__arrow_c_stream__`), `to_pandas` 복사 의미론 | memory-map 한 IPC 파일을 읽으면 메모리 할당이 얼마나 되나? | ⬜ |
| 14 | [테이블 포맷의 바닥](notes/14-table-formats.md) | Iceberg(pyiceberg) 가 쓴 parquet 의 `field_id`, Delta(deltalake) 의 add.stats 와 파일 통계, 파티션 열은 파일에 없음, DuckDB/polars 가 쓴 parquet 의 row group/인코딩 차이, Spark 가 쓴 parquet(INT96·`created_by`) | Iceberg 가 열 이름을 바꿔도 옛 parquet 을 읽는 근거는 파일 어디에 있나? | ⬜ |
| 15 | [무결성, 암호화, 운영](notes/15-integrity-encryption.md) | page checksum(CRC32) 바이트 검증과 손상 주입, footer 손상, modular encryption(열 키·footer 암호화·plaintext footer), `ParquetWriter` 스트리밍 쓰기, `use_threads`/메모리 풀 관찰, 파일 크기 가이드 | 데이터 바이트 하나가 뒤집히면 읽기가 실패하나? | ⬜ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 첫 파일 해부](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [Arrow 메모리 모델](notes/01-arrow-memory.md) | [test_01_arrow_memory.py](tests/test_01_arrow_memory.py) |
| 02 | [Parquet 파일 구조](notes/02-file-layout.md) | [test_02_file_layout.py](tests/test_02_file_layout.py) |
| 03 | [row group 과 page 크기](notes/03-row-groups-pages.md) | [test_03_row_groups_pages.py](tests/test_03_row_groups_pages.py) |
| 04 | [인코딩](notes/04-encodings.md) | [test_04_encodings.py](tests/test_04_encodings.py) |
| 05 | [Dictionary 인코딩](notes/05-dictionary.md) | [test_05_dictionary.py](tests/test_05_dictionary.py) |
| 06 | [압축](notes/06-compression.md) | [test_06_compression.py](tests/test_06_compression.py) |
| 07 | [통계와 page index](notes/07-statistics-page-index.md) | [test_07_statistics_page_index.py](tests/test_07_statistics_page_index.py) |
| 08 | [predicate pushdown](notes/08-predicate-pushdown.md) | [test_08_predicate_pushdown.py](tests/test_08_predicate_pushdown.py) |
| 09 | [컬럼 프루닝](notes/09-column-pruning.md) | [test_09_column_pruning.py](tests/test_09_column_pruning.py) |
| 10 | [Bloom filter](notes/10-bloom-filter.md) | [test_10_bloom_filter.py](tests/test_10_bloom_filter.py) |
| 11 | [중첩 타입과 레벨](notes/11-nested-levels.md) | [test_11_nested_levels.py](tests/test_11_nested_levels.py) |
| 12 | [다중 파일 데이터셋](notes/12-datasets.md) | [test_12_datasets.py](tests/test_12_datasets.py) |
| 13 | [Arrow IPC 와 zero-copy 상호운용](notes/13-ipc-interop.md) | [test_13_ipc_interop.py](tests/test_13_ipc_interop.py) |
| 14 | [테이블 포맷의 바닥](notes/14-table-formats.md) | [test_14_table_formats.py](tests/test_14_table_formats.py) (Spark 비교는 `uv sync --group spark`) |
| 15 | [무결성, 암호화, 운영](notes/15-integrity-encryption.md) | [test_15_integrity_encryption.py](tests/test_15_integrity_encryption.py) |

## 공용 헬퍼
- `tests/parquet_bytes.py`: pyarrow 없이 파일 바이트를 읽는다. `footer(data)`(Thrift compact 로 FileMetaData 디코딩), `pages(data, column_meta)`(페이지 헤더 걷기), `column_index`/`offset_index`/`bloom_filter`. 모든 장이 pyarrow 의 `metadata` 와 이 결과를 대조한다.
- `tests/conftest.py`: `write(table, **kw) -> bytes`, `read`, `pfile`, `rows(n, **extra)`, `ReadTracker`/`tracked(data)`(pyarrow 가 읽은 바이트 범위 기록), `elapsed`.
