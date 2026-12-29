# 14. 테이블 포맷의 바닥 — Iceberg, Delta, Spark, DuckDB, polars

**한 줄 요약**: Iceberg/Delta 는 parquet 파일을 그대로 쓰되 **footer 의 통계를 자기 메타데이터(manifest/JSON 로그) 로 끌어올려** 파일을 열지 않고 프루닝하고, 스키마 진화는 Iceberg 가 `field_id`, Delta 가 이름(기본) 으로 해결한다. 엔진마다 writer 가 달라 같은 테이블도 파일 바닥(압축·인코딩·페이지 버전·메타데이터·타임스탬프 표현) 이 다르며, pyarrow 는 전부 읽지만 Spark 는 pyarrow 의 ns timestamp 를 못 읽는다.

## 핵심 개념
### Iceberg (pyiceberg 0.12, SqlCatalog/sqlite)
- 데이터 파일은 pyarrow 로 쓴다 (`created_by parquet-cpp-arrow 27`, zstd 기본). 스키마 요소마다 **`field_id`** (`id 1, cat 2, v 3, s 4, s.a 5`) 가 박힌다 — 열의 정체성은 이름이 아니라 번호.
- manifest(avro) 의 `DataFile` 에 `record_count`, `lower_bounds/upper_bounds`(field_id → 바이트: int64 LE, 문자열 raw), `null_value_counts`, `column_sizes`, `split_offsets`(row group 시작 offset) 가 들어간다 = 07장 footer 통계의 복제. `scan(row_filter=…).plan_files()` 는 footer 를 읽지 않고 manifest 만으로 2 파일 중 1 개를 고른다.
- **스키마 진화**: `rename_column("v","value")` 뒤에도 파일은 `v` 인 채 id 3 으로 읽는다(재작성 없음). `add_column` 은 옛 파일에서 null. `delete_column("cat")` 후 같은 이름을 다시 `add_column` 하면 **id 7** 이 되어 옛 `cat`(id 2) 데이터는 보이지 않는다 — 이름 기반이면 되살아났을 데이터가 id 기반에선 사라진다.

### Delta (delta-rs 1.7)
- `part-00000-<uuid>-c000.snappy.parquet` + `_delta_log/00000000000000000000.json`. `created_by delta-rs version py-1.7.0`, snappy, page index 있음, **field_id 없음**(column mapping 을 켜기 전엔 이름 기반).
- 로그의 `add` 액션에 `stats` JSON: `numRecords`, `minValues/maxValues/nullCount` 가 **중첩 필드까지**(`"s":{"a":0}`) — 역시 footer 통계의 복제. `metaData.schemaString` 은 Spark 스키마 JSON, `protocol {minReaderVersion:1, minWriterVersion:2}`. `DeltaTable.file_uris([("id",">=",1500)])` 가 로그 stats 로 파일을 거른다.
- `dt.alter` 엔 `add_columns` 는 있지만 rename 은 없다(column mapping 필요).

### writer 별 파일 바닥
| writer | created_by | 버전 | 압축 | 인코딩 | 루트 이름 | ARROW:schema | page index |
|---|---|---|---|---|---|---|---|
| pyarrow 27 | parquet-cpp-arrow | 2.6 (v2 페이지) | snappy | PLAIN/RLE/RLE_DICTIONARY | schema | ○ | 기본 ○ |
| DuckDB 2.0 | DuckDB version v2 | 1.0 | snappy | 정수 PLAIN, 문자열 **PLAIN_DICTIONARY**(옛 enum) | duckdb_schema | × | × |
| polars 2.2 | Polars (python) | 1.0 | zstd | PLAIN/RLE/RLE_DICTIONARY | root | ○ | ○ |
| Spark 4.1 (parquet-mr 1.16) | parquet-mr | 1.0 (DATA_PAGE v1) | snappy | PLAIN_DICTIONARY + BIT_PACKED + RLE | spark_schema | × (`org.apache.spark.sql.parquet.row.metadata`, `org.apache.spark.version`) | ○ |
- polars 는 문자열을 `large_string` 으로 읽어 `Table.equals` 가 False (값은 같다, `cast` 하면 True).
- Spark 는 `_SUCCESS` 와 `.crc` 파일을 같이 쓴다 (12장 `ignore_prefixes` 가 거른다). row group 은 행 수가 아니라 `parquet.block.size`(바이트) 로 자른다 (4 MiB → 6 개 × 347,096 행). `explain` 의 `PushedFilters: [IsNotNull(id), GreaterThan(id,990)]`.

### timestamp 상호운용 (Spark ↔ pyarrow)
- Spark 기본 출력은 **INT96** (deprecated 물리 타입): min/max 통계 없음, pyarrow 는 `timestamp[ns]` 로 읽는다.
- pyarrow 의 `timestamp[ns]` 파일은 Spark 가 **`PARQUET_TYPE_ILLEGAL: INT64 (TIMESTAMP(NANOS,false))`** 로 거부 → `coerce_timestamps="us"`. naive(`isAdjustedToUTC=false`) 는 Spark 4 에서 `timestamp_ntz`, tz 가 있어야(`pa.timestamp("us","UTC")`) `timestamp`(LTZ).
- `uint8` → `smallint`, `uint64` → `decimal(20,0)` (한 단계 넓은 부호 타입). list 의 `element`/`item` 이름은 둘 다 읽는다.
- pandas naive timestamp 를 `spark.createDataFrame` 에 넣으면 **파이썬 로컬 tz(KST)** 로 해석해 UTC 로 저장 → 9 시간 밀린다. `utc=True` 로 tz-aware 하게 넣거나 `TZ=UTC`.

## 헷갈렸던 점 / 함정
- Iceberg 의 "열 삭제 후 같은 이름 재추가 = 새 열" 은 의도된 동작이다. 되살리려면 삭제 대신 rename 으로 보관한다.
- parquet-mr 의 `encodings` 튜플 순서는 비결정적(집합) 이다. set 으로 비교.
- Spark 세션 `timeZone` 설정은 createDataFrame 의 naive → instant 변환엔 영향이 없다 (파이썬 쪽에서 `time.mktime`).

## 오해 → 실제
- **오해**: Spark 4 는 nanos timestamp 를 읽을 수 있을 것이다.
  **실제**: `PARQUET_TYPE_ILLEGAL`. pyarrow 쪽에서 us 로 강제해야 한다. `test_spark_parquet_mr_writer_and_interop`.
- **오해**: `spark.sql.session.timeZone=UTC` 면 naive 타임스탬프가 그대로 저장된다.
  **실제**: pyspark 가 파이썬 로컬 tz 로 변환해 15:00 (전날) 으로 저장됐다. tz-aware 로 넣어야 한다.
- **오해**: DuckDB 도 정수 열을 dictionary 인코딩할 것이다.
  **실제**: 정수/실수는 PLAIN, 문자열만 PLAIN_DICTIONARY. `test_duckdb_and_polars_writers`.

## 대응 테스트
- [tests/test_14_table_formats.py](../tests/test_14_table_formats.py) — Spark 테스트는 `uv sync --group spark` + Java 17 없으면 skip. Spark 임시 파일은 `.spark/`(gitignore).

## 참고
- Iceberg 스펙 (manifest, field id, schema evolution): https://iceberg.apache.org/spec/
- Delta 프로토콜 (add 액션 stats, column mapping): https://github.com/delta-io/delta/blob/master/PROTOCOL.md
- Spark Parquet 옵션 (outputTimestampType, block.size): https://spark.apache.org/docs/latest/sql-data-sources-parquet.html
- pyiceberg: https://py.iceberg.apache.org/ · delta-rs: https://delta-io.github.io/delta-rs/
