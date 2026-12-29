# 05. 파일 읽기와 쓰기: CSV / Parquet / JSON

**한 줄 요약**: DuckDB 는 파일을 "적재" 하지 않고 **제자리에서 테이블처럼** 읽는다. CSV 는 sniffer 가 구분자·헤더·타입을 맞추고(한 값이라도 안 맞으면 VARCHAR 로 물러선다), Parquet 은 footer 통계로 **row group 과 열 chunk 단위로 필요한 바이트만** 읽으며(2.0 프로파일 `bytes_scanned`), hive 파티션 디렉터리는 **파일을 열기도 전에** 경로로 거른다(`Scanning Files 1/4`). `COPY TO` 는 반대 방향으로 같은 옵션(row group 크기, 압축, PARTITION_BY) 을 준다.

## 핵심 개념

### CSV (`test_csv_sniffer_and_rejects`)
- `sniff_csv(path)`: `Delimiter ';' / Quote '"' / NewLineDelimiter / SkipRows 0 / HasHeader true / Columns [{name,type}]` 와 그대로 복사해 쓸 `Prompt`(`FROM read_csv(..., auto_detect=false, delim=';', ...)`).
- 타입 추론은 **열의 모든 값** 이 맞아야 올라간다. `born` 에 `not-a-date` 하나, `score` 에 `x` 하나가 있으니 둘 다 VARCHAR. `types={'score':'DOUBLE'}` 로 강제하면 `ConversionException: Could not convert string "x" to 'DOUBLE'`.
- `ignore_errors=true, store_rejects=true` 면 깨진 행을 건너뛰고 `reject_errors`(line, column_name, error_type CAST, csv_line, error_message) 와 `reject_scans`(파일별 추론 결과) 테이블에 남긴다. 2 행만 적재되고 2 행이 reject 로 간다.
- `all_varchar=true` 는 추론을 끄고 전부 문자열.

### Parquet 메타데이터 (`test_parquet_metadata_functions`)
- `parquet_file_metadata`(created_by `DuckDB version v2.0.1`, num_rows, num_row_groups, format_version 1), `parquet_metadata`(row group × 열: num_values, stats_min/max, compression, encodings, 크기), `parquet_schema`, `parquet_kv_metadata`(`COPY ... (KV_METADATA {...})` 로 쓴 것). pyarrow `ParquetFile.metadata` 와 같은 수치다.
- DuckDB 가 쓴 row group 은 `ROW_GROUP_SIZE 100000` 을 줘도 **100,352 행** 이다 — 2,048 의 배수(49 벡터) 로 자른다. 문자열 저카디널리티 열은 `PLAIN_DICTIONARY`.

### Parquet 프루닝 (`test_parquet_row_group_and_column_pruning`)
| 쿼리 (100 만 행, 10 row group, 22.7 MB) | row_groups_scanned | bytes_scanned |
|---|---|---|
| `where i between 250000 and 250100` (정렬된 열) | 1/10 | 102 KB (i chunk 하나) |
| `where r between ...` (난수 열) | 10/10 | |
| `sum(i)` | 10 | 1.05 MB (i 열 전부) |
| `where s like 'ab%'` | 10 | 18.4 MB (md5 열) |

- `io.total_bytes_read`(실제 읽기) 는 footer + 해당 chunk 로 135 KB. 03장의 zonemap 과 같은 원리가 파일 밖에서도 작동한다. 열 지향 포맷의 핵심: 열 하나는 전체의 1/20.

### hive 파티션 (`test_hive_partitioned_write_and_file_pruning`)
- `COPY ... TO 'dir' (FORMAT parquet, PARTITION_BY (k, y))` → `dir/k=c0/y=0/data_0.parquet`. 파티션 열은 **파일 안에 없다**(pyarrow 스키마 `['i']`). 넣고 싶으면 `WRITE_PARTITION_COLUMNS true`.
- `read_parquet('dir/**/*.parquet')` 는 경로에서 `k`, `y` 열을 복원한다(기본 hive_partitioning 자동). `where k='c1' and y=1` → `File Filters: (k = 'c1')(y = 1)`, `Scanning Files: 1/4`. 존재하지 않는 조합이면 `0/4`, `bytes_scanned 0` — 파일을 하나도 열지 않는다. `filename=true` 로 어느 파일에서 왔는지 열을 붙인다.

### 여러 파일 (`test_glob_union_by_name`)
- glob 으로 스키마가 다른 파일을 읽으면 기본은 첫 파일 스키마로 **위치 맞춤** 이라 `schema mismatch` 오류. `union_by_name=true` 면 이름으로 합치고 빈 곳은 NULL.

### JSON 과 VARIANT (`test_json_auto_schema_and_variant`)
- `read_json` 은 샘플을 보고 `tags VARCHAR[]`, `meta STRUCT(x BIGINT, y VARCHAR)` 처럼 중첩 타입을 추론한다. 어떤 행에 없는 키는 NULL. `records=false` 면 행 전체가 STRUCT 하나.
- 2.0 **VARIANT**: 스키마 없는 반정형 값 타입. `'{"a":[1,"x",null]}'::json::variant` → `variant_typeof` = `OBJECT(a)`, 정수는 `INT32`, 문자열 `VARCHAR`, 리스트 `ARRAY(2)`, NULL 은 `VARIANT_NULL`. 열 안에서 행마다 모양이 달라도 된다(JSON 문자열과 달리 바이너리로 저장·Parquet 에 shredding).

## 헷갈렸던 점 / 함정
- 테스트용 CSV 에 일부러 깨진 값을 넣으면 sniffer 가 그 열을 통째로 VARCHAR 로 추론한다. "타입이 왜 안 잡히지" 는 대개 한두 행 때문이다. `reject_errors` 의 `line` 으로 찾는다.
- `Scanning Files 0/4` 처럼 파티션 필터로 파일을 아예 안 열면 결과 0 이 "데이터가 없어서" 인지 "경로 조합이 없어서" 인지 구별이 안 된다. 테스트는 존재하는 조합(`c1/y=1`) 과 없는 조합(`c1/y=0`) 을 둘 다 봤다.
- `filename` 은 절대 경로 문자열이라 뒤에서 자르거나 `like` 로 비교한다.

## 오해 → 실제
- **오해**: `ROW_GROUP_SIZE 100000` 이면 row group 이 정확히 10 만 행이다.
  **실제**: 100,352 행(2,048 의 배수). 마지막 row group 이 그만큼 작다 (`test_parquet_metadata_functions`).
- **오해**: VARIANT 의 정수는 `INTEGER`, NULL 은 SQL NULL 로 보인다.
  **실제**: `variant_typeof` 는 물리 타입 이름 `INT32` 를 주고 NULL 은 `VARIANT_NULL` 이라는 값이다 (`test_json_auto_schema_and_variant`).
- **오해**: 파티션 열은 파일 안에도 들어 있다.
  **실제**: 기본은 경로에만 있고 `WRITE_PARTITION_COLUMNS true` 를 줘야 파일 안에도 쓴다 (`test_hive_partitioned_write_and_file_pruning`).

## 대응 테스트
- [tests/test_05_files.py](../tests/test_05_files.py)

## 참고
- CSV: https://duckdb.org/docs/stable/data/csv/overview , sniffer https://duckdb.org/docs/stable/data/csv/auto_detection , 오류 처리 https://duckdb.org/docs/stable/data/csv/reading_faulty_csv_files
- Parquet: https://duckdb.org/docs/stable/data/parquet/overview , 메타데이터 함수 https://duckdb.org/docs/stable/data/parquet/metadata , COPY 옵션 https://duckdb.org/docs/stable/sql/statements/copy
- 파티션 쓰기/읽기: https://duckdb.org/docs/stable/data/partitioning/partitioned_writes , https://duckdb.org/docs/stable/data/partitioning/hive_partitioning
- 여러 파일: https://duckdb.org/docs/stable/data/multiple_files/overview
- JSON: https://duckdb.org/docs/stable/data/json/overview , VARIANT: https://duckdb.org/docs/stable/sql/data_types/variant
