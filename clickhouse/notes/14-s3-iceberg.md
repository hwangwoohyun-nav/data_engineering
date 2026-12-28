# 14. 외부 데이터: S3, Parquet, Iceberg

한 줄 요약: `s3()` 테이블 함수는 버킷의 CSV/Parquet 을 **테이블로 만들지 않고 바로 조회** 한다(확장자로 포맷, 내용으로 스키마 추론, glob, `_file/_path/_size` 가상 열). Parquet 은 row group 통계로 푸시다운돼 1/10 만 읽고, `count()` 는 메타데이터로 끝난다. 쓰기는 `INSERT INTO FUNCTION s3(...)` 인데 기존 객체 덮어쓰기는 기본 거부다. Iceberg 는 `iceberg()` 함수로 경로를 직접 읽거나 `DataLakeCatalog`(REST) DB 로 카탈로그째 붙이고, 26.x 는 `allow_insert_into_iceberg` 로 **쓰기와 테이블 생성** 까지 되어 pyiceberg 와 양방향으로 커밋을 주고받는다.

## 핵심 개념

### s3() 읽기
- `s3('http://rustfs:9000/learn/csv/*.csv', key, secret)`: 포맷은 확장자로, 스키마는 앞부분을 읽어 추론(`DESCRIBE` 로 확인, `Nullable(Int64)` 식). `s3(url, key, secret, 'CSVWithNames', 'id UInt32, …')` 로 명시할 수 있다. glob `*`, `{a,b}`, `**`. 가상 열 `_file`, `_path`, `_size`.
- 추론 결과와 파일 행 수는 `system.schema_inference_cache` 에 캐시된다(`schema_inference_use_cache_for_s3`).
- **Parquet 푸시다운**: `WHERE id BETWEEN 5000 AND 5100` 이 10만 행(row group 1만 행 × 10) 중 1만 행만 읽는다(`input_format_parquet_filter_push_down`, 26.x 네이티브 리더 v3 기본). 끄면 전부. `count()` 는 푸터 메타데이터만 읽어 13바이트.

### s3() 쓰기
- `INSERT INTO FUNCTION s3(url, key, secret, 'Parquet') SELECT …`. 같은 키가 있으면 `Code: 36`; `s3_truncate_on_insert = 1`(덮어쓰기) 또는 `s3_create_new_file_on_insert = 1`(`data.1.parquet` 처럼 번호 붙은 새 파일). `PARTITION BY grp` + 경로의 `{_partition_id}` 로 파일을 나눈다.
- `S3` 엔진 테이블은 "경로에 고정된 s3()" 다. glob 경로면 읽기 전용(`Code: 291`), 단일 파일이면 같은 쓰기 규칙. mutation 불가(`Code: 48`). glob 테이블은 새로 생긴 파일을 즉시 본다.

### file() / url()
- `file('f.csv')` 는 서버의 `user_files_path`(이 환경 `/learn-data/`) 아래만 읽는다(밖은 `Code: 291`). `url(...)` 은 임의 HTTP 를 테이블로 보지만 S3 서명은 모른다(비공개 버킷은 403 → `Code: 86`).

### Iceberg 읽기
- `iceberg('http://rustfs:9000/warehouse/ns/table', key, secret)`(= `icebergS3`): 최신 메타데이터 파일을 찾아 현재 스냅샷을 읽는다. required 열은 non-Nullable 로 매핑. 시간 여행은 설정 `iceberg_snapshot_id` / `iceberg_timestamp_ms`.
- 스키마 진화(열 추가) 는 옛 파일에서 NULL 로 읽히고, pyiceberg 의 `delete`(overwrite 스냅샷) 도 반영된다. 파티션 프루닝/통계 설정(`use_iceberg_partition_pruning` 등) 은 기본 켜짐.

### REST 카탈로그 DB (`DataLakeCatalog`)
- `CREATE DATABASE ice ENGINE = DataLakeCatalog('http://iceberg-rest:8181') SETTINGS catalog_type = 'rest', warehouse = 'warehouse', storage_endpoint = 'http://rustfs:9000/warehouse', aws_access_key_id = …, aws_secret_access_key = …`. 테이블 이름은 `` ice.`ns.table` `` 하나로. `SHOW CREATE TABLE` 은 `ENGINE = Iceberg('…/warehouse/ns/table/')`.
- `system.iceberg_history`(스냅샷 계보, operation/summary), `system.iceberg_metadata_log`.
- **쓰기**: `INSERT` 는 `Code: 344` → `allow_insert_into_iceberg = 1`(26.12 beta). 커밋이 REST 카탈로그를 거쳐 pyiceberg 에서 새 append 스냅샷으로 보인다. `CREATE TABLE ice.`ns.t` (…) ENGINE = IcebergS3` 로 카탈로그에 테이블을 만들고 `DROP TABLE` 로 지운다(카탈로그에서도 사라진다). compaction/expire 설정도 있지만 실험 단계.

## 헷갈렸던 점 / 함정
- 호스트에서 쓰는 RustFS 주소(`127.0.0.1:19020`) 와 ClickHouse 컨테이너가 쓰는 주소(`rustfs:9000`) 가 다르다. pyiceberg 는 전자, SQL 안의 URL 은 후자.
- `url()` 로 S3 객체를 읽으려 하면 403 이다. S3 는 `s3()`.
- Iceberg `location` 은 `s3://warehouse/…` 인데 ClickHouse 엔 `http://rustfs:9000/warehouse/…` 로 바꿔 준다(`iceberg()` 의 첫 인자는 HTTP(S) URL).

## 오해 → 실제
- 오해: `INSERT INTO FUNCTION s3(...)` 는 같은 키를 덮어쓴다. → 실제: 기본은 `Code: 36` 거부. `s3_truncate_on_insert` 또는 `s3_create_new_file_on_insert`.
- 오해: ClickHouse 는 Iceberg 를 읽기만 한다. → 실제: 26.12 는 플래그 하나로 INSERT/CREATE/DROP 이 REST 카탈로그에 커밋된다.

## 대응 테스트
- [tests/test_14_s3_iceberg.py](../tests/test_14_s3_iceberg.py) (RustFS/Iceberg REST 가 없으면 skip)

## 참고
- s3 테이블 함수/엔진: https://clickhouse.com/docs/sql-reference/table-functions/s3 , https://clickhouse.com/docs/engines/table-engines/integrations/s3
- 스키마 추론: https://clickhouse.com/docs/interfaces/schema-inference , Parquet 포맷 설정: https://clickhouse.com/docs/interfaces/formats/Parquet
- file()/url(): https://clickhouse.com/docs/sql-reference/table-functions/file , https://clickhouse.com/docs/sql-reference/table-functions/url
- Iceberg 테이블 함수/엔진: https://clickhouse.com/docs/sql-reference/table-functions/iceberg , https://clickhouse.com/docs/engines/table-engines/integrations/iceberg
- DataLakeCatalog: https://clickhouse.com/docs/engines/database-engines/datalakecatalog , REST 카탈로그 가이드: https://clickhouse.com/docs/use-cases/data-lake/rest-catalog
