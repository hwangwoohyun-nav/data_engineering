# 14. 데이터 엔지니어링 연계: pyarrow·DuckDB·Polars·pyiceberg

**한 줄 요약**: S3 호환이라 AWS 용 클라이언트가 **엔드포인트·경로 스타일·리전·HTTP 허용** 네 가지만 바꾸면 그대로 붙는다. Parquet 읽기는 HEAD + Range GET(206) 몇 번으로 푸터와 필요한 컬럼 청크만 가져오므로(전체 다운로드 없음) 객체 저장소 위의 열 지향 포맷이 효율적이고, hive 파티션(`cat=a/`) 은 prefix 로 가지치기된다. Iceberg 테이블은 데이터·메타데이터 전부가 객체로 놓이고 카탈로그(여기선 SQLite) 가 현재 metadata.json 위치만 가리킨다.

## 핵심 개념
| 클라이언트 | 연결 설정 | 메모 |
|---|---|---|
| pyarrow `S3FileSystem` | `endpoint_override="http://host:port", scheme="http", region, access_key/secret_key` | `write_dataset(..., partitioning=hive)` 은 디렉터리 마커(`part/`, `part/cat=a/`) 객체도 만든다. `ds.dataset(partitioning="hive")` 로 읽는다 |
| DuckDB httpfs | `CREATE SECRET (TYPE s3, ENDPOINT 'host:port', URL_STYLE 'path', USE_SSL false, REGION ...)` | `read_parquet('s3://b/**/*.parquet', hive_partitioning=true)`, `COPY ... TO 's3://...'`(multipart), `glob('s3://b/**')` |
| Polars | `storage_options={"aws_endpoint_url", "aws_access_key_id", "aws_secret_access_key", "aws_region", "aws_allow_http": "true"}` | object_store 기반. `aws_allow_http` 없으면 http 엔드포인트를 거부한다. `scan_parquet(hive_partitioning=True)` |
| pyiceberg `SqlCatalog` | `warehouse="s3://b/warehouse"`, `s3.endpoint`, `s3.access-key-id`, `s3.secret-access-key`, `s3.region`, `s3.path-style-access=true` | 카탈로그 DB 는 따로(SQLite/PG/REST). `create_table` → `metadata/00000-*.metadata.json`, `append` → 데이터 parquet + manifest(`*-m0.avro`) + manifest list(`snap-*.avro`) + `00001-*.metadata.json` |

- **읽기 패턴** (`test_parquet_read_is_head_plus_range_gets`): `mc admin trace` 로 보면 pyarrow 의 `read_table(columns=[...])` 은 `HeadObject`(크기) → `GetObject 206`(푸터) → `GetObject 206`(필요한 row group/컬럼) 이고 `GetObject 200`(전체) 은 없다. 작은 파일을 많이 만들면 파일마다 이 왕복이 반복되므로 **파일 크기(수십~수백 MB) 와 row group 크기** 가 성능의 핵심이다. 13장의 메트릭/트레이스로 `GetObject`/`HeadObject` 수를 보면 파이프라인의 I/O 패턴을 진단할 수 있다.
- **경로 스타일**: MinIO 는 기본 path-style(`http://host/bucket/key`). virtual-host(`bucket.host`) 를 쓰려면 `MINIO_DOMAIN` 과 와일드카드 DNS 가 필요하다. 클라이언트마다 path-style 옵션 이름이 다르다(`URL_STYLE 'path'`, `s3.path-style-access`, boto3 `addressing_style`).
- **ETag/체크섬**: 멀티파트로 쓰인 파일(DuckDB `COPY`, 큰 파일) 의 ETag 는 md5 가 아니다(02장). 무결성은 `x-amz-checksum-*` 나 Parquet 자체의 페이지 체크섬으로.
- **자격 증명**: 파이프라인엔 루트가 아니라 07장의 서비스 계정(버킷 prefix 로 제한한 정책) 을 준다. 대부분의 클라이언트는 `AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY/AWS_ENDPOINT_URL` 환경 변수도 읽는다.
- 이 레포의 다른 주제들과의 연결: iceberg(REST 카탈로그 + RustFS), trino/presto/hive/starrocks/clickhouse 의 S3 설정은 모두 같은 네 가지(엔드포인트·path style·리전·키) 다. Spark 는 `fs.s3a.endpoint`/`fs.s3a.path.style.access=true`(hadoop 주제 14장).

## 헷갈렸던 점 / 함정
- Polars 는 `aws_allow_http` 가 없으면 "HTTP 는 허용되지 않음" 오류. DuckDB 는 `USE_SSL false`, pyarrow 는 `scheme="http"` — 각자 다른 이름으로 같은 것을 묻는다.
- pyarrow `write_dataset` 이 만드는 디렉터리 마커 객체(`part/`) 는 다른 도구가 "빈 파일" 로 오해할 수 있다(01장). DuckDB/Polars 는 `*.parquet` glob 이라 무시한다.
- DuckDB 의 `ENDPOINT` 는 스킴 없이 `host:port`, pyarrow 는 스킴 없이 + `scheme=`, Polars/pyiceberg 는 스킴 포함 URL.
- pyiceberg 는 S3 를 pyarrow FileIO 로 읽으므로 `s3.*` 키 이름이 pyarrow 와 다르다(`s3.endpoint` 는 URL).

## 오해 → 실제 (테스트로 확인)
- **오해**: pyarrow 가 Parquet 한 컬럼만 읽어도 객체 전체를 받아 온다.
  **실제**: HEAD + Range GET(206) 몇 번뿐, 200 GET 은 없다. (`test_parquet_read_is_head_plus_range_gets`)
- **오해**: `ds.write_dataset` 은 파일 객체만 만든다.
  **실제**: `part/`, `part/cat=a/` 디렉터리 마커도 만든다. (`test_pyarrow_parquet_and_hive_dataset`)

## 대응 테스트
- [tests/test_14_data_engineering.py](../tests/test_14_data_engineering.py)

## 참고
- pyarrow S3FileSystem: https://arrow.apache.org/docs/python/generated/pyarrow.fs.S3FileSystem.html , dataset 쓰기: https://arrow.apache.org/docs/python/dataset.html#writing-datasets
- DuckDB httpfs/S3: https://duckdb.org/docs/stable/core_extensions/httpfs/s3api , secrets: https://duckdb.org/docs/stable/configuration/secrets_manager
- Polars cloud storage: https://docs.pola.rs/user-guide/io/cloud-storage/ , object_store AWS 옵션: https://docs.rs/object_store/latest/object_store/aws/enum.AmazonS3ConfigKey.html
- pyiceberg 설정: https://py.iceberg.apache.org/configuration/#s3 , SqlCatalog: https://py.iceberg.apache.org/configuration/#sql-catalog
- MinIO 와 분석 엔진(아카이브 문서): https://github.com/minio/docs/tree/main/source/integrations
