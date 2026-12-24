# 12. 외부 카탈로그: Iceberg 와 데이터 레이크

**한 줄 요약**: `CREATE EXTERNAL CATALOG` 로 Iceberg REST 카탈로그를 붙이면 StarRocks 는 **데이터를 복사하지 않고** S3 의 Parquet 을 바로 읽고 쓴다(카탈로그.DB.테이블 3단 이름, 내부 테이블과 조인 가능). 대신 FE 가 테이블 메타데이터를 캐시하므로 다른 엔진(pyiceberg)이 커밋한 스냅샷은 **`REFRESH EXTERNAL TABLE` 전엔 안 보인다**(백그라운드 갱신은 수십 초 뒤). StarRocks 의 INSERT/DELETE/INSERT OVERWRITE/TRUNCATE/CREATE/DROP 은 전부 Iceberg 스냅샷·카탈로그 커밋으로 남아 pyiceberg 에서 바로 보인다.

## 핵심 개념
- **카탈로그 만들기**: `"type"="iceberg", "iceberg.catalog.type"="rest", "iceberg.catalog.uri"=..., "iceberg.catalog.warehouse"="s3://warehouse/"` + S3 접근(`aws.s3.endpoint/access_key/secret_key/region`, RustFS 라 `aws.s3.enable_path_style_access=true`). `SHOW CATALOGS` 에 `Type=Iceberg`. Iceberg namespace 가 `SHOW DATABASES FROM <catalog>` 의 DB 로 보인다. 주소는 **FE/BE 컨테이너 기준** (`http://iceberg-rest:8181`, `http://rustfs:9000`).
- **복사 없음**: `SHOW CREATE TABLE` 에 `"location"="s3://warehouse/<ns>/users"` 만 있고 `DISTRIBUTED BY`/버킷/복제본이 없다. Iceberg `string` 은 `varchar(1073741824)` 로, `required` 는 `NOT NULL` 로 매핑.
- **메타데이터 캐시**: FE 가 테이블(현재 스냅샷) 메타데이터를 캐시한다. pyiceberg 로 append 한 직후 `count(*)` 는 옛 값. `REFRESH EXTERNAL TABLE <catalog>.<db>.<table>` 로 즉시 갱신하거나, 최근 접근한 테이블은 백그라운드(`enable_background_refresh_connector_metadata=true`)가 알아서 갱신한다(이 환경에선 30초 안쪽). StarRocks 자신이 쓴 변경은 즉시 보인다.
- **쓰기 = Iceberg 스냅샷**: `INSERT INTO <catalog>.<db>.<table>` 은 append 스냅샷(summary 에 `"engine-name":"StarRocks"`, Iceberg 1.10.0 라이브러리). `<table>$snapshots/$history/$files/$partitions/$manifests/$refs` 메타데이터 테이블로 본다. `FOR VERSION AS OF <snapshot_id>` 로 시간 여행. append 마다 Parquet 파일 하나.
- **DDL/DML**: `CREATE TABLE <catalog>.<db>.events (id INT, v DOUBLE, dt DATE) PARTITION BY (dt)` (파티션 열은 뒤쪽, pyiceberg 에선 `identity` 변환으로 보임, S3 경로는 `data/dt=2026-01-01/...`). `DELETE ... WHERE` 와 `INSERT OVERWRITE`(파티션 교체), `TRUNCATE`, `DROP TABLE`/`DROP DATABASE` 가 되고 **`UPDATE` 는 안 된다** ("table ... does not support update"). 스냅샷 operation 은 `append → delete → overwrite`.
- **조인/세션**: `<catalog>.<db>.<t>` 와 `default_catalog.<db>.<t>` 를 한 쿼리에서 조인. `SET CATALOG ice; USE ns;` 뒤엔 짧은 이름으로 쓰고 `SELECT catalog()` 로 현재 카탈로그 확인.

## 헷갈렸던 점 / 함정
- 웨어하우스 버킷(`warehouse`) 은 아무도 안 만들어 준다. 테스트가 boto3 로 만든다.
- pyiceberg 에서 `s3fs` extra 는 이 프로젝트의 boto3 핀과 충돌해 설치 못 했다. `pyiceberg[pyarrow]` 만으로도 `s3.endpoint` 등의 설정으로 S3 를 읽고 쓴다(pyarrow FileIO).
- 캐시 때문에 "pyiceberg 로 썼는데 StarRocks 에 없다" 가 자주 생긴다. 테스트/ETL 에서 다른 엔진이 쓴 뒤 바로 읽어야 하면 `REFRESH EXTERNAL TABLE`.
- 외부 카탈로그 테이블엔 `UPDATE` 가 없다. 필요하면 `DELETE` + `INSERT` 또는 `INSERT OVERWRITE`.

## 오해 → 실제 (테스트로 확인)
- **오해**: StarRocks 가 외부 테이블을 쓰려면 먼저 내부로 복사(CTAS)해야 한다.
  **실제**: `INSERT INTO ice.ns.users` 가 바로 Iceberg 스냅샷으로 커밋되고 pyiceberg 에서 즉시 읽힌다. (`test_starrocks_writes_are_iceberg_snapshots`)
- **오해**: 다른 엔진이 커밋한 스냅샷은 다음 쿼리에서 바로 보인다.
  **실제**: 캐시된 스냅샷을 읽는다(2 행 그대로). `REFRESH EXTERNAL TABLE` 또는 수십 초 뒤 백그라운드 갱신. (`test_pyiceberg_commits_are_stale_until_refresh`)
- **오해**: Iceberg 테이블도 `UPDATE` 가 된다(내부 PK 테이블처럼).
  **실제**: "does not support update". DELETE/OVERWRITE 만. (`test_ddl_and_dml_from_starrocks`)

## 대응 테스트
- [tests/test_12_external_catalog.py](../tests/test_12_external_catalog.py) (`docker-compose.yml` 의 `iceberg-rest`(`127.0.0.1:18182`) + RustFS + `.env` 가 없으면 skip)

## 참고
- Iceberg catalog: https://docs.starrocks.io/docs/data_source/catalog/iceberg/iceberg/
- Iceberg DDL/DML: https://docs.starrocks.io/docs/data_source/catalog/iceberg/DDL/ , https://docs.starrocks.io/docs/data_source/catalog/iceberg/DML/
- 메타데이터 테이블: https://docs.starrocks.io/docs/data_source/catalog/iceberg/iceberg_meta_table/
- 시간 여행: https://docs.starrocks.io/docs/data_source/catalog/iceberg/iceberg_timetravel/
- REFRESH EXTERNAL TABLE: https://docs.starrocks.io/docs/sql-reference/sql-statements/table_bucket_part_index/REFRESH_EXTERNAL_TABLE/
