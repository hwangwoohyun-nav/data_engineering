# 08. Delta Lake 커넥터 (deltalake 주제 연결)

**한 줄 요약**: Presto 의 Delta 커넥터는 **읽기 전용** 이다. delta-rs 가 S3 에 쓴 테이블을 메타스토어 등록 없이 `delta."$path$"."s3://..."` 로 바로 읽거나, `CREATE TABLE ... WITH (external_location)` 으로 HMS 에 이름만 등록해 읽는다(스키마는 Delta 로그에서 가져온다). `"table@v2"`/`"table@t2026-12-24 10:59:35"` 로 버전/시각을 고르고, INSERT/DELETE/CTAS 는 전부 `NOT_SUPPORTED` 다.

## 핵심 개념
- **구성**: `connector.name=delta` + `hive.metastore.uri` + `hive.s3.*`. HMS 는 "이 이름 → 이 경로" 만 알고, 스키마·파일 목록은 쿼리 때 `_delta_log/` 를 읽어 얻는다 (Delta Kernel).
- **경로로 읽기**: `SELECT * FROM delta."$path$"."s3://learn-lake/.../sales"`. 스키마 자리에 `$path$`, 테이블 자리에 경로를 쓴다. 등록 없이 임시 조회할 때 좋다.
- **등록**: `CREATE TABLE delta.<schema>.sales (dummy bigint) WITH (external_location = 's3://...')`. 열 정의는 **무시** 되고 (`DESCRIBE` 는 `id/country/amount`, `SHOW CREATE TABLE` 에도 dummy 가 없다) 파티션 열도 자동으로 안다 (`partitioned_by` 불필요). 스키마는 Delta 커넥터로 못 만들고(`does not support creating schemas`) Hive 커넥터로 만든다 — 같은 HMS 를 쓰니 `hive.<schema>` 에 만든 스키마가 `delta.<schema>` 로 보인다.
- **버전 선택**: 테이블 이름 뒤에 `@v<N>` 또는 `@t<YYYY-MM-DD HH:MM[:SS]>`. `@t` 는 **초 단위까지만** 받고(밀리초를 붙이면 `Invalid Delta table name`), 시각은 **첫 커밋 ~ 마지막 커밋 사이** 여야 한다 (앞이면 `before the earliest available version`, 뒤면 `after the latest available version` — 미래 시각도 에러). 그 시각 이전의 마지막 커밋 버전을 읽는다.
- **파티션 프루닝**: `WHERE country = 'KR'` 가 `EXPLAIN (TYPE IO)` 의 `columnConstraints` 에 잡힌다. 숨은 열 `$path` 는 없다.
- **읽기 전용**: `INSERT` → `does not support inserts`, `DELETE` → `does not support deletes`, `CREATE TABLE (…)` → `Cannot create managed Delta table`, CTAS → `does not support creating tables with data`. Trino 의 Delta 커넥터는 쓰기가 되지만 Presto 는 안 된다 (14장).
- **최신 커밋 반영**: delta-rs 가 append 하면 다음 쿼리에 바로 보인다 (로그를 매번 읽음). `DROP TABLE` 은 HMS 등록만 지우고 파일은 그대로다 (`"$path$"` 로 계속 읽힌다).
- **Hive 카탈로그에서 본 모습**: `SHOW TABLES` 엔 나오지만 `SELECT *` 는 `relation that has no columns` — HMS 엔 열 정보가 없다.

## 헷갈렸던 점 / 함정
- `@t` 에 `CURRENT_TIMESTAMP` 같은 "지금" 을 넣으면 마지막 커밋보다 뒤라서 에러다. "지금 기준 최신" 은 그냥 접미사 없이 읽는다.
- delta-rs 가 같은 초 안에 여러 버전을 커밋하면 `@t` 로는 구분이 안 된다. 테스트는 2 초 띄웠다.
- S3 에 delta-rs 로 쓰려면 `AWS_S3_ALLOW_UNSAFE_RENAME=true`(단일 writer) 와 `AWS_ALLOW_HTTP=true` 가 필요하다.

## 오해 → 실제
- **오해**: `@t` 는 분 단위 문서 예시(`@t2021-11-18 09:45`) 그대로 분까지만 받는다.
  **실제**: 초까지 받는다. 밀리초는 안 된다 (`test_register_in_metastore_takes_schema_from_delta_log`).
- **오해**: 미래 시각을 주면 최신 버전을 읽는다.
  **실제**: `after the latest available version` 에러. 범위는 첫~마지막 커밋 시각이다 (같은 테스트).
- 맞은 예측: `$path$` 경로 조회, 등록 시 열 정의 무시, 모든 쓰기 불가, DROP 은 파일 유지.

## 대응 테스트
- [tests/test_08_delta.py](../tests/test_08_delta.py)

## 참고
- Delta Lake 커넥터: https://prestodb.io/docs/current/connector/deltalake.html (`$path$`, `@v`/`@t`, 등록 DDL)
- delta-rs(deltalake) S3 storage options: https://delta-io.github.io/delta-rs/integrations/object-storage/s3/
