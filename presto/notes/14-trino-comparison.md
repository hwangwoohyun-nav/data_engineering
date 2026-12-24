# 14. Trino 와 비교

**한 줄 요약**: PrestoDB 0.300 과 Trino 484 는 같은 HMS/S3 위의 Hive·Iceberg 테이블을 서로 읽고 쓸 수 있지만(메타데이터와 파일 포맷이 같으니까), 프로토콜 헤더(`X-Presto-*` vs `X-Trino-*`)·타입 정밀도·문법(`WITH FUNCTION`, `ALTER TABLE EXECUTE`)·커넥터 기능(Delta 쓰기, 집계 푸시다운) 은 갈라져 있다. 클라이언트 라이브러리도 서로 쓸 수 없다.

## 핵심 개념
- **구성**: `docker compose --profile compare up -d` 로 `trinodb/trino:484` 단일 노드(18093) 를 Presto 와 같은 HMS·RustFS·PostgreSQL 에 붙인다. 카탈로그 설정 문법이 다르다: Presto `hive-hadoop2` + `hive.s3.*` ↔ Trino `hive` + `fs.s3.enabled=true` + `s3.*`, Presto `delta` ↔ Trino `delta_lake`, Presto `iceberg.catalog.type=hive` ↔ Trino `hive_metastore`. Trino 이미지엔 `grep` 이 없어 healthcheck 는 `/usr/lib/trino/bin/health-check`.
- **프로토콜**: 같은 `/v1/statement` 이지만 사용자 헤더가 `X-Presto-User` / `X-Trino-User` 다. Presto 에 `X-Trino-User` 만 보내면 400 `User must be set`, Trino 에 `X-Presto-User` 만 보내면 401. 따라서 `prestodb` 클라이언트로 Trino 에, `trino` 클라이언트로 Presto 에 붙을 수 없다. Presto 엔 `version()` 함수가 없다 (`/v1/info` 로 본다).
- **타입/문법**: Presto 의 timestamp 는 정밀도가 없다(`timestamp`, `timestamp with time zone`, 밀리초 고정, `current_timestamp(3)` 은 `non-default precision not yet supported`). Trino 는 `timestamp(3)`, 리터럴은 `timestamp(0)`. Trino 의 인라인 함수 `WITH FUNCTION f(...) RETURN ...` 와 `ALTER TABLE ... EXECUTE optimize` 는 Presto 에 없다. 산술·decimal 추론·ROW 접근·JSON·UNNEST·문자열 함수 결과는 같고, `LIMIT ... OFFSET` 순서 오류도 같다(둘 다 `OFFSET n LIMIT m`).
- **파이썬 클라이언트**: `presto-python-client` 는 서버 JSON 을 그대로 돌려준다 — DATE 는 `'2024-01-02'` 문자열, decimal 은 `'2.50'`, array 는 `'[ 1, 2, 3 ]'` 문자열, timestamp with time zone 은 문자열. `trino` 클라이언트는 `datetime.date`/`Decimal`/`list`/tz-aware `datetime` 으로 변환한다. Presto 에서 타입이 필요하면 `cursor.description` 을 보고 직접 변환해야 한다.
- **Hive 상호 운용**: 한쪽이 CTAS 한 테이블(ORC 기본 / Trino 는 `format='PARQUET'` 지정) 을 다른 쪽이 바로 읽고 INSERT 도 된다. `SHOW CREATE TABLE` 은 둘 다 `external_location` + `format` 으로 보여준다 (HMS 4 가 EXTERNAL 로 등록). 비트랜잭션 테이블의 행 DELETE/UPDATE 는 둘 다 거부하지만 메시지가 다르다 (Presto `only supports delete where one or more partitions are deleted entirely` / `does not support update`, Trino `only supported for transactional tables`).
- **Iceberg 상호 운용**: Presto 가 만든 format-version 2 테이블에 Presto DELETE, Trino UPDATE/MERGE 를 섞어도 양쪽 결과가 같고 `$snapshots` 의 operation 열(`append, delete, overwrite, delete`) 도 같다. 테이블 속성 표기는 다르다: Presto 는 Iceberg 속성 이름 그대로(`"format-version"`, `"write.delete.mode"`), Trino 는 자기 이름(`format_version`, `compression_codec`). Trino 의 `EXECUTE optimize` 로 compaction 한 뒤에도 Presto 가 같은 23행을 읽는다.
- **Delta**: Presto 커넥터는 읽기 전용(`does not support inserts`), Trino 는 CTAS/INSERT 가 된다. 시간 여행 문법이 다르다 — Presto `"d@v0"` 테이블 이름 접미사, Trino `FOR VERSION AS OF 0` 와 `"d$history"` 메타 테이블 (Presto 엔 없음).
- **푸시다운**: 같은 `GROUP BY ... WHERE` 를 PostgreSQL 커넥터에 던지면 Presto 계획엔 `FilterProject` 와 `Aggregate` 가 남지만(행을 가져와 자기가 집계), Trino 계획은 `TableScan` 만 남는다(집계까지 JDBC 로 밀어 넣음). 결과는 같다.

## 헷갈렸던 점 / 함정
- Hive 와 Iceberg 카탈로그가 같은 HMS 를 보므로 **스키마 이름 공간이 공유**된다. `hive.x` 를 만든 뒤 `iceberg.x` 를 만들면 `Schema already exists`.
- 비교 스크립트에서 Presto → Trino 순으로 같은 DML 을 돌리면 두 번째 실행은 이미 바뀐 테이블을 본다 (DELETE 가 0행). 엔진 차이가 아니라 순서 효과다.
- 비교용 Trino 노드의 `/v1/info` 는 `"starting":false` 를 돌려주지만 컨테이너 안에 grep 이 없어 Presto 와 같은 healthcheck 를 쓰면 영원히 unhealthy 다.

## 오해 → 실제
- **오해**: 둘 다 `/v1/statement` 프로토콜이니 `prestodb` 클라이언트로 Trino 에 붙을 수 있다.
  **실제**: 헤더 접두어가 달라 400/401 이다 (`test_protocol_headers_and_clients_are_not_interchangeable`).
- **오해**: Presto 가 만든 Iceberg v2 테이블에 Trino 가 UPDATE 하면 Presto 가 못 읽는다.
  **실제**: 둘 다 같은 merge-on-read 스펙을 따라 읽는다 (`test_iceberg_v2_table_accepts_dml_from_both_engines`).
- 맞은 예측: Delta 쓰기는 Trino 만, 집계 푸시다운은 Trino 만, 타임스탬프 정밀도 차이, 파이썬 클라이언트의 변환 차이.

## 대응 테스트
- [tests/test_14_trino_comparison.py](../tests/test_14_trino_comparison.py) (`docker compose --profile compare up -d` 가 없으면 skip)

## 참고
- Presto 클라이언트 프로토콜: https://prestodb.io/docs/current/develop/client-protocol.html
- Trino 클라이언트 프로토콜: https://trino.io/docs/current/develop/client-protocol.html
- Presto Delta 커넥터(읽기 전용): https://prestodb.io/docs/current/connector/deltalake.html , Trino Delta Lake: https://trino.io/docs/current/connector/delta-lake.html
- Presto Iceberg: https://prestodb.io/docs/current/connector/iceberg.html , Trino Iceberg: https://trino.io/docs/current/connector/iceberg.html
- Trino 푸시다운: https://trino.io/docs/current/optimizer/pushdown.html
