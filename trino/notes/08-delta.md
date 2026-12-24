# 08. Delta Lake 커넥터 (deltalake 주제 연결)

**한 줄 요약**: Delta 테이블은 `_delta_log` 가 곧 진실이라 **delta-rs 가 쓴 테이블을 `register_table` 로 등록만 하면 Trino 가 읽고, Trino 의 INSERT/UPDATE/DELETE 는 새 버전 커밋이 되어 delta-rs 가 바로 본다**. Trino 는 UPDATE/DELETE 를 MERGE 로 기록하고, deletion vector 와 CDF 도 양쪽이 같은 로그로 읽는다.

## 핵심 개념
- **등록 vs 생성**: S3 에 `_delta_log` 가 있어도 메타스토어가 모르면 `SHOW TABLES` 에 없다. `CALL delta.system.register_table(schema, table, location)` 이 정의만 얹고, `unregister_table` 은 정의만 뗀다(데이터·로그는 그대로). 등록 뒤 delta-rs 가 append 하면 Trino 는 로그를 다시 읽어 바로 본다. `$history` 에 delta-rs 의 commitInfo(`WRITE`)가 보인다 (`test_register_table_written_by_delta_rs`).
- **Trino DML → delta-rs**: CTAS(버전 0) 뒤 INSERT/UPDATE/DELETE 가 버전 1~3 이 되고 delta-rs `DeltaTable.version()`/`history()` 로 보인다. commitInfo 의 `engineInfo = trino-version/484`. **UPDATE 와 DELETE 의 operation 은 `MERGE`** 다(Trino 가 둘 다 MERGE 싱크로 실행). `FOR VERSION AS OF 0` 타임 트래블. DV 가 없으면 copy-on-write 라 버전 0 의 파일은 현재 버전에 남지 않는다 (`test_trino_dml_is_visible_to_delta_rs`).
- **Deletion vector**: `WITH (deletion_vectors_enabled = true)` 로 만들면 DELETE 가 파일을 다시 쓰지 않고 DV 만 더한다(파일 목록 동일, 프로토콜 reader v3 + `deletionVectors` feature). delta-rs 의 pyarrow 엔진은 DV 테이블을 거부하고 **`engine="datafusion"`** 으로 읽어야 한다 (`test_deletion_vectors_are_read_by_both`). deltalake 주제 07장(delta-rs 는 DV 읽기만)과 이어진다.
- **Change Data Feed**: `change_data_feed_enabled = true` 테이블은 `TABLE(delta.system.table_changes(schema, table, since_version))` 로 `_change_type`(insert/update_preimage/update_postimage/delete), `_commit_version` 을 준다. delta-rs 의 `load_cdf()` 와 같은 내용이다(arro3 결과는 `pa.table()` 로 변환) (`test_change_data_feed`).
- **VACUUM**: `CALL delta.system.vacuum(schema, table, retention)` 은 Iceberg 처럼 최소 보존(기본 7일)에 막히고 세션 `delta.vacuum_min_retention = '0s'` 로 푼다. vacuum 은 **커밋을 남기지 않는다**(버전 그대로). 지운 뒤 옛 버전을 읽으면 파일이 없어 실패한다 (`test_vacuum_and_min_retention`).

## 헷갈렸던 점 / 함정
- `delta.enable-non-concurrent-writes=true` 가 있어야 S3 에 쓴다(잠금 없는 쓰기 허용). 여러 writer 가 동시에 쓰면 충돌 감지는 로그 버전 파일의 conditional put 에 기댄다(deltalake 13장).
- Trino 의 UPDATE/DELETE 가 로그에 MERGE 로 남으므로 "누가 UPDATE 했나" 를 operation 으로 찾을 수 없다. `operationParameters`/`engineInfo` 를 본다.
- DV 테이블은 `to_pyarrow_table()` 기본 엔진이 `DeltaProtocolError` 를 낸다. delta-rs 1.7 은 pyarrow 엔진 자체가 deprecated 라 datafusion 엔진을 기본으로 쓰는 게 맞다.
- `$properties` 엔 `delta.enableDeletionVectors`, `delta.minReaderVersion/minWriterVersion`, `location` 정도만 있다. 자세한 건 delta-rs 의 `protocol()`/`metadata()`.

## 오해 → 실제
- **오해**: Trino 의 UPDATE/DELETE 는 commitInfo 에 `UPDATE`/`DELETE` 로 남는다.
  **실제**: 둘 다 `MERGE`. (`test_trino_dml_is_visible_to_delta_rs`)
- **오해**: delta-rs 는 DV 테이블을 기본 엔진으로 읽는다 (deltalake 07장에서 "읽기만 된다" 고 봤으니).
  **실제**: 기본(pyarrow) 엔진은 거부하고 `engine="datafusion"` 이어야 한다. (`test_deletion_vectors_are_read_by_both`)
- **오해**: vacuum 도 Spark 처럼 VACUUM START/END 커밋을 남겨 버전이 오른다.
  **실제**: Trino 의 vacuum 은 파일만 지우고 버전은 그대로다. (`test_vacuum_and_min_retention`)
- **예측 (맞음)**: register_table 로 바로 읽힘, DML 이 delta-rs 에 새 버전으로 보임, engineInfo 에 trino, DV DELETE 는 파일을 다시 쓰지 않음, vacuum 최소 보존.

## 대응 테스트
- [tests/test_08_delta.py](../tests/test_08_delta.py)

## 참고
- Delta Lake 커넥터: https://trino.io/docs/current/connector/delta-lake.html (`register_table`, `vacuum`, `table_changes`, 테이블 속성, `$history`)
- delta-rs: https://delta-io.github.io/delta-rs/ (엔진 선택: https://delta-io.github.io/delta-rs/usage/querying-delta-tables/)
- deltalake 주제 노트: [../../deltalake/notes/07-deletion-vectors.md](../../deltalake/notes/07-deletion-vectors.md), [../../deltalake/notes/11-cdf.md](../../deltalake/notes/11-cdf.md)
