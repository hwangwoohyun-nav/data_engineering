# 08. 스키마 진화

**한 줄 요약**: 컬럼 추가와 타입 승격(int→long→string) 은 쓰기만 하면 자동으로 테이블 스키마가 넓어지고 옛 파일은 읽을 때 맞춰진다. 반대로 "좁히는" 배치는 거부되는 게 아니라 배치 쪽이 테이블 타입으로 승격된다. 컬럼 이름 변경/삭제/타입 변경은 SQL `ALTER TABLE` + `hoodie.schema.on.read.enable=true` 가 필요하고, 컬럼이 사라지는 변경은 `hoodie.datasource.write.schema.allow.auto.evolution.column.drop=true` 까지 필요하다.

## 핵심 개념
- **자동 진화 (쓰기 스키마 ⊇ 테이블 스키마)**: 새 컬럼이 있는 배치를 upsert 하면 테이블 스키마에 추가되고 옛 행은 null. COW 라 다시 쓰인 파일에는 새 컬럼이 물리적으로 생긴다. 컬럼 순서가 달라도 이름으로 맞춘다.
- **타입 승격**: int → long, long → string 모두 허용. 옛 값은 읽을 때 변환된다(`5` → `"5"`). 배치가 더 좁은 타입(int) 이어도 테이블 타입(long) 으로 올려 쓴다.
- **컬럼이 빠진 배치**: 기본은 `MissingSchemaFieldException`(Fields missing from incoming schema). `hoodie.datasource.write.reconcile.schema=true` 면 빠진 컬럼을 null 로 채워 쓴다.
- **SQL ALTER**: `ADD COLUMNS` 는 설정 없이 된다. `ALTER COLUMN ... TYPE bigint`, `RENAME COLUMN`, `DROP COLUMN` 은 `hoodie.schema.on.read.enable=true` 필요 (없으면 Spark 가 "not supported"). 좁히는 타입 변경은 `SchemaCompatibilityException`. RENAME/DROP 은 `allow.auto.evolution.column.drop=true` 도 필요.
- **schema on read 의 구현**: 스키마 변경마다 `.hoodie/.schema/<instant>.schemacommit` 이력이 쌓이고, 옛 parquet 은 그대로 둔 채 읽을 때 이름/타입을 매핑한다. 새 파일은 새 이름으로 쓴다. 설정을 끄고 읽어도 이력이 적용된다.

## 헷갈렸던 점 / 함정
- 파일 이름 `<fileId>_<writeToken>_<instant>.parquet` 을 이름 전체로 정렬하면 writeToken(stage/task id) 때문에 시간 순이 아니다. 최신 파일은 instant 로 정렬해야 한다.
- 실패한 `ALTER TABLE RENAME`(column.drop 미허용) 은 타임라인에 `<instant>.commit.requested` 를 남긴다. 그 뒤 성공한 ALTER 가 있으면 다음 INSERT 가 그 instant 를 롤백하려다 `Found commits after time` 으로 실패하고, 실패한 INSERT 는 `rollback.requested/inflight` 를 또 남긴다. 남은 requested/rollback 파일을 지우면 복구된다(정식 방법은 12장).
- `spark.conf.set` 한 schema.on.read / column.drop 설정은 세션에 남는다. finally 로 unset.

## 오해 → 실제
- **오해**: long 컬럼에 int 배치를 쓰면(좁히기) 거부된다.
  **실제**: 배치가 long 으로 승격되어 써진다. long → string 도 허용된다. (`test_type_promotion_int_to_long_ok_narrowing_rejected`)
- **오해**: `ALTER COLUMN ... TYPE bigint` 는 설정 없이 된다.
  **실제**: `ALTER TABLE CHANGE COLUMN is not supported`. schema.on.read 가 필요하다. (`test_sql_alter_add_column_and_change_type`)
- **오해**: schema.on.read 만 켜면 RENAME/DROP COLUMN 이 된다.
  **실제**: `Fields missing from incoming schema` 로 실패한다. `hoodie.datasource.write.schema.allow.auto.evolution.column.drop=true` 가 함께 필요하고, 실패한 시도는 requested instant 를 남겨 다음 쓰기를 깨뜨린다. (`test_failed_rename_leaves_requested_instant_that_breaks_next_write`)

## 스스로 답해볼 질문
- MOR 테이블에서 로그 파일과 base 파일의 스키마가 다르면 compaction 은? (10장)
- 실패한 커밋/롤백을 정식으로 치우는 방법은? (12장 `CALL rollback_to_instant`, `run_rollback_inflight_tableservice`)

## 대응 테스트
- [tests/test_08_schema_evolution.py](../tests/test_08_schema_evolution.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/schema_evolution/ , https://hudi.apache.org/docs/sql_ddl/#schema-evolution , https://hudi.apache.org/docs/configurations/#hoodiedatasourcewritereconcileschema
