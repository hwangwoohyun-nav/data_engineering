# 07. Spark SQL: DDL/DML 과 카탈로그

**한 줄 요약**: `HoodieCatalog` + `HoodieSparkSessionExtension` 을 켜면 Hudi 테이블을 SQL 로 만들고(`USING hudi TBLPROPERTIES(primaryKey, preCombineField, type)`) INSERT/UPDATE/DELETE/MERGE INTO 로 다룰 수 있다. SQL 로 만든 테이블은 DataFrame 으로 만든 것과 같은 포맷이지만 기본값이 다르다(hive style 파티션, 스키마를 테이블 속성에 저장). DML 도 결국 upsert/delete 라 02장의 merge mode 규칙(EVENT_TIME_ORDERING) 을 그대로 따른다 — MERGE 의 DELETE 까지도.

## 핵심 개념
- **CREATE TABLE**: `CREATE TABLE t (...) USING hudi TBLPROPERTIES (primaryKey='id', preCombineField='ts', type='cow'|'mor') PARTITIONED BY (part)`. 만드는 순간 `<warehouse>/t/.hoodie` 가 생기고 타임라인은 비어 있다. `hoodie.table.create.schema` 에 스키마가 저장된다. `hoodie.datasource.write.hive_style_partitioning=true` 가 기본이라 디렉터리는 `part=p1`.
- **INSERT INTO**: 기본 연산은 **insert** 라 같은 키가 중복된다(02장과 같다). `hoodie.spark.sql.insert.into.operation=upsert` 를 세션에 두면 upsert 가 되어 precombine 규칙이 적용된다.
- **UPDATE / DELETE**: `UPDATE t SET ... WHERE`, `DELETE FROM t WHERE`. 각각 commit 하나.
- **MERGE INTO**: `MERGE INTO t AS tgt USING src ON tgt.id = src.id WHEN MATCHED AND ... THEN DELETE / WHEN MATCHED THEN UPDATE SET * / WHEN NOT MATCHED THEN INSERT *`. ON 조건 자체는 검사하지 않지만 **소스에 primaryKey 컬럼이 있어야** 한다(`Failed to resolve primary key`). **소스의 ordering 필드 타입이 타깃과 정확히 같아야 한다** (int vs bigint 도 거부). **DELETE 절도 소스의 ordering 값이 기존보다 작으면 무시된다.**
- **CTAS**: `CREATE TABLE t USING hudi TBLPROPERTIES(...) AS SELECT ...` → bulk_insert 라 중복 키가 그대로 들어간다.
- **외부 테이블**: `CREATE TABLE e USING hudi LOCATION '<path>'` 는 `hoodie.properties` 에서 primaryKey/orderingFields/파티션/hive style 을 유추한다. 이후 INSERT 는 기존 테이블 설정(hive style 아님 등) 을 따른다. DROP 해도 파일은 남는다.
- **managed 테이블 DROP**: 디렉터리째 삭제된다.
- **`SELECT *`** 에 `_hoodie_*` 메타 컬럼 5개가 맨 앞에 포함된다.
- **타임 트래블**: `SELECT ... FROM t TIMESTAMP AS OF '<17자리 instant>'` 또는 `'yyyy-MM-dd HH:mm:ss'`(그 초의 끝으로 해석). 커밋 이전 시각을 주면 예외가 아니라 **빈 결과**. 밀리초를 뺀 14자리 instant 는 그 초의 시작이라 첫 커밋 앞이 된다.
- **프로시저**: `CALL show_commits(table => 't')` 등은 카탈로그 테이블 이름으로만 (01장).

## 헷갈렸던 점 / 함정
- `VALUES (1, 'a', 300, 'p1')` 의 300 은 int 다. MERGE 소스로 쓰려면 `CAST(ts AS BIGINT)` 를 해야 한다. INSERT INTO 는 암시적 캐스팅이 되지만 MERGE 는 ordering 필드 타입을 엄격히 본다.
- MERGE 로 지우려는 행의 소스 ordering 값(ts) 이 기존 행보다 작으면 조용히 안 지워진다. 삭제용 소스에는 충분히 큰 ts 를 넣거나 COMMIT_TIME_ORDERING 테이블을 쓴다.
- 같은 초 안에 커밋 두 개가 있으면 `yyyy-MM-dd HH:mm:ss` 타임 트래블이 둘 다 포함한다. 테스트는 1.1초 sleep.
- `spark.conf.set("hoodie.spark.sql.insert.into.operation", ...)` 은 세션에 남는다. finally 로 unset.

## 오해 → 실제
- **오해**: MERGE INTO 소스의 숫자 리터럴은 타깃 타입으로 알아서 캐스팅된다.
  **실제**: `MERGE INTO field type mismatch error: Ordering field data type mismatch ... LongType ... IntegerType`. 명시적 CAST 가 필요하다. (`test_update_delete_merge`)
- **오해**: `WHEN MATCHED AND src.ts = 0 THEN DELETE` 는 조건이 맞으면 지운다.
  **실제**: ts=0 < 기존 ts=100 이라 EVENT_TIME_ORDERING 이 삭제를 버린다. ts=999 로 다시 MERGE 하면 지워진다. (`test_update_delete_merge`)
- **오해**: MERGE 의 ON 조건에 primaryKey 가 없으면 거부된다.
  **실제**: ON 은 검사하지 않는다. 소스 출력에 primaryKey 컬럼이 없을 때만 `Failed to resolve primary key` 로 거부된다. (`test_update_delete_merge`)
- **오해**: 첫 커밋보다 앞선 시각으로 `TIMESTAMP AS OF` 하면 예외가 난다.
  **실제**: 빈 결과를 돌려준다. (`test_time_travel_sql`)

## 스스로 답해볼 질문
- MOR 테이블을 SQL 로 만들면(`type='mor'`) `_ro`/`_rt` 테이블은 어떻게 쓰나? (Hive sync 때 생긴다. 이 환경에는 없다)
- CTAS 가 bulk_insert 면 작은 파일 처리는? (10장 clustering)

## 대응 테스트
- [tests/test_07_spark_sql.py](../tests/test_07_spark_sql.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/sql_ddl/ , https://hudi.apache.org/docs/sql_dml/ , https://hudi.apache.org/docs/sql_queries/ (time travel), https://hudi.apache.org/docs/procedures/
