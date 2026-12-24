# 07. 테이블 종류와 메타데이터

**한 줄 요약**: 테이블은 permanent / transient / temporary 세 종류이고 (차이는 Time Travel·Fail-safe 보존과 세션 범위), `CREATE OR REPLACE`·`IF NOT EXISTS`·`CTAS`·`LIKE`·`CLONE` 이 각각 다른 것을 만든다. 메타데이터는 `information_schema` 뷰, `SHOW`, `DESCRIBE` 세 창구로 보고, PK/UNIQUE 제약은 **정보용일 뿐 강제되지 않는다** (NOT NULL 만 강제).

## 핵심 개념
- **세 종류**: permanent(Time Travel 최대 90일 + Fail-safe 7일), transient(Time Travel 0~1일, Fail-safe 없음 → 스토리지 비용 절감, 스테이징/중간 테이블용), temporary(세션 동안만, **다른 연결에서 안 보임**, `information_schema.tables.table_type = 'LOCAL TEMPORARY'`). dbt-snowflake 는 기본으로 transient 를 만든다 (11장).
- **CREATE 변형**: 같은 이름이면 `already exists` 에러. `IF NOT EXISTS` 는 조용히 성공하지만 **열 정의를 바꾸지 않는다** (마이그레이션에서 흔한 착각). `OR REPLACE` 는 데이터까지 버리고 새로 만든다. `CTAS` 는 SELECT 의 열 이름/타입을 따른다 (`b * 2 AS b2`). `LIKE` 는 구조만, `CLONE` 은 구조 + 데이터.
- **CLONE** 은 zero-copy: 메타데이터만 복사해 즉시 끝나고, 이후 두 테이블은 독립적으로 변한다 (한쪽 INSERT/UPDATE 가 다른 쪽에 안 보임). 스토리지는 변경된 마이크로 파티션만 추가로 든다 (실 계정 12장).
- **ALTER TABLE**: `ADD COLUMN c TYPE DEFAULT v` 는 기존 행도 default 로 채운다. `RENAME COLUMN`, `DROP COLUMN`, `RENAME TO`, `SET COMMENT`. NOT NULL 열을 데이터 있는 테이블에 더하려면 DEFAULT 가 필요하다.
- **COMMENT**: `COMMENT ON TABLE/COLUMN ... IS '...'` 또는 CREATE 안에서. `information_schema.tables.comment`, `information_schema.columns.comment`, `SHOW TABLES` 의 `comment` 열(6번째) 에 보인다. dbt `description` 이 여기로 간다.
- **VIEW** 는 저장된 쿼리다. 기반 테이블의 새 행이 바로 보이고, 기반 테이블 이름이 바뀌면 깨진다 (`does not exist`). `information_schema.views.view_definition` 에 원문, `DESCRIBE VIEW` 로 열 타입.
- **메타데이터 세 창구**: `information_schema.*`(SQL 로 필터/조인 가능, 현재 DB 범위), `SHOW TABLES/VIEWS/SCHEMAS/PRIMARY KEYS [LIKE] [IN schema]`(빠르고 권한 정보 포함, 결과는 `RESULT_SCAN` 으로 다시 쿼리), `DESCRIBE TABLE/VIEW`(열 정의).
- **제약**: `PRIMARY KEY`/`UNIQUE`/`FOREIGN KEY` 는 선언만 되고 **중복이 들어간다** (BI 도구/옵티마이저 힌트용). `NOT NULL` 은 강제. `AUTOINCREMENT`/`IDENTITY` 와 `DEFAULT` 는 동작한다.
- **DROP/TRUNCATE**: `DROP TABLE nope` 는 에러, `IF EXISTS` 는 조용. `TRUNCATE` 는 데이터만 비우고 테이블은 남는다. `DROP SCHEMA` 는 안의 객체까지 지운다 (permanent 면 Time Travel 로 `UNDROP` 가능, 12장).

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_07_tables_metadata.py -v
uv run python -c "
import fakesnow, snowflake.connector
with fakesnow.server() as kw:
    a = snowflake.connector.connect(**kw, database='D', schema='S').cursor()
    b = snowflake.connector.connect(**kw, database='D', schema='S').cursor()
    a.execute('create temporary table tmp (x int)'); a.execute('create table pk (id int primary key)')
    a.execute('insert into pk values (1), (1)'); print('pk rows:', a.execute('select count(*) from pk').fetchone())
    try: b.execute('select * from tmp')
    except Exception as e: print('other session:', str(e)[:60])"
```

## 헷갈렸던 점 / 함정
- `CREATE TABLE IF NOT EXISTS` 로 스키마를 "맞춘다" 고 생각하기 쉽다. 이미 있으면 아무것도 안 바뀐다. 열 추가는 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` 로.
- `CREATE OR REPLACE TABLE` 은 DROP + CREATE 라 권한(grant)과 Time Travel 이력이 끊긴다. 운영 테이블엔 `ALTER` 나 `SWAP WITH` 를 쓴다.
- PK 중복이 들어가므로 "유일성" 은 dbt test(`unique`) 같은 바깥 검증으로 지켜야 한다 (dbt 11장).
- `information_schema` 는 **현재 데이터베이스** 범위다. 계정 전체는 `SNOWFLAKE.ACCOUNT_USAGE` (지연 있음, 실 계정).
- fakesnow 기준 차이: `is_transient` 가 항상 `NO`, `SHOW TABLES` 에 temporary 가 안 나옴 (Snowflake 는 `kind = TEMPORARY` 로 나옴), 인라인 열 comment 유실, SQL UDF 가 본문 문자열을 돌려줌(UDF 는 fakesnow 로 검증 불가), `GET_DDL`/`SWAP WITH`/`DROP DATABASE`/`ALTER TABLE SET DATA_RETENTION_TIME_IN_DAYS` 미지원.

## 오해 → 실제 (테스트로 확인)
- **오해**: `ALTER TABLE ... ADD COLUMN c DEFAULT 'x'` 는 새 행에만 default 가 적용되고 기존 행은 NULL 이다.
  **실제**: 기존 행도 `'x'` 로 읽힌다. (`test_alter_table_columns_and_rename`)
- **오해**: 기반 테이블 이름을 바꾸면 뷰가 따라간다 (객체 id 로 참조).
  **실제**: 뷰는 이름으로 찾으므로 `does not exist`. 되돌리면 다시 된다. (`test_views_are_stored_queries_not_snapshots`)
- 맞은 예측: temporary 는 세션 범위 + `LOCAL TEMPORARY`, `IF NOT EXISTS` 는 열을 안 바꿈, CLONE 뒤 독립, PK/UNIQUE 미강제 + NOT NULL 강제, 뷰는 스냅샷이 아님.

## 스스로 답해볼 질문
1. 매일 지웠다 다시 만드는 스테이징 테이블은 어떤 종류로 만들어야 하나? 비용 관점에서 왜?
2. 운영 테이블을 새 버전으로 교체할 때 `CREATE OR REPLACE` 대신 무엇을 쓰는 게 안전한가? 그 이유 두 가지.
3. `information_schema.tables` 로 전 계정 테이블을 세려 했더니 일부만 나온다. 왜? 어디를 봐야 하나?

## 대응 테스트
- [tests/test_07_tables_metadata.py](../tests/test_07_tables_metadata.py)

## 참고
- 테이블 종류 (permanent/transient/temporary): https://docs.snowflake.com/en/user-guide/tables-temp-transient
- `CREATE TABLE` (OR REPLACE, IF NOT EXISTS, AS SELECT, LIKE, CLONE): https://docs.snowflake.com/en/sql-reference/sql/create-table
- Zero-copy cloning: https://docs.snowflake.com/en/user-guide/object-clone
- `ALTER TABLE`: https://docs.snowflake.com/en/sql-reference/sql/alter-table
- 제약 조건은 강제되지 않음: https://docs.snowflake.com/en/sql-reference/constraints-overview
- `information_schema`: https://docs.snowflake.com/en/sql-reference/info-schema , `SHOW TABLES`: https://docs.snowflake.com/en/sql-reference/sql/show-tables
