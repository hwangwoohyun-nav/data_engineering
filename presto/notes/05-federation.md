# 05. 페더레이션과 pushdown

**한 줄 요약**: PostgreSQL 커넥터는 PostgreSQL 을 또 하나의 카탈로그로 붙여 tpch·Hive 와 **한 SQL 에서 조인** 하게 해 주지만, 원본으로 내려보내는 것(pushdown) 은 **열 선택과 단순 비교 술어(`=`, `IN`, `BETWEEN`, `IS NULL`) 뿐** 이고 `LIKE`·함수·`OR`·decimal 비교·`LIMIT`·집계는 전부 Presto 가 한다. Presto 가 PostgreSQL 에 보내는 SQL 엔 쿼리 id 주석이 붙어 PostgreSQL 로그로 그대로 확인할 수 있다.

## 핵심 개념
- **설정**: `connector.name=postgresql`, `connection-url=jdbc:postgresql://host:5432/db`, `connection-user/password`. 카탈로그 하나 = PostgreSQL DB 하나. 스키마는 PostgreSQL 스키마가 그대로 보인다(`information_schema`, `pg_catalog`, `public`, ...). `DROP TABLE` 은 기본 비활성(`PERMISSION_DENIED: DROP TABLE is disabled in this catalog`) 이라 `allow-drop-table=true` 를 넣고 재시작해야 한다.
- **타입 매핑**: `serial/integer → integer`, `text → varchar`(길이 없음), `varchar(2) → varchar(2)`, `numeric(10,2) → decimal(10,2)`, `timestamptz → timestamp`(UTC 로 변환돼 시간대 정보가 사라진다: `09:00+09` → `00:00:00.000`), `jsonb → json`, `uuid → uuid`, `money → double`, `real/bigint/date/time/timestamp/boolean` 은 같은 이름. **지원 안 되는 타입(`text[]` 배열 등) 의 열은 `DESCRIBE` 에서 아예 빠진다** (에러가 아니라 숨김).
- **pushdown 확인법**: Presto 가 JDBC 로 보내는 문장 끝에 `/* <user> : <query_id> */` 주석이 붙는다. PostgreSQL 에 `log_statement = 'all'` 을 켜고 `docker logs` 에서 그 id 를 찾으면 실제 문장을 볼 수 있다. `EXPLAIN` 의 `ScanFilterProject` 노드는 "스캔 뒤 Presto 가 거른다" 는 뜻이라 pushdown 여부를 구분해 주지 않는다.
- **내려가는 것 / 안 내려가는 것** (0.300, PostgreSQL 커넥터):
  | 술어 | PostgreSQL 이 받은 WHERE |
  |---|---|
  | `country = 'KR'` | `("country" = $1)` (파라미터 바인딩) |
  | `id IN (1,2,3)` | `("id" IN ($1,$2,$3)) AND (("id") IN (($4),($5),($6)))` (같은 조건이 두 번) |
  | `id BETWEEN 2 AND 4` | `("id" >= $1 AND "id" <= $2)` |
  | `country IS NULL` | `"country" IS NULL` |
  | `name LIKE 'user1%'`, `lower(country) = 'kr'`, `balance > 40`(decimal), `a OR b`, `LIMIT 5`, `GROUP BY` | 없음 — 전체 행을 가져와 Presto 가 처리 |
  열은 쿼리에 필요한 것만 요청한다 (`SELECT "country" FROM ...`). `AND` 로 묶이면 내려갈 수 있는 쪽만 내려간다.
- **쓰기**: `CREATE TABLE AS`, `INSERT`, `ALTER TABLE ADD COLUMN`, `DROP TABLE`(설정 뒤) 은 되고 `DELETE`/`UPDATE`/`DROP SCHEMA` 는 `NOT_SUPPORTED`. Presto 가 PostgreSQL 에 만든 테이블은 `varchar → character varying`, `decimal → numeric` 으로 생긴다. 테이블에 **쓰기 미지원 타입(json, array) 열이 하나라도 있으면 그 테이블엔 INSERT 를 못 한다** (`Unsupported column type: json`). `CREATE TABLE (a array(integer))` 도 같은 에러.
- **교차 카탈로그 조인**: `postgres.s.c JOIN tpch.tiny.nation ON c.id = n.nationkey` 처럼 그냥 조인한다. 조인은 Presto worker 에서 일어나므로 양쪽 모두 필요한 열만 가져온다.

## 헷갈렸던 점 / 함정
- `docker logs --since <시각>` 은 시간대 때문에 걸러지지 않아 처음엔 메타데이터 조회(`pg_namespace` 등) 만 잔뜩 보였다. 쿼리 id 주석으로 찾는 것이 정확하다.
- `log_statement=all` 에선 JDBC 가 확장 프로토콜을 쓰므로 로그 줄이 `execute <unnamed>: SELECT ...` 꼴이다 (`statement:` 가 아니다).
- Trino 의 JDBC 커넥터는 LIMIT/집계/TopN pushdown 과 `DELETE` 가 되지만 Presto 0.300 은 안 된다. 큰 테이블에 `LIMIT 5` 를 걸어도 전체를 읽어 온다.

## 오해 → 실제
- **오해**: `balance > 40` 같은 범위 비교는 정수든 decimal 이든 PostgreSQL 로 내려간다.
  **실제**: integer 열의 `BETWEEN` 은 내려가지만 `numeric(10,2)`(decimal) 열의 `>` 는 내려가지 않았다 (`test_which_predicates_are_pushed_down`).
- **오해**: `LIMIT` 은 당연히 내려간다.
  **실제**: 안 내려간다. PostgreSQL 은 `SELECT "name" FROM ...` 전체를 받았다 (같은 테스트).
- **오해**: 배열 열이 있는 테이블을 읽으면 에러가 난다.
  **실제**: 그 열만 조용히 사라진다. 반대로 쓰기는 json 열 하나 때문에 테이블 전체가 막힌다 (`test_type_mapping_and_unsupported_columns_are_hidden`, `test_writes_are_limited`).
- 맞은 예측: 단순 `=` 는 내려감, 교차 카탈로그 조인, CTAS/INSERT 가능, DELETE/UPDATE 불가.

## 대응 테스트
- [tests/test_05_federation.py](../tests/test_05_federation.py)

## 참고
- PostgreSQL 커넥터: https://prestodb.io/docs/current/connector/postgresql.html
- JDBC 기반 커넥터의 공통 구현(쿼리 주석, 술어 변환): https://github.com/prestodb/presto/tree/0.300/presto-base-jdbc/src/main/java/com/facebook/presto/plugin/jdbc
- PostgreSQL `log_statement`: https://www.postgresql.org/docs/16/runtime-config-logging.html#GUC-LOG-STATEMENT
