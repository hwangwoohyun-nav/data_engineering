# 09. postgres / sqlite 확장

**한 줄 요약**: `ATTACH '<dsn>' AS pg (TYPE postgres)` 하면 PostgreSQL 의 테이블이 DuckDB 카탈로그에 그대로 보이고 읽기·쓰기·트랜잭션이 된다. 2.0 의 postgres 확장은 **원격 pushdown** 이 기본이라 필터/프로젝션뿐 아니라 집계·ORDER BY LIMIT·같은 DB 안의 조인까지 SQL 한 문장으로 PostgreSQL 에 보내고 결과 행만 받는다 (계획에 `Postgres Query` 노드 하나). 끄면 필터만 내려간 데이터를 `COPY ... TO STDOUT (FORMAT binary)` 로 받아 DuckDB 가 처리한다. SQLite 는 타입이 느슨해 선언 없는 열은 BLOB 으로 오고 `sqlite_all_varchar` 로 전부 문자열로 받을 수 있다.

## 핵심 개념

### ATTACH 와 카탈로그 (`test_attach_exposes_catalog`)
- `duckdb_databases()` 에 `type=postgres`, `readonly=false`. `describe pg.public.big`, `duckdb_tables()` 에 pg 의 `information_schema` 뷰까지 올라온다(수십 개).
- 접속 문자열은 libpq 형식(`host=... port=... dbname=... user=... password=...`). 비밀번호는 `.env` 에서 읽어 테스트가 조립한다.

### 원격 pushdown (`test_remote_pushdown_sends_whole_query_as_sql`)
| DuckDB 쿼리 | PostgreSQL 로 간 SQL |
|---|---|
| `count(*) ... where id < 10` | `SELECT count(*) AS "count_star()" FROM "public"."big" WHERE ("id" < 10)` |
| `k, count(*) group by k` | `SELECT "k", count(*) ... GROUP BY "k"` |
| `order by id limit 3` | `... ORDER BY "id" ASC NULLS LAST LIMIT 3` |
| `big b join big b2 on ... where` | `FROM ("public"."big" AS "b" INNER JOIN "public"."big" AS "b2" ON (...)) WHERE (...)` |

- `pg_enable_remote_pushdown`(기본 true). 계획은 `TABLE_SCAN` 하나이고 `extra_info.SQL` 에 보낸 문장이 들어 있다(`EXPLAIN` 의 `Postgres Query` 박스).
- **로컬 테이블과 조인** 하면 pg 쪽 테이블을 통째로 스캔(100 만 행) 해 DuckDB 의 HASH_JOIN 으로 처리한다. pg 스캔의 `Estimated Cardinality` 는 **0** 이라 옵티마이저가 100 만 행 쪽을 build 로 잡기도 한다(03장의 "작은 쪽이 build" 가 통계 없는 외부 테이블엔 안 통한다).

### pushdown 을 끄면 (`test_without_remote_pushdown_binary_copy_scan`)
- ATTACH **전에** `SET pg_enable_remote_pushdown = false`. 필터/프로젝션만 내려가고(`id < 500000` → 49.9 만 행 수신) 집계는 로컬 `HASH_GROUP_BY`.
- `pg_debug_show_queries=true` 로 보면 `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ` → `PREPARE` → `COPY (SELECT ...) TO STDOUT (FORMAT "binary")` → `COMMIT`. 큰 테이블은 `pg_pages_per_task`(1000 페이지) 단위로 `ctid` 범위를 나눠 여러 연결(`pg_connection_limit` 32) 로 병렬 스캔한다.

### 쓰기와 트랜잭션 (`test_postgres_query_and_writes_and_transactions`)
- `postgres_query('pg', '<원문 SQL>')` 로 PostgreSQL 전용 문법을 그대로 실행.
- `CREATE TABLE pg.public.t AS ...`(BIGINT→bigint, VARCHAR→character varying), INSERT/UPDATE/DELETE 전부 됨. DuckDB 의 `BEGIN ... COMMIT/ROLLBACK` 이 PostgreSQL 트랜잭션으로 이어져 커밋 전엔 다른 pg 세션에 안 보이고 ROLLBACK 하면 사라진다.

### 타입 매핑 (`test_type_mapping`)
`numeric(10,2)`→DECIMAL(10,2), 정밀도 없는 `numeric`→**DOUBLE**, `jsonb`/`money`/`inet`→VARCHAR, `text[]`→VARCHAR[], `timestamptz`→TIMESTAMP WITH TIME ZONE, `uuid`→UUID, `int2`→SMALLINT, `interval`→INTERVAL, `bytea`→BLOB.

### SQLite (`test_sqlite_attach`)
- `ATTACH 'a.sqlite' (TYPE sqlite)`. 타입 선언 없는 열은 **BLOB**(값이 bytes 로 온다), `integer` 는 BIGINT. `SET sqlite_all_varchar = true` 뒤 다시 ATTACH 하면 전부 VARCHAR. `Sqlite Scan` 에 `Filters: id < 3` 가 내려간다. `CREATE TABLE sq.u AS ...` 로 쓰기도 된다.

## 헷갈렸던 점 / 함정
- `pg_enable_remote_pushdown` 은 ATTACH 시점에 읽힌다. 켜진 채 붙인 뒤 끄면 그대로 pushdown 된다.
- pg_debug_show_queries 출력은 stdout/stderr 로 나오므로 pytest 에선 `capfd` 로 잡는다.
- DuckDB 쪽에서 모듈 fixture 가 pg 테이블을 지우면 다음 probe 가 `Table with name big does not exist` 로 죽는다. pg 쪽 상태를 공유하는 테스트는 fixture 순서에 주의.

## 오해 → 실제
- **오해**: postgres 확장은 필터와 프로젝션만 내려보내고 집계·조인은 DuckDB 가 한다.
  **실제**: 2.0 기본값은 같은 pg 안에서 끝나는 쿼리를 통째로 SQL 로 보낸다 (`test_remote_pushdown_sends_whole_query_as_sql`).
- **오해**: 로컬 작은 테이블과 조인하면 pg 테이블에 동적 필터(`k IN PRF(k)`) 가 붙어 적게 읽는다.
  **실제**: pg 스캔은 통계가 없어(추정 0 행) 조인 순서가 뒤집히고 100 만 행을 다 가져온다 (`test_remote_pushdown_sends_whole_query_as_sql`).
- **오해**: SQLite 의 타입 없는 열은 VARCHAR 로 온다.
  **실제**: BLOB(bytes) 이다. 문자열로 보려면 `sqlite_all_varchar` (`test_sqlite_attach`).

## 대응 테스트
- [tests/test_09_postgres_sqlite.py](../tests/test_09_postgres_sqlite.py) — `docker compose up -d --wait` 의 PostgreSQL(`127.0.0.1:15470`) 이 없으면 skip.

## 참고
- postgres 확장: https://duckdb.org/docs/stable/core_extensions/postgres , 설정/pushdown: https://github.com/duckdb/duckdb-postgres
- sqlite 확장: https://duckdb.org/docs/stable/core_extensions/sqlite
- ATTACH: https://duckdb.org/docs/stable/sql/statements/attach
