# 00. 환경: 프로세스 구조, 설정, 카탈로그, psycopg 3

한 줄 요약: PostgreSQL 은 **연결 하나 = OS 프로세스 하나** 인 멀티프로세스 서버이고(postmaster 가 fork), 설정은 `config_file` → `ALTER SYSTEM`(postgresql.auto.conf) → DB/역할 기본값 → 세션 `SET` 순으로 겹치며 `pg_settings.context` 가 "언제 반영되는지" 를 말해 준다. 모든 메타데이터는 `pg_catalog` 테이블(oid 로 연결) 에 있고, psycopg 3 는 파라미터가 있으면 **확장 프로토콜 + 서버측 바인딩**(`%s` → `$1`), 없으면 심플 프로토콜을 쓴다.

## 핵심 개념

### 프로세스 모델
- 컨테이너의 PID 1 이 postmaster(`postgres`) 고, 클라이언트 연결마다 `client backend` 프로세스를 fork 한다. `pg_backend_pid()` 가 그 OS pid 이고 `pg_stat_activity` 한 행이 프로세스 하나다. 연결을 닫으면 프로세스가 사라진다 (그래서 연결 생성이 비싸고 풀링을 쓴다 — 10장).
- 배경 프로세스(`backend_type`): `checkpointer`, `background writer`, `walwriter`, `autovacuum launcher`(+ 필요할 때 `autovacuum worker`), `logical replication launcher`, `archiver`(archive_mode=on), `walsender`(standby/구독자가 붙어 있을 때), 그리고 PG18 부터 비동기 I/O 의 `io worker`.
- 19.0 의 AIO: `io_method = worker`(기본) 이고 워커 수는 **`io_min_workers`(2) ~ `io_max_workers`(8) 사이에서 자동 조절** 된다. 18 의 `io_workers` 고정값 파라미터는 없어졌다 (`SHOW io_workers` → `unrecognized configuration parameter`).
- 공식 이미지 18+ 는 데이터 디렉터리가 `/var/lib/postgresql/<major>/docker` 다 (볼륨은 `/var/lib/postgresql` 에 마운트; pg_upgrade 를 위해 바뀜).

### 설정 3층과 pg_settings
- compose 가 `postgres -c config_file=/etc/postgresql/learn.conf` 로 띄우므로 `$PGDATA/postgresql.conf` 는 안 읽고 이 파일이 전부다. 명시하지 않은 값은 컴파일 기본값. `ALTER SYSTEM` 은 `$PGDATA/postgresql.auto.conf` 에 쓰고 **그 파일은 항상 config_file 뒤에 읽혀 덮어쓴다**.
- `pg_settings.context` 가 반영 시점을 말한다: `postmaster`(재시작 필요: `shared_buffers`, `wal_level`, `max_connections`), `sighup`(`pg_reload_conf()`/`SIGHUP`: `autovacuum_naptime`, `archive_command`), `superuser`/`user`(세션 `SET`: `work_mem`), `backend`/`superuser-backend`(연결 시작 때만), `internal`(못 바꿈). 전체는 7종.
- `ALTER SYSTEM SET` 직후엔 아무것도 안 변한다. `pg_reload_conf()` 뒤 sighup 항목은 바뀌고(`source` 가 `configuration file`, `sourcefile` 이 `postgresql.auto.conf`), postmaster 항목은 옛 값 그대로에 **`pending_restart = true`** 만 켜진다.
- `shared_buffers` 의 `setting` 은 `16384` 처럼 단위(8kB 블록) 없는 숫자다. 사람이 읽을 값은 `current_setting()`/`SHOW`(`128MB`).
- 겹침 순서(뒤가 이김): 설정 파일 < `ALTER SYSTEM` < `ALTER DATABASE ... SET` < `ALTER ROLE ... SET` < 세션 `SET` < 트랜잭션 `SET LOCAL`. `pg_settings.source` 로 어느 층에서 왔는지 보인다 (`database`, `session`). `SET LOCAL` 은 트랜잭션 끝(COMMIT 이든 ROLLBACK 이든) 에 원복된다. `current_setting(name, true)` 는 없는 이름에 NULL(missing_ok).

### 시스템 카탈로그
- `pg_class` 한 행이 테이블/인덱스/시퀀스/뷰/TOAST 등 모든 "relation" 이다 (`relkind` r/i/S/v/m/t/p...). `oid` 가 식별자고 `'t00'::regclass` 로 이름 ↔ oid 변환. `relnamespace` → `pg_namespace`(스키마), 열은 `pg_attribute`(`attrelid`, `attnum`).
- 파일 경로는 `pg_relation_filepath('t00')` = `base/<DB oid>/<relfilenode>`. 새 테이블은 `oid = relfilenode` 지만 **`TRUNCATE`/`VACUUM FULL`/`CLUSTER` 는 새 파일을 만들어 relfilenode 만 바꾼다**. 2행짜리 테이블도 파일은 8192 바이트(페이지 하나) 다 — 1장.
- `reltuples`/`relpages` 는 통계이고 ANALYZE/VACUUM 전엔 `-1`/`0` (알 수 없음).
- 시스템 열은 `pg_attribute` 에 음수 attnum 으로 있다: `tableoid(-6)`, `cmax(-5)`, `xmax(-4)`, `cmin(-3)`, `xmin(-2)`, `ctid(-1)`. `ctid` 는 `(페이지, 오프셋)` 물리 위치, `xmin`/`xmax` 는 만든/지운 트랜잭션 id (2장). `xid` 타입은 psycopg 가 문자열(`'0'`) 로 준다.
- `search_path` 기본 `"$user", public`. 임시 테이블은 세션 전용 스키마 `pg_temp_N` 에 생기고(`relpersistence = 't'`) 카탈로그엔 다른 세션에도 보이지만 접근은 안 된다.

### psycopg 3: 프로토콜과 바인딩
- `%s` 파라미터가 있으면 **확장 쿼리 프로토콜** 로 쿼리(`$1`) 와 값을 따로 보낸다(서버측 바인딩). 따라서 (a) 인젝션이 구조적으로 불가능하고, (b) `SET work_mem = %s` 같은 유틸리티 문장엔 못 쓰며(`syntax error at or near "$1"`), (c) 한 번에 한 문장만 보낼 수 있다(`cannot insert multiple commands into a prepared statement`). 식별자는 `psycopg.sql.Identifier` 로 조립하고, 문자열 치환이 꼭 필요하면 `ClientCursor`(psycopg2 방식, `mogrify` 로 확인) 를 쓴다.
- 파라미터가 없으면 심플 프로토콜이라 `SELECT 1; SELECT 2` 처럼 여러 문장이 가고, 결과 집합은 순서대로 `fetchall()` → `nextset()` → `fetchall()` 로 받는다.
- Python 값의 타입: `int` 는 값 크기에 맞는 가장 작은 정수 타입(`1` → `smallint`, `2**40` → `bigint`), `float` → `double precision`. **`str` 은 `unknown` 타입으로 보내서** 서버가 문맥으로 정한다 — `pg_typeof(%s)` 처럼 문맥이 없으면 `could not determine data type of parameter $1`, `%s::text` 나 `%s || 'y'` 처럼 문맥이 있으면 된다.
- 자동 prepare: 같은 쿼리가 `prepare_threshold`(기본 5) **를 넘는 6번째 실행에** 서버에 `_pg3_N` 이름으로 PREPARE 되고 `pg_prepared_statements` 에 보인다. 파라미터 없는 문장도 횟수를 센다. 이후 `custom_plans` 가 늘다가 서버 plan cache 규칙에 따라 generic plan 으로 넘어간다(7장).
- `autocommit=False`(기본) 면 첫 문장 앞에 `BEGIN` 이 나가 `idle in transaction` 상태로 남는다 (다른 세션의 `pg_stat_activity.state` 로 보인다). 커밋 전엔 남이 못 보고, 오류가 나면 `INERROR` 상태라 `rollback()` 전까지 모든 문장이 `InFailedSqlTransaction` 으로 거부된다. `with conn.transaction():` 블록은 정상 종료 commit/예외 rollback. 이 레포의 테스트는 기본 autocommit 연결을 쓰고 트랜잭션이 필요하면 세션을 따로 연다.
- `cursor.copy()` 로 `COPY FROM STDIN`/`TO STDOUT` 을 스트리밍하고, `conn.pipeline()` 은 결과를 기다리지 않고 여러 문장을 보낸다(왕복 절약, 15장 적재 비교).

## 헷갈렸던 점 / 함정
- standby 는 `max_connections`, `max_prepared_transactions`, `max_worker_processes`, `max_locks_per_transaction` 등이 primary **이상** 이어야 복구를 시작한다. 19 의 `max_locks_per_transaction` 기본값은 128 이라 standby 설정 파일에 64 로 적으면 `recovery aborted because of insufficient parameter settings` (11장).
- `pg_basebackup -C -S slot` 은 슬롯이 이미 있으면 실패한다. standby 를 다시 만들 땐 primary 의 슬롯을 먼저 지운다 (`scripts/standby-entrypoint.sh`).
- `ALTER SYSTEM` 으로 postmaster 항목을 바꾸고 reload 만 하면 조용히 안 바뀐다. `pending_restart` 열을 확인한다.
- `reltuples = -1` 은 "0행" 이 아니라 "모른다" 다.

## 오해 → 실제
- 오해: psycopg 3 의 자동 prepare 는 같은 쿼리 5번째 실행에 서버 PREPARE 가 생긴다. → 실제: 5번째까지는 unnamed 문장이고 **6번째(threshold 초과) 에** `_pg3_0` 이 생긴다 (`test_auto_prepare_after_threshold`).
- 오해: Python `str` 은 `text` 로 바인딩된다. → 실제: `unknown` 으로 보내 서버가 문맥에서 타입을 정한다. 문맥이 없는 `pg_typeof(%s)` 는 `IndeterminateDatatype` (`test_server_side_binding_uses_extended_protocol`).
- 오해: PG18 처럼 `io_workers` 로 AIO 워커 수를 본다. → 실제: 19.0 은 `io_min_workers`/`io_max_workers` 로 범위를 주고 서버가 조절한다. `io_workers` 는 없는 파라미터 (`test_background_processes`).
- 오해: 심플 프로토콜로 `SELECT 1; SELECT 2` 를 보내면 마지막 결과만 온다. → 실제: 결과 집합이 둘 다 오고 커서가 첫 번째를 보여 주며 `nextset()` 으로 넘어간다.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 서버 설정: https://www.postgresql.org/docs/19/config-setting.html , `pg_settings`: https://www.postgresql.org/docs/19/view-pg-settings.html
- 프로세스 구조: https://www.postgresql.org/docs/19/connect-estab.html , `pg_stat_activity`: https://www.postgresql.org/docs/19/monitoring-stats.html#MONITORING-PG-STAT-ACTIVITY-VIEW
- 비동기 I/O 설정(`io_method`, `io_min_workers`/`io_max_workers`): https://www.postgresql.org/docs/19/runtime-config-resource.html#RUNTIME-CONFIG-RESOURCE-IO
- 시스템 카탈로그 `pg_class`/`pg_attribute`: https://www.postgresql.org/docs/19/catalog-pg-class.html , 시스템 열: https://www.postgresql.org/docs/19/ddl-system-columns.html
- 프런트엔드/백엔드 프로토콜(심플 vs 확장): https://www.postgresql.org/docs/19/protocol-flow.html
- psycopg 3 기본 사용/서버측 바인딩: https://www.psycopg.org/psycopg3/docs/basic/from_pg2.html , prepared statements: https://www.psycopg.org/psycopg3/docs/advanced/prepare.html , 타입 어댑테이션: https://www.psycopg.org/psycopg3/docs/basic/adapt.html
- 공식 docker 이미지: https://hub.docker.com/_/postgres
