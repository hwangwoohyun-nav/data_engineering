# 15. 종합: 데이터 엔지니어의 PostgreSQL

한 줄 요약: 이 레포의 다른 주제들(Trino/Presto 카탈로그, Hive/Airflow 메타스토어, k8s 앱, Debezium) 이 PostgreSQL 을 소스·메타스토어로 쓸 때 부딪히는 일을 앞 장의 지식으로 묶는다. **대량 적재는 COPY**(파싱·플래닝·왕복 없이 한 스트림, 페이지 단위 WAL), 인덱스는 적재 뒤, 스테이징은 UNLOGGED. upsert 는 `WHERE ... IS DISTINCT FROM` 으로 멱등하게. 큐 테이블은 `SKIP LOCKED` + 낮은 fillfactor 로 HOT 을 살리고 바뀌는 열엔 인덱스를 피한다. 마이그레이션은 상수 DEFAULT·`NOT VALID`·파티션 DROP 으로 잠금과 재작성을 피한다. Debezium 은 `wal_level=logical` + 슬롯 + publication + REPLICA IDENTITY + heartbeat + 슬롯 WAL 상한이 체크리스트다.

## 핵심 개념

### 대량 적재: COPY 는 왜 빠른가 (5,000 행, 이 머신)
| 방법 | 시간 | 왜 |
|---|---|---|
| 단건 INSERT, autocommit | 2.06s | 행마다 트랜잭션 = 행마다 WAL fsync(4장) + 왕복 |
| 단건 INSERT, 한 트랜잭션 | 0.23s | fsync 1회, 그래도 행마다 왕복·파싱·플래닝 |
| `executemany` (= psycopg 3 pipeline + prepared) | 0.04s | 응답을 기다리지 않고 보내고(왕복 제거) 플랜 재사용 |
| `COPY ... FROM STDIN` | 0.01s | 한 문장·한 스트림, 행마다 파싱/플래닝/실행기 없음, 튜플을 페이지 단위로 묶어 WAL 도 적다 |

- psycopg 3 의 `executemany` 는 내부적으로 pipeline 모드라 직접 `with conn.pipeline()` 을 쓴 것과 같다.
- 인덱스가 있는 테이블에 넣으면 행마다 B-tree 를 갱신한다. **적재 뒤 `CREATE INDEX`**(정렬해서 한 번에 짓는다, 10장 `maintenance_work_mem`) 가 더 빠르다.
- `UNLOGGED` 테이블은 WAL 을 거의 안 쓴다(1/50 미만). 크래시 때 비워지고 복제되지 않으므로 **스테이징에만**. `ALTER TABLE ... SET LOGGED` 하는 순간 테이블 전체가 WAL 로 나간다(공짜가 아니다).

### 멱등 upsert
- `INSERT ... ON CONFLICT (k) DO UPDATE SET ... WHERE (t.a, t.b) IS DISTINCT FROM (EXCLUDED.a, EXCLUDED.b)`: 같은 값이면 UPDATE 를 건너뛰어 죽은 튜플·WAL·트리거를 아낀다. 같은 배치를 다시 돌려도 `n_tup_upd = 0`, `n_dead_tup = 0`. 바뀐 행만 1 갱신.
- 단, 충돌 행은 **잠근다**(xmax 에 잠금 기록 → 페이지는 더티). 재처리가 많으면 그래도 쓰기가 생긴다.

### 큐 테이블
- `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1`: 잠긴 행을 건너뛰어 워커마다 다른 일을 집는다. 워커가 죽으면(롤백) 행이 풀린다. `NOWAIT` 는 `55P03`.
- bloat 의 진짜 원인은 "죽은 튜플 %" 보다 **파일 크기**다. `fillfactor = 50` + 바뀌는 열(state) 에 인덱스 없음 → HOT 갱신(2장) 99% + 페이지 안 pruning 으로 크기가 안 자란다(12 페이지 유지). state 에 인덱스를 거는 순간 HOT 이 끊겨 새 버전이 새 페이지로 가고 인덱스 항목도 늘어 3배 이상 자란다. autovacuum 은 공간을 재사용 가능하게 할 뿐 **파일을 줄이지 않는다**(`VACUUM FULL`/pg_repack, 또는 처리된 행을 지우지 말고 파티션 DROP).
- fillfactor 100 이면 HOT 여유가 없어 인덱스가 없어도 12% 만 HOT 이 되고 54 페이지로 자란다.

### 큰 테이블 마이그레이션
- `ADD COLUMN c int NOT NULL DEFAULT 0`: 11+ 는 상수 DEFAULT 를 `pg_attribute.attmissingval` 에만 적고 재작성하지 않는다(filenode 그대로, 0.5초 미만). **VOLATILE DEFAULT**(`clock_timestamp()`) 는 행마다 값이 달라 테이블 재작성 + 긴 ACCESS EXCLUSIVE.
- `ADD CONSTRAINT ... CHECK/FOREIGN KEY ... NOT VALID`: 기존 행을 검사하지 않고 즉시 (새 행만 검사, `convalidated = false`) → 나중에 `VALIDATE CONSTRAINT` 는 SHARE UPDATE EXCLUSIVE 라 쓰기를 막지 않는다.
- 배치 DELETE(`WHERE ctid = ANY(ARRAY(SELECT ctid ... LIMIT 20000))`) 는 트랜잭션을 짧게 하지만 파일 크기는 그대로다(VACUUM 뒤에도 끝부분만 잘린다). 시간 기준 삭제는 **파티션 DROP**(8장): 즉시, 공간 반환, 죽은 튜플 없음.

### Debezium 체크리스트 (12장의 요약)
1. `wal_level = logical` (재시작).
2. `max_replication_slots`/`max_wal_senders` 여유 (커넥터 하나 = 슬롯 1 + 센더 1).
3. `max_slot_wal_keep_size` 상한 (커넥터가 멈추면 WAL 이 무한히 쌓인다, 11장).
4. `CREATE ROLE dbz REPLICATION LOGIN` + 초기 스냅샷용 `SELECT`. publication 을 커넥터가 만들게 하려면 DB `CREATE` 권한이 필요하므로 보통 **미리 만든다**(`dbz_publication`).
5. PK 없는 테이블은 UPDATE/DELETE 가 막힌다 → `REPLICA IDENTITY FULL`(WAL 1.5배). `pg_publication_tables` + `relreplident = 'd'` + PK 없음으로 미리 찾는다.
6. 커넥터는 복제 프로토콜로 `IDENTIFY_SYSTEM` → `CREATE_REPLICATION_SLOT debezium LOGICAL pgoutput` 을 하고, 돌려받은 `snapshot_name` 으로 스냅샷과 스트림을 잇는다. 스트림은 `B/R/I/U/D/C` 메시지(12장).
7. heartbeat: 변경 없는 DB 에서도 `confirmed_flush_lsn` 이 전진하도록 `heartbeat.interval.ms` + `heartbeat.action.query`(`pg_logical_emit_message` 나 heartbeat 테이블 UPDATE). **`pg_logical_emit_message(false, ...)` 는 `flush = true` 를 줘야** WAL 버퍼에 머물지 않고 디코딩에 보인다.
8. 모니터링: `pg_replication_slots` 의 `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)`(슬롯 lag) 와 `active`, `pg_stat_replication`.
9. 커넥터를 지울 땐 **슬롯도 지운다**(`pg_drop_replication_slot`), 안 지우면 WAL 이 쌓인다.

### 느린 쿼리 루틴
1. `pg_stat_statements` 를 `total_exec_time DESC` 로 (정규화된 텍스트, `calls`, `mean_exec_time`, `shared_blks_hit + read`).
2. `EXPLAIN (ANALYZE, BUFFERS)` 로 이유 (`Seq Scan` + `Rows Removed by Filter`).
3. 고친다 — 운영 중엔 `CREATE INDEX CONCURRENTLY`(6장).
4. 같은 queryid 로 전후 비교 (mean 1/5 미만, 블록 1/10 미만). `pg_stat_statements.max`(5000) 를 넘으면 적게 쓰인 항목부터 버린다(`pg_stat_statements_info.dealloc`).

### 다른 주제가 보는 카탈로그
- Trino/Presto(`connector.name=postgresql`), dbt, Debezium, Airflow 의 스키마 조회는 **`information_schema.columns`**(`data_type`, `is_nullable`, `numeric_precision/scale`) 를 읽는다. 이 뷰는 `pg_attribute`/`pg_type` 위의 뷰다(`pg_get_viewdef`) — 같은 정보를 `pg_catalog` 로 보면 빠르고 PG 전용 정보(`format_type` 의 `numeric(10,2)`, `col_description`, `attnotnull`) 까지 있다.
- Debezium 은 키 열을 `pg_constraint(contype = 'p')`/`pg_index(indisprimary)` 에서 찾는다.
- Hive Metastore(hive/trino/presto 주제) 와 Airflow 메타 DB 는 작은 트랜잭션이 많은 OLTP 워크로드다: 14장의 `idle_in_transaction_session_timeout`, 2장 bloat, 15장 큐 테이블 패턴이 그대로 적용된다.

## 헷갈렸던 점 / 함정
- 적재 비교에서 autocommit 단건은 WAL fsync 가 지배한다. 한 트랜잭션으로 묶기만 해도 9배, 거기서 왕복을 없애면(executemany/pipeline) 또 5배.
- `pg_stat_user_tables` 는 트랜잭션 끝에 flush 되므로 바로 보려면 `pg_stat_force_next_flush()` 뒤 아무 문장이나 하나.
- `attmissingval` 은 `anyarray` 라 psycopg 가 문자열 `'{0}'` 로 준다.
- `dead_tuple_percent`(pgstattuple) 는 pruning 때문에 낮게 나온다. bloat 는 `pg_relation_size` 로 봐야 한다.

## 오해 → 실제
- 오해: 값이 같아 UPDATE 를 건너뛴 upsert 는 행을 건드리지 않는다. → 실제: 충돌 행을 잠가 `xmax` 가 바뀐다 (`test_idempotent_upsert_skips_unchanged_rows`).
- 오해: state 에 인덱스가 없어도 fillfactor 100 이면 UPDATE 반복으로 죽은 튜플이 50% 넘게 쌓인다. → 실제: pruning 이 치워 10% 뿐이고 대신 파일이 9배로 자란다. fillfactor 50 이면 HOT 99% 로 크기가 유지된다 (`test_queue_skip_locked_and_bloat`).
- 오해: `pg_logical_emit_message(false, ...)` 는 바로 슬롯에서 읽힌다. → 실제: non-transactional 메시지는 WAL flush 가 없어 `flush = true` 를 주거나 다음 커밋이 있어야 디코딩된다 (`test_debezium_checklist`).
- 나머지(COPY < executemany ≈ pipeline < 한 트랜잭션 < autocommit, 인덱스 나중에, UNLOGGED WAL/SET LOGGED, 멱등 upsert 통계, SKIP LOCKED/NOWAIT, 상수 DEFAULT 즉시/VOLATILE 재작성, NOT VALID, 배치 DELETE 크기 유지/파티션 DROP, Debezium 체크리스트, pg_stat_statements 전후, information_schema) 는 예측대로.

## 대응 테스트
- [tests/test_15_data_engineering.py](../tests/test_15_data_engineering.py)

## 참고
- 성능 팁(대량 적재, COPY, 인덱스 제거, UNLOGGED): https://www.postgresql.org/docs/19/populate.html , COPY: https://www.postgresql.org/docs/19/sql-copy.html , psycopg 3 COPY/pipeline: https://www.psycopg.org/psycopg3/docs/basic/copy.html , https://www.psycopg.org/psycopg3/docs/advanced/pipeline.html
- INSERT ... ON CONFLICT: https://www.postgresql.org/docs/19/sql-insert.html#SQL-ON-CONFLICT , SELECT ... FOR UPDATE SKIP LOCKED: https://www.postgresql.org/docs/19/sql-select.html#SQL-FOR-UPDATE-SHARE , fillfactor/HOT: https://www.postgresql.org/docs/19/storage-hot.html , https://www.postgresql.org/docs/19/sql-createtable.html#RELOPTION-FILLFACTOR
- ALTER TABLE(ADD COLUMN DEFAULT, NOT VALID, VALIDATE CONSTRAINT 의 잠금): https://www.postgresql.org/docs/19/sql-altertable.html , 파티션 DROP: https://www.postgresql.org/docs/19/ddl-partitioning.html#DDL-PARTITIONING-DECLARATIVE-MAINTENANCE
- Debezium PostgreSQL 커넥터(설정, REPLICA IDENTITY, heartbeat, WAL 디스크 소비): https://debezium.io/documentation/reference/stable/connectors/postgresql.html , 논리 복제 설정: https://www.postgresql.org/docs/19/logical-replication-config.html , `pg_logical_emit_message`: https://www.postgresql.org/docs/19/functions-admin.html#FUNCTIONS-REPLICATION
- pg_stat_statements: https://www.postgresql.org/docs/19/pgstatstatements.html , information_schema.columns: https://www.postgresql.org/docs/19/infoschema-columns.html , pg_attribute: https://www.postgresql.org/docs/19/catalog-pg-attribute.html
