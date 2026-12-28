# 13. 서버 사이드 로직: 함수, 트리거, NOTIFY, MERGE

한 줄 요약: 함수의 **volatility** 는 플래너가 그 함수를 상수로 접을지(IMMUTABLE), 문장당 한 번 평가해 인덱스 조건으로 쓸지(STABLE), 행마다 호출할지(VOLATILE) 를 정한다. 프로시저만 트랜잭션을 끊을 수 있고, 트리거는 BEFORE(행 수정/생략) → AFTER(문장 끝에 몰아서) 순에 이름 알파벳순이며 논리 복제 apply 에선 `ENABLE REPLICA/ALWAYS` 만 뛴다. NOTIFY 는 커밋 때 전달되고, MERGE 는 조건부 다중 동작, `ON CONFLICT` 는 단일 키 upsert 경쟁에 안전하다. CTE 는 한 번 참조면 인라인, LATERAL 은 행마다 서브쿼리.

## 핵심 개념

### 함수와 volatility
- `IMMUTABLE`(같은 인자 → 같은 값; `f_imm(21)` 은 플랜에 `(v = 42)` 로 접힌다, 식 인덱스는 IMMUTABLE 만 — `42P17 functions in index expression must be marked IMMUTABLE`), `STABLE`(한 문장 안에서 일정; `Index Cond: (v = f_stable())` 로 실행 시 한 번), `VOLATILE`(기본; 행마다 호출되고 인덱스 조건이 못 돼 `Filter: (v = f_vol())` Seq Scan). `pg_proc.provolatile` = i/s/v.
- **단순 SQL 함수는 인라인** 된다(`double_v(f13)` → `Output: (v * 2)`; 본문이 상수면 VOLATILE 로 선언해도 상수가 된다). PL/pgSQL 은 인라인되지 않고 호출마다 비용이 든다. PL/pgSQL 안의 SQL 은 프리페어드로 캐시돼 `pg_stat_statements` 에 `toplevel = false` 로 100 호출이 보인다(`track = all`).
- 비-VOLATILE 함수 안의 DML 은 `0A000 INSERT is not allowed in a non-volatile function`(SPI read-only). 하지만 `nextval` 은 안 막힌다 — 거짓 선언은 결과를 틀리게 만들 뿐 서버가 다 잡아 주지 않는다.
- `STRICT` 는 인자에 NULL 이 있으면 호출 없이 NULL. `RETURNS TABLE` 집합 반환 함수는 FROM 에.

### 프로시저
- `CREATE PROCEDURE` + `CALL`: 안에서 `COMMIT`/`ROLLBACK` 이 된다(배치 적재를 n 건마다 커밋). 예외가 나도 이미 커밋한 것은 남는다(1~4 남고 5 만 롤백). 트랜잭션 블록 안의 CALL 은 `2D000 invalid transaction termination`, 함수 안의 COMMIT 도 `2D000`. OUT 인자는 결과 행으로(`CALL out_proc(4, NULL)`).

### 트리거
- 순서: BEFORE STATEMENT → 행마다 BEFORE ROW(같은 이벤트끼리 **이름 알파벳순**) → 행 변경 → AFTER ROW 는 **문장 끝에 몰아서** → AFTER STATEMENT. BEFORE ROW 만 `NEW` 를 바꿀 수 있고 `RETURN NULL` 이면 그 행을 **생략** 하며 뒤의 BEFORE/AFTER 도 안 돈다. `TG_NAME/TG_WHEN/TG_LEVEL/TG_OP/TG_ARGV`.
- `WHEN (OLD.v IS DISTINCT FROM NEW.v)` 조건 트리거, `REFERENCING NEW TABLE AS newrows FOR EACH STATEMENT` transition table(문장 단위 집계, 행 트리거보다 싸다). `pg_trigger.tgenabled` O/D/R/A, `ALTER TABLE ... DISABLE TRIGGER`.
- **논리 복제 apply worker 는 `session_replication_role = replica`** 로 돈다: 보통 트리거(`O`) 는 안 뛰고 `ENABLE REPLICA TRIGGER`(`R`) 와 `ENABLE ALWAYS TRIGGER`(`A`) 만 뛴다. 구독자에서 직접 쓰면 `O`/`A`. 또 apply worker 는 **search_path 가 비어** 있어 트리거 함수 안의 테이블은 `public.fired13` 처럼 스키마를 붙여야 한다(안 붙이면 `relation "fired13" does not exist` 로 구독이 멈춘다).
- 이벤트 트리거(`ON ddl_command_end WHEN TAG IN (...)`, `pg_event_trigger_ddl_commands()`) 로 DDL 을 감사하고, `ddl_command_start` 에서 예외를 던지면 DDL 을 막는다.

### LISTEN/NOTIFY
- `NOTIFY ch, 'payload'`/`pg_notify()` 는 **커밋 때** 리스너에게 전달되고 롤백되면 버려진다. 같은 트랜잭션의 같은 (채널, payload) 는 하나로 합쳐진다. psycopg: `conn.notifies(timeout=, stop_after=)` 제너레이터, `n.channel/payload/pid`. `pg_listening_channels()`, `pg_notification_queue_usage()`(큐 8GB, 리스너가 안 받으면 찬다). 폴링 대신 "바뀌었으니 다시 읽어라" 신호 용도.

### MERGE vs ON CONFLICT, RETURNING OLD/NEW
- `INSERT ... ON CONFLICT (sku) DO UPDATE SET qty = inv.qty + EXCLUDED.qty`: 유니크 인덱스 기반 upsert, 동시 INSERT 경쟁에서도 안전. 18+ `RETURNING old.qty, new.qty` 로 갱신 전후를 한 번에(삽입이면 old 는 NULL).
- `MERGE INTO t USING src ON ... WHEN MATCHED [AND cond] THEN UPDATE/DELETE | WHEN NOT MATCHED THEN INSERT | WHEN NOT MATCHED BY SOURCE THEN ...`(17+) + `RETURNING merge_action()`: 조건부 다중 동작·소스 기반 동기화. **소스 두 행이 같은 target 행에 매치되면 `21000 MERGE command cannot affect row a second time`**, NOT MATCHED 두 행이 같은 키면 유니크 위반. MERGE 는 동시 INSERT 경쟁을 막지 않으므로 단일 키 upsert 는 ON CONFLICT.

### CTE 와 LATERAL
- 12+ CTE 는 **한 번 참조되고 비-VOLATILE 이면 인라인** 돼 바깥 조건이 밀려 들어간다(`Index Scan using f13_pkey`). `MATERIALIZED` 를 붙이거나 두 번 참조하거나 VOLATILE 함수가 있으면 `CTE Scan`(최적화 경계, 전체를 만들고 거른다). `NOT MATERIALIZED` 로 강제 인라인.
- `LEFT JOIN LATERAL (... ORDER BY ... LIMIT 2) ON true`: 왼쪽 행마다 서브쿼리(그룹별 top-N) → Nested Loop. 단순 상관 등식만 있으면 플래너가 보통 조인으로 평탄화한다(Hash Join).

## 헷갈렸던 점 / 함정
- `EXPLAIN` 의 `Output:` 은 `VERBOSE` 에만 나온다. 인라인 여부는 VERBOSE 로 본다.
- 프로시저의 `COMMIT` 은 psycopg autocommit 연결에서 CALL 해야 한다. `autocommit=False` 면 2D000.

## 오해 → 실제
- 오해: SQL 함수 `SELECT 42` 를 VOLATILE 로 선언하면 Seq Scan 이 된다. → 실제: 단순 SQL 함수는 인라인돼 상수 42 가 된다. PL/pgSQL 로 만들어야 volatility 가 드러난다 (`test_volatility_affects_index_use_and_evaluation_count`).
- 오해: STABLE 함수 안의 `nextval` 은 `cannot execute nextval() in a non-volatile function` 오류다. → 실제: 막히지 않고 시퀀스가 소비된다. DML(INSERT) 만 0A000.
- 오해: 함수 안의 COMMIT 은 `0A000`. → 실제: `2D000 invalid transaction termination` (`test_procedure_transaction_control`).
- 오해: BEFORE 트리거가 NULL 을 돌려줘도 뒤의 BEFORE 트리거는 돈다. → 실제: 그 행의 나머지 트리거는 모두 생략 (`test_row_and_statement_triggers_order_when_and_transition_tables`).
- 오해: 구독자 트리거 함수는 보통 함수처럼 search_path 를 쓴다. → 실제: apply worker 는 search_path 가 비어 있어 스키마를 붙여야 한다 (`test_triggers_and_logical_replication_apply`).
- 오해: 소스의 중복 키는 NOT MATCHED 에서도 21000 이다. → 실제: MATCHED 중복만 21000, NOT MATCHED 중복은 유니크 위반 (`test_merge_vs_on_conflict_and_returning_old_new`).
- 오해: `LATERAL (... WHERE id = g.g)` 는 Nested Loop 다. → 실제: 조인으로 평탄화돼 Hash Join. LIMIT 이 있어야 Nested Loop (`test_cte_materialization_and_lateral`).
- 나머지(IMMUTABLE 상수 접기, 식 인덱스 42P17, 프로시저 부분 커밋, transition table 5:510, 이벤트 트리거 TAG 필터/차단, NOTIFY 커밋 전달·중복 합침, ON CONFLICT RETURNING old/new, CTE 인라인/MATERIALIZED) 는 예측대로.

## 대응 테스트
- [tests/test_13_server_logic.py](../tests/test_13_server_logic.py) (복제 트리거 테스트는 구독자 `:15442` 가 없으면 skip)

## 참고
- 함수 volatility: https://www.postgresql.org/docs/19/xfunc-volatility.html , SQL 함수 인라인(위키): https://wiki.postgresql.org/wiki/Inlining_of_SQL_functions
- PL/pgSQL 트랜잭션 관리(프로시저): https://www.postgresql.org/docs/19/plpgsql-transactions.html , CREATE PROCEDURE: https://www.postgresql.org/docs/19/sql-createprocedure.html
- 트리거 동작 개요(순서, transition table): https://www.postgresql.org/docs/19/trigger-definition.html , CREATE TRIGGER: https://www.postgresql.org/docs/19/sql-createtrigger.html , `session_replication_role`: https://www.postgresql.org/docs/19/runtime-config-client.html#GUC-SESSION-REPLICATION-ROLE , 논리 복제 보안(search_path): https://www.postgresql.org/docs/19/logical-replication-security.html
- 이벤트 트리거: https://www.postgresql.org/docs/19/event-triggers.html , NOTIFY: https://www.postgresql.org/docs/19/sql-notify.html , psycopg notifies: https://www.psycopg.org/psycopg3/docs/advanced/async.html#asynchronous-notifications
- MERGE: https://www.postgresql.org/docs/19/sql-merge.html , INSERT ON CONFLICT 와 RETURNING OLD/NEW: https://www.postgresql.org/docs/19/sql-insert.html
- WITH(CTE materialization): https://www.postgresql.org/docs/19/queries-with.html#QUERIES-WITH-CTE-MATERIALIZATION , LATERAL: https://www.postgresql.org/docs/19/queries-table-expressions.html#QUERIES-LATERAL
