# 05. 트랜잭션 격리와 잠금

한 줄 요약: PostgreSQL 의 세 격리 수준은 "스냅샷을 언제 잡나"(2장) 와 "남이 바꾼 행을 고치려 할 때 어떻게 하나" 가 다르다. READ COMMITTED 는 **기다렸다가 최신 버전으로 다시 평가**, REPEATABLE READ 는 **`40001` 로 실패**, SERIALIZABLE 은 거기에 **읽기까지 추적(SSI)** 해 write skew 도 막는다. 행 잠금은 튜플의 xmax(여럿이면 multixact) 에 기록되고, 테이블 잠금은 `pg_locks` 에 있으며 **큐**라서 DDL 하나가 뒤의 SELECT 를 다 막을 수 있다.

## 핵심 개념

### 격리 수준별 동작
- **READ COMMITTED**: "읽은 값 +10 으로 UPDATE" 를 두 세션이 하면 lost update(100 → 110). 하지만 `SET bal = bal + 10` 은 앞 트랜잭션의 행 잠금을 기다린 뒤 **최신 커밋 버전으로 WHERE/SET 을 다시 평가** 해 130 이 된다.
- **REPEATABLE READ**: 스냅샷 이후 남이 바꾼(커밋한) 행을 UPDATE/DELETE/FOR UPDATE 하면 기다렸다가 `SerializationFailure 40001 could not serialize access due to concurrent update`. 앞 트랜잭션이 롤백하면 그냥 진행. 앱은 **재시도** 해야 한다 (새 트랜잭션 = 새 스냅샷).
- **SERIALIZABLE**: RR + predicate lock(SIRead). 두 당직이 각자 "2명이니 나는 빠진다" 로 **다른 행** 을 고치는 write skew 를 RR 은 통과시켜 0명이 되지만, SERIALIZABLE 은 두 번째 커밋 때 `40001 ... read/write dependencies among transactions` 로 거부한다. 잠금 충돌이 없어도 커밋 때 실패할 수 있다는 점이 다르다.

### 행 잠금 4종과 외래키
- `FOR UPDATE`(DELETE/키 UPDATE) > `FOR NO KEY UPDATE`(비키 UPDATE) > `FOR SHARE` > `FOR KEY SHARE`(FK 검사). SHARE 끼리는 공존, FOR UPDATE 는 남의 SHARE 를 기다린다.
- 자식 INSERT 는 부모 행에 **FOR KEY SHARE** 를 잡는다 → 부모의 비키 열 UPDATE(NO KEY UPDATE) 와 공존하지만 DELETE 는 기다리고, 자식이 커밋되면 FK 위반으로 실패한다. 그래서 FK 부모 행의 잦은 UPDATE 가 자식 INSERT 를 막지 않는다(9.3+).
- 잠금 주체가 둘 이상이면 xmax 에 **multixact id** 가 들어간다(`pgrowlocks` 의 `multi = true`, `modes = {For Key Share, No Key Update}`). UPDATE 가 만든 새 버전에도 남의 KEY SHARE 가 옮겨 간다. pgrowlocks 는 자기 스냅샷에 보이는 버전을 보여 주므로 갱신한 세션은 새 버전 `(0,2)` 를 본다.
- 큐 패턴: `FOR UPDATE SKIP LOCKED LIMIT n` 으로 워커마다 다른 행을 집는다. `NOWAIT` 는 즉시 `55P03 LockNotAvailable`, `lock_timeout` 은 그 시간 뒤 같은 코드로 `canceling statement due to lock timeout`.

### 테이블 잠금과 큐
- 모든 문장은 테이블 잠금을 잡는다: SELECT 는 `AccessShareLock`(트랜잭션 끝까지), DML 은 `RowExclusiveLock`, `ALTER TABLE`/`DROP`/`VACUUM FULL` 은 `AccessExclusiveLock`(모든 것과 충돌), `CREATE INDEX` 는 `ShareLock`(쓰기 차단), `CREATE INDEX CONCURRENTLY`/`VACUUM` 은 `ShareUpdateExclusiveLock`. 8종은 `pg_locks.mode`.
- **잠금 큐**: 열린 SELECT 트랜잭션 하나 때문에 `ALTER TABLE` 이 기다리면(`granted = false`), 그 뒤에 오는 **새 SELECT 들도 ALTER 뒤에 줄을 선다**(`pg_blocking_pids(late) = [ddl]`). `idle in transaction` 세션 하나 + 마이그레이션 = 서비스 정지. 운영에선 DDL 앞에 `SET lock_timeout` 을 건다.
- `pg_stat_activity.wait_event_type = 'Lock'`(wait_event `transactionid`/`relation`), `pg_blocking_pids(pid)` 로 누가 막는지 본다.

### 데드락과 타임아웃
- 두 세션이 행을 반대 순서로 잠그면 `deadlock_timeout`(1s) 뒤 검사해 **한쪽만** `40P01 DeadlockDetected`(detail 에 `Process A waits for ShareLock on transaction N`). 나머지는 진행. 같은 순서로 잠그면 안 생긴다.
- `statement_timeout` → `57014 QueryCanceled`, `idle_in_transaction_session_timeout` → 서버가 연결을 끊고 다음 문장에서 `25P03`. 3장의 "긴 트랜잭션이 VACUUM 을 막는" 문제를 운영에서 막는 설정.

### advisory lock 과 2PC
- `pg_try_advisory_lock(key)`(세션 수준, 명시 해제) / `pg_try_advisory_xact_lock`(트랜잭션 끝에 해제). 테이블 행이 아니라 앱이 정한 정수 키로 상호 배제(배치 중복 실행 방지 등). `pg_locks.locktype = 'advisory'`.
- `PREPARE TRANSACTION 'gid'` 는 트랜잭션을 WAL 에 영구 기록하고 잠금을 쥔 채 **세션을 끊어도 남긴다**(`pg_prepared_xacts`, `pg_locks.pid IS NULL`). 다른 세션이 `COMMIT PREPARED`/`ROLLBACK PREPARED`. 잊힌 prepared 트랜잭션은 VACUUM 과 잠금을 영원히 막는다 (`max_prepared_transactions` 기본 0 인 이유).

## 헷갈렸던 점 / 함정
- psycopg 연결 하나를 두 스레드가 동시에 쓰면 두 번째 호출이 연결 잠금을 기다리며 **테스트가 영원히 멈춘다**. 스레드가 쓰는 연결의 pid 는 스레드 시작 전에 받아 둔다.
- `SET TRANSACTION ISOLATION LEVEL` 은 트랜잭션의 첫 문장이어야 한다. psycopg autocommit=False 연결은 첫 문장에서 BEGIN 을 보내므로 그 직후가 "첫 문장".
- RR 의 `40001` 은 기다린 뒤에 난다(앞 트랜잭션이 커밋해야 알 수 있으므로). 롤백하면 안 난다.
- 2PC 를 남긴 채 테스트가 죽으면 다음 실행이 막힌다. `pg_prepared_xacts` 를 확인하고 `ROLLBACK PREPARED`.

## 오해 → 실제
- 오해: `pgrowlocks` 로 UPDATE 한 세션 자신이 보면 옛 버전의 multixact(KEY SHARE + NO KEY UPDATE) 가 보인다. → 실제: 자기 스냅샷에 보이는 **새 버전 `(0,2)`** 만 보이고 거기엔 남의 `For Key Share` 가 옮겨 가 있다. multixact 는 제3 세션에서 옛 버전 `(0,1)` 에 보인다 (`test_row_lock_modes_and_foreign_key_key_share`).
- 오해: pgrowlocks 의 모드 이름은 `Key Share`/`No Key Update` 다. → 실제: `For Key Share`, `No Key Update` (앞 접두사가 일관되지 않다).
- 나머지(RC 재평가 130, RR 40001 과 롤백 시 진행, SSI write skew 차단, FK KEY SHARE 와 DELETE 충돌, DDL 큐가 뒤 SELECT 를 막음, 데드락 한쪽 희생 40P01, PREPARE 가 세션 종료 뒤 생존) 는 예측대로.

## 대응 테스트
- [tests/test_05_locking.py](../tests/test_05_locking.py)

## 참고
- 격리 수준: https://www.postgresql.org/docs/19/transaction-iso.html
- 명시적 잠금(테이블/행/페이지/advisory, 데드락): https://www.postgresql.org/docs/19/explicit-locking.html
- `pg_locks`: https://www.postgresql.org/docs/19/view-pg-locks.html , `pg_blocking_pids`: https://www.postgresql.org/docs/19/functions-info.html#FUNCTIONS-INFO-SESSION
- pgrowlocks: https://www.postgresql.org/docs/19/pgrowlocks.html
- SELECT ... FOR UPDATE/SKIP LOCKED: https://www.postgresql.org/docs/19/sql-select.html#SQL-FOR-UPDATE-SHARE
- 타임아웃 설정(`lock_timeout`, `statement_timeout`, `idle_in_transaction_session_timeout`, `deadlock_timeout`): https://www.postgresql.org/docs/19/runtime-config-client.html , https://www.postgresql.org/docs/19/runtime-config-locks.html
- PREPARE TRANSACTION: https://www.postgresql.org/docs/19/sql-prepare-transaction.html
- 오류 코드: https://www.postgresql.org/docs/19/errcodes-appendix.html
