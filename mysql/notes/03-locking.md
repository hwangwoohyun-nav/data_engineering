# 03. 격리 수준과 InnoDB 잠금

한 줄 요약: InnoDB 의 잠금은 **인덱스 레코드** 에 걸린다. 어떤 인덱스로 어떤 조건을 탔느냐에 따라 레코드 잠금(`REC_NOT_GAP`)·gap 잠금(`GAP`)·next-key 잠금(둘 다, `data_locks` 에선 접미사 없음) 이 되고, 인덱스를 못 타면 훑은 행 전부가 잠긴다. REPEATABLE READ 에서 consistent read 는 잠금 없이 read view 로 팬텀을 피하고, 잠금 읽기/UPDATE 는 gap 까지 잠가 팬텀을 막는다. READ COMMITTED 는 gap 잠금을 안 건다. 데드락은 검출기가 즉시 끊고(작은 트랜잭션이 희생), lock wait timeout 은 **문장만** 롤백한다. 모두 `performance_schema.data_locks`/`metadata_locks`/`sys.innodb_lock_waits` 로 볼 수 있다.

## 핵심 개념

### 격리 수준별 현상 (`transaction_isolation`, 기본 REPEATABLE-READ)
- READ COMMITTED: 문장마다 read view → 같은 트랜잭션에서 같은 행을 두 번 읽으면 남의 커밋이 보인다(non-repeatable read).
- REPEATABLE READ: consistent read 는 첫 읽기 때의 read view 를 유지해 남이 끼워 넣은 행이 안 보인다(팬텀 없음). 하지만 **잠금 읽기(`FOR SHARE/UPDATE`) 와 UPDATE/DELETE 는 최신 커밋 상태** 를 보므로 같은 트랜잭션 안에서 `count(*)` 는 4, `count(*) ... FOR SHARE` 는 5, UPDATE 의 rowcount 도 5 가 된다. 자기가 고친 행은 read view 와 무관하게 보이므로 UPDATE 뒤엔 "없던" 25 번 행이 나타난다(반쯤 팬텀).
- SERIALIZABLE: 평범한 `SELECT` 가 `FOR SHARE` 처럼 `S,REC_NOT_GAP`(등가) 잠금을 건다. RR 의 consistent read 는 `data_locks` 에 아무것도 안 남긴다.

### `performance_schema.data_locks` 로 보는 잠금 종류
`LOCK_TYPE` 이 `TABLE`(`IX`/`IS` intention lock) 또는 `RECORD`, `LOCK_MODE` 가 아래 중 하나, `LOCK_DATA` 가 잠긴 인덱스 레코드의 키 값이다.

| 조건 | 잠금 (data_locks) |
|---|---|
| 유니크 인덱스 등가 `WHERE id = 20 FOR UPDATE` | `PRIMARY` `X,REC_NOT_GAP` `20` 하나 (gap 없음) |
| 범위 `WHERE id > 20 FOR UPDATE` | `X`(= next-key: 레코드 + 그 앞 gap) `30`, `40`, `supremum pseudo-record`(40 뒤 무한대 gap) |
| 비유니크 등가 `WHERE k = 20 FOR UPDATE` | `k` 인덱스 `X` `20, 20`(next-key, LOCK_DATA 는 `k, PK`) + `X,GAP` `30, 30`(다음 레코드 앞 gap) + `PRIMARY` `X,REC_NOT_GAP` `20` |
| 인덱스 없는 `UPDATE noidx ... WHERE a = 2` | `GEN_CLUST_INDEX` 의 모든 행 + supremum 에 `X` (풀스캔으로 훑은 전부) |
| gap 안으로 INSERT 대기 | `X,GAP,INSERT_INTENTION` `WAITING` (다음 레코드 키에) |

- next-key 범위 잠금은 `(20, 30]`, `(30, 40]`, `(40, ∞)` 를 막는다: 25/35/99 삽입은 `1205 Lock wait timeout`, `(10, 20)` 의 15 는 들어간다.
- READ COMMITTED 는 같은 `id > 20 FOR UPDATE` 에 `X,REC_NOT_GAP` `30`, `40` 만 걸어 35 삽입이 끼어든다(팬텀 가능). 인덱스 없는 UPDATE 도 RC 에선 조건에 안 맞는 행의 잠금을 즉시 풀어(semi-consistent read) 1 행만 남는다.
- 지운 행은 purge 전까지 delete-mark 된 레코드로 남아 있어 범위 잠금의 `LOCK_DATA` 에 그 키가 나타난다(수 초 뒤 사라짐).
- 대기 중인 잠금은 `sys.innodb_lock_waits`(`waiting_pid`/`blocking_pid`/`waiting_query`) 로 누가 누굴 막는지 바로 본다.

### 데드락과 타임아웃
- `innodb_deadlock_detect=ON`(기본): 사이클이 생기는 순간 검출해 **undo 가 적은 쪽** 을 `1213 Deadlock found when trying to get lock; try restarting transaction` 으로 롤백한다(2 행 고친 b 가 아니라 1 행 고친 a). 희생자는 **트랜잭션 전체** 가 롤백되어 먼저 고친 행의 잠금도 풀린다. `SHOW ENGINE INNODB STATUS` 의 `LATEST DETECTED DEADLOCK` 에 두 트랜잭션의 `undo log entries` 와 `WE ROLL BACK TRANSACTION (n)` 이 남고(`innodb_print_all_deadlocks` 로 에러 로그에도), 횟수는 `INNODB_METRICS.lock_deadlocks`(SHOW STATUS 엔 없다).
- `innodb_lock_wait_timeout`(기본 50초) 은 `1205 Lock wait timeout exceeded; try restarting transaction` 으로 **그 문장만** 롤백한다. 트랜잭션은 살아 있고 앞서 고친 행과 잠금은 그대로다(`innodb_rollback_on_timeout=ON` 이면 전체 롤백, 읽기 전용 변수). 메시지는 "restart transaction" 이지만 실제로는 문장만 되돌아가 있으니 애플리케이션이 상태를 잘못 가정하기 쉽다.
- `FOR UPDATE NOWAIT` 는 기다리지 않고 `3572 Statement aborted because lock(s) could not be acquired immediately and NOWAIT is set`, `SKIP LOCKED` 는 잠긴 행을 건너뛰어 남은 행만 잠근다(작업 큐 패턴).

### 메타데이터 락 (MDL)
- 트랜잭션 안에서 테이블을 읽기만 해도 끝날 때까지 `SHARED_READ` MDL 을 쥔다(`performance_schema.metadata_locks`). 그 사이 `ALTER TABLE` 은 online DDL 이어도 시작/끝에 `EXCLUSIVE` MDL 이 필요해 `Waiting for table metadata lock` 으로 `PENDING`, 그리고 **그 뒤에 오는 평범한 SELECT 들도 DDL 뒤에 줄을 선다**(MDL 은 공정 큐) → 긴 트랜잭션 하나 + ALTER 하나가 서비스 정지를 만든다. 타임아웃은 `lock_wait_timeout`(기본 1년) 이다.
- `LOCK TABLES t READ` 도 MDL(`SHARED_READ_ONLY`) 로 다른 세션의 쓰기를 막는다.

### AUTO_INCREMENT 잠금
- `innodb_autoinc_lock_mode=2`(interleaved, 기본): 단순 INSERT 는 뮤텍스만 잠깐 잡고 끝나므로 커밋 전인 다른 세션의 INSERT 가 안 막힌다(`data_locks` 에 `AUTO_INC` 테이블 잠금이 안 남는다). 롤백한 값(1) 은 소비되어 틈이 생긴다(2 부터).

## 헷갈렸던 점 / 함정
- `LOCK_MODE` 문자열 검사에서 `"GAP" in mode` 는 `REC_NOT_GAP` 에도 참이다. 정확히 비교한다.
- `data_locks` 조회는 스레드 id 로: `performance_schema.threads.PROCESSLIST_ID = connection_id` → `THREAD_ID`.
- `SHOW STATUS` 에 `Innodb_deadlocks` 는 없다. `INNODB_METRICS.lock_deadlocks` 또는 `SHOW ENGINE INNODB STATUS`.
- mysql-connector-python C 확장 연결은 스레드 안전하지 않다. 다른 스레드가 쿼리 중인 연결을 닫으면 **segfault** 로 pytest 가 통째로 죽는다 → 스레드를 `join` 한 뒤 닫는다.
- 지운 행은 purge 전까지 잠금 범위에 나타난다. 팬텀 데모에서 넣었다 지운 25 가 뒤 테스트의 `id > 20` 잠금 목록에 끼어들어 단정이 깨졌다 → 테이블을 분리한다.

## 오해 → 실제
- 오해: 데드락 희생자는 **나중에 사이클을 만든 쪽**(두 번째로 기다린 b) 이다. → 실제: undo 레코드가 적은 쪽(a, 1 행) 이 희생된다. 사이클을 만든 b 는 그대로 진행했다 (`test_deadlock_is_detected_and_smaller_transaction_rolled_back`).
- 오해: 데드락 횟수는 `SHOW GLOBAL STATUS LIKE 'Innodb_deadlocks'`. → 실제: 그런 상태 변수는 없고 `INNODB_METRICS.lock_deadlocks` 다 (같은 테스트).
- 오해: `id = 20 FOR UPDATE` 뒤 `data_locks` 의 `LOCK_MODE` 에 `GAP` 문자열이 없다. → 실제: `X,REC_NOT_GAP` 에 들어 있다(이름 자체가 "gap 아님"). 단정은 모드 전체를 비교해야 했다 (`test_unique_equality_takes_record_lock_only`).
- 오해: 넣었다 지운 행은 바로 잠금 대상에서 사라진다. → 실제: purge 될 때까지 delete-mark 레코드가 남아 `id > 20 FOR UPDATE` 가 `25` 도 잠근다 (`test_deleted_rows_stay_lockable_until_purged`).
- 오해: 스레드에서 블로킹 중인 연결을 finally 에서 그냥 닫아도 된다. → 실제: C 확장이 segfault 한다. join 먼저 (`test_insert_intention_lock_waits_on_gap`).

## 대응 테스트
- [tests/test_03_locking.py](../tests/test_03_locking.py)

## 참고
- InnoDB 잠금 종류(record/gap/next-key/insert intention/AUTO-INC): https://dev.mysql.com/doc/refman/26.10/en/innodb-locking.html
- 격리 수준과 각 수준의 잠금 동작: https://dev.mysql.com/doc/refman/26.10/en/innodb-transaction-isolation-levels.html
- 문장별로 거는 잠금: https://dev.mysql.com/doc/refman/26.10/en/innodb-locks-set.html , 팬텀과 next-key: https://dev.mysql.com/doc/refman/26.10/en/innodb-next-key-locking.html
- 데드락 검출/처리: https://dev.mysql.com/doc/refman/26.10/en/innodb-deadlock-detection.html , https://dev.mysql.com/doc/refman/26.10/en/innodb-deadlocks-handling.html
- `innodb_lock_wait_timeout`/`innodb_rollback_on_timeout`: https://dev.mysql.com/doc/refman/26.10/en/innodb-parameters.html#sysvar_innodb_lock_wait_timeout
- `NOWAIT`/`SKIP LOCKED`: https://dev.mysql.com/doc/refman/26.10/en/innodb-locking-reads.html#innodb-locking-reads-nowait-skip-locked
- `performance_schema.data_locks`: https://dev.mysql.com/doc/refman/26.10/en/performance-schema-data-locks-table.html , `metadata_locks`: https://dev.mysql.com/doc/refman/26.10/en/performance-schema-metadata-locks-table.html , `sys.innodb_lock_waits`: https://dev.mysql.com/doc/refman/26.10/en/sys-innodb-lock-waits.html
- 메타데이터 락: https://dev.mysql.com/doc/refman/26.10/en/metadata-locking.html , AUTO-INC 잠금 모드: https://dev.mysql.com/doc/refman/26.10/en/innodb-auto-increment-handling.html
