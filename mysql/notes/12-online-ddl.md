# 12. 온라인 DDL, 데이터 사전, 외래키

한 줄 요약: `ALTER TABLE` 은 세 등급이다. **INSTANT**(열 추가/삭제/위치/이름/기본값/ENUM 끝 추가: 사전만 고치고 행은 읽을 때 row version 으로 해석, 테이블당 255 버전 한계) → **INPLACE**(인덱스 추가, VARCHAR 확장, FK 삭제: 테이블을 제자리에서 고치며 `LOCK=NONE` 이면 동시 DML 을 온라인 로그에 모았다 끝에 적용) → **COPY**(타입 변경, VARCHAR 축소, FK 추가: 새 테이블로 복사하며 쓰기를 막는다). 어느 등급이든 시작과 끝에 EXCLUSIVE 메타데이터 락이 필요해서 긴 트랜잭션 하나가 ALTER 를 막고, 그 ALTER 가 뒤따르는 모든 쿼리를 막는다. 8.0+ 의 DDL 은 원자적이고 정의는 `.frm` 이 아니라 InnoDB 사전(`mysql.ibd`) 에 있다.

## 핵심 개념

### 어떤 변경이 어떤 알고리즘인가 (26.10 에서 확인)
| 변경 | INSTANT | INPLACE | 비고 |
|---|---|---|---|
| `ADD COLUMN`(DEFAULT, `FIRST/AFTER` 포함), `DROP COLUMN`, JSON/TIMESTAMP/ENUM/VIRTUAL 열 추가 | ✅ (row version +1, VIRTUAL 은 안 늘음) | | 30만 행에 0.01초 |
| `SET DEFAULT`, `RENAME COLUMN`, ENUM 끝에 값 추가 | ✅ (버전 안 늘음) | | |
| `VARCHAR(100) → (300)` | ❌ 1845 | ✅ | 길이 바이트 수(1↔2) 가 바뀌지 않을 때만 |
| `VARCHAR(300) → (50)`, `INT → BIGINT`, `NULL → NOT NULL`, STORED 생성 열 추가, `AUTO_INCREMENT=` | ❌ | ❌ 1846 | COPY |
| `ADD INDEX`, `ADD FULLTEXT`(FTS_DOC_ID 없으면 재작성 경고 124) | ❌ 1845 | ✅ `LOCK=NONE` | |
| `DROP FOREIGN KEY` | ❌ | ✅ | `ADD FOREIGN KEY` 는 `foreign_key_checks=0` 이 아니면 COPY (1846) |
- `ALGORITHM=` 을 명시하면 불가능할 때 **즉시 오류**(1845 "not supported for this operation", 1846 "Reason: …") 로 끝나 몰래 COPY 로 떨어지지 않는다. 운영에선 항상 명시한다.
- row version: `information_schema.INNODB_TABLES.TOTAL_ROW_VERSIONS`. 26.10 은 **255** 까지(256번째에 `4092 Maximum row versions reached`, 삭제도 막힘). 기존 행은 `INNODB_COLUMNS.HAS_DEFAULT/DEFAULT_VALUE`(사전) 로 기본값을 채운다. 재작성(`ENGINE=InnoDB`, OPTIMIZE, FULLTEXT 추가) 이 0 으로 되돌린다. FULLTEXT 인덱스가 있는 테이블은 `ADD COLUMN` 도 INSTANT 가 안 된다(재작성).

### INPLACE 와 온라인 로그
- 100만 행 `ADD INDEX … LOCK=NONE` 동안 다른 세션의 INSERT 가 수천 건 들어갔고 끝난 뒤 그 행들도 인덱스에 있다(`innodb_online_alter_log_max_size` 128MB 의 온라인 로그에 모았다 적용). 그래서 `ADD UNIQUE INDEX` 중에 중복이 들어오면 **끝에 가서** `1062 Duplicate entry` 로 ALTER 가 실패하고 두 행 다 남는다.
- COPY 는 `LOCK=NONE` 이 안 되고(1846 "COPY algorithm requires a lock. Try LOCK=SHARED") 쓰기는 끝날 때까지 기다린다(4초 COPY 동안 INSERT 4초 대기).

### 메타데이터 락 큐
- 열린 트랜잭션의 `SELECT` 가 `SHARED_READ` MDL 을 쥐면 INSTANT ALTER 도 `EXCLUSIVE` 를 못 받아 `Waiting for table metadata lock` 으로 기다리고(`performance_schema.metadata_locks` 에 PENDING), **그 뒤에 온 평범한 SELECT 도 ALTER 뒤에 줄을 선다**(MDL 은 FIFO + EXCLUSIVE 우선) → 짧은 ALTER 가 서비스를 멈추는 전형. `lock_wait_timeout`(기본 1년!) 을 세션에서 짧게 주면 ALTER 가 1205 로 포기한다. 범인은 `sys.schema_table_lock_waits` 의 `sql_kill_blocking_connection`.

### 원자적 DDL, RENAME 교체, 데이터 사전
- `DROP TABLE a1, nope` 는 전부 실패(1051) 하고 a1 도 남는다(8.0 전엔 a1 만 지워졌다). `RENAME TABLE live TO live_old, live_new TO live` 는 한 문장에서 원자적으로 바뀐다(pt-online-schema-change/gh-ost 의 마지막 단계). 대상 이름이 있으면 1050.
- 데이터 디렉터리엔 `.ibd` 뿐, `.frm` 은 없다. 정의는 `mysql.ibd`(사전 테이블스페이스) 에 있고 `mysql.tables` 같은 사전 테이블은 직접 못 읽는다(3554). `information_schema.TABLES` 는 그 위의 `SYSTEM VIEW`(`DEFINER=mysql.infoschema`). 각 `.ibd` 안에도 정의 사본 **SDI** 가 있어 `ibd2sdi` 로 꺼낼 수 있다(새 테이블은 flush 전엔 "SDI doesn't exist" → `FLUSH TABLES … FOR EXPORT`). `TABLE_ROWS` 같은 통계는 `information_schema_stats_expiry`(86400초) 캐시.

### 외래키
- 부모 쪽은 PK/UNIQUE 여야 하고(6125), 자식 열엔 인덱스가 자동으로 생긴다. 위반은 `1452`(자식)/`1451`(부모 삭제), `ON DELETE CASCADE` 는 자식을 지운다. `foreign_key_checks=0` 이면 고아 행이 들어가고, 제약을 다시 걸 때 기존 행을 검사해 1452.
- 자식 INSERT 는 부모 행에 `S,REC_NOT_GAP` 잠금을 건다 → 그 부모 행 DELETE/UPDATE 가 기다린다(잠금 전파). 참조되는 부모는 `TRUNCATE`(1701)/`DROP`(3730) 불가.
- **9.6 부터 FK 처리가 SQL 계층으로 옮겨져** CASCADE 로 지운 자식 행도 binlog 에 `Delete_rows`(`NO_FOREIGN_KEY_CHECKS_F`, 부모 이벤트보다 앞) 로 남고, 레플리카는 그 이벤트를 그대로 적용한다(이전엔 레플리카가 스스로 캐스케이드). 트리거도 캐스케이드에서 돈다(`enable_cascade_triggers`, 13장).

### 재작성과 레플리카
- 절반을 지워도 `.ibd` 는 안 줄고 `data_free` 도 작다. `OPTIMIZE TABLE` 은 InnoDB 에서 "recreate + analyze"(= `ALTER TABLE … FORCE`, 온라인) 로 172MB → 92MB.
- 레플리카는 DDL 을 **커밋 뒤에 받아 같은 시간을 또 쓴다**. 소스 2.5초 COPY → 레플리카가 그만큼 뒤처지고 그동안 뒤의 트랜잭션도 기다린다(`Seconds_Behind_Source` 상승). 큰 테이블 변경은 gh-ost 처럼 레플리카에 먼저 하거나 지연을 감수한다.

## 헷갈렸던 점 / 함정
- `VARCHAR(100)→(200)` 은 INSTANT 가 아니라 INPLACE 다. 255/256 바이트 경계(길이 바이트 1→2) 를 넘으면 COPY.
- `WAIT_FOR_EXECUTED_GTID_SET(set, 0)` 의 0 은 무한 대기다.
- FULLTEXT 보조 테이블 `fts_*.ibd` 가 디렉터리에 같이 생긴다.
- row version 한계는 문서의 64 가 아니라 26.10 에선 255 였다(테스트로 확인).

## 오해 → 실제
- 오해: `VARCHAR(100) → VARCHAR(200)` 은 INSTANT 다. → 실제: 1845, INPLACE 로만 된다 (`test_which_alter_is_instant_inplace_or_copy`).
- 오해: INSTANT 열 추가 한계는 64 번이다. → 실제: 255 번째까지 되고 256 번째에 4092 (`test_instant_row_version_limit`).
- 오해: CASCADE 로 지워진 자식 행은 binlog 에 없고 레플리카가 스스로 캐스케이드한다. → 실제: 26.10(9.6+) 은 자식 `Delete_rows` 를 부모보다 앞에 기록한다 (`test_foreign_keys_checks_cascade_locks_and_binlog`).
- 오해: 새로 만든 테이블의 `.ibd` 에서 바로 `ibd2sdi` 가 된다. → 실제: flush 전엔 SDI 가 없다 (`test_atomic_ddl_rename_swap_and_data_dictionary`).

## 대응 테스트
- [tests/test_12_online_ddl.py](../tests/test_12_online_ddl.py)

## 참고
- 온라인 DDL 연산 표: https://dev.mysql.com/doc/refman/26.10/en/innodb-online-ddl-operations.html , INSTANT 제한/row version: https://dev.mysql.com/doc/refman/26.10/en/innodb-online-ddl-limitations.html
- 온라인 DDL 과 동시성/온라인 로그: https://dev.mysql.com/doc/refman/26.10/en/innodb-online-ddl-performance.html , `innodb_online_alter_log_max_size`: https://dev.mysql.com/doc/refman/26.10/en/innodb-parameters.html#sysvar_innodb_online_alter_log_max_size
- 메타데이터 락: https://dev.mysql.com/doc/refman/26.10/en/metadata-locking.html , `sys.schema_table_lock_waits`: https://dev.mysql.com/doc/refman/26.10/en/sys-schema-table-lock-waits.html
- 원자적 DDL: https://dev.mysql.com/doc/refman/26.10/en/atomic-ddl.html , 데이터 사전/SDI: https://dev.mysql.com/doc/refman/26.10/en/data-dictionary.html , ibd2sdi: https://dev.mysql.com/doc/refman/26.10/en/ibd2sdi.html
- 외래키: https://dev.mysql.com/doc/refman/26.10/en/create-table-foreign-keys.html , 잠금: https://dev.mysql.com/doc/refman/26.10/en/innodb-locks-set.html , 복제와 FK(9.6 SQL 계층): https://dev.mysql.com/doc/refman/26.10/en/replication-features-foreign-keys.html , 배경: https://blogs.oracle.com/mysql/no-more-hidden-changes-how-mysql-9-6-transforms-foreign-key-management
- OPTIMIZE TABLE: https://dev.mysql.com/doc/refman/26.10/en/optimize-table.html
