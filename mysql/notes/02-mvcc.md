# 02. MVCC: undo 로그와 read view

한 줄 요약: InnoDB 의 UPDATE 는 **클러스터드 인덱스 레코드를 제자리에서 고치고 옛 값을 undo 로그에 쓴다**(PostgreSQL 처럼 새 행 버전을 힙에 추가하지 않는다). 각 레코드의 숨은 `DB_TRX_ID`/`DB_ROLL_PTR` 가 "누가 마지막으로 고쳤고 옛 버전은 undo 어디 있나" 를 가리키고, consistent read 는 자기 **read view**(REPEATABLE READ 는 첫 읽기 때 한 번, READ COMMITTED 는 문장마다) 로 보이지 않는 버전을 undo 를 따라가 재구성한다. 옛 버전은 그걸 볼 수 있는 read view 가 사라진 뒤 **purge 스레드** 가 치운다.

## 핵심 개념

### read view 와 격리 수준
- 기본 `transaction_isolation = REPEATABLE-READ`. RR 의 read view 는 `START TRANSACTION`/`BEGIN` 이 아니라 **첫 consistent read 때** 만들어진다. 그래서 BEGIN 뒤 남이 커밋한 것은 첫 SELECT 에 보이고, 그 다음부터 고정된다(다른 행/테이블도 같은 뷰). 시작 시점에 고정하려면 `START TRANSACTION WITH CONSISTENT SNAPSHOT`.
- READ COMMITTED 는 문장마다 새 read view → non-repeatable read.
- **잠금 읽기(`FOR SHARE`/`FOR UPDATE`) 와 UPDATE/DELETE 는 read view 를 무시하고 최신 커밋 버전** 을 본다. RR 트랜잭션이 consistent read 로 100 을 보고 있어도 `FOR SHARE` 는 200(남이 커밋한 값) 을 주고 `UPDATE ... SET bal = bal + 1` 은 201 을 만든다. 자기 변경은 read view 와 무관하게 보인다.
- `START TRANSACTION READ ONLY` 는 쓰기뿐 아니라 잠금 읽기도 `1792 Cannot execute statement in a READ ONLY transaction` 으로 거부한다.

### UPDATE 는 제자리, 옛 버전은 undo
- 1000행을 5번 UPDATE 해도 클러스터드 인덱스 리프의 레코드 수는 1000 그대로다(`information_schema.INNODB_BUFFER_PAGE.NUMBER_RECORDS` 로 확인). 옛 값은 undo 테이블스페이스로 가고, 열려 있는 reader 는 `sum(bal)` 을 여전히 옛 값으로 본다(undo 를 따라 재구성).
- 커밋된 트랜잭션의 undo 로그는 **history list** 에 매달리고(`INNODB_METRICS.trx_rseg_history_len`, `SHOW ENGINE INNODB STATUS` 의 History list length; 트랜잭션 단위로 세며 INSERT 만 한 작은 커밋도 하나씩 더한다) purge 가 처리한다. purge 의 진행은 `SHOW ENGINE INNODB STATUS` 의 **`Purge done for trx's n:o < N`** 으로 본다: reader(read view) 가 열려 있으면 N 이 그 view 근처에서 **멈춰** 커밋이 계속 들어와도 한 발짝도 안 나가고, reader 가 커밋하면 곧 우리 5개 커밋을 지나간다(초 단위).
- 보조 인덱스 열이나 외부(LOB) 열을 안 바꾼 UPDATE 의 undo 레코드는 purge 가 **레코드 단위 작업 없이 건너뛴다**(`purge_upd_exist_or_extern_records` 가 안 오른다). History list length 숫자 자체는 purge 가 지나간 뒤 **128 배치마다 한 번** 떼어낼 때(`purge_truncate_history_count`) 만 줄어서, 유휴 서버에선 분 단위로 늦고 "purge 가 다 끝났는데도(Purge done 이 counter 바로 아래) 길이가 19" 같은 상태가 흔하다. 길이가 안 줄어든다고 purge 가 막힌 건 아니다. (관찰: reader 가 있어도 그 view 보다 먼저 커밋된 undo 는 떼어내져 40 → 5 로 줄었다. 타이밍이 불규칙해 테스트로는 단정하지 않는다.)

### 보조 인덱스는 제자리가 아니다
- 인덱스된 열 `k` 를 UPDATE 하면 보조 인덱스에서는 **옛 항목을 delete-mark 하고 새 항목을 삽입** 한다: 1000행 UPDATE 뒤 보조 인덱스 리프 레코드 합이 2000(클러스터드는 1000). 옛 read view 를 가진 reader 는 delete-mark 된 옛 항목으로 `k <= 1000` 을 1000건 보고(`k > 10000` 은 0건) — 보조 인덱스엔 `DB_TRX_ID` 가 없어 페이지의 `PAGE_MAX_TRX_ID` 로 의심되면 클러스터드 인덱스(PK) 로 가서 버전을 확인한다.
- reader 가 커밋하면 purge 가 delete-mark 된 항목을 지운다(수 초 안, `purge_del_mark_records`). 비워진 리프는 트리에서 떼어내지만 버퍼 풀엔 옛 내용으로 남아 있을 수 있다. 루트 페이지 번호는 분할돼도 바뀌지 않는다(루트 내용을 새 자식으로 옮긴다; 보조 인덱스 `k` 는 계속 page 5).

### undo 테이블스페이스와 truncate
- 기본 `innodb_undo_001`/`innodb_undo_002`(각 16MB 시작, `innodb_rollback_segments = 128`). 30000행 × 500바이트를 한 트랜잭션에서 UPDATE 하면 커밋 전부터 undo 파일이 자란다(`INNODB_TABLESPACES.FILE_SIZE`). 롤백/커밋해도 파일은 저절로 안 줄어든다.
- `innodb_undo_log_truncate = ON`(기본) 이면 `innodb_max_undo_log_size`(1GB) 를 넘은 것을 purge 가 비우고 잘라내지만, 바로 하려면 `ALTER UNDO TABLESPACE x SET INACTIVE` → `STATE` 가 `active → inactive → empty` 로 가며 파일이 초기 크기(16MB) 로 돌아온다 → `SET ACTIVE`. 활성 undo 테이블스페이스가 **2개 이상** 남아야 하므로 `CREATE UNDO TABLESPACE u ADD DATAFILE 'u.ibu'` 로 하나 더 만든 뒤 한다. `DROP UNDO TABLESPACE` 는 `empty` 상태에서만.
- `INNODB_TRX` 의 `trx_rows_modified`(30000)/`trx_rows_locked`/`trx_isolation_level` 로 진행 중 트랜잭션의 크기를 본다.

### 롤백 비용
- 5만 행 INSERT 의 COMMIT 은 거의 즉시(redo 는 이미 쓰였고 커밋 표시만) 지만, 5만 행 DELETE 의 ROLLBACK 은 undo 레코드를 하나씩 되돌려서 COMMIT 의 3배 넘게 걸린다. "큰 트랜잭션을 취소하면 빨리 끝난다" 는 틀렸다.

### INNODB_TRX 와 trx id
- 읽기만 한 트랜잭션도 `INNODB_TRX` 에 `RUNNING` 으로 보이지만 `trx_id` 가 2^40 을 훌쩍 넘는 **가짜 id**(메모리 주소 기반) 다. 첫 쓰기(잠금 포함) 때 진짜 id 를 받아 작은 값이 된다. `START TRANSACTION READ ONLY` 면 `trx_is_read_only = 1`.
- `INNODB_TRX` 는 0.1초 캐시다. 상태를 바꾼 직후엔 잠깐 기다리고 읽는다(`trx_row()` 헬퍼).

## 헷갈렸던 점 / 함정
- `INNODB_BUFFER_PAGE.NUMBER_RECORDS` 는 비리프(루트) 페이지의 포인터 레코드도 센다. 리프만 세려면 `INNODB_INDEXES.PAGE_NO`(루트) 를 빼야 한다(`buffer_records()` 헬퍼, 높이 2 까지).
- History list length 로 purge 를 기다리는 테스트는 flaky 하다(128 배치마다 truncate). purge 진행은 `Purge done for trx's n:o < N` 이나, 보조 인덱스가 바뀐 경우 `purge_del_mark_records`/버퍼 페이지 레코드 수로 본다.
- purge 메트릭(`purge_*_records`) 은 보조 인덱스/LOB 에 할 일이 있는 undo 만 센다. 비인덱스 열만 고친 UPDATE 로는 레코드 단위 purge 를 "관찰" 할 수 없다.

## 오해 → 실제
- 오해: reader 를 닫으면 몇 초 안에 `purge_upd_exist_or_extern_records` 가 5000 오르며 History list length 가 0 이 된다. → 실제: 비인덱스 열만 바꾼 UPDATE 는 레코드 단위 purge 가 없어 메트릭이 안 오르고, 길이는 128 배치마다의 truncate 때만 줄어 몇 분씩 19 같은 값에 머문다. purge 가 지나갔는지는 `Purge done for trx's n:o` 로 봐야 한다 (`test_update_is_in_place_and_old_versions_live_in_undo`).
- 오해: INSERT 만 한 트랜잭션의 undo 는 커밋 때 버려져 History list length 에 안 더해진다. → 실제: 하나씩 더해진다 (poke 커밋마다 +1).
- 오해: 보조 인덱스의 delete-mark 항목이 purge 되면 리프 레코드 합이 정확히 1000 으로 돌아온다. → 실제: 비워져 떼어낸 페이지가 버퍼 풀에 옛 내용(레코드 1개) 으로 남아 1001 로 보일 수 있다 (`test_secondary_index_update_delete_marks_old_entry_until_purge`).
- 오해: 읽기만 한 트랜잭션은 `INNODB_TRX` 에 안 나오거나 진짜 trx id 를 갖는다. → 실제: 나오지만 `trx_id` 가 2^40 넘는 가짜 값이고, 첫 쓰기 때 진짜 id 로 바뀐다. 또 0.1초 캐시 때문에 상태 변화 직후엔 옛 행이 나온다 (`test_innodb_trx_shows_read_only_transactions_with_fake_ids`).
- 오해: READ ONLY 트랜잭션에서 `SELECT ... FOR UPDATE` 는 된다(읽기니까). → 실제: 잠금 읽기도 `1792` 로 거부 (`test_innodb_trx_shows_read_only_transactions_with_fake_ids`).

## 대응 테스트
- [tests/test_02_mvcc.py](../tests/test_02_mvcc.py)

## 참고
- 멀티버저닝(DB_TRX_ID/DB_ROLL_PTR, 보조 인덱스 delete-mark): https://dev.mysql.com/doc/refman/26.10/en/innodb-multi-versioning.html
- consistent nonlocking read / read view 시점: https://dev.mysql.com/doc/refman/26.10/en/innodb-consistent-read.html , 잠금 읽기: https://dev.mysql.com/doc/refman/26.10/en/innodb-locking-reads.html
- 격리 수준: https://dev.mysql.com/doc/refman/26.10/en/innodb-transaction-isolation-levels.html , `START TRANSACTION ... WITH CONSISTENT SNAPSHOT | READ ONLY`: https://dev.mysql.com/doc/refman/26.10/en/commit.html
- undo 로그와 purge: https://dev.mysql.com/doc/refman/26.10/en/innodb-undo-logs.html , https://dev.mysql.com/doc/refman/26.10/en/innodb-purge-configuration.html
- undo 테이블스페이스 truncate/`SET INACTIVE`: https://dev.mysql.com/doc/refman/26.10/en/innodb-undo-tablespaces.html
- `INNODB_TRX`: https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-trx-table.html , `INNODB_METRICS`: https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-metrics-table.html , `INNODB_BUFFER_PAGE`: https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-buffer-page-table.html
