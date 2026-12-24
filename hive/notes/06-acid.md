# 06. ACID 트랜잭션 테이블

**한 줄 요약**: ACID 테이블은 파일을 고쳐 쓰지 않는다. 모든 쓰기는 새 `delta_<writeid>` 디렉터리로 쌓이고, UPDATE/DELETE 는 "이 ROW__ID 를 지웠다" 는 `delete_delta` 를 더 쌓는다. 읽을 때 이것들을 합치고(merge-on-read), compaction 이 주기적으로 `base_<writeid>` 하나로 다시 쓴다.

## 핵심 개념
- **만들기**: `STORED AS ORC TBLPROPERTIES ('transactional'='true')` — ORC 만 완전 ACID 가 된다(01장). 서버에 `hive.txn.manager=DbTxnManager`, `hive.support.concurrency=true` 가 필요하다. `Table Type` 은 `MANAGED_TABLE`.
- **디렉터리 레이아웃** (writeid 는 테이블별 단조 증가):
  | 연산 | 생기는 것 |
  |---|---|
  | INSERT (writeid 1) | `delta_0000001_0000001_0000/bucket_00000_0` + `_orc_acid_version`(내용 `2`) |
  | UPDATE (writeid 2) | `delta_0000002_0000002_0001/`(새 행 버전, 뒤의 `_0001` 은 문장 안의 statement id) + `delete_delta_0000002_0000002_0000/`(지운 ROW__ID) |
  | DELETE (writeid 3) | `delete_delta_0000003_0000003_0000/` 만 |
  | MERGE (writeid 4) | 한 writeid 안에 delta/delete_delta |
  | major compaction | `base_0000005_v0000137/bucket_00000` (`_v` 는 compaction 의 visibility txn id) → cleaner 가 옛 delta 삭제 |
  옛 파일은 절대 수정되지 않는다. 로컬 FS 라 `.crc` 체크섬 파일이 함께 생긴다.
- **ROW__ID**: 숨은 열 `{writeid, bucketid, rowid}`. UPDATE 뒤에는 행의 writeid 가 바뀐다 (행이 새 delta 로 "이사"). `bucketid` 536870912 는 bucketing v2 의 인코딩(버킷 0).
- **UPDATE/DELETE/MERGE** 문법은 표준에 가깝다. `MERGE INTO t USING s ON … WHEN MATCHED THEN UPDATE/DELETE WHEN NOT MATCHED THEN INSERT`.
- **트랜잭션 관리**: autocommit 이라 문장이 끝나면 닫힌다. `SHOW TRANSACTIONS`/`SHOW LOCKS t` 는 비어 있으면 헤더도 없이 `[]`.
- **compaction**: `ALTER TABLE t COMPACT 'major'|'minor'` 로 요청하면 metastore 의 worker(`hive.compactor.worker.threads`) 가 수행한다. `SHOW COMPACTIONS` 의 열은 `description` 으로 보고(`tabname`, `type`, `state`, …), 상태는 `initiated` → `working` → `ready for cleaning` → (cleaner) → `succeeded`. 자동 compaction 은 `hive.compactor.initiator.on=true` (compose 에서 켬).
- **insert-only** (`transactional_properties=insert_only`): 텍스트 등 아무 포맷이나 되고 delta 디렉터리는 생기지만(`_orc_acid_version` 없음) UPDATE/DELETE 는 거부된다.
- **못 하는 것**: EXTERNAL 테이블은 transactional 이 될 수 없다 (01장의 번역된 EXTERNAL 도 마찬가지: `cannot be declared transactional because it's an external table`). 변환하려면 `SET TBLPROPERTIES ('EXTERNAL'='FALSE')` 로 먼저 managed 로 되돌린 뒤 `transactional=true`. 옛 파일(`000000_0`)은 그대로 두고 writeid 0 으로 취급하며, 이후 쓰기는 writeid **10000001** 부터 시작한다. ACID 아닌 테이블에 UPDATE 는 오류.

## 헷갈렸던 점 / 함정
- **`ALTER TABLE … COMPACT` 는 HS2 가 metastore Thrift 를 거치지 않고 백엔드 DB 의 txn 테이블에 직접 쓴다** (TxnStore). HS2 에 JDBC 설정(`javax.jdo.option.Connection*`)이 없으면 내장 Derby 를 열다가 `Version information not found in metastore` 가 난다. 공식 compose 예제는 HS2 에 JDBC 설정이 없어서 그대로는 compaction 요청이 실패한다. 우리 compose 는 HS2 에도 같은 JDBC 설정을 준다 (로컬 모드는 hive-site 를 공유).
- 문장 하나가 여러 디렉터리를 만들 수 있다 (UPDATE = delete_delta + delta). 디렉터리 수로 "몇 번 썼는지" 를 세면 안 된다. writeid 로 센다.
- compaction 은 비동기다. 테스트는 `SHOW COMPACTIONS` 상태를 폴링한다.

- **경로에 `.` 또는 `_` 로 시작하는 디렉터리가 끼면 ACID 테이블은 0행으로 읽힌다** (비-ACID 는 정상). 로컬 모드 웨어하우스를 `.hive/data` 에 두면 안 되는 이유 (12장에서 발견, `hive/data` 심링크로 우회).

## 오해 → 실제
- **오해**: UPDATE 의 새 행은 `delta_0000002_0000002_0000` 에 쓰인다.
  **실제**: `delta_0000002_0000002_0001` — 같은 문장 안에서 delete 가 statement 0, insert 가 statement 1 이다. `test_update_adds_delta_and_delete_delta_without_touching_old_file`.
- **오해**: compaction 결과는 `base_0000005/`.
  **실제**: `base_0000005_v0000137/` 처럼 visibility txn id 가 붙고, 파일 이름은 `bucket_00000` (뒤의 `_0` 없음). `test_major_compaction_rewrites_everything_into_a_base`.
- **오해**: `ALTER TABLE SET TBLPROPERTIES ('transactional'='true')` 로 기존 테이블을 바로 ACID 로 바꿀 수 있다.
  **실제**: Hive 4 의 `CREATE TABLE` 은 EXTERNAL 로 번역돼 있어 거부된다. `EXTERNAL=FALSE` 를 먼저 준다. 그 뒤 writeid 는 10000001 부터. `test_convert_existing_table_to_acid`.
- **오해**: `SHOW TRANSACTIONS` 는 헤더 행을 돌려준다.
  **실제**: 비어 있으면 `[]`. `test_show_transactions_and_locks_are_empty_between_statements`.
- (맞은 예측) `_orc_acid_version` = `2`, 옛 파일 불변, DELETE 는 delete_delta 만, ROW__ID 구조, insert-only 는 UPDATE 거부, EXTERNAL 은 ACID 불가.

## 대응 테스트
- [tests/test_06_acid.py](../tests/test_06_acid.py)

## 참고
- Hive Transactions: https://cwiki.apache.org/confluence/display/Hive/Hive+Transactions
- ACID 설정/compaction 설정: https://cwiki.apache.org/confluence/display/Hive/Hive+Transactions#HiveTransactions-Configuration
- MERGE: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DML#LanguageManualDML-Merge
