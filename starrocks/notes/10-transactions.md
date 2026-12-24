# 10. 트랜잭션과 원자성

**한 줄 요약**: StarRocks 의 쓰기는 전부 **트랜잭션 하나 = label 하나** 다. INSERT/Stream Load 는 통째로 성공하거나 통째로 실패하고(원자성), 커밋된 순간 모든 세션에 보인다. 여러 문장을 묶으려면 `BEGIN WORK ... COMMIT WORK`(제약 많음), HTTP 로 쪼개 보낸 배치를 하나로 묶으려면 **Stream Load 트랜잭션 API**(`begin → load×N → prepare → commit`) 를 쓴다.

## 핵심 개념
- **원자성**: 한 행만 NOT NULL 을 어겨도 INSERT 전체가 실패하고 정상 행도 안 들어간다. `SHOW PROC '/transactions/<DbId>'` 로 DB 별 running/finished 트랜잭션 수를 본다.
- **다중 문 트랜잭션** (`BEGIN WORK` / `COMMIT WORK` / `ROLLBACK WORK`): 두 테이블에 INSERT 한 뒤 COMMIT 하면 다른 세션에 **둘이 동시에** 보인다(커밋 전엔 둘 다 안 보임). 제약: (1) 같은 트랜잭션에서 자기가 쓴 테이블을 읽을 수 없다 (errno 5307 "SELECT cannot read table 'a' modified earlier in the same transaction"), (2) 같은 테이블에 두 번째 DML 을 할 수 없다 (5303 "NOT allowed to read or write tables that have been subjected to DML operations before"). 즉 "테이블마다 INSERT 한 번씩" 을 묶는 용도다. ROLLBACK 하면 아무것도 남지 않는다.
- **Stream Load 트랜잭션 API** (`/api/transaction/{begin,load,prepare,commit,rollback}`): `begin` 에 `label`/`db`/`table` 헤더, `load` 는 PUT 본문으로 같은 label 에 여러 번, `prepare` 에서 데이터가 실제로 쓰이고 검증된다(`NumberLoadedRows` 등은 prepare 응답에). 상태는 `SHOW TRANSACTION ... WHERE id = <TxnId>` 로 `PREPARE → PREPARED → VISIBLE`. PREPARED 는 디스크에 있지만 **보이지 않는** 상태라 클러스터가 재시작돼도 commit 을 이어갈 수 있다(2PC 패턴, Flink 커넥터가 이렇게 exactly-once 를 만든다). `rollback` 하면 사라진다.
- **label = at-most-once**: 같은 label 로 `begin` 하면 `LABEL_ALREADY_EXISTS`, `ExistingJobStatus: FINISHED`. 재시도를 label 로 중복 제거한다. label 은 DB 안에서 유일해야 하고 `label_keep_max_second` 동안 기억된다.
- **다중 테이블 트랜잭션** (`transaction_type: multi`, 4.0+): begin/load 에 헤더를 주고 테이블마다 `load` 하면 한 커밋으로 여러 테이블이 같이 보인다. 단 `prepare` 는 "Unsupported operation: TXN_PREPARE" 로 거부되므로 바로 `commit` 한다.
- **타임아웃**: begin 의 `timeout`(PREPARE 상태 유지, 기본 `stream_load_default_timeout_second` 600초), `idle_transaction_timeout`(쓰기 없이 방치), prepare 의 `prepared_timeout`(기본 86400초).

## 헷갈렸던 점 / 함정
- `BEGIN WORK` 트랜잭션 안에서 `SELECT` 로 확인하려다 5307 을 만난다. 확인은 커밋 뒤 또는 다른 세션에서.
- 트랜잭션 label 은 DB 를 DROP 한 뒤에도 FE 가 기억한다. 테스트에서 고정 label 을 쓰면 두 번째 실행에서 `LABEL_ALREADY_EXISTS`. uuid 를 붙인다.
- `prepare` 가 실패해도 트랜잭션은 자동 롤백된다고 문서에 쓰여 있지만, 다중 테이블의 `TXN_PREPARE` 미지원 실패는 트랜잭션을 죽이지 않아 이어서 commit 이 됐다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 다중 테이블 트랜잭션도 단일 테이블처럼 `prepare` 를 거친다.
  **실제**: `FAILED`, "Unsupported operation: TXN_PREPARE". commit 만 된다. (`test_stream_load_multi_table_transaction`)
- **오해**: 이전 실행(다른 DB)에서 쓴 label 은 DB 가 사라지면 다시 쓸 수 있다.
  **실제**: `LABEL_ALREADY_EXISTS`. label 기억은 DB 삭제와 무관하다. (같은 테스트, uuid 로 해결)

## 대응 테스트
- [tests/test_10_transactions.py](../tests/test_10_transactions.py)

## 참고
- Stream Load 트랜잭션 인터페이스: https://docs.starrocks.io/docs/loading/Stream_Load_transaction_interface/
- 적재 개념(트랜잭션/label): https://docs.starrocks.io/docs/loading/loading_introduction/loading_concepts/
- SHOW TRANSACTION: https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/SHOW_TRANSACTION/
- SHOW PROC: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/nodes_processes/SHOW_PROC/
