# 02. MVCC: 스냅샷과 가시성

한 줄 요약: PostgreSQL 은 행을 제자리에서 고치지 않는다. **UPDATE = 새 튜플 삽입 + 옛 튜플에 xmax 표시**, DELETE = xmax 표시뿐이다. 어떤 버전이 보이는지는 각 튜플의 `xmin`/`xmax` 와 트랜잭션(또는 문장) 이 잡은 **스냅샷**(`xmin:xmax:xip`) 이 정하고, 커밋 여부는 `pg_xact` 커밋 로그에 있다가 첫 읽기가 튜플에 힌트 비트로 새겨 둔다.

## 핵심 개념

### 튜플 버전과 xid
- `UPDATE t02 SET v=1 WHERE id=1`: 보이는 행의 `ctid` 가 `(0,1)` → `(0,6)` 으로 바뀌고 새 버전의 `xmin` = UPDATE 의 xid. 옛 튜플은 페이지에 그대로 남아 `t_xmax` = 같은 xid, `t_ctid` = `(0,6)`(새 버전을 가리키는 체인). SELECT count 는 5 지만 페이지엔 튜플 6개.
- xid 는 32비트 단조 증가 카운터이고 **쓰기를 처음 할 때** 배정된다. 읽기만 한 트랜잭션은 `pg_current_xact_id_if_assigned()` 가 NULL 이고 `pg_locks` 의 `virtualxid`(`backendId/localXid`) 만 갖는다. `pg_current_xact_id()` 는 강제로 배정한다. 결과 타입 `xid8` 은 epoch 를 포함한 64비트.
- `pg_xact_status(xid8)`: `in progress` / `committed` / `aborted`. 커밋/롤백 사실은 튜플이 아니라 `pg_xact`(clog, xid 당 2비트) 에 기록된다.
- 서브트랜잭션(`SAVEPOINT`) 안의 쓰기는 **자기 xid**(부모 + 1) 를 받고 `pg_subtrans` 가 부모를 기억한다. `ROLLBACK TO SAVEPOINT` 뒤 부모가 커밋하면 부모 xid 는 committed, 서브 xid 는 aborted 로 남고, 서브가 넣은 튜플은 페이지에 남은 채 안 보인다.
- `cmin`/`cmax` 는 트랜잭션 안의 명령 번호(CREATE 가 0, 다음 INSERT 가 1…). 한 문장은 **자기가 넣는 행을 보지 못하므로** `INSERT INTO t SELECT * FROM t` 가 무한 루프가 안 된다.

### 스냅샷
- `pg_current_snapshot()` = `xmin:xmax:xip_list`. `xmin` = 아직 진행 중인 가장 오래된 xid(그 전은 전부 완료), `xmax` = 완료된 마지막 xid + 1(**`xmax` 이상은 전부 안 보임**), `xip` = 그 사이에서 진행 중인 xid 목록. 진행 중인 a 가 가장 최신이면 `xmax = a` 이고 xip 는 비어 있다; a 보다 뒤의 xid 가 커밋되면 비로소 a 가 xip 에 들어간다. `pg_visible_in_snapshot(xid, snap)` 으로 판정.
- 가시성 규칙(요약): 튜플의 xmin 이 커밋됐고 스냅샷에 보이며, xmax 가 없거나(0) / abort 됐거나 / 스냅샷에 안 보이면 보인다. 자기 트랜잭션의 변경은 cmin/cmax 로 명령 순서에 따라 보인다.
- **READ COMMITTED 는 문장마다, REPEATABLE READ 는 트랜잭션의 첫 문장에서** 스냅샷을 잡는다. 다른 세션이 커밋한 UPDATE 를 RC 는 다음 SELECT 에서 보고(non-repeatable read), RR 은 트랜잭션이 끝날 때까지 안 본다(phantom 도 없음). RR 의 스냅샷은 `BEGIN` 시점이 아니라 **첫 문장** 에서 잡히므로 BEGIN 뒤 첫 SELECT 전에 커밋된 것은 보인다.
- RC 라도 **한 문장은 시작 시점의 스냅샷** 으로 끝까지 간다. 1.5초 걸리는 `SELECT count(*)` 도중 다른 세션이 커밋한 행은 그 결과에 안 들어간다.

### 힌트 비트와 커밋 로그
- 커밋 직후 튜플의 `t_infomask` 엔 `HEAP_XMIN_COMMITTED` 가 없다. 처음 읽는 세션이 `pg_xact` 를 조회해 결과를 튜플에 **힌트 비트** 로 쓴다(`HEAP_XMIN_COMMITTED` 또는 abort 면 `HEAP_XMIN_INVALID`). 그래서 **SELECT 가 페이지를 더럽히고 WAL(`wal_log_hints`/checksum 켜면) 을 만들 수 있다**. 대량 적재 뒤 첫 전체 스캔이 느린 이유 중 하나.
- 쓰기 트랜잭션마다 xid 를 소비하므로 `age(relfrozenxid)`/`age(datfrozenxid)` 가 늘어난다. 2^31 을 넘기 전에 VACUUM 이 옛 xid 를 "frozen" 으로 바꿔야 한다(3장 wraparound).

## 헷갈렸던 점 / 함정
- `xid`/`xid8` 타입은 psycopg 가 문자열로 준다. 비교하려면 `::text` 로 맞추거나 `int()`.
- psycopg 에서 `BEGIN ISOLATION LEVEL ...` 을 직접 보내려면 autocommit 연결에서 보내거나, `conn.isolation_level`/`SET TRANSACTION` 을 첫 문장으로 보낸다 (autocommit=False 연결은 psycopg 가 이미 BEGIN 을 보낸 뒤라 `BEGIN` 이 경고를 낸다). 테스트는 `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ` 를 첫 문장으로 썼다.
- 롤백된 행도, 옛 버전도 페이지에 남는다. 디스크 사용량은 "보이는 행 수" 가 아니라 "튜플 수" 다 — 3장 VACUUM.

## 오해 → 실제
- 오해: 다른 세션 b 의 스냅샷엔 진행 중인 a 의 xid 가 항상 `xip` 에 나온다. → 실제: a 가 가장 최신 xid 면 `xmax = a` 이고 xip 는 비어 있다(xmax 이상은 전부 안 보임이라 적을 필요가 없다). a 뒤의 xid 가 완료돼야 xip 에 들어간다 (`test_snapshot_shows_in_progress_xids`).
- 나머지 예측(UPDATE 새 ctid/옛 xmax, 읽기 전용은 xid 없음, RR 스냅샷은 첫 문장, 힌트 비트는 첫 읽기가, 서브트랜잭션 xid, 문장 스냅샷) 은 예측대로였다.

## 대응 테스트
- [tests/test_02_mvcc.py](../tests/test_02_mvcc.py)

## 참고
- MVCC 소개와 격리 수준: https://www.postgresql.org/docs/19/mvcc-intro.html , https://www.postgresql.org/docs/19/transaction-iso.html
- 트랜잭션 id/스냅샷 함수(`pg_current_snapshot`, `pg_xact_status`, `pg_visible_in_snapshot`): https://www.postgresql.org/docs/19/functions-info.html#FUNCTIONS-PG-SNAPSHOT
- 시스템 열(ctid/xmin/xmax/cmin/cmax): https://www.postgresql.org/docs/19/ddl-system-columns.html
- 튜플 헤더와 infomask: https://www.postgresql.org/docs/19/storage-page-layout.html#STORAGE-TUPLE-LAYOUT
- 트랜잭션 처리 내부(xid, 서브트랜잭션, pg_xact): https://www.postgresql.org/docs/19/transactions.html
- The Internals of PostgreSQL ch.5 (Concurrency Control): https://www.interdb.jp/pg/pgsql05.html
