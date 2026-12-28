# 03. VACUUM 과 autovacuum

한 줄 요약: DELETE/UPDATE 가 남긴 **dead tuple 은 아무도 치우지 않으면 영원히 남는다**. VACUUM 은 (1) 더 이상 아무 스냅샷에도 안 보이는 튜플을 지워 페이지 안 공간을 FSM 에 등록하고, (2) 인덱스에서 그 포인터를 빼고, (3) visibility map 비트를 켜고, (4) 오래된 xid 를 freeze 한다. **파일 자체는 끝 페이지가 통째로 빌 때만 줄어든다**(그 외는 VACUUM FULL). autovacuum 은 `threshold + scale_factor × 행수` 만큼 dead 가 쌓이면 돈다.

## 핵심 개념

### dead tuple 과 공간 회수
- 10만 행(443 페이지) 중 앞쪽 절반을 DELETE 해도 파일 크기는 그대로. `pg_stat_user_tables.n_dead_tup`(비동기 집계) 과 `pgstattuple()` 의 `dead_tuple_count`/`dead_tuple_percent`(바이트 기준이라 50 이 아니라 44) 로 본다.
- `VACUUM (VERBOSE)` 메시지 `tuples: 50000 removed, 50000 remain, 0 are dead but not yet removable`. 지운 자리는 `free_percent` 로 올라가고 FSM 에 등록돼 **다음 INSERT 가 그 자리를 채운다**(파일이 안 는다). 하지만 중간 페이지의 빈 공간은 파일을 못 줄인다.
- 파일은 **끝에서부터 완전히 빈 페이지만** 잘라 낸다(lazy truncate: 뒤쪽 절반을 지우면 443 → 222 페이지, 전부 지우면 0). 모든 페이지에 구멍이 난 테이블(id 짝수 삭제) 은 VACUUM 으로 안 줄고 `VACUUM FULL`(새 relfilenode 로 복사, ACCESS EXCLUSIVE 잠금, 2배 공간) 이어야 222 페이지가 된다. 운영에선 pg_repack.
- 인덱스도 VACUUM 이 dead 포인터를 빼지만 페이지는 "deleted"(`pgstatindex.deleted_pages` 270/274) 로 표시돼 재사용 대기할 뿐 파일은 안 줄어든다. `REINDEX` 가 다시 만든다 (6장 `REINDEX CONCURRENTLY`).

### HOT (Heap-Only Tuple) update
- 조건: **인덱스에 포함된 열이 안 바뀌고 + 새 버전이 같은 페이지에 들어갈 공간이 있을 것**. 그러면 인덱스를 안 건드리고(인덱스는 계속 옛 ctid 를 가리키고 힙 안에서 체인을 따라간다) 새 튜플에 `HEAP_ONLY_TUPLE`, 옛 튜플에 `HEAP_HOT_UPDATED` 가 찍힌다. `pg_stat_user_tables.n_tup_hot_upd` 로 비율을 본다.
- `fillfactor = 100` 으로 꽉 찬 페이지는 HOT 이 안 된다(새 버전이 페이지 4 로 감, `n_tup_hot_upd = 0`). `fillfactor = 50` 이면 같은 페이지 `(0,114)` 로 HOT. 자주 UPDATE 되는 테이블은 fillfactor 를 낮춘다.
- **페이지 pruning**: 다음 일반 읽기가 그 페이지를 지나가면서 죽은 체인 머리를 `LP_REDIRECT`(lp_flags 2, 새 버전 번호를 가리킴) 로 바꾸고 공간을 재활용한다. VACUUM 없이도 같은 행을 300번 HOT update 할 수 있고 인덱스 크기는 그대로.
- 인덱스 열을 바꾸면(`id = 2001`) HOT 이 아니고 인덱스 엔트리가 추가된다.

### 긴 트랜잭션과 removable 수평선
- REPEATABLE READ 로 스냅샷을 쥔 세션이 있으면, 그 뒤에 지운 행은 `500 are dead but not yet removable` 로 남는다 (그 세션이 아직 볼 수 있으므로). 기준은 각 백엔드의 `pg_stat_activity.backend_xmin` 중 가장 오래된 값. 세션이 끝나면 다음 VACUUM 이 지운다. `idle in transaction` 세션 하나가 전체 bloat 의 원인이 되는 이유 (5장 `idle_in_transaction_session_timeout`).

### autovacuum
- 트리거: `n_dead_tup > autovacuum_vacuum_threshold(50) + autovacuum_vacuum_scale_factor(0.2) × reltuples`. 1000 행 테이블은 250. 100 행 DELETE 론 12초를 기다려도 안 돌고 300 행이면 `autovacuum_count` 가 1 이 되고 `last_autovacuum` 이 찍힌다 (`autovacuum_naptime` 5s 로 줄여 둠). INSERT 만 해도 `autovacuum_vacuum_insert_threshold`(1000) 로 돈다 (1장에서 `_vm` 이 생긴 이유).
- 테이블 단위: `ALTER TABLE ... SET (autovacuum_vacuum_threshold = 10, autovacuum_vacuum_scale_factor = 0)` → `pg_class.reloptions`. 큰 테이블은 scale_factor 20% 가 너무 커서 낮춘다.

### visibility map 과 Index Only Scan
- VM 은 페이지마다 all-visible/all-frozen 2비트. INSERT 직후엔 전부 0. **19 는 Index Only Scan 이 처음 연 페이지의 튜플이 전부 보이면 그 자리에서 VM 비트를 켠다** → 5000 행 범위 스캔의 `Heap Fetches` 가 행 수가 아니라 페이지 수 23 이고, 끝나면 `pg_visibility_map_summary` 의 `all_visible` 이 23, 두 번째 스캔은 0. VACUUM 뒤엔 45 페이지 전부.
- UPDATE 한 행이면 옛 버전 페이지(0) 와 새 버전이 들어간 페이지(44) **둘 다** 비트가 지워진다. 그 뒤 IOS 는 227(페이지 0 의 226 엔트리 + 페이지 44 의 1) 을 힙에서 확인하고, 첫 스캔이 죽은 버전의 인덱스 엔트리를 killed 로 표시해 두 번째는 226. 읽기로는 비트가 다시 안 켜지고 VACUUM 이 켜야 0 으로 돌아온다.

### freeze 와 wraparound
- xid 는 32비트 순환이라 2^31 보다 오래된 xid 는 "미래" 로 보인다. VACUUM 은 `vacuum_freeze_min_age`(5천만) 보다 오래된 튜플을 **frozen** 으로 표시하고 `pg_class.relfrozenxid` 를 올린다. `age(relfrozenxid)`/`age(datfrozenxid)` 가 그 테이블/DB 에서 가장 오래된 안 얼린 xid 의 나이. `autovacuum_freeze_max_age`(2억) 에 닿으면 autovacuum 이 꺼져 있어도 강제로 돈다.
- `VACUUM (FREEZE)` 뒤 `age(relfrozenxid)` 는 0 근처. 9.4+ 는 `xmin` 값을 덮어쓰지 않고(원래 xid 그대로 보임) `HEAP_XMIN_COMMITTED + HEAP_XMIN_INVALID` 두 비트 = `HEAP_XMIN_FROZEN` 으로 표시한다. VM 의 all_frozen 도 켜진다.

## 헷갈렸던 점 / 함정
- `VACUUM` 은 트랜잭션 블록 안에서 못 돈다 (psycopg autocommit=False 연결에서 `VACUUM cannot run inside a transaction block`). autocommit 연결로.
- `pg_stat_user_tables` 는 통계 수집이 비동기라 DELETE 직후 `n_dead_tup` 이 바로 안 맞을 수 있다 (`wait_for`).
- pageinspect 로 HOT 체인을 보려면 **일반 SELECT 를 하기 전에** 봐야 한다. 읽기 한 번이 pruning 을 일으켜 머리가 LP_REDIRECT 로 바뀐다.
- `pgstatindex.avg_leaf_density` 는 살아 있는 리프 페이지만의 밀도라 대량 삭제 뒤에도 60% 대. bloat 는 `deleted_pages` 로 본다.

## 오해 → 실제
- 오해: VM 이 없을 때 Index Only Scan 의 `Heap Fetches` 는 행 수(5000) 다. → 실제: 19 에서는 23(페이지 수). 처음 연 페이지의 튜플이 전부 보이면 스캔이 그 자리에서 all-visible 비트를 켜고 나머지 행은 힙을 안 본다. 스캔 뒤 `all_visible = 23` (`test_visibility_map_and_index_only_scan`).
- 오해: 한 행 UPDATE 는 옛 버전 페이지 하나의 VM 비트만 지운다. → 실제: 새 버전이 들어간 페이지의 비트도 지워진다 (43/45).
- 오해: `HEAP_XMIN_FROZEN` 이 raw 플래그로 보인다. → 실제: raw 는 `XMIN_COMMITTED`+`XMIN_INVALID` 두 비트고 `combined_flags` 에 `HEAP_XMIN_FROZEN` 으로 나온다.
- 오해: 대량 삭제 + VACUUM 뒤 인덱스 `avg_leaf_density` 가 5% 아래로 떨어진다. → 실제: 빈 리프는 `deleted_pages`(270) 로 빠지고 남은 4 페이지의 밀도는 62%.
- 나머지(절반 삭제는 파일 유지·전부 삭제는 0, fillfactor 100 은 HOT 불가, 긴 트랜잭션이 removable 을 막음, autovacuum 250 임계, FREEZE 는 xmin 유지) 는 예측대로.

## 대응 테스트
- [tests/test_03_vacuum.py](../tests/test_03_vacuum.py)

## 참고
- Routine Vacuuming(공간 회수, VM, freeze/wraparound, autovacuum): https://www.postgresql.org/docs/19/routine-vacuuming.html
- VACUUM 명령: https://www.postgresql.org/docs/19/sql-vacuum.html
- autovacuum 설정: https://www.postgresql.org/docs/19/runtime-config-autovacuum.html
- HOT: https://www.postgresql.org/docs/19/storage-hot.html
- pgstattuple/pgstatindex: https://www.postgresql.org/docs/19/pgstattuple.html , pg_visibility: https://www.postgresql.org/docs/19/pgvisibility.html
- 통계 뷰 `pg_stat_all_tables`: https://www.postgresql.org/docs/19/monitoring-stats.html#MONITORING-PG-STAT-ALL-TABLES-VIEW
- 19 릴리스 노트: https://www.postgresql.org/docs/19/release-19.html
