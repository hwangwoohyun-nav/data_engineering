# 09. 버퍼 풀, 스레드, 임시 테이블

한 줄 요약: InnoDB 버퍼 풀(기본 128MB, 여기선 256MB = 16383 페이지) 은 LRU 를 **young(63%)/old(37%)** 로 나눠 새로 읽은 페이지를 old 의 머리에 넣고 `innodb_old_blocks_time`(1초) 뒤 재접근해야 young 으로 올리므로, 풀보다 큰 테이블을 풀스캔해도 핫 페이지가 밀려나지 않는다. 서버는 **연결당 스레드 하나**(`thread_cache_size` 만큼 재사용) 에 InnoDB 백그라운드 스레드 50여 개이고, GROUP BY/정렬의 내부 임시 테이블은 TempTable(메모리) 에서 `tmp_table_size` 를 넘으면 세션 임시 테이블스페이스(`#innodb_temp/temp_N.ibt`) 로 넘어간다.

## 핵심 개념

### 버퍼 풀 구조
- `innodb_buffer_pool_size` 는 `innodb_buffer_pool_chunk_size`(128MB) × instances 의 배수로 **온라인 리사이즈**된다: 384MB 로 올리면 `Innodb_buffer_pool_resize_status` 가 `Completed resizing …`, 에러 로그에 `Completed to resize buffer pool from 268435456 to 402653184`, `POOL_SIZE` 24575. 배수가 아닌 300MB 를 주면 경고(1292 절삭 또는 1210 chunk 메시지) 와 함께 384MB 로 올림한다.
- `information_schema.INNODB_BUFFER_POOL_STATS`(POOL_SIZE/FREE_BUFFERS/DATABASE_PAGES/OLD_DATABASE_PAGES/MODIFIED/PAGES_MADE_YOUNG/NOT_MADE_YOUNG/HIT_RATE), `INNODB_BUFFER_PAGE`(페이지마다 테이블/인덱스/IS_OLD/IS_HASHED → 테이블별 점유를 `GROUP BY TABLE_NAME`), 상태 변수 `Innodb_buffer_pool_read_requests`(논리 읽기) 와 `Innodb_buffer_pool_reads`(디스크 읽기) 로 히트율.
- 덤프/로드: `innodb_buffer_pool_dump_now=ON` → `ib_buffer_pool` 파일에 `space_id,page_no` 한 줄씩, `innodb_buffer_pool_dump_pct` 25% 라 16383 의 1/4(약 4000줄) 만, young(최근) 페이지부터. 종료 때 덤프/기동 때 로드가 기본 ON 이라 재시작 뒤 워밍업이 빠르다.

### LRU midpoint (풀스캔이 캐시를 망치지 않는 이유)
| 상황 | hot(12MB, 748 페이지) | 지표 |
|---|---|---|
| 1.2초 간격으로 3번 읽어 young 으로 만든 뒤 450MB 테이블 풀스캔 1회 | 748 페이지 그대로, 디스크 재읽기 0 | `PAGES_NOT_MADE_YOUNG` +27000, `PAGES_MADE_YOUNG` +3 |
| `innodb_old_blocks_time = 0` 으로 풀스캔 2회 | 0 페이지 (밀려남), 재읽기 98 | `PAGES_MADE_YOUNG` +55000 |
| 새 테이블을 1초 안에 3번 읽음 | 전부 `IS_OLD = YES` | 다음 스캔에 밀려난다 |

- 읽은 페이지는 old sublist 머리(midpoint) 에 들어가고, **들어온 지 1초 안의 재접근은 young 승격으로 치지 않는다**. 풀스캔은 각 페이지를 한 번(또는 1초 안에 연속) 만 건드리므로 old 끝으로 흘러 나간다. read-ahead 로 들어온 페이지도 같다(`Innodb_buffer_pool_read_ahead_evicted`).

### change buffer, adaptive hash index, 더티 페이지
- change buffer: 보조 인덱스 페이지가 풀에 없을 때 INSERT/DELETE-mark 를 시스템 테이블스페이스의 change buffer 에 적어 두고 나중에 페이지를 읽을 때 merge 한다. 임의 값 보조 인덱스에 2만 행을 넣을 때 디스크 읽기 40(`ibuf_merges_insert` 증가, `SHOW ENGINE INNODB STATUS` 의 `Ibuf: size 84 … 17 merges`) vs `innodb_change_buffering = none` 이면 1060. 최대 크기 `innodb_change_buffer_max_size` 25%.
- AHI(`innodb_adaptive_hash_index`) 는 **8.4 부터 기본 OFF** 다. 켜고 같은 페이지를 반복 점조회하면 `IS_HASHED` 페이지와 `adaptive_hash_searches` 가 늘고 상태에 `hash searches/s, non-hash searches/s` 가 나온다. 끄면 해시가 바로 사라진다.
- 커밋해도 페이지는 메모리에서만 바뀐다(`Innodb_buffer_pool_pages_dirty`, redo 가 지킨다). page cleaner(`thread/innodb/page_flush_coordinator_thread` + `innodb_page_cleaners`) 가 `innodb_io_capacity`(이 버전 기본 10000) 속도로 adaptive flush 하고, `innodb_max_dirty_pages_pct = 0` 으로 두면 수 초 안에 0 이 된다(`buffer_flush_adaptive_total_pages`).

### 스레드 모델
- `thread_handling = one-thread-per-connection`: 내 연결은 `performance_schema.threads` 의 `thread/sql/one_connection`(FOREGROUND). 끊긴 연결의 스레드는 `thread_cache_size`(10) 만큼 `Threads_cached` 에 남아 다음 접속이 재사용하므로 순차 connect/close 는 `Threads_created` 가 늘지 않고, 캐시를 넘는 동시 접속만 새 스레드를 만든다.
- 백그라운드 56개: `io_read_thread` × `innodb_read_io_threads`(24), `io_write_thread` × 4, `log_writer/log_flusher/log_checkpointer`, `srv_purge_thread` + `srv_worker_thread` × 3, `page_flush_coordinator`, `buf_dump/buf_resize`, `dict_stats`, `sql/main`, mysqlx acceptor.
- `thread_pool.so` 가 커뮤니티 26.10 에도 들어 있지만 `INSTALL PLUGIN` 은 `1721 not dynamically installable`(기동 옵션 `plugin-load-add` 전용; 여기선 안 켰다).
- `mysqlslap --concurrency=10 --iterations=3 --number-of-queries=300`: `--detach=1`(쿼리마다 재접속) 이면 `Connections` 가 300+ 늘고 평균 시간이 유지 접속보다 길다. 접속 비용 = TCP + 인증(caching_sha2) + 스레드.

### 임시 테이블
- 내부 임시 테이블(`EXPLAIN` 의 `Aggregate using temporary table`, `Created_tmp_tables`) 은 `internal_tmp_mem_storage_engine = TempTable` 메모리(전역 `temptable_max_ram` 1GB, `memory/temptable/physical_ram`) 에서 시작해 세션 `tmp_table_size`(16MB) 를 넘으면 `Created_tmp_disk_tables` 로 InnoDB 세션 임시 테이블스페이스에 쓴다. `information_schema.INNODB_SESSION_TEMP_TABLESPACES` 에 `./#innodb_temp/temp_N.ibt`, PURPOSE `INTRINSIC`(옵티마이저용)/`USER`(CREATE TEMPORARY TABLE), 파일은 세션이 끝나야 줄어든다. `count(*)` 만의 GROUP BY 10만 그룹은 메모리, `max(VARCHAR(100))` 을 더하면 16MB 를 넘어 디스크.
- `CREATE TEMPORARY TABLE` 은 세션 전용(다른 세션 1146), 같은 이름의 베이스 테이블을 **가리고**, `information_schema.TABLES` 에 없으며 `INNODB_TEMP_TABLE_INFO` 에 `#sql…` 로 보인다.

### 세션 메모리
- `sort_buffer_size`: 32KB 로 20만 행을 정렬하면 `Sort_merge_passes` 337 + 임시 파일, 8MB 면 1. 최솟값 32768 아래로 주면 조용히 올린다. `join_buffer_size`: 해시 조인이 128KB 를 넘으면 청크 파일 `Created_tmp_files` 256, 64MB 면 0. 둘 다 **연결마다** 잡히므로 전역으로 크게 두지 않는다.
- `performance_schema.memory_summary_*` / `sys.memory_global_by_current_bytes`(1위 `memory/innodb/buf_buf_pool`), `sys.memory_by_thread_by_current_bytes` 로 스레드별 현재 할당.

## 헷갈렸던 점 / 함정
- 워밍업을 1초 안에 몰아서 하면 페이지가 전부 old 라 풀스캔에 밀려난다. 테스트는 1.2초 간격으로 읽는다.
- `INSERT … SELECT` 로 큰 테이블을 만드는 동안도 버퍼 풀을 다 채운다(쓰기도 풀을 거친다).
- `innodb_adaptive_hash_index`, `system_time_zone` 처럼 GLOBAL 전용 변수는 `@@global.` 로 읽는다.
- 세션 임시 테이블스페이스 파일은 한 번 커지면 세션이 살아 있는 동안 줄지 않는다.

## 오해 → 실제
- 오해: AHI 는 기본 ON 이다. → 실제: 26.10(8.4+) 기본 OFF, `adaptive_hash_searches` 0 (`test_adaptive_hash_index_is_off_by_default`).
- 오해: 테이블을 3번 읽으면 young 이 된다. → 실제: 1초 안의 재접근은 승격이 아니다. 간격을 둬야 young (`test_full_scan_of_a_huge_table_does_not_evict_young_pages`).
- 오해: 청크 배수가 아닌 버퍼 풀 크기는 오류다. → 실제: 경고 뒤 올림(300MB → 384MB) (`test_buffer_pool_resize_online_in_chunks`).
- 오해: `thread_pool` 은 커뮤니티에 .so 조차 없다. → 실제: 파일은 있고 동적 설치만 막는다(1721) (`test_one_thread_per_connection_and_thread_cache`).
- 오해: 10만 그룹 GROUP BY 는 16MB 안에 든다. → 실제: `max(VARCHAR(100))` 열이 붙으면 디스크 임시 테이블 (`test_internal_temp_tables_spill_from_temptable_to_innodb`).

## 대응 테스트
- [tests/test_09_memory.py](../tests/test_09_memory.py)

## 참고
- 버퍼 풀/LRU: https://dev.mysql.com/doc/refman/26.10/en/innodb-buffer-pool.html , 리사이즈: https://dev.mysql.com/doc/refman/26.10/en/innodb-buffer-pool-resize.html , 덤프/로드: https://dev.mysql.com/doc/refman/26.10/en/innodb-preload-buffer-pool.html
- `INNODB_BUFFER_PAGE`/`INNODB_BUFFER_POOL_STATS`: https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-buffer-page-table.html , https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-buffer-pool-stats-table.html
- change buffer: https://dev.mysql.com/doc/refman/26.10/en/innodb-change-buffer.html , AHI: https://dev.mysql.com/doc/refman/26.10/en/innodb-adaptive-hash.html , flush: https://dev.mysql.com/doc/refman/26.10/en/innodb-buffer-pool-flushing.html
- 스레드/연결: https://dev.mysql.com/doc/refman/26.10/en/connection-interfaces.html , 백그라운드 스레드: https://dev.mysql.com/doc/refman/26.10/en/innodb-performance-multiple_io_threads.html , mysqlslap: https://dev.mysql.com/doc/refman/26.10/en/mysqlslap.html
- 내부 임시 테이블: https://dev.mysql.com/doc/refman/26.10/en/internal-temporary-tables.html , 세션 임시 테이블스페이스: https://dev.mysql.com/doc/refman/26.10/en/innodb-temporary-tablespace.html
- 메모리 계측: https://dev.mysql.com/doc/refman/26.10/en/memory-summary-tables.html , `sys.memory_global_by_current_bytes`: https://dev.mysql.com/doc/refman/26.10/en/sys-memory-global-by-current-bytes.html
