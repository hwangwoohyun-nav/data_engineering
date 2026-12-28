# 10. 메모리와 I/O

한 줄 요약: 모든 페이지는 `shared_buffers`(128MB = 16,384 버퍼) 를 거쳐 읽고 쓴다. 버퍼는 clock sweep(usagecount 0~5) 으로 교체되고, 큰 테이블의 Seq Scan 은 256kB ring buffer 를 돌려 써서 캐시를 안 더럽힌다. 더티 페이지는 체크포인터/bgwriter/백엔드가 쓰고, 정렬·해시는 `work_mem`, 인덱스 빌드는 `maintenance_work_mem` 을 넘으면 temp 파일로 간다. PG18+ 는 I/O 워커 프로세스(AIO) 가 여러 페이지를 한 번에 읽는다. 연결은 프로세스 fork 라 비싸므로 풀을 쓴다.

## 핵심 개념

### shared_buffers 와 pg_buffercache
- `shared_buffers`(postmaster 컨텍스트, 재시작 필요) 는 8kB 버퍼 배열. `pg_buffercache` 확장은 버퍼마다 한 행(`relfilenode`/`reldatabase`/`isdirty`/`usagecount`), `pg_buffercache_summary()`, `pg_buffercache_usage_counts()`, 18+ `pg_buffercache_evict_relation()`(테스트용 강제 퇴출, `buffers_flushed` 는 더티라 먼저 쓴 수).
- **clock sweep**: 새로 읽힌 페이지는 usagecount 1, 읽힐 때마다 +1(최대 5), 교체 포인터가 지나갈 때 −1, 0 이면 퇴출. 작은 테이블(8MB) 은 Seq Scan 한 번에 전부 올라오고 7번 읽으면 모두 5.
- **ring buffer**: shared_buffers 의 1/4 보다 큰 테이블의 Seq Scan 은 256kB ring(`bulkread` 컨텍스트) 을 돌려 쓴다 → 67MB 테이블을 읽어도 버퍼엔 100 페이지 남짓만 남고(AIO 선읽기 여유로 32 보다 큼) `pg_stat_io.reuses` 가 페이지 수만큼 는다. 다른 테이블(small) 은 밀려나지 않는다. COPY/CTAS 는 16MB `bulkwrite` ring, VACUUM 은 `vacuum` ring(`vacuum_buffer_usage_limit` 2MB). `pg_prewarm('t', 'buffer')` 는 ring 없이 전부 올린다.
- **히트율**: `pg_statio_user_tables.heap_blks_hit / (hit + read)`. prewarm 뒤 스캔은 전부 hit, evict 뒤는 전부 read. read 는 "shared_buffers 에 없었다" 는 뜻이고 OS 페이지 캐시에서 왔는지는 PG 가 모른다(더블 버퍼링). `effective_cache_size`(1GB, user 컨텍스트) 는 메모리를 할당하지 않는 **플래너 힌트** 로, Index Scan 의 무작위 읽기 비용에만 반영되고 Bitmap Heap Scan 비용은 안 바뀐다.

### 더티 페이지는 누가 쓰나
- UPDATE 는 버퍼만 더럽히고(`isdirty`) WAL 만 디스크에 쓴다. 데이터 파일 쓰기는 (1) **체크포인터**(`CHECKPOINT`/`checkpoint_timeout`/`max_wal_size`, `pg_stat_checkpointer.num_requested`/`buffers_written`), (2) **bgwriter**(`pg_stat_bgwriter.buffers_clean`, 곧 교체될 더티 버퍼를 미리 씀), (3) **백엔드**(더티 버퍼를 퇴출해야 할 때 직접 씀 → `pg_stat_get_backend_io` 의 `writes`; 많으면 shared_buffers/bgwriter 부족 신호). 쓴 뒤에도 버퍼엔 clean 으로 남는다.

### work_mem, temp 파일, maintenance_work_mem
- 정렬/해시가 `work_mem` 을 넘으면 temp 파일(`pg_stat_database.temp_files/temp_bytes`). `temp_file_limit`(superuser) 을 넘으면 `53400 temporary file size exceeds "temp_file_limit"`. `log_temp_files = 0` 이면 서버 로그에 `temporary file: path ... size` 와 쿼리가 찍혀 범인을 찾는다.
- `CREATE INDEX` 는 `maintenance_work_mem` 으로 정렬: 1MB 면 temp 로 넘치고 256MB 면 메모리 안. 단 **병렬 인덱스 빌드**(`max_parallel_maintenance_workers` 2) 는 워커→리더로 공유 temp 파일을 쓰므로 메모리가 충분해도 temp_bytes 가 는다.
- temp 테이블은 shared_buffers 가 아니라 세션 로컬 `temp_buffers`(8MB) 를 쓴다. `pg_buffercache` 에 없고 `pg_stat_io` 의 `object = 'temp relation'` 으로 집계.

### pg_stat_io 와 AIO (PG18+)
- `pg_stat_io` 는 백엔드 종류 × 객체(relation/temp relation/wal) × 컨텍스트(normal/bulkread/bulkwrite/vacuum/init) 별 reads/read_bytes/hits/evictions/reuses/writes/fsyncs. `pg_stat_get_backend_io(pid)` 는 백엔드 하나의 것. **통계는 트랜잭션 끝에 flush 되고 `pg_stat_force_next_flush()` 로 즉시 반영**.
- `io_method = worker`(기본): `io worker` 백엔드(`io_min_workers` 2 ~ `io_max_workers` 8, 19 는 자동 조절) 가 읽기를 대신하고 `pg_aios` 에 진행 중인 핸들이 보인다. read stream 이 `io_combine_limit`(16 페이지 = 128kB) 까지 합쳐 한 I/O 당 평균 8 페이지 이상 읽는다 (`reads` 는 I/O 횟수, `read_bytes` 가 바이트). 워커가 한 I/O 는 요청한 백엔드에 집계된다.

### 연결 비용
- 연결마다 postmaster 가 **프로세스를 fork** 한다(`pg_backend_pid` 가 매번 다름). 10번 새로 접속하는 것보다 `psycopg_pool.ConnectionPool(min_size=2)` 로 백엔드 2개를 돌려 쓰는 게 3배 이상 빠르다. 백엔드 하나의 로컬 메모리는 `pg_backend_memory_contexts`(`TopMemoryContext` 아래 트리) 로 보며 수 MB → `max_connections` × 그만큼이 프로세스 메모리 상한의 밑천. 많은 클라이언트는 pgbouncer 같은 풀러 앞에 둔다.

## 헷갈렸던 점 / 함정
- **`SELECT count(*)` 는 힙을 안 읽을 수 있다**: 작은 인덱스가 있으면 Index Only Scan 으로 답해 버퍼/통계 실험이 전부 헛돈다. 힙 열을 쓰는 `sum(length(pad))` 로 스캔한다.
- 큰 테이블은 **병렬 Seq Scan** 이 되어 워커의 I/O 가 `background worker` 로 집계된다. 내 백엔드만 보려면 `max_parallel_workers_per_gather = 0`.
- `pg_stat_get_backend_io` 는 flush 전엔 옛 값이다. `pg_stat_force_next_flush()` 뒤 한 문장 더.
- CTAS 로 만든 65MB 테이블은 bulkwrite ring(16MB) 때문에 2,048 페이지만 버퍼에 남아 있다. "방금 만들었으니 캐시에 있다" 는 가정은 틀리다.

## 오해 → 실제
- 오해: ring buffer 뒤 테이블 페이지는 32개(256kB) 만 남는다. → 실제: 94 페이지. AIO 선읽기 때문에 ring 이 더 크게 잡힌다 (`test_large_table_seqscan_uses_ring_buffer`).
- 오해: `effective_cache_size` 를 줄이면 2% 범위 쿼리의 비용이 바뀐다. → 실제: 기본 플랜(Bitmap) 은 똑같고, Index Scan 으로 강제해야 비용이 오른다 (`test_effective_cache_size_is_only_a_planner_hint`).
- 오해: `maintenance_work_mem = 256MB` 면 인덱스 빌드가 temp 를 안 쓴다. → 실제: 병렬 빌드는 공유 temp 파일을 쓴다. 워커를 0 으로 해야 0 (`test_maintenance_work_mem_affects_index_build_spill`).
- 오해: 오류 메시지는 `exceeds temp_file_limit` 다. → 실제: 따옴표 붙은 `"temp_file_limit"` (`test_temp_file_limit_and_log_temp_files`).
- 나머지(usagecount 1→5, prewarm 전부 적재, 전부 hit/read, 체크포인트가 더티 0 으로, 백엔드 writes, temp_files 증가, temp 테이블은 로컬 버퍼, io worker 2개·combine, 풀이 3배 이상 빠름) 는 예측대로.

## 대응 테스트
- [tests/test_10_memory_io.py](../tests/test_10_memory_io.py)

## 참고
- 리소스 설정(shared_buffers, work_mem, temp_file_limit, AIO io_method/io_workers/io_combine_limit, bgwriter): https://www.postgresql.org/docs/19/runtime-config-resource.html
- pg_buffercache(evict 함수 포함): https://www.postgresql.org/docs/19/pgbuffercache.html , pg_prewarm: https://www.postgresql.org/docs/19/pgprewarm.html
- `pg_stat_io`/`pg_stat_get_backend_io`/`pg_stat_checkpointer`/`pg_stat_bgwriter`/`pg_statio_*`/`pg_stat_force_next_flush`: https://www.postgresql.org/docs/19/monitoring-stats.html
- `pg_aios`: https://www.postgresql.org/docs/19/view-pg-aios.html , `pg_backend_memory_contexts`: https://www.postgresql.org/docs/19/view-pg-backend-memory-contexts.html
- 버퍼 접근 전략(ring buffer) 소스 주석: https://github.com/postgres/postgres/blob/master/src/backend/storage/buffer/README
- psycopg_pool: https://www.psycopg.org/psycopg3/docs/advanced/pool.html
