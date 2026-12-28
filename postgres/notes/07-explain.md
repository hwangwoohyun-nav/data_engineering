# 07. EXPLAIN 과 플래너/통계

한 줄 요약: 플래너는 **통계(`pg_stats`) × 비용 파라미터** 로 각 계획의 cost 를 계산해 가장 싼 것을 고른다. `EXPLAIN (ANALYZE, BUFFERS)` 로 "추정(rows) vs 실제(actual rows)" 와 "읽은 페이지" 를 비교하는 것이 튜닝의 시작이고, 추정이 크게 틀리면 원인은 보통 통계 부재·상관 열·함수/표현식이다. `work_mem` 은 정렬/해시가 디스크로 넘치는 경계, `pg_stat_statements` 와 auto_explain 은 "어느 쿼리가" 를 찾는 도구.

## 핵심 개념

### EXPLAIN 읽기
- `cost=시작..전체`(단위 `seq_page_cost` = 1 페이지 순차 읽기), `rows`(추정 행), `width`(행 바이트). `ANALYZE` 를 붙이면 `actual rows`, `loops`(그 노드가 실행된 횟수; rows 는 loop 당 평균) 가 붙고, `BUFFERS` 는 `shared hit`(버퍼 캐시) / `read`(OS/디스크) / `temp`(spill) 를 보여 준다. `FORMAT JSON` 이면 `Plan` 트리로 받는다(병렬 스캔은 `Node Type: Seq Scan` + `Parallel Aware: true`).
- 인덱스로 못 거른 조건은 힙에서 `Filter` 로 걸리고 `Rows Removed by Filter` 로 버린 행 수가 보인다. 두 인덱스를 함께 쓰면 `BitmapAnd`.
- **통계가 없는 테이블**(`reltuples = -1`) 은 10 페이지로 가정해 `(int,int)` 면 약 2,260 행으로 추정한다. ANALYZE 뒤 정확해진다(5행). 새로 만든 테이블에 대량 적재 뒤 바로 조인하면 이 추정으로 엉뚱한 계획이 나온다 → `ANALYZE` 를 직접 돌린다.

### 조인 3종
- **Nested Loop**: 외부 행마다 내부를 한 번씩(`loops = 49`). 외부가 작고 내부에 인덱스가 있을 때. 외부 1행(`id = 5`) 이면 이것.
- **Hash Join**: 작은 쪽으로 해시 테이블(`Hash` 노드) 을 만들고 큰 쪽을 흘린다. 외부 49행만 돼도 10행짜리 해시 테이블이 거의 공짜라 이걸 고른다. `work_mem` 을 넘으면 `Batches: 32` 로 쪼개 temp 파일을 오간다.
- **Merge Join**: 양쪽을 조인 키로 정렬(또는 인덱스 순서) 해 병합. `enable_hashjoin = off` 로 보면 나온다. 이미 정렬된 큰 입력끼리.

### 통계 (`pg_stats`)
- 열마다 `n_distinct`(양수 = 개수, 음수 = 행 대비 비율; `-1` = 전부 다름), `null_frac`, `most_common_vals`/`most_common_freqs`(값이 10개면 전부 MCV, 합 ≈ 1), `histogram_bounds`(MCV 밖 값의 분포, `default_statistics_target`(100) + 1 개 경계), `correlation`(물리 순서와의 상관: `id` 1, `rnd` ≈ 0 → 6장의 Index vs Bitmap 선택).
- ANALYZE 는 `300 × target` 행(30,000) 을 표본으로 뽑는다. 열 단위로 `ALTER TABLE ... ALTER col SET STATISTICS 500` 하면 경계가 501개.
- **상관 열의 과소 추정**: `city = 7 AND zip = 70`(zip 은 city 의 함수) 를 독립으로 보고 1% × 1% → 20행 추정(실제 2,000). `CREATE STATISTICS (dependencies, ndistinct, mcv) ON city, zip` + ANALYZE 로 함수 종속(`degree 1.0`) 을 알려 주면 추정이 맞고, `GROUP BY city, zip` 의 그룹 수도 10,000 이 아니라 100 으로 본다.

### work_mem 과 spill
- 정렬이 `work_mem`(4MB) 에 안 들어가면 `Sort Method: external merge Disk: NkB`(temp 파일 병합 정렬), 충분하면 `quicksort Memory`. 해시도 batch 로 쪼갠다. `pg_stat_database.temp_files`/`temp_bytes` 로 전체 spill 을 감시.
- work_mem 을 64kB 로 줄이자 플래너가 `ORDER BY rnd` 를 **정렬 대신 인덱스 순서 읽기(Index Scan)** 로 바꿨다 — 정렬 비용이 커지면 계획 자체가 달라진다. 인덱스 없는 `ORDER BY city, rnd` 라야 Sort 가 보인다.
- work_mem 은 **노드마다, 세션마다** 할당되므로 전역으로 키우면 메모리가 폭발한다. 세션/쿼리 단위 SET 이 안전.

### 병렬 쿼리
- `Gather` 아래의 스캔을 워커가 나눠 읽는다. 19MB(2,470 페이지) 테이블의 `count(*)` 는 **기본값으론 병렬이 아니다**: `parallel_setup_cost`(1000) 때문에 단일 프로세스가 더 싸다고 본다. `parallel_setup_cost = 10` 이면 워커 1, `min_parallel_table_scan_size = 0` 이면 워커 2. `max_parallel_workers_per_gather = 0` 으로 끈다. 추정 1행이면 `Partial/Finalize Aggregate` 없이 Gather 위에 바로 Aggregate.

### plan cache: custom vs generic
- `PREPARE p(int)` 를 5번 실행하면 매번 값에 맞춘 **custom plan**(5), 6번째에 값을 모르는 **generic plan**(`grp = $1`) 을 만들어 평균 custom 비용과 비교해 싸면 그 뒤 계속 generic 을 쓴다. 값에 따라 선택도가 크게 다른 열(MCV 하나가 50%) 이면 generic 이 나쁘다 → `plan_cache_mode = force_custom_plan`. psycopg 의 자동 prepare(0장) 도 이 규칙을 탄다.

### 비용 파라미터
- `seq_page_cost 1`, `random_page_cost 4`(HDD 전제), `cpu_tuple_cost 0.01`, `effective_cache_size`(1GB = 131072 × 8kB, OS 캐시까지 포함한 "읽기가 캐시에서 올 확률" 힌트). `rnd BETWEEN 1 AND 20000`(2%) 은 rpc 4 와 1.1 모두 Bitmap, **1.0(= 순차와 같음) 이어야 Index Scan**. SSD 라면 1.1~1.5 로 내리는 게 관행이지만 계획이 바뀌는 지점은 선택도마다 다르다.

### 관찰 도구
- **auto_explain**(preload 필요): `auto_explain.log_min_duration = 0`(세션 SET 가능), `log_analyze = on` 이면 서버 로그에 `duration:` + `Query Text:` + 실제 실행 계획이 찍힌다. 운영에선 `log_min_duration = 1s` 처럼 느린 것만.
- **pg_stat_statements**(preload + DB 마다 `CREATE EXTENSION`): 상수를 `$n` 으로 정규화해 같은 모양을 `queryid` 로 묶고 `calls`/`mean_exec_time`/`rows`/`shared_blks_*` 를 누적. **리터럴 3회와 바인딩 1회는 텍스트는 같아도 queryid 가 다르다**(Const 와 Param 이 다른 jumble). `compute_query_id = on` 이면 `pg_stat_activity.query_id` 와도 연결.

## 헷갈렸던 점 / 함정
- psycopg 로 `"VACUUM ANALYZE a; VACUUM ANALYZE b"` 를 한 문자열로 보내면 심플 프로토콜의 여러 문장 = 암시적 트랜잭션 블록이라 `VACUUM cannot run inside a transaction block`. 한 문장씩.
- `pg_stat_statements` 뷰/함수는 preload 만으론 없다. 모듈 DB 에서 `CREATE EXTENSION`.
- `EXPLAIN (FORMAT JSON)` 의 `Node Type` 은 텍스트 출력과 다르다(`Parallel Seq Scan` → `Seq Scan` + `Parallel Aware`).
- 작은 테이블을 바꾼 뒤 `ANALYZE` 없이 계획을 보면 autovacuum 의 analyze(5초 naptime) 가 돌기 전/후로 결과가 달라진다.

## 오해 → 실제
- 오해: 외부 49행 × 10행 테이블 조인은 Nested Loop 다. → 실제: Hash Join. 10행 해시 테이블은 거의 공짜. 외부 1행이어야 Nested Loop (`test_join_methods`).
- 오해: 19MB 테이블의 `count(*)` 는 기본 설정에서 병렬 스캔이다. → 실제: `parallel_setup_cost 1000` 때문에 단일. 설정을 내려야 Gather (`test_parallel_query`).
- 오해: `random_page_cost = 1.1` 이면 2% 범위가 Index Scan 으로 바뀐다. → 실제: 1.0 이어야 바뀐다 (`test_cost_parameters_change_plan`).
- 오해: work_mem 을 줄이면 `ORDER BY rnd` 가 external merge 로 보인다. → 실제: 플래너가 정렬 자체를 피해 Index Scan 을 고른다. 인덱스 없는 정렬 키라야 spill 이 보인다 (`test_work_mem_sort_and_hash_spill`).
- 오해: pg_stat_statements 는 바인딩 여부와 무관하게 한 줄로 묶는다. → 실제: 텍스트는 같아도 queryid 가 다른 두 줄 (`test_pg_stat_statements_normalizes_queries`).
- 나머지(통계 없으면 ~2260 행, 종속 열 과소 추정과 CREATE STATISTICS, 6번째 generic plan, Batches 32, auto_explain 로그) 는 예측대로.

## 대응 테스트
- [tests/test_07_explain.py](../tests/test_07_explain.py)

## 참고
- EXPLAIN 사용법: https://www.postgresql.org/docs/19/using-explain.html , 명령: https://www.postgresql.org/docs/19/sql-explain.html
- 플래너 통계(`pg_stats`, 확장 통계): https://www.postgresql.org/docs/19/planner-stats.html , https://www.postgresql.org/docs/19/planner-stats-details.html , CREATE STATISTICS: https://www.postgresql.org/docs/19/sql-createstatistics.html
- 쿼리 플래닝 설정(비용 상수, enable_*, 병렬): https://www.postgresql.org/docs/19/runtime-config-query.html , 병렬 쿼리: https://www.postgresql.org/docs/19/parallel-query.html
- `work_mem`: https://www.postgresql.org/docs/19/runtime-config-resource.html#GUC-WORK-MEM
- PREPARE 와 generic/custom plan: https://www.postgresql.org/docs/19/sql-prepare.html
- auto_explain: https://www.postgresql.org/docs/19/auto-explain.html , pg_stat_statements: https://www.postgresql.org/docs/19/pgstatstatements.html
