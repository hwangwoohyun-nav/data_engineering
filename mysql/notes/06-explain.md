# 06. EXPLAIN 과 옵티마이저

한 줄 요약: MySQL 옵티마이저는 **비용 기반**(`mysql.server_cost`/`engine_cost` 의 상수 × 통계·index dive 로 추정한 행 수) 으로 접근 방식과 조인 순서를 고르고, **플랜 캐시가 없어 문장(prepared 포함) 을 실행할 때마다 다시 최적화**한다. 플랜은 `EXPLAIN`(전통 열 / `FORMAT=TREE` 기본 / `FORMAT=JSON` v2) 으로, 실측은 `EXPLAIN ANALYZE` 로, 결정 과정은 `optimizer_trace` 로 본다. 인덱스 없는 열의 선택도는 10% 같은 상수를 쓰므로 히스토그램이 없으면 조인 추정이 크게 빗나간다.

## 핵심 개념

### EXPLAIN 형식
- `explain_format` 기본이 TREE 다. 전통 열(id/select_type/type/key/rows/filtered/Extra) 은 `EXPLAIN FORMAT=TRADITIONAL`.
- TREE: 실행 iterator 트리 그대로(`-> Nested loop inner join` → `-> Index lookup on o using created (...)`, `-> Single-row index lookup on c using PRIMARY`). 각 노드에 `(cost=… rows=…)`.
- JSON: `explain_json_format_version = 2`(`json_schema_version` "2.1") 는 TREE 와 같은 구조(`query_plan.inputs[].index_access_type`, `join_algorithm`, `estimated_total_cost`), 1 은 옛 `query_block.cost_info.query_cost`. 총비용은 실행 뒤 `SHOW SESSION STATUS LIKE 'Last_query_cost'` 와 같다.
- `EXPLAIN ANALYZE` 는 실제로 실행하고 노드마다 `(actual time=0.11..0.80 rows=548 loops=1)` 을 붙인다. 안쪽 룩업은 `loops=548` 처럼 바깥 행마다 몇 번 돌았는지 보인다. 추정 `rows` 와 실측 `rows` 의 차이가 통계 문제를 드러낸다.
- `EXPLAIN FOR CONNECTION <id>` 는 다른 세션이 **지금 실행 중인** 문장의 플랜을 보여준다(느린 쿼리 현장 진단).

### access type (좋은 순)
`const`(PK/유니크 등가, 최적화 단계에서 읽어 상수로 치환) → `eq_ref`(조인에서 PK/유니크로 1 행) → `ref`(비유니크 등가) → `range`(BETWEEN/부등호/IN) → `index`(인덱스 풀스캔, 커버링일 때 `Using index`) → `ALL`(테이블 풀스캔). 인덱스 없는 열의 등가 조건은 `filtered = 10.0`(기본 선택도).

### 조인
- 기본은 **nested loop**: 바깥 테이블 행마다 안쪽을 인덱스로 탐색. `Handler_read_key` 549 = 바깥 1 + 안쪽 548.
- 조인 열에 인덱스가 없으면 **hash join**: `Extra: Using join buffer (hash join)`, TREE 의 `-> Inner hash join (n.v = (o.amount % 100))` 아래 `-> Hash` 가 작은 쪽(n) 으로 해시 테이블을 만든다(`join_buffer_size` 가 모자라면 디스크로 나눈다). block nested loop 는 없어졌지만 `optimizer_switch` 의 `block_nested_loop=on` 플래그가 hash join 을 켜고 끈다(`hash_join=off` 는 효과 없음, `block_nested_loop=off` 면 조인 버퍼 없는 nested loop).
- 순서/인덱스 힌트: `/*+ JOIN_ORDER(c, o) */` 는 순서를 강제해 `cust ALL + ord ref` 로 바꾸고, `NO_INDEX(cust region)` 은 `ALL`, `INDEX(o cust_id)` 는 기본 `index_merge intersect(cust_id,created)` 대신 그 인덱스 하나만 쓰게 한다. `SET_VAR(sort_buffer_size = 1M)` 은 그 문장에서만 세션 변수를 바꾼다.

### 서브쿼리와 derived
- `WHERE id IN (SELECT cust_id FROM ord WHERE amount = 999)` 는 semi-join **materialization**: 서브쿼리를 중복 제거해 물질화(`MATERIALIZED`, TREE `Materialize with deduplication`) 하고 `<subquery2>` 를 `<auto_distinct_key>` 로 `eq_ref` 조인한다.
- derived table 에 WHERE 만 있으면 바깥 쿼리에 **merge** 되어 한 줄 `SIMPLE` 플랜이 되고, GROUP BY 가 있으면 `PRIMARY` + `DERIVED` 로 물질화한다. `optimizer_switch = 'derived_merge=off'` 로 끌 수 있다.

### 히스토그램
- 인덱스 없는 `status` 열의 `= 'refund'`(실제 1%) 는 `filtered 10.0` 으로 추정되고 조인에도 그대로 전파된다. `ANALYZE TABLE ord UPDATE HISTOGRAM ON status WITH 8 BUCKETS` 뒤엔 `information_schema.COLUMN_STATISTICS` 에 값 2개짜리 `singleton` 히스토그램(샘플링 비율 포함) 이 생기고 `filtered 1.0` 이 된다. `DROP HISTOGRAM` 으로 되돌린다. 히스토그램은 자동 갱신되지 않는다.

### 통계가 없는 새 테이블의 추정
- `STATS_AUTO_RECALC = 0` 으로 만든 테이블에 5000 행을 넣어도 `innodb_table_stats.n_rows` 는 0 이다. 그래도 풀스캔 `rows` 는 5000(엔진이 세어 준다), 상수 등가 `v = 1` 은 **index dive** 로 500 을 정확히 잰다. 그러나 조인의 비상수 `ref`(`g.v = f.v`) 는 통계의 `n_diff` 가 필요해 **5000(전부)** 로 추정하고, `ANALYZE TABLE` 뒤에야 500 이 된다. 빈 테이블의 추정은 0 이 아니라 1.

### 정렬, LIMIT, 임시 테이블
- `ORDER BY amount LIMIT 5` 는 `Using filesort` 지만 `Sort_rows 5`: 상위 5개만 유지하는 priority queue(TREE `limit input to 5 row(s) per chunk`). LIMIT 없이는 `Sort_rows 200000`. 인덱스 순서와 같으면 정렬이 없다.
- 전통 EXPLAIN 의 `Using temporary` 는 근사다: 인덱스 열 GROUP BY + ORDER BY count 는 TREE 로 보면 `Group aggregate`(인덱스 순 집계) + `Sort` 이고 `Created_tmp_tables` 가 0 이다. 인덱스 없는 열 GROUP BY 는 `Aggregate using temporary table` + `Table scan on <temporary>` 로 진짜 임시 테이블(1) 을 만든다.

### optimizer trace 와 비용 모델
- `SET optimizer_trace = 'enabled=on'` 뒤 `information_schema.OPTIMIZER_TRACE`: `join_preparation` → `join_optimization`(`condition_processing`, `ref_optimizer_key_uses`, `rows_estimation`, `considered_execution_plans`, …) → `join_execution`. `rows_estimation.range_analysis` 에 `table_scan {rows, cost}` 와 후보 인덱스별 `range_scan_alternatives`(`index_dives_for_eq_ranges`, `in_memory`), 고른 것은 `chosen_range_access_summary`(cost 192 vs 풀스캔 19944).
- 비용 상수: `mysql.server_cost`(`row_evaluate_cost` 0.1, `key_compare_cost` 0.05, 임시 테이블 생성/행 비용) 와 `mysql.engine_cost`(`io_block_read_cost` 1.0, `memory_block_read_cost` 0.25). `cost_value` 가 NULL 이면 `default_value`. 버퍼 풀에 있는 비율을 보고 메모리/디스크 비용을 섞는다. `eq_range_index_dive_limit` 200(IN 값이 그 이상이면 dive 대신 통계), `optimizer_search_depth` 62.

### 플랜 캐시는 없다
- `PREPARE p FROM 'SELECT * FROM ord WHERE created BETWEEN ? AND ?'` 를 좁은 범위로 EXECUTE 하면 `Handler_read_next`(range), 넓은 범위로 하면 `Handler_read_rnd_next 200001`(풀스캔) 로 **실행마다 다른 플랜**이고 `Last_query_cost` 도 40배 차이다. 커넥터의 `cursor(prepared=True)`(COM_STMT_PREPARE) 도 같다. PostgreSQL 의 generic plan 같은 것이 없으니 파라미터 스니핑 문제도 없다.

## 헷갈렸던 점 / 함정
- `optimizer_switch` 에 `hash_join` 과 `block_nested_loop` 가 둘 다 있지만 hash join 을 끄는 건 `block_nested_loop=off` 다.
- JSON 경로에 하이픈이 든 키는 따옴표로 감싼다: `HISTOGRAM->>'$."histogram-type"'`.
- 전통 EXPLAIN 의 `Using temporary` 와 `Created_tmp_tables` 가 다를 수 있다. 실제 실행 구조는 TREE/ANALYZE 로 본다.
- `count(*) ... BETWEEN` 은 커버링 인덱스 range 라 풀스캔 카운터가 안 오른다. 풀스캔을 보려면 인덱스에 없는 열을 읽게 한다.

## 오해 → 실제
- 오해: 8.0 에선 `optimizer_switch` 에서 `block_nested_loop` 가 사라졌다. → 실제: 플래그는 남아 있고 그게 hash join 을 제어한다. `hash_join=off` 는 아무 효과가 없었다 (`test_nested_loop_vs_hash_join`).
- 오해: `created = … AND cust_id = 7` 은 더 선택적인 `cust_id` 인덱스 하나를 쓴다. → 실제: 두 인덱스의 `index_merge intersect` 를 골랐다. `INDEX(o cust_id)` 힌트를 주면 하나만 (`test_hints_change_join_order_index_and_session_vars`).
- 오해: `GROUP BY region ORDER BY count(*)` 는 `Using temporary` 대로 임시 테이블을 만든다. → 실제: 인덱스 순 `Group aggregate` + `Sort` 로 `Created_tmp_tables` 0 (`test_sort_limit_and_temporary`).
- 오해: 통계가 없으면 모든 추정이 엉망이다. → 실제: 풀스캔 행 수와 상수 등가(index dive) 는 정확하고, 조인의 비상수 ref 만 "전부(5000)" 로 추정된다 (`test_estimates_on_a_fresh_table_without_statistics`).

## 대응 테스트
- [tests/test_06_explain.py](../tests/test_06_explain.py)

## 참고
- EXPLAIN 출력 형식/열: https://dev.mysql.com/doc/refman/26.10/en/explain-output.html , `EXPLAIN ANALYZE`/TREE: https://dev.mysql.com/doc/refman/26.10/en/explain.html#explain-analyze , JSON v2: https://dev.mysql.com/doc/refman/26.10/en/explain.html#explain-json-format
- `EXPLAIN FOR CONNECTION`: https://dev.mysql.com/doc/refman/26.10/en/explain-for-connection.html
- hash join: https://dev.mysql.com/doc/refman/26.10/en/hash-joins.html , nested loop: https://dev.mysql.com/doc/refman/26.10/en/nested-loop-joins.html
- 옵티마이저 힌트(JOIN_ORDER/INDEX/SET_VAR): https://dev.mysql.com/doc/refman/26.10/en/optimizer-hints.html , `optimizer_switch`: https://dev.mysql.com/doc/refman/26.10/en/switchable-optimizations.html
- semi-join/materialization: https://dev.mysql.com/doc/refman/26.10/en/semijoins.html , derived merge: https://dev.mysql.com/doc/refman/26.10/en/derived-table-optimization.html
- 히스토그램: https://dev.mysql.com/doc/refman/26.10/en/optimizer-statistics.html
- optimizer trace: https://dev.mysql.com/doc/refman/26.10/en/optimizer-trace.html , 비용 모델: https://dev.mysql.com/doc/refman/26.10/en/cost-model.html
- 범위 최적화와 index dive: https://dev.mysql.com/doc/refman/26.10/en/range-optimization.html , ORDER BY/LIMIT: https://dev.mysql.com/doc/refman/26.10/en/limit-optimization.html
