# 05. 페더레이션과 pushdown

**한 줄 요약**: PostgreSQL 커넥터는 가능한 연산을 **원본 DB 의 SQL 로 바꿔 내려보낸다(pushdown)**. 내려간 것은 PostgreSQL 이 처리해 결과만 오고, 못 내린 것은 행을 전부 가져와 Trino 가 처리한다. 무엇이 내려갔는지는 `EXPLAIN`(`ScanFilter`/`InnerJoin` 노드 유무, `TableScan[... Query[...]]`)과 **커넥터에서 들어온 행 수**(`cursor.stats["processedRows"]`)로 안다.

## 핵심 개념
- **읽고 쓰기**: `CREATE TABLE postgres.s.t AS SELECT ... FROM tpch...` 로 다른 카탈로그 데이터를 PostgreSQL 에 쓴다(JDBC INSERT). INSERT, 조건이 통째로 내려가는 DELETE/UPDATE 도 된다. 타입은 양쪽으로 매핑된다: Trino `double` → PostgreSQL `double precision`, `varchar(25)` → `character varying` (`test_write_through_trino_and_read_with_psycopg`).
- **타입 매핑과 미지원 타입**: `jsonb`→`json`, `uuid`→`uuid`, `point`→`Geometry`(ST_AsText 로 읽음). `text[]` 배열은 기본(`postgresql.array-mapping=DISABLED`)에선 열이 **숨겨진다**(`unsupported-type-handling=IGNORE`). 커넥터가 못 다루는 건 `TABLE(postgres.system.query(query => '...'))` 테이블 함수로 PostgreSQL SQL 을 그대로 보낸다 (`test_unsupported_types_are_hidden_and_others_mapped`).
- **predicate pushdown 은 타입에 달렸다**: 숫자 범위 `custkey < 10` 은 내려가 9행만 온다. varchar 는 `=`, `LIKE` 는 내려가지만 **범위 비교(`name < '...'`)는 안 내려간다**(PostgreSQL 의 collation 정렬이 Trino 와 다를 수 있어서). 함수(`length(name) > 100`)는 Trino 가 계산한다. 안 내려간 조건은 계획에 `ScanFilter` 로 남는다 (`test_predicate_pushdown_depends_on_type`).
- **aggregation pushdown**: `GROUP BY nationkey`(bigint) 의 `count(*)`, `sum(acctbal)` 은 통째로 내려가 25행만 오고 계획의 `TableScan` 이 `Query[SELECT "nationkey", count(*) ... GROUP BY "nationkey"]` 로 바뀐다. 그러나 **varchar 로 GROUP BY** 하거나 varchar 의 `min/max` 가 있으면 안 내려가 1,500행을 다 가져온다(역시 collation). `count(DISTINCT)` 는 내려가고, PostgreSQL 에 없는 `approx_distinct` 는 못 내린다. `postgres.aggregation_pushdown_enabled=false` 세션 속성으로 끌 수 있다 (`test_aggregation_limit_and_topn_pushdown`).
- **LIMIT / TopN**: `LIMIT 7` 은 7행, `ORDER BY acctbal DESC LIMIT 3` 도 3행만 온다 (`topn_pushdown_enabled`). TopN 은 varchar 정렬도 내려간다.
- **join pushdown 은 같은 카탈로그 안에서만**: 기본 `join_pushdown_strategy=AUTOMATIC` 은 통계로 이득을 판단하는데 통계가 없어 Trino 가 양쪽을 읽어 조인했다(`InnerJoin` 노드, 34행 이상 읽음). `EAGER` 로 바꾸면 조인까지 PostgreSQL 이 하고 9행만 온다. tpch × postgres 처럼 카탈로그를 넘는 조인은 당연히 각자 읽어 Trino 가 조인한다 (`test_join_pushdown_within_one_catalog_only`).

## 헷갈렸던 점 / 함정
- "pushdown 됐나" 는 `EXPLAIN` 만으로는 헷갈린다. `processedRows`(= 커넥터가 Trino 로 넘긴 행 수)를 결과 행 수와 비교하는 게 가장 확실하다.
- varchar 가 얽히면 pushdown 이 조용히 빠진다(오류가 아니라 느려질 뿐). 큰 테이블을 문자열 열로 GROUP BY / 범위 필터하면 전체를 끌어온다. `postgresql.experimental.enable-string-pushdown-with-collate` 같은 옵션이 있지만 정렬 의미가 달라질 수 있다.
- 조인 pushdown 은 `AUTOMATIC` 이 기본이라 통계가 없으면 안 된다. PostgreSQL 쪽 `ANALYZE` 로 `pg_stats` 를 만들면 Trino 가 그걸 읽는다 (09장).
- Trino 는 PostgreSQL 트랜잭션을 쓰지 않는다. INSERT 는 자동 커밋이고 다중 문장 트랜잭션은 04장처럼 안 된다.

## 오해 → 실제
- **오해**: varchar 의 `LIKE 'A%'` 는 collation 때문에 안 내려간다.
  **실제**: `LIKE` 와 `=` 는 내려간다. 안 내려가는 건 **범위 비교**(`<`, `>`, BETWEEN)와 varchar 로 GROUP BY/min/max 다. (`test_predicate_pushdown_depends_on_type`, `test_aggregation_limit_and_topn_pushdown`)
- **오해**: `GROUP BY mktsegment` + `count(*)` 는 집계 pushdown 된다.
  **실제**: 그룹 키가 varchar 라 안 된다. 그룹 키를 bigint 로 바꾸면 된다. (`test_aggregation_limit_and_topn_pushdown`)
- **오해**: `point` 는 미지원 타입이라 숨겨지고 `text[]` 는 `array(varchar)` 로 보인다.
  **실제**: 반대다. `point` 는 `Geometry` 로 보이고 배열은 숨겨진다(배열 매핑은 기본 꺼짐). (`test_unsupported_types_are_hidden_and_others_mapped`)
- **예측 (맞음)**: 숫자 범위/LIMIT/TopN 은 내려간다, 조인은 AUTOMATIC 에선 안 내려가고 EAGER 면 내려간다, 카탈로그를 넘는 조인은 Trino 가 한다.

## 대응 테스트
- [tests/test_05_federation.py](../tests/test_05_federation.py)

## 참고
- PostgreSQL 커넥터(타입 매핑, pushdown 목록, query 테이블 함수): https://trino.io/docs/current/connector/postgresql.html
- pushdown 개념: https://trino.io/docs/current/optimizer/pushdown.html
- JDBC 커넥터 공통 속성(join pushdown 전략 등): https://trino.io/docs/current/connector/postgresql.html#join-pushdown
