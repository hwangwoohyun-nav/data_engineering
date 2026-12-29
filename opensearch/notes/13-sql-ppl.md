# 13. SQL 과 PPL 플러그인

**한 줄 요약**: SQL 플러그인은 `SELECT ... GROUP BY ... ORDER BY ... LIMIT` 를 쿼리 DSL(+composite 집계) 로 번역해 실행하고(`_explain` 으로 확인), PPL 은 같은 엔진 위의 파이프 문법(`source=idx | where | stats ... by | sort | head`) 이다. 결과 형식은 둘 다 `schema + datarows` 이고 `fetch_size` 커서로 페이지네이션한다. 3.x 는 Calcite 기반이라 JOIN 도 되지만 조인 결과 집계는 안 되고, text 필드의 `=` 는 term 이라 분석된 필드와 안 맞는 등 "SQL 처럼 보이지만 검색 엔진" 인 지점을 알아야 한다.

## 핵심 개념

- **호출**: `POST /_plugins/_sql {"query": "..."}`(`?format=jdbc|csv|raw`, 기본 jdbc 형식), `POST /_plugins/_ppl {"query": "source=..."}`. 응답 `schema: [{name, alias?, type}]`, `datarows: [[...]]`, `total`, `size`, `status`. 타입명은 OpenSearch 매핑 기준(`keyword`, `double`, `long`; PPL 은 `string`, `bigint` 처럼 SQL 식으로 보여 주기도 한다). 객체 필드는 `meta.a`, 배열은 그대로 배열, 날짜는 `yyyy-MM-dd HH:mm:ss` 문자열과 `DAY_OF_WEEK` 같은 함수.
- **번역**: `_plugins/_sql/_explain` 이 물리 계획(`ProjectOperator → OpenSearchIndexScan`) 과 실제 DSL 요청(`range` 필터 + `composite_buckets` 집계, `size: 0`) 을 보여 준다. 같은 질문을 DSL 집계로 쓰면 결과가 같다. PPL `_explain` 은 Calcite 논리 계획(`LogicalAggregate`, `CalciteLogicalIndexScan`, 기본 `LogicalSystemLimit fetch=10000`).
- **결과 상한**: 기본 `plugins.query.size_limit` 10000 (LIMIT 없이도 그 이상은 안 온다). 더 큰 결과는 `fetch_size` 커서: 첫 응답에 `cursor` 문자열, 다음은 `{"cursor": ...}` 만 보내고, 끝나면 `_plugins/_sql/close`.
- **text 필드**: `WHERE title = 'item 1 fox'` 는 term 쿼리라 분석된 text 필드에선 0건. 전문 검색은 `match(title, 'fox')`, `LIKE '%fox%'`(wildcard) 같은 함수. keyword 필드는 `=` 가 맞다.
- **JOIN**: 3.x(Calcite) 에서 `JOIN ... ON a.price = b.price` 가 된다. 조인 결과에 대한 집계는 `JOIN queries do not support aggregations` 400. 객체 하위 필드(`a.meta.a`) 를 조인 키로 쓰면 오류 없이 0건. 서브쿼리 `IN (SELECT k ...)` 는 같은 열 이름이면 ambiguous 오류 → 별칭.
- **PPL**: `source=idx | where price > 100 | stats avg(price) as p, count() as c by cat | sort - p, + cat | head 2`, `eval x = price * 2`, `fields a, b`, `where match(title, 'fox')`, `stats count() by span(ts, 1w)`(주 버킷은 월요일 시작). 로그 탐색/Observability 에서 Splunk SPL 과 비슷하게 쓴다. SQL 과 같은 결과.
- **오류**: 플러그인 응답은 `{"error": {"reason", "details", "type", "code"}, "status"}` 형식인데 opensearch-py 는 이 본문을 `e.info` 가 아니라 `e.error` 문자열에 넣는다(없는 인덱스 404 `INDEX_NOT_FOUND`, 없는 열/문법 400).
- 어떤 때 쓰나: 집계/탐색을 SQL 로 빨리 보고 싶을 때, BI 도구(JDBC/ODBC 드라이버) 연결, Dashboards 의 Query Workbench. 서비스 검색(점수, 하이라이트, 복잡한 bool) 은 여전히 DSL.

## 헷갈렸던 점 / 함정

- `format=csv` 응답의 Content-Type 이 `plain/text`(오타) 라 opensearch-py 가 `SerializationError: Unknown mimetype` 을 낸다. csv 는 `requests` 로 받는다.
- 동점(avg 같은 두 그룹) 정렬은 SQL/PPL/DSL 사이에 순서가 다를 수 있다. 비교할 땐 보조 정렬 키를 둔다.
- `_plugins/_query/settings` 는 PUT 전용. 현재 값은 `cluster.get_settings(include_defaults=True)["defaults"]["plugins"]["query"]`.

## 오해 → 실제

- **오해**: OpenSearch SQL 은 JOIN 을 지원하지 않을 것이다.
  **실제**: 3.x 에선 top-level 필드 조인이 되고, 객체 하위 필드 조인은 0건, 조인 뒤 집계는 400. `test_sql_explain_shows_dsl_translation`.
- **오해**: SQL `count(*)` 의 타입은 `bigint` 로 보고될 것이다 (PPL 처럼).
  **실제**: SQL 은 `long`. `test_sql_select_group_order_limit`.
- **오해**: 플러그인 오류 본문은 `e.info["error"]` 로 읽을 수 있을 것이다.
  **실제**: `e.info` 는 None, 본문 JSON 문자열이 `e.error` 에 있다. `test_error_formats`.

## 스스로 답해볼 질문

- SQL 플러그인은 쿼리 DSL 을 대체하나? → 아니다. DSL 로 번역되는 부분집합(집계/필터/정렬) 이고 relevance·하이라이트·kNN 은 DSL (`test_sql_explain_shows_dsl_translation`).
- text 필드를 SQL `=` 로 찾으면? → 0건. `match()` 를 쓴다 (`test_sql_text_field_semantics`).

## 대응 테스트

- [tests/test_13_sql_ppl.py](../tests/test_13_sql_ppl.py)

## 참고

- SQL/PPL 개요: https://docs.opensearch.org/latest/search-plugins/sql/index/
- SQL 기본/복잡 쿼리(JOIN, 서브쿼리): https://docs.opensearch.org/latest/search-plugins/sql/sql/basic/ , https://docs.opensearch.org/latest/search-plugins/sql/sql/complex/
- 제한 사항: https://docs.opensearch.org/latest/search-plugins/sql/limitation/
- 응답 형식/커서: https://docs.opensearch.org/latest/search-plugins/sql/response-formats/ , https://docs.opensearch.org/latest/search-plugins/sql/sql-ppl-api/
- PPL 문법: https://docs.opensearch.org/latest/search-plugins/sql/ppl/index/
- 설정(size_limit 등): https://docs.opensearch.org/latest/search-plugins/sql/settings/
