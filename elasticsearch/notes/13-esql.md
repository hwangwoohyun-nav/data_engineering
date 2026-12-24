# 13. ES|QL

**한 줄 요약**: ES|QL 은 `FROM 인덱스 | WHERE | STATS ... BY | SORT | LIMIT` 로 이어지는 **파이프 질의 언어** 다. 쿼리 DSL + 집계가 JSON 트리라면 ES|QL 은 한 줄의 데이터 변환 파이프라인이고, 응답도 hits 가 아니라 **열(columns) + 행(values) 표** 다. 탐색/분석(로그 조사, 집계 보고서)에는 ES|QL, 서비스 검색(relevance, 페이지네이션, 하이라이트)에는 쿼리 DSL.

## 핵심 개념

- **호출**: `es.esql.query(query="...")` → `{"columns": [{"name", "type"}], "values": [[...], ...]}`. `format="csv"`(텍스트 본문), `columnar=True`(열 단위) 도 된다. 클라이언트가 아직 preview 경고를 낸다.
- **명령**: `FROM a,b METADATA _index` / `WHERE`(`AND/OR/NOT`, `IN`, `LIKE "c*"`, 비교) / `EVAL`(새 열, `CASE`, `DATE_TRUNC`) / `STATS 집계 BY 키들`(`COUNT/AVG/MAX/SUM/PERCENTILE/COUNT_DISTINCT`) / `SORT`(null 은 마지막) / `LIMIT` / `KEEP`/`DROP`/`RENAME` / `LOOKUP JOIN`.
- **LIMIT 의 두 얼굴**: `FROM` 뒤에 `LIMIT` 이 없으면 **1000 행** 까지만 돌려준다. 명시하면 그 수까지, 단 `esql.query.result_truncation_max_size`(기본 10000) 에서 **오류 없이 잘린다**. `STATS` 는 LIMIT 과 무관하게 전수를 본다. 즉 "행을 다 꺼내는 도구" 가 아니라 "집계해서 작게 만드는 도구".
- **파라미터**: `?p` 자리표시자 + `params=[{"p": 2000}, {"c": "c1"}]`. 사용자 입력을 문자열로 끼워 넣지 않는다.
- **전문 검색**: `WHERE note : "apple"` 또는 `MATCH(note, "Apple")` 은 분석기를 거친 match. text 필드의 `==` 는 원문 전체 비교라 `"apple"` 은 0건, `"red apple"` 만 맞는다 (오류는 아님).
- **LOOKUP JOIN**: `index.mode: lookup` 으로 만든 인덱스(샤드 1 강제)만 오른쪽에 올 수 있다. 일반 인덱스를 쓰면 400. 왼쪽 조인이라 매칭 없는 행은 null. 차원 테이블(코드 → 라벨) 붙이기에 쓴다.
- **여러 인덱스**: `FROM a,b` 는 열을 합집합으로 만들고 없는 열은 null. 같은 이름에 타입이 다르면 `unsupported` 열이 된다.
- 집계 결과는 쿼리 DSL 의 aggregation 과 같다 (`AVG` 정확, `PERCENTILE` 근사). 샤드 근사(07장) 도 같은 엔진이라 `STATS ... BY` 의 상위 N 은 정렬 뒤 LIMIT 으로 잘라야 하며 terms 집계처럼 `size` 로 자르지 않는다.

## 실습 순서

1. `FROM` 만 → 1000행, `LIMIT 2000`, `LIMIT 20000` 도 오류 없음, 12,000 문서에서 10,000 에서 잘림, `STATS COUNT(*)` 는 전수.
2. WHERE/EVAL(CASE, DATE_TRUNC)/STATS BY 두 키/SORT/LIMIT/RENAME/DROP/KEEP/LIKE/IN.
3. `STATS AVG/PERCENTILE/COUNT_DISTINCT BY cat` 을 terms+avg+percentiles 집계와 대조.
4. `?p` 파라미터, `:` 와 `MATCH`, text 의 `==`.
5. lookup 인덱스로 `LOOKUP JOIN`, 일반 인덱스는 400.
6. `FROM a,b METADATA _index`, csv, columnar.

## 헷갈렸던 점 / 함정

- LIMIT 없는 쿼리는 서버가 `ElasticsearchWarning: No limit defined, adding default limit of [1000]` 경고 헤더를 보낸다 (pytest 가 warning 으로 보여 준다).
- ES|QL 응답엔 `_id`/`_score` 가 없다. 필요하면 `METADATA _id, _score`.
- `STATS` 없이 `SORT` 만 하면 각 샤드가 LIMIT 만큼 정렬해 올리므로 큰 LIMIT 은 비싸다.
- 문자열 리터럴은 큰따옴표, 식별자(필드명)에 특수문자가 있으면 백틱.
- `LOOKUP JOIN` 의 lookup 인덱스는 작은 차원 테이블용이다 (샤드 1, 모든 노드로 복제).

## 오해 → 실제

- **오해**: `LIMIT 20000` 처럼 상한(10000)을 넘는 LIMIT 은 400 오류다.
  **실제**: 오류 없이 받아들이고 결과를 10000 행에서 조용히 자른다. `test_shape_and_default_limit`, `test_result_truncation_max_size`.
- **오해**: text 필드에 `==` 를 쓰면 ES|QL 이 거부한다. **실제**: 원문 전체 비교로 평가된다 (`"apple"` 0건, `"red apple"` 1250건). `test_params_and_fulltext_operator`.
- **오해**: `SORT label` 은 null 을 먼저 둔다. **실제**: 마지막(`NULLS LAST` 기본). `test_lookup_join_requires_lookup_index_mode`.

## 스스로 답해볼 질문

- ES|QL 은 쿼리 DSL 을 대체하나? → 아니다. 표 형태 분석/탐색에 쓰고, relevance·페이지네이션·하이라이트는 DSL (`test_stats_matches_aggregation`).
- 1000 행만 오는 이유는? → 기본 LIMIT. 10000 이 상한 (`test_shape_and_default_limit`).
- 코드 → 라벨을 붙이려면? → `LOOKUP JOIN` + `index.mode: lookup` (`test_lookup_join_requires_lookup_index_mode`).

## 대응 테스트

- [tests/test_13_esql.py](../tests/test_13_esql.py)

## 참고

- ES|QL 개요: https://www.elastic.co/docs/explore-analyze/query-filter/languages/esql
- 명령 레퍼런스 (FROM/STATS/LOOKUP JOIN 등): https://www.elastic.co/docs/reference/query-languages/esql/esql-commands
- 제한 사항 (결과 1000/10000 행, text 필드 등): https://www.elastic.co/docs/reference/query-languages/esql/limitations
- ES|QL REST API (format, columnar, params): https://www.elastic.co/docs/explore-analyze/query-filter/languages/esql-rest
- 전문 검색 함수/연산자 (MATCH, `:`): https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/search-functions
- lookup 인덱스 모드: https://www.elastic.co/docs/reference/elasticsearch/index-settings/index-modules#index-mode-setting
