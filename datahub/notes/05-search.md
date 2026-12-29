# 05. 검색: GraphQL search, 필터/facet, 인덱스 내부

**한 줄 요약**: 검색은 전부 OpenSearch 의 `<entity>index_v2` 인덱스를 GMS 가 질의하는 것이다. `searchAcrossEntities` 의 `query` 는 이름·설명·태그 등을 토큰화해 전문 검색하고(정확 일치가 위로), `orFilters` 는 인덱스 필드(`platform`, `tags`, `owners`, `id`, `name`, `description`…) 에 대한 구조화 필터이며 `facets` 가 집계를 돌려준다. 인덱스 문서의 필드는 aspect 의 `@Searchable` 주석으로 정해지므로 **`name` 필드는 `datasetProperties.name` 이 있어야 채워진다**. 관계(소유자/태그/계보) 는 별도 `graph_service_v1` 인덱스의 엣지 문서다.

## 핵심 개념

- **`searchAcrossEntities(input: {query, types, orFilters, start, count, sortInput, searchFlags})`** → `total`, `searchResults[{entity, matchedFields}]`, `facets[{field, aggregations}]`. 결과 `count` 가 아니라 `total` 이 전체 건수다.
  - `query`: `*` 는 전부. 이름은 `word_delimited` 분석기로 `_`·`.` 기준 토큰화되므로 `learn_05_abc_exact` 로 검색하면 `learn`/`05`/`abc` 가 겹치는 모든 dataset 이 걸리고 정확/접두 일치가 상위로 온다. 구문(`"…"`), 와일드카드(`abc_ex*`), 퍼지(`exct~1`) 가 된다. `tags:<name>` 같은 필드 지정은 **tags 만** 되고 `name:`/`description:` 은 0건 (필터로 한다). 설명 본문의 단어도 검색된다.
  - `orFilters: [{and: [{field, values, condition, negated}]}]` — 바깥 배열은 OR, 안쪽 `and` 는 AND, `values` 는 OR. `condition`: `EQUAL`(기본), `CONTAIN`, `START_WITH`, `GREATER_THAN` 등. `negated: true` 로 제외. 자주 쓰는 필드: `platform`(`urn:li:dataPlatform:x`), `tags`/`glossaryTerms`/`owners`/`domains`/`container`(urn), `id`(urn 의 이름 부분), `name`, `description`, `typeNames`(subtype), `origin`(env), `hasOwners`/`hasTags`/`hasDescription`(bool), `removed`.
  - `facets`: 결과 집합의 `platform`/`tags`/`owners`/`origin`/`_entityType` 별 건수. 결과 없이 집계만 원하면 `aggregateAcrossEntities(input: {query, types, facets: [...], orFilters})`.
  - `sortInput: {sortCriterion: {field, sortOrder}}`, 깊은 페이지는 `scrollAcrossEntities(input: {scrollId, keepAlive, count})` → `nextScrollId` 가 null 이면 끝. 응답의 `count` 는 요청 크기의 메아리고 실제 건수는 `searchResults` 길이.
- **autoComplete(input: {type, query, limit})**: `name.ngram`(`search_as_you_type`) 필드로 접두 추천. `suggestions`(문자열) 와 `entities`.
- **browseV2(input: {type, path, orFilters})**: `browsePathsV2` 기준 폴더 트리. 루트는 플랫폼/컨테이너 그룹이고 컨테이너 없는 dataset 은 `Default` 가상 폴더(`entity: null`). 잎(dataset) 은 browse 결과에 안 나오고, UI 는 그 경로를 `browsePathV2` 필터로 검색해서 보여 준다 (`␟` 구분자: `␟Default`, `␟<container urn>␟<container urn>`).
- **인덱스 문서**: `datasetindex_v2` 의 `_source` 는 `urn, id, name, description, platform, origin, tags, hasTags, owners, hasOwners, ownerTypes, browsePathV2, customProperties, removed, runId, *AttributionActors…`. 매핑은 대부분 `keyword` + 서브필드 `delimited`(text, `word_delimited`)/`keyword`/`ngram`(search_as_you_type), 태그·소유자 urn 은 `urn_component` 분석기. 어떤 aspect 필드가 어느 인덱스 필드가 되는지는 PDL 의 `@Searchable`(fieldType, boostScore, addToFilters) 가 정한다.
- **그래프 인덱스** `graph_service_v1`: 문서 하나가 엣지 `{source{urn, entityType}, destination{...}, relationshipType, createdOn, via}`. 소유자는 `OwnedBy`, 태그는 `TaggedWith`, 계보는 `DownstreamOf`(06장). aspect 의 `@Relationship` 주석에서 나온다. 읽기: `graph.get_related_entities(urn, [types], direction)`, GraphQL `dataset(urn) { relationships(input: {types, direction}) }`.
- **반영 시점**: 쓰기 → MCL → 인덱스 갱신(02장) 이라 검색/그래프/facet 은 몇 초 뒤. 검색 인덱스와 그래프 인덱스는 따로 갱신되므로 검색에 보여도 엣지는 아직 없을 수 있다 (`test_graph_index_edges` 는 둘 다 기다린다). soft delete 된 엔터티(`removed: true`) 는 기본 검색에서 빠진다 (04장).

## 헷갈렸던 점 / 함정

- `id` 와 `name` 은 다른 필드다. `id` 는 urn 의 이름 부분(항상 있음), `name` 은 `datasetProperties.name`(소스가 안 주면 없음). 이름으로 필터할 땐 `id` 가 안전하다.
- `orFilters` 의 `and` 안에서 같은 필드를 두 번 쓰면 AND 가 되고, 한 필드에 여러 값은 `values` 배열(OR) 로 준다.
- GraphQL 필터의 `field` 는 인덱스 필드 이름이지 GraphQL 필드 이름이 아니다 (`platform` 값은 `urn:li:dataPlatform:learn` 전체 urn).
- `graph_service_v1` 에 `q=source.urn:"…"` 같은 query_string 은 안 먹는다(객체 필드). `term` 쿼리를 POST 한다.
- SDK 의 `search.get_urns(query=…)` (03장) 도 같은 토큰화라 uuid 접두 이름으로 "내 것만" 고르려면 필터(`F.container`, `F.custom_filter("id", "EQUAL", [...])`) 를 쓴다.

## 오해 → 실제

- **오해**: `name:learn_05_x_other` 처럼 필드를 지정한 쿼리 문법이 된다.
  **실제**: 0건. `tags:` 만 된다. 필드 조건은 `orFilters` 로. `test_fielded_query_syntax`.
- **오해**: 전체 이름으로 검색하면 그 dataset(과 접두가 같은 것) 만 나온다.
  **실제**: 토큰이 하나라도 겹치는 4개가 다 나오고 정확 일치가 1등이다. `test_query_tokenizes_name_and_ranks_exact_first`.
- **오해**: `browseV2(path: ["Default"])` 는 그 폴더의 dataset 들을 돌려준다.
  **실제**: 빈 `groups`. 잎은 검색으로 가져온다. `test_browse_groups_only_containers`.
- **오해**: scroll 응답의 `count` 는 그 페이지의 결과 수다.
  **실제**: 요청한 `count` 의 메아리(마지막 페이지도 3). `test_sort_and_scroll`.

## 스스로 답해볼 질문

- 설명에만 있는 단어로 검색되나? → 된다 (`ledger`, `zip`). 설명도 `delimited` 서브필드가 있다.
- 쓰기 뒤 몇 초 만에 검색에 보이나? → MCL 소비 + refresh 3초 안쪽. 테스트는 `wait_indexed`.

## 대응 테스트

- [tests/test_05_search.py](../tests/test_05_search.py)

## 참고

- 검색 기능/문법(UI): https://docs.datahub.com/docs/how/search
- GraphQL 시작: https://docs.datahub.com/docs/api/graphql/getting-started
- GraphQL 쿼리 레퍼런스(searchAcrossEntities/scrollAcrossEntities/aggregateAcrossEntities/browseV2/autoComplete): https://docs.datahub.com/docs/graphql/queries
- 검색 인덱스 모델(@Searchable/@Relationship): https://docs.datahub.com/docs/metadata-modeling/metadata-model#search-and-graph-indexing
- browse paths v2: https://docs.datahub.com/docs/advanced/browse-paths-upgrade
