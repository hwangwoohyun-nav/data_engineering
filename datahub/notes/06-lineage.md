# 06. 계보(lineage): 테이블·열 수준, DataJob, SQL 파싱, 영향 분석

**한 줄 요약**: 계보는 **하류 엔터티의 aspect 하나**에 들어간다. dataset 이면 `upstreamLineage`(`upstreams[]` 테이블 수준 + `fineGrainedLineages[]` 열 수준, schemaField urn), 작업이면 dataJob 의 `dataJobInputOutput`(`inputDatasetEdges`/`outputDatasetEdges`). GMS 는 이걸 그래프 인덱스의 `DownstreamOf` 엣지로 풀어 `searchAcrossLineage`(GraphQL) / `client.lineage.get_lineage`(SDK) / `datahub lineage`(CLI) 가 N 홉·경로·열 수준 영향 분석을 한다. SDK 의 `add_dataset_transform_lineage`/`infer_lineage_from_sql` 은 열 계보와 `query` 엔터티까지 만들고, SQL 파서는 GMS 의 스키마를 읽어 열 계보를 추론한다. **`searchAcrossLineage` 는 하루 동안 캐시되므로** 계보를 바꾼 뒤엔 `searchFlags: {skipCache: true}`.

## 핵심 개념

- **aspect**: `UpstreamLineageClass(upstreams=[UpstreamClass(dataset, type=TRANSFORMED|COPY|VIEW, query=)], fineGrainedLineages=[FineGrainedLineageClass(upstreamType=FIELD_SET, upstreams=[schemaField urn], downstreamType=FIELD, downstreams=[schemaField urn], transformOperation, query, confidenceScore)])`. schemaField urn 은 `urn:li:schemaField:(<dataset urn>,<fieldPath>)`. 전체 교체는 MCP UPSERT, 덧붙이기/빼기는 `DatasetPatchBuilder(urn).add_upstream_lineage()/remove_upstream_lineage()`(02장 PATCH).
- **그래프 인덱스**: `graph_service_v1` 에 `DownstreamOf` 엣지가 (하류 → 상류) 방향으로 들어가고 열 계보는 `dataset → schemaField` 엣지. 검색 인덱스와 따로 갱신된다(05장).
- **조회**:
  | 방법 | 특징 |
  |---|---|
  | GraphQL `searchAcrossLineage(input: {urn, direction: UPSTREAM/DOWNSTREAM, query, orFilters, searchFlags})` | 모든 홉을 한 번에. `degree`(홉 수) 와 `paths`(경로) 를 돌려준다. `orFilters` 로 `degree` 필터. **캐시됨** |
  | GraphQL `dataset(urn) { lineage(input: {direction}) }` | 1홉 |
  | SDK `client.lineage.get_lineage(source_urn, direction, max_hops, source_column)` | `LineageResult(urn, type, hops, direction, paths)`. schemaField urn 을 주면 열 수준 (`raw.amount → stg.amount → mart.total`). scroll 기반이라 캐시 없음 |
  | CLI `datahub lineage --urn … --direction upstream --hops 3 [--column c]` | 표 출력 (Hop/Type/Platform/Name/URN) |
- **SDK 쓰기 헬퍼** (`client.lineage`):
  - `add_lineage(upstream, downstream, column_lineage=, transformation_text=)`: 타입에 따라 아래로 분기.
  - `add_dataset_copy_lineage(upstream, downstream, column_lineage="auto_fuzzy"|"auto_strict"|{...})`: type COPY, 두 쪽 `schemaMetadata` 를 읽어 **이름이 같은 열끼리** 열 계보를 자동 생성.
  - `add_dataset_transform_lineage(upstream, downstream, column_lineage={"하류열": ["상류열"]}, transformation_text=SQL)`: type TRANSFORMED, `transformation_text` 를 주면 **`query` 엔터티**(`queryProperties.statement`, `querySubjects` = 관련 dataset·schemaField) 를 만들고 upstream/열 계보의 `query` 에 그 urn 을 단다.
  - `add_datajob_lineage(datajob, upstreams, downstreams)`: `dataJobInputOutput.inputDatasetEdges/outputDatasetEdges` (옛 `inputDatasets` 는 비어 있다). 그래프에선 dataset → **dataJob(1홉)** → dataset(2홉) 로 작업이 한 홉을 차지한다 (UI 는 작업 노드를 접어 보여 준다).
  - `infer_lineage_from_sql(query_text, platform, env, default_db)`: 파서 결과를 바로 쓴다 (반환 None).
- **SQL 파서** `datahub.sql_parsing.sqlglot_lineage.create_lineage_sql_parsed_result(query, default_db, platform, platform_instance, env, graph)`: `in_tables/out_tables`(urn), `column_lineage[]`(`downstream.column`, `upstreams[].column`, `logic.is_direct_copy/column_logic`), `query_type`, `debug_info.error/confidence`. `graph` 를 주면 GMS 의 `schemaMetadata` 로 `SELECT *`/열 추론. `platform` 은 sqlglot dialect 여야 한다 (`learn` 같은 가짜 플랫폼은 `Unknown dialect`). 04장 mysql 소스의 뷰 계보가 이걸 쓴다.

## 헷갈렸던 점 / 함정

- **lineage 검색 캐시**: `featureFlags.lineageSearchCacheEnabled=true`, `cache.search.lineage.ttlSeconds=86400`. `searchAcrossLineage` 를 한 번 호출하면 (urn, 방향, 질의) 결과가 하루 캐시되고 그 뒤 계보를 바꿔도 옛 결과가 온다. `searchFlags: {skipCache: true}` 또는 SDK `get_lineage`(scroll 기반) 로 본다. 테스트에서만 재현되고 스크립트에선 안 돼서 한참 헤맸다(앞 테스트가 캐시를 채워 둔 것).
- `infer_lineage_from_sql`/transform 헬퍼는 **열 계보를 덮어쓰지 않고 query 별로 덧붙인다**. 같은 하류 열에 대한 항목이 query urn 만 다른 채 중복된다. 테이블 수준 `upstreams` 는 dataset 기준으로 합쳐진다.
- `remove_upstream_lineage(urn)` PATCH 는 `upstreams` 항목만 빼고 `fineGrainedLineages` 는 그대로 둔다. 깨끗이 지우려면 `UpstreamLineageClass(upstreams=[])` 로 통째로 쓴다 (`fineGrainedLineages` 가 None 이 되고 그래프 엣지도 사라진다).
- `searchAcrossLineage` 결과에는 **검색 인덱스에 있는 엔터티만** 나온다. 상대 urn 만 적고 엔터티를 안 만들면 엣지는 있어도 결과가 비어 있다.
- `dataJobInputOutput` 은 `inputDatasets`(deprecated) 가 아니라 `inputDatasetEdges` 에 들어간다. 읽을 때 두 필드를 다 봐야 한다.
- `SchemaFieldClass` 의 `fieldPath` 와 fine-grained 의 schemaField urn 의 경로가 정확히 같아야 열 계보가 UI/`source_column` 조회에 걸린다.

## 오해 → 실제

- **오해**: `searchAcrossLineage` 는 매번 그래프를 다시 읽는다.
  **실제**: 하루 캐시. 계보를 바꾼 뒤 옛 결과가 그대로 온다. `test_lineage_search_cache`.
- **오해**: `infer_lineage_from_sql` 은 파서 결과로 열 계보를 교체한다.
  **실제**: query 별로 덧붙여 `total` 항목이 둘이 된다. `test_sql_parser_infers_table_and_column_lineage`.
- **오해**: `remove_upstream_lineage` 가 그 상류와 관련된 열 계보도 지운다.
  **실제**: 테이블 항목만. `test_remove_lineage`.
- **오해**: `add_datajob_lineage` 는 `inputDatasets` 에 쓴다.
  **실제**: `inputDatasetEdges`. `test_datajob_lineage_goes_through_the_job`.

## 스스로 답해볼 질문

- 3단계 상류까지 한 번에 가져오려면? → `searchAcrossLineage(direction: UPSTREAM)` + `degree` 필터, 또는 `get_lineage(max_hops=3)`. `max_hops > 2` 면 전체 그래프 탐색이 돈다는 경고가 뜬다.
- 열 수준 계보는 어디에? → 하류 dataset 의 `upstreamLineage.fineGrainedLineages`. 별도 엔터티가 아니라 schemaField urn 문자열 참조다.

## 대응 테스트

- [tests/test_06_lineage.py](../tests/test_06_lineage.py)

## 참고

- 계보 기능 가이드: https://docs.datahub.com/docs/features/feature-guides/lineage
- 계보 API 튜토리얼(테이블/열/작업, SDK): https://docs.datahub.com/docs/api/tutorials/lineage
- dataset 엔터티(upstreamLineage/fineGrainedLineages 모델): https://docs.datahub.com/docs/generated/metamodel/entities/dataset
- SQL 파싱: https://docs.datahub.com/docs/lineage/sql_parsing
- GraphQL 쿼리(searchAcrossLineage): https://docs.datahub.com/docs/graphql/queries
- 환경 변수(캐시/기능 플래그): https://docs.datahub.com/docs/deploy/environment-vars
