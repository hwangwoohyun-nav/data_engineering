# 07. 리니지: 뷰/쿼리 로그 파싱, 열 수준, 수동 edge, 파이프라인

**한 줄 요약**: 메타데이터 ingestion 은 리니지를 만들지 않는다. **별도의 lineage 워크플로**(`source.type: postgres-lineage`, `sourceConfig.type: DatabaseLineage`) 가 뷰 정의(`ViewLineage`) 와 쿼리 로그(`pg_stat_statements` 또는 CSV 파일 → `QueryLineage`) 를 SQL 파서(`collate-sqllineage`) 로 분석해 **테이블 edge + 열 수준 리니지 + Query 엔티티**를 만든다. `PUT /lineage` 로 수동 edge(열 리니지, 파이프라인, SQL 포함) 를 넣을 수 있고, `GET /lineage/getLineage` 는 FQN 키 dict 로 노드/edge 를 돌려준다(edge 는 노드보다 한 홉 더 멀리까지).

## 핵심 개념

### 리니지 워크플로
- YAML/dict: `source.type: postgres-lineage`, `sourceConfig.config: {type: DatabaseLineage, queryLogDuration: 1, processViewLineage, processQueryLineage, queryLogFilePath, schemaFilterPattern, overrideViewLineage, enableTempTableLineage, threads ...}`. 실행은 메타데이터와 같은 `MetadataWorkflow.create(cfg).execute()`(= `metadata ingest -c`). 메타데이터 워크플로의 `source.type: postgres` 로 `DatabaseLineage` 를 주면 토폴로지가 안 맞아 실패한다(`has no attribute 'includeTags'`).
- 뷰: `pg_get_viewdef` 의 `CREATE VIEW ... AS SELECT` 를 파싱 → 원천 테이블마다 edge(`source: ViewLineage`, `sqlQuery` 포함) + 열 리니지(`customers.country → v_order_totals.country`, `order_items.quantity/unit_price → total_amount`). 처리된 뷰는 `table.processedLineage = true` (일반 테이블은 false).
- 쿼리 로그: Postgres 는 `pg_stat_statements`(이 레포의 `source` 컨테이너에 preload) 에서 최근 `queryLogDuration` 일의 문장을 읽는다. 리터럴은 `$1` 로 정규화된 문장이 **Query 엔티티**(`GET /queries?entityId=<table>`, `queryUsedIn` 에 관련 테이블 전부) 로 저장되고 INSERT/CREATE AS 는 edge(`QueryLineage`) 가 된다. 파일로 줄 때는 `queryLogFilePath` CSV(`query_text, database_name, schema_name, user_name, start_time, end_time, aborted`).
- 파서 직접: `LineageRunner(sql, dialect="postgres")` 의 `source_tables/target_tables/get_column_lineage()`. 집계 열(`sum(revenue)`) 은 타깃 열 이름이 아니므로 열 리니지에서 빠진다(테이블 edge 는 남는다).
- 같은 워크플로를 다시 돌려도 edge 는 덮어쓰기(멱등). `overrideViewLineage` 가 아니면 수동 edge 를 지우지 않는다.

### 조회 API
- `GET /lineage/getLineage?fqn=&type=table&upstreamDepth=&downstreamDepth=[&column_filter=<열 FQN>]` → `{nodes: {FQN: {entity, paging, nodeDepth}}, upstreamEdges: {"from--->to": {fromEntity, toEntity, source, sqlQuery, columns[{fromColumns, toColumn, function}], pipeline?, createdBy...}}, downstreamEdges}`. **`upstreamDepth=N` 은 노드를 N 홉까지, edge 는 N+1 홉까지** 담는다(`N=0` 은 edge 없음). 그래서 edge 의 끝이 `nodes` 에 없을 수 있다.
- 옛 형식 `GET /lineage/table/name/{fqn}`(SDK `get_lineage_by_name`) 은 `nodes` 배열 + `upstreamEdges[{fromEntity: id, toEntity: id, lineageDetails}]`.
- edge 하나: `GET /lineage/getLineageEdge/{fromId}/{toId}`(방향이 있어 반대는 404). CSV: `GET /lineage/export`(`fromFullyQualifiedName*, toFullyQualifiedName*, columnLineage "from:to", sqlQuery, source`; **pipeline 열은 비어 온다**), 큰 그래프는 `exportAsync`(202 + jobId).
- 검색 인덱스(`table_search_index`) 에도 `upstreamLineage[]`, `lineageSqlQueries`, `processedLineage` 가 들어간다.

### 수동 edge 와 파이프라인
- `PUT /lineage {edge: {fromEntity: {id, type}, toEntity: {id, type}, lineageDetails: {source: Manual, sqlQuery, pipeline: {id, type: pipeline}, columnsLineage: [{fromColumns: [열 FQN], toColumn: 열 FQN, function}]}}}`. source 는 `Manual|ViewLineage|QueryLineage|PipelineLineage|DashboardLineage|DbtLineage|SparkLineage|...`.
- 파이프라인 엔티티(`POST /services/pipelineServices` + `POST /pipelines`) 를 edge 에 달면 파이프라인 쪽 `getLineage?type=pipeline` 에서 양쪽 테이블이 노드로 보인다.
- 삭제: edge 하나 `DELETE /lineage/{fromType}/name/{fromFQN}/{toType}/name/{toFQN}`, 엔티티의 source 종류별 `DELETE /lineage/{entityType}/{id}/type/{source}`. 테이블을 hard delete 하면 edge 도 사라진다.

## 헷갈렸던 점 / 함정
- 없는 열 FQN 을 `columnsLineage` 에 넣어도 **400 이 아니라 200** 이고 열 리니지만 조용히 빈 목록이 된다(edge 는 남는다). 열 FQN 오타는 결과를 보고야 안다.
- `GET /queries` 는 Query 엔티티가 비동기로 들어오므로 워크플로 직후엔 0건일 수 있다 → `wait_for`.
- `pg_stat_statements` 는 ingestion 자체의 쿼리도 쌓으므로 테스트는 `pg_stat_statements_reset()` 뒤 문장을 실행한다. 리니지 워크플로가 보는 범위는 `queryLogDuration`(일) 이다.
- 열 리니지 열 수는 파서가 알아낸 것만: `v_order_totals` 로 가는 `orders` edge 는 4열, `order_items` 는 2열(quantity, unit_price → total_amount), `customers` 는 1열.

## 오해 → 실제
- **오해**: `includeViews: true` 로 메타데이터를 적재하면 뷰 리니지도 같이 생긴다.
  **실제**: `processedLineage: false`, edge 0. 리니지는 `postgres-lineage` 워크플로가 따로 만든다 (`test_metadata_ingestion_has_no_lineage`).
- **오해**: `upstreamDepth=1` 은 바로 위 edge 만 돌려준다.
  **실제**: 노드는 1홉, edge 는 2홉까지 온다. 직접 edge 만 보려면 fqn 이 양 끝에 있는 것만 고른다 (`test_lineage_from_query_log_file`).
- **오해**: 열 리니지에 없는 열을 쓰면 400.
  **실제**: 200 이고 `columnsLineage` 가 비워진다 (`test_manual_lineage_with_pipeline_and_column_lineage`).
- **오해**: `lineage/export` CSV 에 edge 의 pipeline 이 실린다.
  **실제**: `pipelineId/pipelineFullyQualifiedName` 열은 있지만 빈 값 (`test_manual_lineage_with_pipeline_and_column_lineage`).

## 대응 테스트
- [tests/test_07_lineage.py](../tests/test_07_lineage.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/connectors/ingestion/lineage , https://docs.open-metadata.org/latest/connectors/ingestion/workflows/lineage , https://docs.open-metadata.org/latest/connectors/database/postgres/yaml#lineage , https://docs.open-metadata.org/latest/sdk/python/ingestion/lineage
