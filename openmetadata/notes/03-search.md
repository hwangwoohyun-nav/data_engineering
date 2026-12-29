# 03. 검색과 탐색: 검색 인덱스, search API, 반영 지연, reindex

**한 줄 요약**: 서버는 엔티티를 DB 에 쓸 때마다 **엔티티 유형별 Elasticsearch 인덱스**(`table_search_index` 등) 에 비정규화 문서(열 이름·태그·소유자·FQN 조각·facet 용 키워드) 를 즉시 색인하고, `/search/query` 는 그 ES 응답(hits/aggregations) 을 거의 그대로 돌려준다. 진실은 DB 이므로 ES 문서가 사라져도 REST 조회는 멀쩡하고, Search Indexing 앱(서버 내부, 주 1회 cron + 수동 트리거) 이 DB 에서 다시 색인한다.

## 핵심 개념

### 인덱스와 문서
- 인덱스는 엔티티 유형마다 하나: `table_search_index`, `column_search_index`(열 단위), `database_schema_search_index`, `database_service_search_index`, `glossary_term_search_index`, `user_search_index` … (`/search/stats` 가 72 개). reindex 앱이 한 번 돌면 물리 인덱스는 `table_search_index_rebuild_<ts>` 가 되고 `table_search_index` 는 **alias** 다 (hits 의 `_index` 가 물리 이름으로 온다).
- 문서 `_source` 는 엔티티 JSON + 검색 전용 필드: `columnNames`/`columnNamesFuzzy`, `fqnParts`, `tags`/`classificationTags`/`glossaryTags`/`tier`, `owners`/`ownerDisplayName`, `service`/`database`/`databaseSchema` 참조, `deleted`, `descriptionStatus`, `upstreamLineage`, `totalVotes` 등. `_id` = 엔티티 id. `GET /search/get/{index}/doc/{id}` 로 문서 하나를 볼 수 있다.
- **색인은 쓰기 직후** (ingestion 으로 6 테이블을 넣고 바로 검색해도 전부 나온다, 1초 미만). 별도 배치가 아니라 서버의 엔티티 저장 경로가 ES 에 쓴다(`live-indexing-queue`).

### `/search/query`
- `q`: Lucene query string. 테이블 설명(`주문 헤더`), 필드 지정(`description:주문`), 와일드카드(`prod*`), 퍼지(`ordr~`), 열 이름(`sku` → products) 이 된다. **열 description 은 기본 검색 필드가 아니다**(`이메일` → 0건). 열 값으로 정확히 찾으려면 `GET /search/fieldQuery?fieldName=columns.name&fieldValue=email`.
- `index`: 인덱스 이름 또는 묶음 alias. `dataAsset` = 데이터 자산 인덱스들(열 인덱스 포함), `all` = 서비스 인덱스까지. `GET /search/entityTypeCounts?q=&index=all` 이 유형별 건수(`table`, `tableColumn`, `databaseSchema`, `databaseService` …) 를 준다.
- `query_filter`(ES 쿼리 JSON, 검색과 같이 적용) 와 `post_filter`(집계 뒤 적용, UI 의 facet 체크박스), `sort_field`(`name.keyword`)/`sort_order`, `from`/`size`, `track_total_hits`, `search_after`.
- 응답엔 facet 집계가 기본으로 따라온다: `aggregations["sterms#serviceType"]`(키는 소문자 keyword `postgres`), `sterms#tags.tagFQN`, `sterms#tier.tagFQN`, `sterms#ownerDisplayName`, `sterms#database.name.keyword` … `size=0` 으로 집계만 받을 수 있다. (`/search/aggregate` 는 특정 필드 값 제안용이라 일반 facet 엔 빈 buckets 가 온다.)
- `_source` 고르기: `include_source_fields`/`exclude_source_fields` 는 **반복 파라미터**(`?include_source_fields=name&include_source_fields=description`; 쉼표로 이으면 빈 `_source`), `fetch_source=false` 면 `_source` 없이 `highlight`/`matched_queries`/`sort` 만. `highlight` 는 `<span class="text-highlighter">` 로 감싼 조각.

### 변경·삭제 반영
- PATCH 로 설명을 바꾸면 수 초 안에 그 단어로 검색된다.
- **soft delete 는 문서를 지우지 않고 `deleted: true` 로 바꾼다.** `deleted` 파라미터를 주지 않으면 삭제된 것도 결과에 섞여 나오므로 UI 처럼 `deleted=false` 를 명시한다. `deleted=true` 는 삭제된 것만. restore 하면 다시 `false`. hard delete 는 문서가 지워진다.

### ES 유실과 reindex
- ES 문서를 직접 지우면 검색만 안 되고 `GET /tables/{id}` 는 된다 (진실은 DB). 거꾸로 DB 를 지우지 않고 ES 만 복구하면 된다.
- `SearchIndexingApplication`: `appType=internal`(서버 JVM 안, Airflow 불필요), 기본 스케줄 `30 0 * * 0`(일요일), `appConfiguration.entities=["all"]`, batchSize 100. 수동: `POST /apps/trigger/SearchIndexingApplication {"entities": ["table"], "recreateIndex": false}` → `GET /apps/name/SearchIndexingApplication/status?limit=1` 의 `status: success`, `runType: OnDemandJob`, `triggeredBy`, `successContext.stats.jobStats{totalRecords, successRecords, failedRecords}`. 6 테이블은 1초. `recreateIndex: true` 면 인덱스를 새로 만들고 alias 를 바꾼다(재구축 중에도 검색 가능). `runs/latest`, `/search/reindex/failures` 로 실패 확인.
- `GET /search/stats`: `clusterHealth`, `totalIndexes`, `totalDocuments`, 인덱스별 문서 수.

## 헷갈렸던 점 / 함정
- 2.1.2 에는 `/search/suggest` 가 없다(404). 자동완성은 `/search/query` 의 `name`/`displayName` 매칭 + `highlight` 로 한다.
- `/search/aggregate?field=tableType` 는 buckets 가 비어 있다. facet 은 `/search/query` 응답의 `aggregations` 를 쓴다.
- `q=customers` 는 customers 외에 orders/v_order_totals 도 돌려준다(FK/뷰 정의에 `customers` 가 들어 있어 점수는 낮지만 매칭). 정확한 이름 매칭이 필요하면 `query_filter` 로 `name.keyword` 를 걸거나 `fieldQuery`.
- `index=all` 은 shard 55 개를 뒤지므로(`took` 700ms) 유형을 알면 그 인덱스만 지정한다.

## 오해 → 실제
- **오해**: soft delete 하면 검색 문서가 제거되거나, 최소한 기본 검색에서는 빠진다.
  **실제**: 문서는 남고 `deleted: true` 로 표시되며 `deleted` 파라미터를 안 주면 결과에 그대로 나온다. `deleted=false` 를 명시해야 빠진다 (`test_updates_and_soft_delete_in_index`).
- **오해**: `include_source_fields=name,description` 처럼 쉼표 목록으로 준다.
  **실제**: 반복 파라미터다. 쉼표 목록은 아무 필드도 못 찾아 `_source` 가 `{}` 가 된다 (`test_filter_sort_paging_and_facets`).
- **오해**: facet `serviceType` 의 bucket 키는 엔티티 값 `Postgres` 그대로다.
  **실제**: 소문자 `postgres` (normalizer 가 걸린 keyword 필드).
- **오해**: hits 의 `_index` 는 항상 `table_search_index` 다.
  **실제**: reindex 앱이 한 번 돌면 물리 인덱스 `table_search_index_rebuild_<ts>` 로 바뀌고 `table_search_index` 는 alias 가 된다 (`test_entities_are_indexed_right_after_write`, `_cat/aliases`).

## 대응 테스트
- [tests/test_03_search.py](../tests/test_03_search.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/how-to-guides/data-discovery/advanced (고급 검색 문법), https://docs.open-metadata.org/latest/how-to-guides/admin-guide/search-settings , https://docs.open-metadata.org/latest/deployment/upgrade/how-does-it-work (reindex 가 필요한 때), 앱: https://docs.open-metadata.org/latest/applications/search-indexing
