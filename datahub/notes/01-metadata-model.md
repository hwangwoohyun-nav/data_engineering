# 01. 메타데이터 모델: 엔터티, aspect, URN, MCP/MCL

**한 줄 요약**: DataHub 의 모든 것은 `urn:li:<entityType>:<key>` 로 식별되는 **엔터티** 와 그 엔터티에 붙는 독립적인 **aspect**(JSON 문서) 다. aspect 하나하나가 따로 버전을 가지며(0 = 최신), 쓰기는 "이 urn 의 이 aspect 를 이 값으로" 라는 **MCP** 한 건 단위다. 그래서 인제스천이 쓰는 `datasetProperties` 와 UI 가 쓰는 `editableDatasetProperties` 가 서로를 덮지 않고, timeseries aspect(프로파일·실행 이벤트) 는 아예 MySQL 이 아닌 검색 인덱스에만 쌓인다.

## 핵심 개념

- **URN**: `urn:li:dataset:(urn:li:dataPlatform:learn,db.schema.table,PROD)` 처럼 엔터티 종류 + 키. dataset 은 (플랫폼 urn, 이름, env) 세 부분이고, 부분 안의 `,` `(` `)` 는 `%2C` `%28` `%29` 로 인코딩된다. 열은 `urn:li:schemaField:(<dataset urn>,<fieldPath>)` 처럼 **부모 urn 을 통째로 품는 중첩 urn**. Python 은 `datahub.metadata.urns.DatasetUrn(platform=, name=, env=)`/`make_dataset_urn()` 로 만들고 `Urn.from_string()` 으로 파싱한다 (형식이 틀리면 `InvalidUrnError`).
- **엔터티 등록부(entity registry)**: 어떤 엔터티에 어떤 aspect 가 붙는지의 목록. `DataHubGraph.get_entity_aspect_specs().entity_aspects` 로 받으면 60여 엔터티(dataset, dashboard, chart, dataJob, dataFlow, corpuser, glossaryTerm, domain, assertion, …). `ownership`/`globalTags`/`status`/`domains` 같은 공용 aspect 는 거의 모든 엔터티에 붙고 `corpUserInfo` 처럼 전용 aspect 도 있다. 이 등록부가 "no-code" 저장의 스키마다 (테이블을 안 만들고 YAML 로 정의).
- **versioned aspect 의 버전**: MySQL `metadata_aspect_v2` 에 `(urn, aspect, version)` 행. **version 0 이 항상 최신** 이고 과거 값은 1, 2, … (오래된 순). `GET /openapi/v3/entity/dataset/{urn}/{aspect}?version=N`, `graph.get_aspect(urn, Cls, version=N)` 로 과거 값을 읽는다. `systemMetadata.version` 은 쓰기 횟수(문자열) 다.
- **같은 값 쓰기 = no-op**: 값이 같으면 새 버전을 만들지 않고 `systemMetadata` 의 `lastObserved`(관측 시각) 와 `lastRunId`/`runId` 만 갱신한다. 인제스천을 매일 돌려도 바뀐 것만 버전이 쌓이는 이유.
- **systemMetadata**: aspect 마다 `runId`(이 값을 쓴 인제스천 run, 기본 `no-run-id-provided`), `lastRunId`(직전 run), `lastObserved`, `version`, `properties(clientId/clientVersion)`. 09장의 run 단위 롤백과 stateful ingestion 의 열쇠다. OpenSearch 의 `system_metadata_service_v1` 인덱스에도 복제된다.
- **key aspect 와 부수 aspect**: 아무 aspect 하나만 써도 GMS 가 `datasetKey`(urn 을 풀어 쓴 것) 를 만들고, 훅이 `dataPlatformInstance` 와 `browsePathsV2`(컨테이너가 없으면 `[{"id": "Default"}]`) 를 덧붙인다. 그래서 `exists(urn)` 는 key aspect 유무다.
- **인제스천 vs UI 편집**: `datasetProperties.description` 은 소스에서 가져온 설명, `editableDatasetProperties.description` 은 UI(`updateDescription` 뮤테이션) 에서 고친 설명. 서로 다른 aspect 라 재인제스천이 UI 편집을 덮지 않고, GraphQL 은 `properties`/`editableProperties` 로 둘 다 보여 준다 (UI 는 editable 을 우선 표시). `editableSchemaMetadata`(열 설명/태그) 도 같은 패턴.
- **timeseries aspect**: `datasetProfile`, `operation`, `assertionRunEvent`, `datasetUsageStatistics` 등 `timestampMillis` 가 있는 aspect 는 **MySQL 에 저장되지 않고** Kafka `MetadataChangeLog_Timeseries_v1` → OpenSearch `<entity>_<aspect>aspect_v1` 인덱스에만 쌓인다. 읽기는 `get_latest_timeseries_value`/`get_timeseries_values`(GMS 가 인덱스를 조회) 이고 인덱스 refresh(3초) 뒤에 보인다.
- **MCP 와 MCL**: 클라이언트가 보내는 것은 `MetadataChangeProposal`(urn, aspectName, aspect 값, `changeType`, systemMetadata). `changeType` 은 `UPSERT`(기본), `CREATE`(이미 있으면 검증 실패 `Failed to validate MCP … changeType=CREATE`), `DELETE`, `PATCH`(02장). GMS 가 받아들인 결과가 `MetadataChangeLog`(이전 값 + 새 값 + systemMetadata) 로 Kafka 에 나가고 인덱스·액션(11장) 이 그것을 소비한다.

## 헷갈렸던 점 / 함정

- `Urn.from_string()` 은 부분을 디코딩하지 않는다: 이름에 `,` 가 들어간 dataset 을 파싱하면 `name` 이 `ta%2Cble` 로 남는다. 원래 이름이 필요하면 `urllib.parse.unquote`.
- `/openapi/v3/api-docs`(swagger) 는 1.5MB 이고 엔터티별 경로는 v2 가 `/openapi/v2/entity/dataset/{urn}/{aspect}` 처럼 소문자 aspect 로 나열되지만 v3 는 `/openapi/v3/entity/{entityName}` 제네릭이다. 등록부를 보려면 api-docs 보다 `get_entity_aspect_specs()` 가 낫다.
- `openapi … ?version=N` 에 없는 버전을 주면 404 가 아니라 최신(0) 을 돌려준다. 과거 버전을 돈다면 MySQL 의 version 열이나 `systemMetadata.version` 으로 범위를 먼저 확인한다.
- UI 뮤테이션으로 만든 `editableDatasetProperties` 의 `created/lastModified` 는 `urn:li:corpuser:unknown`/time 0 이다 (GraphQL 응답과 달리 aspect 자체엔 actor 가 안 들어간다). 누가 고쳤는지는 systemMetadata 나 timeline(09장) 으로 본다.

## 오해 → 실제

- **오해**: 컨테이너 없이 만든 dataset 의 `browsePathsV2.path` 는 빈 목록일 것이다.
  **실제**: `[{"id": "Default"}]`. 브라우즈 트리의 "Default" 폴더에 들어간다. `test_key_and_side_effect_aspects`.
- **오해**: 존재하지 않는 `?version=3` 을 달라고 하면 404.
  **실제**: 200 에 최신 값. `test_aspect_versions` 의 `(3, "v-c")`.
- **오해**: `DatasetUrn.from_string()` 은 `name` 을 디코딩해서 돌려준다.
  **실제**: 인코딩된 그대로(`db.schema.ta%2Cble%281%29`). `test_urn_syntax`.

## 스스로 답해볼 질문

- aspect 하나를 바꾸면 엔터티 전체가 새 버전이 되나? → 아니다. 그 aspect 행만 version 0 이 새로 생기고 이전 값이 다음 번호로 밀린다. 다른 aspect 는 그대로 (`test_aspect_versions`: datasetProperties 만 0/1/2).
- UI 에서 고친 설명이 다음 인제스천에 덮이나? → 아니다. 다른 aspect(`editableDatasetProperties`) 다 (`test_ingested_vs_editable_description`).

## 대응 테스트

- [tests/test_01_metadata_model.py](../tests/test_01_metadata_model.py)

## 참고

- 메타데이터 모델(엔터티/aspect/관계): https://docs.datahub.com/docs/metadata-modeling/metadata-model
- URN: https://docs.datahub.com/docs/what/urn
- aspect / aspect 버전: https://docs.datahub.com/docs/what/aspect
- MetadataChangeProposal / MetadataChangeLog: https://docs.datahub.com/docs/advanced/mcp-mcl
- OpenAPI v3 (version 파라미터): https://docs.datahub.com/docs/api/openapi/openapi-usage-guide
- dataset 엔터티의 aspect 목록: https://docs.datahub.com/docs/generated/metamodel/entities/dataset
