# 03. Python SDK v2: DataHubClient 와 엔터티 객체

**한 줄 요약**: `datahub.sdk` 는 aspect 를 직접 다루는 대신 `Dataset`/`Container`/`DataFlow`/`DataJob` 같은 **엔터티 객체** 를 만들고(`description=`, `schema=`, `tags=`, `owners=`…) `client.entities.upsert()` 로 보내는 층이다. 객체는 자기가 가진 aspect 만 MCP(UPSERT) 로 만들기 때문에 부분 upsert 가 다른 aspect 를 지우지 않는다. 다만 **SDK 기본 attribution 에서는 `description` 이 `editableDatasetProperties`(UI 편집용)** 로 가고, 인제스천 attribution 일 때만 `datasetProperties` 로 간다. 아직 experimental 이라 import 경로(`datahub.sdk`) 가 바뀔 수 있다.

## 핵심 개념

- **클라이언트**: `DataHubClient(server=, token=)` 또는 `DataHubClient(graph=DataHubGraph(...))`. 하위 클라이언트 `entities`(upsert/update/create/get/delete), `resolve`(user/term/domain), `search`(get_urns), `lineage`(06장), `assertions`(08장), `subscriptions`.
- **엔터티 객체 → MCP**: `Dataset(platform, name, env="PROD", description, subtype, custom_properties, schema=[(path, native_type[, description])], tags, owners, terms, domain, parent_container, upstreams, structured_properties, extra_aspects)`. `as_mcps()` 가 aspect 마다 `UPSERT` MCP 를 만든다 — 위 예는 `dataPlatformInstance, schemaMetadata, editableDatasetProperties, datasetProperties, subTypes, ownership, globalTags` 7개. 안 준 인자는 MCP 가 없으므로 **upsert 해도 서버의 다른 aspect 는 그대로** (`test_partial_upsert_keeps_other_aspects`).
- **attribution**: `datahub.sdk._attribution` 의 기본값 `KnownAttribution.SDK`. `set_description()` 은 ingestion attribution 이 아니면 `editableDatasetProperties` 에 쓰고, `change_default_attribution(KnownAttribution.INGESTION)` 컨텍스트 안에서는 `datasetProperties` 에 쓴다 (인제스천 소스 안에서 SDK 객체를 쓰면 자동으로 이쪽). 01장의 "인제스천 vs UI 편집" 분리를 SDK 가 지켜 주는 장치다.
- **입력 파싱**: 태그/용어는 urn 문자열 또는 `TagUrn("pii")`/`GlossaryTermUrn` 이어야 하고 짧은 이름(`"pii"`) 은 `InvalidUrnError`. 소유자는 `"datahub"` 같은 이름도 받아 `urn:li:corpuser:datahub`(기본 `TECHNICAL_OWNER`) 로 만든다. 스키마 타입은 `bigint` → `NumberType`, `string` → `StringType` 처럼 `nativeDataType` 문자열에서 추정한다 (`platformSchema` 는 `Schemaless`).
- **get/update**: `entities.get(urn)` 은 서버의 aspect 들로 채운 타입 객체(`Dataset`) 를 돌려준다 (`.schema` 는 `SchemaField` 래퍼 목록: `field_path`/`native_type`/`description`/`add_tag`). 고쳐서 `entities.update(obj)` 하면 **읽어 온 모든 aspect 를 다시 UPSERT** 한다 (바뀐 것만 보내는 diff 가 아니다). 그래서 읽고 쓰는 사이에 다른 쪽이 고친 값은 덮인다. 부분만 바꾸려면 02장의 `DatasetPatchBuilder` 를 `entities.update()` 에 넘긴다 (`MetadataPatchProposal` 허용).
- **create**: 이미 있으면 `SdkUsageError: … already exists. Use client.entities.upsert()`. 서버의 `CREATE` changeType(01장) 과 같은 뜻이지만 클라이언트가 먼저 `exists` 를 확인한다.
- **resolve**: `resolve.user(name=|email=)` 는 검색 인덱스의 `fullName`/`displayName`/`email` 로 찾는다 — `datahub` 사용자는 displayName 이 `DataHub` 라 `name="DataHub"` 로 찾고 `name="datahub"`(username) 은 `ItemNotFoundError`. 여러 명이면 `MultipleItemsFoundError`.
- **search**: `search.get_urns(query=, filter=)` 와 `FilterDsl`(`F.and_/or_/not_`, `F.platform`, `F.entity_type`, `F.tag`, `F.owner`, `F.domain`, `F.container([urn])`, `F.env`, `F.entity_subtype`, `F.has_custom_property`, `F.custom_filter(field, cond, values)`). 연산자 `&` 는 없고 `F.and_(...)` 로 묶는다. `query` 는 전문 검색이라 `learn_03_abc` 처럼 `_` 로 나뉜 이름은 다른 `learn_03_*` 도 걸린다 (05장).
- **컨테이너**: `Container(ContainerKey, display_name=, subtype=)`. 키는 `datahub.emitter.mcp_builder` 의 `DatabaseKey(platform, database)`/`SchemaKey(platform, database, schema)` 이고 urn 은 키의 **guid 해시**(`urn:li:container:<md5>`) 라 같은 키면 같은 urn. `SchemaKey` 는 부모 `DatabaseKey` 를 알아 `parent_container` 가 자동으로 잡힌다. dataset 에 `parent_container=schkey` 를 주면 `container` aspect 와 `browsePathsV2`(`[db, schema]`) 가 채워져 UI 트리에 들어간다 (01장의 `Default` 대신).
- **DataFlow/DataJob**: `DataFlow(platform="airflow", name)` → `urn:li:dataFlow:(airflow,<name>,PROD)`, `DataJob(name, flow=, inlets=[...], outlets=[...])` → `urn:li:dataJob:(<flow urn>,<name>)`. `dataJobInputOutput` aspect 가 inlets/outlets 를 담고 이것이 작업 경유 계보가 된다 (06장).
- **delete**: `entities.delete(urn, hard=False, check_exists=True)`. 없으면 `SdkUsageError`, `cascade=True` 는 아직 미지원. 삭제 뒤 `get` 은 `ItemNotFoundError`.

## 헷갈렸던 점 / 함정

- `graph.get_entity_raw()`/`get_aspect()` 같은 v1 API 는 **문자열 urn** 만 받는다. SDK 객체의 `.urn` 은 `DatasetUrn` 객체라 `str()` 로 바꿔 넘긴다 (안 그러면 `quote_from_bytes() expected bytes`).
- `Container` 객체에는 키 속성이 없다 (`container_key` 없음). 자식의 `parent_container=` 에는 키 객체나 부모 `Container` 객체를 준다.
- `F.container()` 는 urn **목록** 을 받는다 (`F.container([urn])`).
- `update()` 가 전 aspect 를 다시 쓰므로 `systemMetadata.version` 이 바뀌지 않은 aspect 도 "쓰기" 가 일어난다 — 값이 같으면 01장의 no-op 이라 버전은 안 쌓인다.

## 오해 → 실제

- **오해**: `Dataset(description=…)` 은 `datasetProperties.description` 에 쓰인다.
  **실제**: SDK attribution 에서는 `editableDatasetProperties.description` 이고 `datasetProperties.description` 은 None. 인제스천 attribution 컨텍스트에서만 `datasetProperties`. `test_dataset_object_emits_one_mcp_per_aspect`, `test_ingestion_attribution_writes_dataset_properties`.
- **오해**: `tags=["pii"]` 처럼 짧은 이름을 받아 `urn:li:tag:pii` 로 만들어 줄 것이다 (소유자는 그렇게 되니까).
  **실제**: 태그는 `InvalidUrnError`, 소유자만 이름을 허용. `test_input_parsing`.
- **오해**: `entities.update()` 는 바뀐 aspect 만 보낸다.
  **실제**: 읽어 온 모든 aspect 를 UPSERT 한다 (9개). `test_update_re_emits_every_aspect`.
- **오해**: `resolve.user(name="datahub")` 로 기본 사용자를 찾는다.
  **실제**: `name` 은 displayName/fullName 이라 `"DataHub"` 로 찾아야 한다. `test_resolve_user_by_display_name`.

## 스스로 답해볼 질문

- `Dataset` 객체를 upsert 하면 안 넣은 aspect 는 지워지나? → 아니다. 객체가 가진 aspect 만 MCP 가 된다. 지우려면 OpenAPI DELETE(02장) 나 빈 값을 명시한다.

## 대응 테스트

- [tests/test_03_python_sdk.py](../tests/test_03_python_sdk.py)

## 참고

- Python SDK v2 개요: https://docs.datahub.com/docs/python-sdk/sdk-v2
- 엔터티 객체(Dataset/Container/DataJob…): https://docs.datahub.com/docs/python-sdk/sdk-v2#entities
- 클라이언트(entities/resolve/search): https://docs.datahub.com/docs/python-sdk/clients
- 검색 필터 DSL (`datahub.sdk.search_filters.FilterDsl` 소스): https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/sdk/search_filters.py
- 컨테이너 키(mcp_builder): https://docs.datahub.com/docs/python-sdk/models
