# 12. 커스텀 속성과 다른 자산 유형: Kafka 토픽, 파이프라인, 대시보드, 스토리지, ML 모델, API

**한 줄 요약**: 엔티티 타입마다 **커스텀 속성**을 `/metadata/types/{typeId}` 에 PUT 으로 정의하면(필드 타입 `string/integer/enum/date-cp/entityReference/markdown…`, enum 값·날짜 포맷은 `customPropertyConfig`) 엔티티의 `extension` 에 값을 넣을 수 있고 서버가 타입/허용값/포맷을 검증한다. 다만 검색 인덱스에서 `extension` 은 `enabled: false` 라 **검색되지 않는다**. 테이블이 아닌 자산(Topic, Pipeline, Dashboard/Chart/DataModel, Container, MlModel, API Collection/Endpoint) 도 "서비스 → 자산" 계층과 `PUT /<entity>` upsert·`fields=`·버전·팔로워·검색 인덱스라는 같은 패턴을 쓰고, 자산마다 고유한 것(토픽 스키마/샘플, 파이프라인 실행 상태, 컨테이너 계층, ML 피처 계보) 만 다르다.

## 핵심 개념

### 커스텀 속성
- 필드 타입 목록: `GET /metadata/types?category=field` → `string, integer, number, markdown, enum, date-cp, dateTime-cp, time-cp, timestamp, duration, email, hyperlink-cp, entityReference, entityReferenceList, sqlQuery, table-cp, timeInterval`. 엔티티 타입은 `category=entity`(`GET /metadata/types/name/table` 로 id).
- 정의: `PUT /metadata/types/{tableTypeId} {name, description, propertyType: {id: <field type id>, type: "type"}, customPropertyConfig?}`. enum 은 `{"config": {"values": [...], "multiSelect": false}}`(값은 정렬되어 저장), 날짜는 `{"config": "yyyy-MM-dd"}`, entityReference 는 `{"config": ["user","team"]}`. 조회 `GET /metadata/types/name/table/customProperties`.
- 값: 엔티티 PATCH `/extension` 또는 생성 요청의 `extension`. 읽을 때는 `fields=extension` 을 줘야 온다. 변경은 버전에 `extension` 필드로 남는다.
- 검증(400): 타입 불일치 `invalid JSON [: string found, integer expected]`, enum 허용값 밖 `Values '[platinum]' not supported`, enum 은 배열이어야 하고 `multiSelect: false` 면 하나만, 날짜 포맷 `not as per defined format`, 정의 안 된 키 `Unknown custom field`.
- 제거: 타입 엔티티를 PATCH 로 `/customProperties/<index>` remove. **`DELETE /metadata/types/{id}` 는 타입 엔티티 자체를 지운다** → `table` 타입이 사라져 커스텀 속성 API 가 404 (복원 API 없음, 서버 재시작 시 시드가 다시 만든다).

### Kafka 토픽 (Messaging)
- 워크플로 `source.type: kafka`, `serviceConnection.config {type: Kafka, bootstrapServers, schemaRegistryURL}`, `sourceConfig.config {type: MessagingMetadata, generateSampleData, topicFilterPattern}`. 내부 토픽(`__consumer_offsets`, `_schemas`) 은 기본 필터로 걸러진다.
- Topic 엔티티: `partitions, replicationFactor, cleanupPolicies, retentionTime, topicConfig`, `messageSchema {schemaType: Avro|Protobuf|JSON|Other, schemaText, schemaFields(RECORD 트리, 열처럼 FQN·태그)}`. Schema Registry 의 `<topic>-value` subject 가 없으면 경고만 내고 `schemaType: Other` 로 적재한다. `GET /topics/name/{fqn}/columns` 로 필드만 본다.
- 샘플: `GET /topics/{id}/sampleData` → `{messages: [문자열…]}`. 첫 실행에서는 **비어 있다** — 토픽을 저장하는 sink 보다 샘플 단계(`yield_topic_sample_data` 의 `get_by_name`) 가 먼저 돌아 엔티티를 못 찾는다. 두 번째 실행부터 채워진다(파티션 끝에서 최대 50개). Avro 메시지는 JSON 이 아니라 파이썬 dict 문자열(`"{'order_id': 0, …}"`).

### Pipeline
- 서비스 `serviceType: Airflow|CustomPipeline…`(Custom 은 `connection.config {type: CustomPipeline, sourcePythonClass}`), `PUT /pipelines {name, service, tasks: [{name, taskType, downstreamTasks}], scheduleInterval, sourceUrl}`. 태스크 FQN 은 `<pipeline fqn>.<task>`.
- 실행 상태: `PUT /pipelines/{fqn}/status {executionId, executionStatus: Successful|Failed|Pending|Skipped, timestamp, startTime?, endTime?, taskStatus: [{name, executionStatus, logLink, inputs/outputs: [{datasetFQN, rowCount, mode}]}]}`. 없는 태스크 이름 400, 1.x 의 `runId/pipelineState` 400. 조회 `GET /pipelines/{fqn}/status?startTs&endTs`(최신순), 최신은 `fields=pipelineStatus`, 삭제 `DELETE …/status/{timestamp}`. 요약 `/pipelines/summary`(lastRunStatus), `/pipelines/metrics`, `/pipelines/executionTrend`.
- **시계열 키**: `startTime` 을 주면 그 값이 키가 된다(`timestamp` 필드는 그대로) → 조회 범위/정렬이 startTime 기준.
- 계보: 테이블→테이블 엣지의 `lineageDetails.pipeline` 으로 얹는다(`source: PipelineLineage`). 파이프라인은 노드가 아니라 **엣지의 속성**(`edge.pipeline`, `pipelineEntityType`). `getLineage` 응답은 `{nodes: {fqn: {entity, nodeDepth, paging}}, upstreamEdges, downstreamEdges}`.

### Dashboard / Chart / DataModel
- 세 엔티티 모두 서비스 바로 아래(FQN `<service>.<name>`, 프로젝트는 속성). `PUT /dashboards {charts: [chart fqn], dataModels: [fqn]}` 로 묶고 차트는 `fields=dashboards` 로 역참조. DataModel 은 `columns`(열 FQN) 와 `sql`.
- 계보는 `PUT /lineage` 로 테이블 → dashboardDataModel(열 계보 가능) → dashboard. `upstreamDepth=3` 으로 파이프라인 엣지까지 `nodeDepth -3` 까지 따라간다.

### Storage Container
- `PUT /containers {service, parent: {id, type: container}, prefix, fileFormats, numberOfObjects, size, dataModel: {isPartitioned, columns}}`. FQN 은 `<service>.<parent>.<name>`, 요청의 `fullPath` 는 저장되지 않는다. 계층은 `/containers/name/{fqn}/children`·`/ancestors`(`fields=children` 은 400). 샘플 `PUT/GET /containers/{id}/sampleData {columns, rows}`.

### MlModel
- `PUT /mlmodels {algorithm, target, mlHyperParameters, mlStore, server, dashboard: "<dashboard fqn>", mlFeatures: [{name, dataType: numerical|categorical, featureSources: [{name, dataType, dataSource: {id, type: table}}]}]}`. `dashboard` 는 FQN **문자열**(EntityReference 는 400).
- `featureSources.dataSource` 는 **생성 때** 테이블→모델 계보 엣지가 된다. 나중에 PUT 으로 피처를 더해도 엣지는 늘지 않는다. dashboard 참조는 계보가 아니다.

### API
- 서비스 `serviceType: Rest`(`openAPISchemaConnection {type: OpenAPISchemaURL, openAPISchemaURL}`) → `PUT /apiCollections {endpointURL}` → `PUT /apiEndpoints {apiCollection, endpointURL, requestMethod, requestSchema/responseSchema {schemaType, schemaFields}}`. `endpointURL` 은 uri 포맷이라 `{id}` 템플릿은 400. 응답 스키마 필드 FQN 은 `<endpoint>.responseSchema.<field>`.

### 검색
- 자산마다 `<entity>_search_index` 가 있고 `index=all`/`dataAsset` 이 전체를 묶는다(`entityType` 으로 구분). `extension` 은 `_source` 에는 있지만 매핑이 `enabled: false` 라 어떤 쿼리로도 못 찾는다.

## 헷갈렸던 점 / 함정
- 타입 엔티티 DELETE 는 되돌릴 수 없다(테스트는 PATCH remove 로만 정리한다).
- Kafka 샘플은 두 번째 실행부터. 샘플 소비자 그룹은 `openmetadata-consumer`, 파티션별 끝에서 50개.
- `getLineage` 의 엣지는 요청 depth 보다 한 홉 더 온다(07장) → 모델로 들어오는 엣지만 세려면 `toEntity` 로 거른다.

## 오해 → 실제
- **오해**: 커스텀 속성은 `extension.<name>:값` 으로 검색된다.
  **실제**: 매핑이 `enabled: false` 라 0건 (`test_extension_is_stored_but_not_searchable`).
- **오해**: `DELETE /metadata/types/{id}` 는 커스텀 속성을 지운다.
  **실제**: 타입 엔티티를 지운다 → `table` 타입 404, 서버 재시작으로 복구 (`table_type` 픽스처는 PATCH 로 정리).
- **오해**: `generateSampleData` 면 첫 적재에 샘플이 온다.
  **실제**: 첫 실행은 `sampleData` 없음, 두 번째부터 (`test_kafka_topics`).
- **오해**: 파이프라인 상태는 1.x 처럼 `{runId, pipelineState}`.
  **실제**: `{executionId, executionStatus, taskStatus}`, 옛 형식 400 (`test_pipeline_status_and_lineage`).
- **오해**: 상태 조회 범위는 `timestamp` 기준.
  **실제**: `startTime` 이 있으면 startTime 이 키 (`test_pipeline_status_and_lineage`).
- **오해**: MlModel 의 `dashboard` 는 EntityReference.
  **실제**: FQN 문자열, 객체는 400 (`test_mlmodel_and_api`).
- **오해**: featureSources 는 계보를 만들지 않는다 / 수정해도 반영된다.
  **실제**: 생성 때만 테이블→모델 엣지를 만든다 (`test_mlmodel_and_api`).
- **오해**: 컨테이너 자식은 `fields=children` 으로 본다.
  **실제**: `Invalid field name children` 400, `/children` 엔드포인트 (`test_storage_container_hierarchy`).

## 대응 테스트
- [tests/test_12_custom_properties_assets.py](../tests/test_12_custom_properties_assets.py) (Kafka 부분은 kafka 주제 브로커 `127.0.0.1:19092`/Schema Registry `:18081` 과 `uv sync --group kafka` 가 없으면 skip)

## 참고
- https://docs.open-metadata.org/latest/how-to-guides/guide-for-data-users/custom
- https://docs.open-metadata.org/latest/connectors/messaging/kafka
- https://docs.open-metadata.org/latest/connectors/pipeline/custom-pipeline (custom 커넥터)
- https://docs.open-metadata.org/swagger.html (Pipelines `/v1/pipelines/{fqn}/status`, Containers, MlModels, API Endpoints)
