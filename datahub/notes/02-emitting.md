# 02. 쓰기 경로: emitter, MCP 작성, 배치, Kafka sink

**한 줄 요약**: 쓰기는 전부 MCP 다. REST emitter 는 GMS 에 직접 보내고(기본 `SYNC_PRIMARY`: DB 동기·인덱스 비동기), `ASYNC`/`ASYNC_WAIT` 나 Kafka emitter 는 `MetadataChangeProposal_v1` 토픽을 거쳐 GMS 의 MCE 소비자가 처리한다. Kafka 경로는 "브로커가 받았다" 까지만 알 수 있고 검증 실패는 `FailedMetadataChangeProposal_v1` 로 간다. `UPSERT` 는 aspect 전체 교체, `PATCH` 는 JSON patch 로 덧붙이기, aspect 삭제는 MCP `DELETE` 가 아니라 OpenAPI v3 `DELETE` 다.

## 핵심 개념

- **REST emitter** (`DatahubRestEmitter(gms_url, token=)`): `emit(mcp)` / `emit_mcps([...])`(배치, `TraceData` 목록 반환). 엔드포인트는 두 가지다 — 레거시 rest.li `/aspects?action=ingestProposal(Batch)` 와 OpenAPI v3 `POST /openapi/v3/entity/{entity}?async=`. 어느 쪽인지는 `openapi_ingestion=` 인자 > 환경 변수 `DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT` > client mode(SDK 는 OpenAPI) 순으로 정해지고, **emit 모드의 `ASYNC_WAIT` 와 trace 는 OpenAPI 에서만** 된다.
- **EmitMode** (`datahub.emitter.rest_emitter.EmitMode`):
  | 모드 | 경로 | 돌아왔을 때 보장 |
  |---|---|---|
  | `SYNC_PRIMARY`(기본) | GMS → MySQL 동기, MCL → 인덱스 비동기 | `exists`/`get_aspect` 참. 검색은 잠시 뒤 |
  | `SYNC_WAIT` | 같은 경로 + 검색 동기 플래그 | 이 quickstart 구성(MCL 배치 소비) 에서는 **돌아온 직후 검색에 안 보인다**. DB 만 믿는다 |
  | `ASYNC` | `MetadataChangeProposal_v1` 토픽 → MCE 소비자 | 아무것도. 직후엔 `exists` 도 거짓 |
  | `ASYNC_WAIT` | 토픽 경유 + trace 로 DB·인덱스 쓰기 완료까지 대기(수 초) | `exists` 참. 검색은 대개 되지만 인덱스 refresh(3초) 전이면 아직 안 보일 수 있다 |
  동기 REST 쓰기는 MCP 토픽을 거치지 않는다 (토픽 end offset 불변) — MCL 만 Kafka 로 나간다.
- **Kafka emitter** (`DatahubKafkaEmitter(KafkaEmitterConfig(connection={bootstrap, schema_registry_url}))`): Avro 로 직렬화해 `MetadataChangeProposal_v1` 에 넣는다. schema registry 는 GMS 내장 `http://<gms>/schema-registry/api/`. `emit(mcp, callback=(err, msg))` + `flush()`. 콜백의 `err=None` 은 브로커 수신까지이고, GMS 가 검증에 실패하면 **클라이언트는 모른다** — `FailedMetadataChangeProposal_v1` 토픽에 원본 MCP + 오류(`Failed to validate record … /owners :: field is required`) 가 쌓이고 엔터티는 생기지 않는다. 인제스천 recipe 의 `sink: datahub-kafka` 가 이것.
- **changeType**: `UPSERT`(aspect 전체 교체: 태그 목록을 새로 쓰면 이전 태그는 사라진다), `CREATE`(01장: 있으면 실패), `PATCH`, `DELETE`(**non-key aspect 에는 `Delete not supported for non key aspect`**; 엔터티 삭제는 `delete_entity`, aspect 삭제는 OpenAPI `DELETE /openapi/v3/entity/dataset/{urn}/{aspect}` 로 하면 MySQL 행이 통째로 사라져 버전 기록도 남지 않는다).
- **PATCH**: `datahub.specific.dataset.DatasetPatchBuilder(urn).add_tag(...).set_description(...).add_custom_property(k, v).build()` 가 aspect 마다 `changeType=PATCH` MCP 를 만든다. 값은 JSON patch(`[{"op": "add", "path": "/description", ...}]`) 이고 배열 필드는 `arrayPrimaryKeys`(태그는 `tag` 키) 로 중복 없이 덧붙인다. 그래서 다른 소스가 붙인 태그/프로퍼티를 지우지 않고 추가할 수 있다. `/config` 의 `patchCapable: true` 가 서버 지원 표시.
- **잘못된 MCP**: 필수 필드 빠짐 → `Failed to validate record with class … field is required`, 등록부에 없는 aspect 이름 → 422 `Unknown aspect X for entity dataset`. 둘 다 `OperationalError` 로 온다 (REST). GenericAspect(`contentType: application/json`, bytes) 로 raw JSON 을 보낼 수 있다.
- **그 밖의 쓰기 창**: OpenAPI v3 `POST /openapi/v3/entity/dataset?async=false` 에 `[{"urn", "<aspect>": {"value": {...}}}]`, CLI `datahub put aspect --urn … --aspect … -d file.json`(`Update succeeded with status 200`).

## 헷갈렸던 점 / 함정

- CLI 가 `Client-Server Incompatible: client 1.9.0.8 < server 1.9.1, pip install acryl-datahub==1.9.1` 을 권하지만 PyPI 에 1.9.1 은 없다 (CLI 는 `1.9.0.x` 가 서버 v1.9.1 과 짝). 경고일 뿐 동작한다.
- `ASYNC_WAIT` 는 trace 를 GMS 에 물어 DB/인덱스 쓰기 완료를 확인하는데, **MCE 소비자가 trace 조회보다 먼저 그 offset 을 지나가 버리면** GMS 가 `primaryStorage: ERROR, 'Consumer has processed past the offset.'` 로 답해 클라이언트에 `TraceValidationError`(Persistence failure) 가 난다 (3회 중 2회). 실제로는 데이터가 들어가 있으므로 이 오류는 `exists` 로 다시 확인해야 한다. 테스트는 그 경우를 허용한다.
- `emit_mcps` 의 `TraceData` 는 `trace_id` 와 urn→aspect 맵이고 `SYNC_*` 에서는 쓰임새가 없다. `ASYNC_WAIT` 는 기본 `wait_timeout=1h` 까지 trace 상태를 폴링한다.
- MCP 토픽 end offset 으로 "Kafka 를 거쳤는지" 를 재는 방법: `Consumer.get_watermark_offsets(TopicPartition)` 의 high 를 파티션마다 더한다 (파티션 3).
- Kafka emitter 는 `KafkaEmitterConfig.parse_obj({"connection": {...}})` 처럼 pydantic 으로 만든다. `topic_routes` 로 MCP 토픽 이름을 바꿀 수 있다.

## 오해 → 실제

- **오해**: `SYNC_WAIT` 로 쓰면 돌아온 직후 검색(`get_urns_by_filter`) 에 보인다.
  **실제**: 보이지 않는다 (6번 반복 모두). `ES_BULK_REFRESH_POLICY=NONE` + MCL 배치 소비 구성이라 인덱스 반영은 여전히 뒤에 온다. `ASYNC_WAIT` 도 쓰기 완료까지만 기다리지 refresh 는 아니라서, 검색까지 확실히 하려면 결국 `wait_indexed` 같은 폴링이 필요하다. `test_emit_modes`.
- **오해**: `changeType=DELETE` MCP 로 `globalTags` 같은 aspect 하나를 지울 수 있다.
  **실제**: `Delete not supported for non key aspect`. aspect 삭제는 OpenAPI v3 `DELETE`. `test_delete_change_type_and_openapi_aspect_delete`.
- **오해**: Kafka emitter 로 보낸 잘못된 MCP 는 콜백 `err` 로 알 수 있다.
  **실제**: 콜백은 `None`(성공). 실패는 `FailedMetadataChangeProposal_v1` 토픽에서만 보인다. `test_kafka_emitter`.

## 스스로 답해볼 질문

- REST 로 쓴 직후 search 에 보이나? → 아니다(`SYNC_PRIMARY`). `exists`/`get` 만 즉시. 
- Kafka emitter 는 어디서 실패를 아나? → 클라이언트는 못 안다. GMS 로그와 `FailedMetadataChangeProposal_v1` 토픽.

## 대응 테스트

- [tests/test_02_emitting.py](../tests/test_02_emitting.py)

## 참고

- Python emitter(REST/Kafka): https://docs.datahub.com/docs/metadata-ingestion/as-a-library
- REST sink 설정(mode/endpoint): https://docs.datahub.com/docs/metadata-ingestion/sink_docs/datahub
- MCP / MCL, FailedMetadataChangeProposal: https://docs.datahub.com/docs/advanced/mcp-mcl
- PATCH(JSON patch) 지원: https://docs.datahub.com/docs/advanced/patch
- OpenAPI v3 entity 쓰기/삭제: https://docs.datahub.com/docs/api/openapi/openapi-usage-guide
