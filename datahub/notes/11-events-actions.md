# 11. 이벤트: MetadataChangeLog, Platform Event, Actions 프레임워크

**한 줄 요약**: GMS 에 쓴 모든 aspect 변경은 Kafka 의 `MetadataChangeLog_Versioned_v1`(timeseries 는 `_Timeseries_v1`) 에 **before/after** 가 담긴 MCL 로 나가고, 그 중 "의미 있는" 변경(태그/소유자/문서/생명주기…) 은 `PlatformEvent_v1` 의 `entityChangeEvent` 로 한 번 더 요약된다. **Actions 프레임워크**(`acryl-datahub-actions`, `datahub actions run -c`) 는 이 두 토픽을 읽어 필터 → Action 클래스로 흘리는 consumer 이고, 액션은 `type: 패키지.모듈.클래스` 로 직접 만든 것을 붙일 수 있다.

## 핵심 개념

- **토픽 지도**(모두 3 파티션, 키 = entity urn):
  - `MetadataChangeProposal_v1`: 쓰기 요청(MCP). REST 의 async 모드나 `DatahubKafkaEmitter` 가 여기로 보내고 `mce-consumer`(quickstart 는 GMS 안) 가 소비해 DB 에 쓴다. 검증에 실패한 MCP 는 **`FailedMetadataChangeProposal_v1`** 로 간다(`metadataChangeProposal` 원본 + `error`). Kafka producer 의 콜백은 성공이므로 거부를 알려면 이 토픽을 봐야 한다.
  - `MetadataChangeLog_Versioned_v1`: DB 에 적힌 뒤 나오는 로그. `aspect`(새 값, JSON 문자열) 와 `previousAspectValue`(이전 값, 첫 쓰기면 null), `changeType`, `systemMetadata.runId`, `created.actor`. `mae-consumer` 가 이걸 읽어 검색 인덱스/그래프를 갱신한다 → 05장의 "검색은 비동기" 의 이유.
  - `MetadataChangeLog_Timeseries_v1`: profile/operation/assertionRunEvent 같은 timeseries aspect.
  - `PlatformEvent_v1`: `entityChangeEvent`(category `TAG/OWNERSHIP/DOCUMENTATION/GLOSSARY_TERM/DOMAIN/LIFECYCLE/…`, operation `ADD/REMOVE/MODIFY/CREATE/SOFT_DELETE/HARD_DELETE`, `modifier`(태그/소유자 urn), `parameters`, `auditStamp`) 와 1.9 의 `relationshipChangeEvent`. payload 는 `payload.value` 안의 JSON 문자열.
  - 스키마는 **GMS 내장 schema registry**(`/schema-registry/api/`, Confluent 호환) 에 `<토픽>-value` subject 로 있다. confluent-kafka 의 `AvroDeserializer` 로 바로 푼다.
- **MCL 이 안 나오는 경우**: 같은 값을 다시 UPSERT 하면 DB 도 MCL 도 그대로다(no-op). 첫 쓰기에는 `datasetKey`/`dataPlatformInstance`/`browsePathsV2` 도 같이 MCL 로 나온다.
- **Actions 파이프라인 recipe**: `name`(= consumer group id, 재시작하면 이어서 읽는다), `source: kafka`(`connection.bootstrap/schema_registry_url`, `topic_routes.mcl/pe`), `filters: [{type: event_type, config: {filter: {EntityChangeEvent_v1: {event: [{category: TAG}]}, MetadataChangeLogEvent_v1: {event: [{entityType: dataset, aspectName: globalTags}]}}}}]`(타입 사이 OR, 목록 OR, 항목 안 AND; 옛 `filter: {event_type, event}` 는 deprecated), `transform`, `action: {type, config}`, `datahub: {server}`(액션이 GMS 를 부를 때), `options.failure_mode THROW|CONTINUE`.
- **커스텀 Action**([plugins/learn_plugins/action.py](../plugins/learn_plugins/action.py)): `Action` 서브클래스에 `create(config_dict, ctx)`, `act(event: EventEnvelope)`, `close()`. `EventEnvelope` 는 `event_type`(`EntityChangeEvent_v1`/`MetadataChangeLogEvent_v1`/`RelationshipChangeEvent_v1`), `event`, `meta`(`kafka.topic/partition/offset`). `act()` 가 예외를 던지면 재시도, False 를 돌려주면 커밋을 미룬다.
- **내장 액션**(entry point): `executor`(UI 인제스천 실행), `doc_propagation`, `tag_propagation`, `term_propagation`, `slack`, `teams`, `metadata_change_sync`, `snowflake_tag_propagation`; 모듈로는 `hello_world`. quickstart 의 `datahub-actions` 컨테이너는 `/etc/datahub/actions/system/conf/*.yaml` 의 **시스템 액션만** 돌리고(`ACTIONS_CONFIG` 가 비어 "No user action configurations found"), 사용자 액션은 `ACTIONS_CONFIG` 에 recipe 경로를 주거나 로컬에서 `datahub actions run -c` 로 돌린다.

## 헷갈렸던 점 / 함정

- 이 레포의 `acryl-datahub`(1.9.0.8) 만 있으면 `datahub actions` 는 "disabled due to missing dependencies" 다. `acryl-datahub-actions==1.9.0.8`(같은 버전의 `acryl-datahub[datahub-kafka]` 를 끌어온다) 을 추가해야 한다.
- 토픽이 3 파티션이므로 "최근 메시지" 를 보려면 파티션마다 high watermark 에 assign 해야 한다(0 번만 보면 놓친다).
- `FailedMetadataChangeProposal_v1` 의 레코드엔 `entityUrn` 이 바로 없고 `metadataChangeProposal.entityUrn` 안에 있다.
- 액션 파이프라인은 뜨고 나서 파티션을 받기까지 몇 초가 걸린다. 그 사이의 이벤트는 consumer group 의 오프셋 정책(기본 latest) 에 따라 놓친다 → 테스트는 기동 로그 뒤 5초 쉬고 쓴다.

## 오해 → 실제

- **오해**: aspect 를 같은 값으로 다시 쓰면 그래도 MCL 은 한 번 더 나온다.
  **실제**: 안 나온다(no-op). `test_mcl_has_before_and_after_and_noop_write_is_silent`.
- **오해**: Kafka emitter 로 잘못된 MCP 를 보내면 emit 콜백에 오류가 온다.
  **실제**: producer 는 성공이고 거부는 `FailedMetadataChangeProposal_v1` 에만 남는다. `test_failed_mcp_topic_via_kafka_emitter`.

## 스스로 답해볼 질문

- Platform Event 는 어떤 변경에만 나오나? → 태그/용어/소유자/도메인/문서/생명주기 같은 "사용자 관점" 변경. 임의의 aspect 를 다 보려면 MCL.
- UI 인제스천이 실제로 도는 곳은? → `datahub-actions` 컨테이너의 `executor` 시스템 액션.

## 대응 테스트

- [tests/test_11_events_actions.py](../tests/test_11_events_actions.py), recipe [recipes/11-actions/file_action.yml](../recipes/11-actions/file_action.yml)

## 참고

- MXE(MCP/MCL/PE) 개요: https://docs.datahub.com/docs/what/mxe , https://docs.datahub.com/docs/advanced/mcp-mcl
- Actions: https://docs.datahub.com/docs/actions , 개념 https://docs.datahub.com/docs/actions/concepts , quickstart https://docs.datahub.com/docs/actions/quickstart
- 액션 개발: https://docs.datahub.com/docs/actions/guides/developing-an-action
- 이벤트: https://docs.datahub.com/docs/actions/events/entity-change-event , https://docs.datahub.com/docs/actions/events/metadata-change-log-event
- Kafka 소스: https://docs.datahub.com/docs/actions/sources/kafka-event-source
