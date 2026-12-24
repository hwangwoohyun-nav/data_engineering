# 15. Kafka → Elasticsearch 파이프라인

**한 줄 요약**: consumer 가 배치로 읽어 `bulk` 로 넣고 **적재가 끝난 뒤에 commit** 하면 at-least-once 다. 거기에 `_id = topic-partition-offset` 로 **멱등** 하게 쓰면 재처리돼도 문서가 늘지 않아 사실상 exactly-once 가 된다. 못 넣는 메시지는 DLQ 토픽으로 보내고 배치는 계속 커밋한다. data stream 은 `create` 만 받으므로 409 를 "이미 적재됨" 으로 해석한다.

## 환경

- kafka 주제의 단일 브로커 `127.0.0.1:19092` (`kafka/docker-compose.yml`, `auto.create.topics.enable=false` 라 토픽을 만든다). 없으면 skip. confluent-kafka 2.16.2.
- 테스트 안의 `run_pipeline` 이 파이프라인 한 배치다: `consume` → JSON 파싱(실패 → DLQ) → 액션(`_id` 는 `topic-partition-offset`) → `helpers.bulk(raise_on_error=False)` → 실패 항목 DLQ(409 는 skip) → `commit(asynchronous=False)`.

## 핵심 개념

- **왜 at-least-once 인가**: `enable.auto.commit=False` + 적재 성공 뒤 수동 commit. 적재 뒤 commit 전에 죽으면 다음 consumer 가 같은 메시지를 다시 받는다 (kafka 04장). 테스트는 commit 없이 `close()` 해 이를 흉내 냈다.
- **멱등 `_id`**: Kafka 의 (topic, partition, offset) 은 메시지의 영구 좌표라 자연스러운 문서 id 다. `_op_type: index` 면 재처리는 같은 id 를 덮어쓰고(`updated`), 문서 수는 그대로. 메시지에 비즈니스 키(주문 id 등)가 있으면 그것을 `_id` 로 써서 "최신 상태 테이블" 로 만들 수도 있다 (Kafka compaction 과 같은 의미).
- **DLQ**: 파싱 실패(`parse: ...`)와 bulk 항목 실패(`bulk: document_parsing_exception`, `strict_dynamic_mapping_exception`)를 원본 그대로 DLQ 토픽에 넣고 헤더에 `error`/`source(topic/partition/offset)` 를 남긴다. 그래야 배치를 커밋해 파이프라인이 막히지 않고, 나중에 매핑을 고친 뒤 DLQ 를 재처리할 수 있다.
- **커밋 오프셋 = 파티션 끝**: `committed()` 의 합이 20, 각 파티션의 high watermark 와 같다. 이 차이가 lag (kafka 11장).
- **data stream 으로 적재**: `index` op 는 거부되므로 `_op_type: create`. 재전달된 메시지는 같은 `_id` 라 **409 version_conflict** 가 나고, 이것을 "이미 들어갔음(skip)" 으로 세면 멱등이 유지된다 (`skipped: 10`, count 10).
- **재전달 뒤 commit**: librdkafka 는 저장 오프셋을 **앞으로만** 움직이므로 `seek` 로 되돌려 다시 읽은 메시지는 "새로 커밋할 게 없음"(`_NO_OFFSET`) 이 된다. 재처리 경로에서는 이 예외를 정상으로 다룬다.
- 순서: 파티션 안의 순서는 보장되지만 ES 적재 순서는 bulk 배치 안에서 보장되지 않는다. 같은 키의 최신 상태가 중요하면 `version_type=external` + Kafka offset 을 version 으로 (01장) 쓰면 늦게 도착한 옛 메시지가 새 값을 덮지 못한다.

## 실습 순서

1. 20 메시지(3 파티션) → consumer A 가 bulk 적재 후 commit 없이 종료 → consumer B 가 파이프라인 실행 → 20건 그대로, `_id` 집합 일치, 커밋 = watermark, 더 받을 것 없음.
2. 정상 2 + 깨진 JSON 1 + 타입 위반 1 + strict 매핑 위반 1 → indexed 2, dlq 3, 커밋됨, DLQ 토픽의 헤더 확인.
3. data stream + `create` → 10건 → seek 0 → 재실행 → skipped 10, count 10.

## 헷갈렸던 점 / 함정

- `helpers.bulk` 액션 dict 에 내 메타(원본 메시지)를 끼워 두면 직렬화 오류가 난다 → 보내기 전에 `pop` 해서 따로 매핑(`msg_by_id`).
- 배치 크기: Kafka `consume(num_messages)` 와 bulk 청크를 같은 단위로 묶어야 "적재 성공 = 커밋" 이 1:1 이 된다. 너무 큰 배치는 재처리 범위가 커진다.
- DLQ 에 보내는 것도 I/O 다. DLQ produce 가 실패하면 커밋하면 안 된다 (`flush` 뒤 커밋).
- strict 매핑은 "알 수 없는 필드" 를 DLQ 로 보내 스키마 드리프트를 드러낸다. `dynamic: false` 였다면 조용히 들어가 검색이 안 됐을 것 (02장).

## 오해 → 실제

- **오해**: seek 로 되돌린 뒤 다시 소비하고 `commit()` 하면 (낮은 오프셋이라도) 그냥 커밋된다.
  **실제**: librdkafka 가 저장 오프셋을 뒤로 되돌리지 않아 `Commit failed: Local: No offset stored` 예외가 난다. 재전달 경로에서는 `_NO_OFFSET` 을 "커밋할 새 오프셋 없음" 으로 처리한다. `test_data_stream_needs_create_and_409_means_already_done`.

## 스스로 답해볼 질문

- commit 전에 죽어 재처리하면 ES 에 문서가 두 개 생기나? → `_id` 가 좌표이므로 아니다 (`test_idempotent_ids_make_reprocessing_safe`).
- 매핑에 안 맞는 메시지 하나가 파이프라인을 멈추나? → DLQ 로 보내고 커밋하므로 아니다 (`test_bad_messages_go_to_dlq_and_batch_still_commits`).
- data stream 에 재전달되면? → `create` 409 = 이미 적재 (`test_data_stream_needs_create_and_409_means_already_done`).

## 대응 테스트

- [tests/test_15_kafka_pipeline.py](../tests/test_15_kafka_pipeline.py) (Kafka 브로커 필요)

## 참고

- Bulk API 와 항목별 오류: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk
- data stream 쓰기 (create 만): https://www.elastic.co/docs/manage-data/data-store/data-streams/use-data-stream
- confluent-kafka Consumer (commit, seek, committed): https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#consumer
- librdkafka 오프셋 저장/커밋 (enable.auto.offset.store): https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
- 공식 커넥터 (Elasticsearch Sink Connector, 같은 `topic+partition+offset` id 전략): https://docs.confluent.io/kafka-connectors/elasticsearch/current/overview.html
- 이 레포의 kafka 04장(커밋/전달 보장), 11장(lag): ../../kafka/README.md
