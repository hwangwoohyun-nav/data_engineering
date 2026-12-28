# 08. Streams

**한 줄 요약**: stream 은 **지우지 않는 추가 전용 로그** 큐다 (Kafka 파티션에 가장 가깝다). consumer 는 **오프셋** 으로 읽고 ack 는 크레딧 반환일 뿐 메시지를 지우지 않으므로 몇 번이고 다시 읽을 수 있다. 보존은 세그먼트 단위(`x-max-age`/`x-max-length-bytes`), 전용 바이너리 프로토콜(`:5552`, rstream) 은 오프셋 저장/필터/super stream(파티션) 을 지원하고 AMQP 0-9-1 로도 `x-stream-offset` 으로 읽을 수 있다.

## 핵심 개념
- **선언**: `x-queue-type=stream`, durable 필수, exclusive/auto_delete 불가(406 "invalid property"). AMQP 로 consume 하려면 **prefetch 필수**(없으면 406 "consumer prefetch count is not set"), `auto_ack` 와 `basic_get` 은 `540 NOT_IMPLEMENTED` 로 **연결** 이 닫힌다 (`test_stream_declaration_and_amqp_rules`).
- **오프셋으로 읽기**: consume 인자 `x-stream-offset` = `first` / `last`(마지막 **chunk** 부터라 1건 이상) / `next`(새 것만, **기본값**) / 정수 / `datetime`(timestamp). 전달된 메시지마다 헤더 `x-stream-offset` 이 붙는다. ack 뒤에도 `messages` 는 그대로 (`test_ack_does_not_delete_and_offsets_replay`).
- **`x-stream-initial-offset`** (4.4): 첫 메시지의 오프셋을 정한다 — 다른 시스템에서 옮겨 와도 오프셋을 이어 쓸 수 있다 (`test_initial_offset_argument`).
- **retention 은 세그먼트 단위**: `x-stream-max-segment-size-bytes`(기본 500MB) 로 세그먼트를 자르고 `x-max-length-bytes`/`x-max-age` 는 **오래된 세그먼트 통째로** 지운다. 그래서 한도보다 더 남을 수 있고, 지워진 뒤 `first` 는 0 이 아니다 (`test_retention_is_per_segment`). `x-max-length`(건수) 는 스트림에 없다.
- **rstream (스트림 프로토콜)**: `Producer.send_wait` 는 producer 별 **publishing id** 를 돌려준다(중복 제거용). `Consumer.subscribe(stream, cb, decoder=amqp_decoder, subscriber_name=…, offset_specification=…)`. 메시지는 AMQP 1.0 인코딩이라 디코더가 키를 **bytes** 로 준다 (`{b"i": 0}`). **서버 측 오프셋 저장**: `store_offset(stream, name, offset)`/`query_offset`, 저장이 없으면 `OffsetNotFound`. 저장된 오프셋 "다음" 부터 읽는 건 클라이언트가 +1 해야 한다 (`test_rstream_producer_consumer_and_offset_tracking`, `test_rstream_resume_from_stored_offset`). AMQP 0-9-1 로 읽으면 `application_properties` 가 headers 로 바뀐다.
- **filtering**: publish 때 필터 값(AMQP 0-9-1 은 헤더 `x-stream-filter-value`), consume 때 `x-stream-filter`/`FilterConfiguration`. 서버는 chunk 단위 **블룸 필터** 라 다른 값이 섞여 올 수 있어 **클라이언트가 다시 걸러야** 한다 (`predicate`, `match_unfiltered`) (`test_filtering_is_server_side_bloom_plus_client_check`).
- **super stream**: 파티션된 스트림 = direct exchange `name` + 스트림 `name-0..n-1` (바인딩 키 `"0".."n-1"`). producer 가 routing key 를 **해시** 해 파티션을 고르므로 같은 key 는 항상 같은 파티션 (Kafka 의 key 파티셔닝). `routing_extractor` 는 async 함수 (`test_super_stream_partitions`).

## 헷갈렸던 점 / 함정
- AMQP 로 읽을 때 기본 오프셋이 `next` 라 "consume 했는데 아무것도 안 온다" 가 된다. 과거 데이터는 `first` 나 숫자.
- `last` 는 마지막 메시지가 아니라 마지막 chunk 의 첫 메시지부터다.
- 오프셋 저장은 단일 consumer 기준이고 consumer group 같은 조정은 없다. 파티션마다 consumer 를 두고 싶으면 super stream + single active consumer (09장).
- rstream 콜백/extractor 는 전부 코루틴이어야 한다. 동기 lambda 를 넘기면 `object str can't be used in 'await'`.
- `x-stream-filter-value` 헤더 이름은 AMQP 0-9-1 에만 해당. 1.0/스트림 프로토콜은 `filter_value_extractor`.

## 오해 → 실제 (테스트로 확인)
- **오해**: stream 에 `auto_ack`/`basic_get` 을 쓰면 채널만 406 으로 닫힌다.
  **실제**: `540 NOT_IMPLEMENTED` 로 **연결** 이 닫힌다. (`test_stream_declaration_and_amqp_rules`)
- **오해**: rstream 디코더의 `application_properties` 키는 str 이다.
  **실제**: bytes (`b"i"`). AMQP 0-9-1 로 읽으면 str 헤더. (`test_rstream_producer_consumer_and_offset_tracking`)
- 나머지(prefetch 406, ack 가 안 지움·replay, 기본 next, 세그먼트 단위 retention, initial-offset) 는 맞았다.

## 대응 테스트
- [tests/test_08_streams.py](../tests/test_08_streams.py)

## 참고
- Streams: https://www.rabbitmq.com/docs/streams (retention, AMQP 0-9-1 `x-stream-offset`)
- Stream 프로토콜/플러그인: https://www.rabbitmq.com/docs/stream
- Filtering: https://www.rabbitmq.com/docs/streams#filtering
- Super streams: https://www.rabbitmq.com/docs/streams#super-streams
- rstream (Python): https://github.com/qweeze/rstream
