# 02. Producer

**한 줄 요약**: `produce()` 는 로컬 큐에 넣고 바로 돌아온다. 전송은 백그라운드 스레드가 **배치** 로 하고, 성공/실패는 `poll()`/`flush()` 를 부를 때 **콜백** 으로 온다. 파티션은 key 의 해시로 정해지는데, librdkafka 의 기본 해시는 **Java 클라이언트와 다르다**.

## 핵심 개념
- **비동기 + 콜백**: `produce(topic, key=, value=, on_delivery=cb)`. `cb(err, msg)` 는 `poll()` 안에서 실행된다. `poll(0)` 을 produce 루프 안에서 주기적으로 불러야 콜백이 처리되고 큐가 비워진다. `flush(timeout)` = "다 보낼 때까지 poll", 남은 개수를 돌려준다. `len(producer)` 는 아직 전달 보고를 가져가지 않은 메시지 수.
- **로컬에서 바로 터지는 것**: `message.max.bytes` 초과 → `KafkaException(MSG_SIZE_TOO_LARGE)`, 값이 bytes/str 이 아니면 `TypeError`, 큐(`queue.buffering.max.messages`, 기본 100,000) 가 차면 `BufferError`. 셋 다 브로커까지 가지 않는다. `BufferError` 는 `poll()` 로 비우고 재시도하는 게 정석.
- **브로커 쪽 실패는 콜백으로, 그것도 늦게**: 없는 토픽에 보내면 예외가 아니라 메타데이터를 기다리며 큐에 남고, `message.timeout.ms`(기본 300,000 = 5분) 가 지나야 `_MSG_TIMED_OUT` 로 콜백이 온다. 테스트/운영에서 "안 보내지는데 에러도 없다" 의 원인.
- **key → 파티션**: 같은 key 는 항상 같은 파티션 (파티션 수가 바뀌기 전까지). 기본 `partitioner=consistent_random` 은 CRC32 해시라 Java 클라이언트의 murmur2 와 **다른 파티션** 에 배정한다. Java producer/Kafka Streams/Connect 와 섞어 쓰면 `partitioner=murmur2_random` 으로 맞춘다. 테스트는 murmur2 를 직접 구현해 60개 key 가 전부 일치함을 확인했다.
- **key 없음 → sticky**: 무작위가 아니라 `sticky.partitioning.linger.ms`(기본 `linger.ms` 의 2배) 동안 한 파티션에 몰아 보내 배치를 키운다. 0 으로 두면 메시지마다 무작위.
- **배치**: `linger.ms` 동안 모아서 한 배치로 보낸다. 500ms 면 50개가 `baseOffset: 0 lastOffset: 49` 한 배치, 하나씩 flush 하면 배치 20개. 배치 하나가 브로커 디스크에 그대로 한 레코드 배치로 놓인다 (압축도 배치 단위, 12장).
- **헤더/타임스탬프**: `headers=[("k", b"v"), ("k2", None)]`, `timestamp=ms`. 타임스탬프를 안 주면 클라이언트 현재 시각. 토픽 `message.timestamp.type=LogAppendTime` 이면 브로커가 덮어쓴다.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_02_producer.py -v
uv run python -c "
from confluent_kafka import Producer
p = Producer({'bootstrap.servers': '127.0.0.1:19092', 'message.timeout.ms': 2000})
p.produce('no-such-topic', value='x', on_delivery=lambda e, m: print('callback:', e))
print('produce returned, queue =', len(p)); print('left =', p.flush(5))"
```

## 헷갈렸던 점 / 함정
- **전달 보고의 `Message` 에는 헤더가 없다** (`headers()` → `None`). 헤더는 consumer 쪽 메시지에서만 보인다. 타임스탬프/오프셋/파티션은 전달 보고에도 있다.
- **메타데이터 전 메시지는 sticky 가 안 먹는다**: producer 를 만들자마자 보내면 토픽 메타데이터가 오기 전이라 첫 메시지들이 파티션 6개에 흩어진다. 테스트는 `producer.list_topics(topic)` 으로 먼저 메타데이터를 받았다. 운영에서는 첫 몇 개만 그러니 무시해도 되지만, "key 없는 메시지가 한 파티션에 모인다" 를 검증할 때는 주의.
- 콜백에서 예외를 던지면 `poll()` 호출부로 전파된다. 콜백은 가볍게.
- `flush()` 는 큐가 빌 때까지 **블로킹** 한다. 메시지마다 flush 하면 배치가 1개짜리가 되어 처리량이 급락한다 (테스트의 `nolinger` 토픽: 20개 = 배치 20개).

## 오해 → 실제 (테스트로 확인)
- **오해**: 없는 토픽에 보내면 콜백에 `UNKNOWN_TOPIC_OR_PART` 가 바로 온다.
  **실제**: 메타데이터를 기다리며 큐에 남고(`flush(3)` 이 1을 돌려줌), `message.timeout.ms` 뒤에 `_MSG_TIMED_OUT` 로 온다. (`test_errors_arrive_in_the_callback_not_as_exceptions`)
- **오해**: 전달 보고 콜백의 `msg.headers()` 로 보낸 헤더를 확인할 수 있다.
  **실제**: `None`. consumer 로 읽어야 보인다. (`test_headers_and_timestamp`)
- **오해**: `sticky.partitioning.linger.ms` 만 크게 주면 key 없는 200개가 한 파티션에 간다.
  **실제**: 메타데이터가 없는 상태에서 보낸 첫 메시지들은 6개 파티션에 흩어졌다. 메타데이터를 먼저 받으면 200개 전부 한 파티션. (`test_null_key_is_sticky_per_batch`)
- 맞은 예측: 기본 파티셔너가 Java 와 다르다(60개 중 20개 이상 다른 파티션), 콜백은 poll 안에서만, 큐가 차면 `BufferError`, linger 가 배치 수를 결정.

## 스스로 답해볼 질문
1. Java 로 쓴 서비스가 `user_id` 로 파티션을 나누고, Python 배치가 같은 토픽에 쓴다. 기본 설정이면 어떤 문제가 생기나? 설정 하나로 고치려면?
2. 초당 10만 건을 보내는 producer 가 `flush()` 를 매 건 부르면 어떻게 되나? `poll(0)` 과 뭐가 다른가?
3. `message.timeout.ms` 를 5초로 줄이면 어떤 상황에서 메시지가 유실되나? (06장 `delivery.timeout.ms` 와 함께)

## 대응 테스트
- [tests/test_02_producer.py](../tests/test_02_producer.py)

## 참고
- Producer API: https://docs.confluent.io/kafka-clients/python/current/api.html#producer
- librdkafka 설정 (`partitioner`, `linger.ms`, `sticky.partitioning.linger.ms`, `message.timeout.ms`): https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
- Java 기본 파티셔너 (murmur2): https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/producer/internals/BuiltInPartitioner.java
- Kafka producer 설계 (배치/sticky): https://kafka.apache.org/documentation/#design_asyncsend
