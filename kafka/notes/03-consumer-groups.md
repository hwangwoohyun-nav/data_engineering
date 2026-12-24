# 03. Consumer 와 consumer group

**한 줄 요약**: Kafka 는 큐가 아니라 로그다. **그룹 안** 에서는 파티션을 멤버끼리 나눠 갖고(한 파티션은 한 멤버만), **그룹끼리** 는 서로 모르는 채 같은 데이터를 각자 읽는다. 그래서 파티션 수가 한 그룹의 병렬도 상한이다.

## 핵심 개념
- **`subscribe([topic])` + `group.id`**: 브로커의 group coordinator 에 join 해서 파티션을 할당받는다. 할당은 **`poll()` 을 돌려야** 진행된다 (join/sync 가 poll 안에서 일어난다). `assignment()` 는 그 뒤에야 채워진다.
- **분배**: 3 파티션 / 2 멤버 → 2+1. 4 멤버 / 2 파티션 → 2명은 빈 할당. 메시지는 그룹 안에서 정확히 한 멤버에게만 간다. `describe_consumer_groups` 로 `state=STABLE`, 멤버 수, `partition_assignor`(기본 `range`) 를 본다.
- **그룹 독립**: 다른 `group.id` 두 개가 같은 토픽을 구독하면 둘 다 전부 읽는다. 각 그룹의 진행 위치(커밋 오프셋)는 `__consumer_offsets` 에 그룹별로 따로 저장된다 (04장).
- **`auto.offset.reset`**: 그 그룹의 커밋이 **없을 때** 어디서 시작할지. `earliest` = 처음부터, `latest`(기본) = 할당 **이후** 에 도착하는 것부터. 커밋이 있으면 이 설정은 무시된다.
- **`assign([TopicPartition(t, p, offset)])`**: 그룹 프로토콜을 건너뛰고 내가 고른 파티션을 내가 고른 오프셋부터 읽는다. 리밸런스가 없고 즉시 할당된다. 디버깅, 재처리, 파티션 1개짜리 단독 소비에 쓴다. `group.id` 는 커밋 저장용으로만 쓰인다.
- **멤버 이탈**: `close()` 는 LeaveGroup 을 보내 즉시 리밸런스가 일어나고 남은 멤버가 파티션을 넘겨받는다. 크래시(close 없음)면 `session.timeout.ms`(기본 45초) 뒤에야 빠진다 (08장).
- **`poll(timeout)`**: 메시지 하나 또는 `None`(타임아웃). `consume(n, timeout)` 은 여러 개. 메시지의 `error()` 가 None 인지 확인하고 쓴다.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_03_consumer_groups.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group <그룹>
```

## 헷갈렸던 점 / 함정
- **`latest` + "구독하자마자 produce"** 는 메시지를 놓친다. `subscribe()` 는 비동기라 할당이 끝나기 전에 보낸 메시지는 "할당 이전" 으로 취급돼 안 보인다. 테스트에서 구독 전 5개 + 구독 직후 5개는 안 보이고, 할당을 기다린 뒤 보낸 3개만 오프셋 10 부터 읽혔다. 통합 테스트가 간헐적으로 실패하는 흔한 이유. `earliest` 를 쓰거나 할당(`assignment()` 또는 `on_assign`)을 기다린다.
- `ConsumerGroupState` 는 `confluent_kafka.admin` 이 아니라 `confluent_kafka` 최상위에 있다.
- 파티션보다 멤버가 많으면 그냥 논다. 에러도 경고도 없다. "consumer 를 늘렸는데 처리량이 안 는다" 의 1순위 원인.
- `drain()` 처럼 "n 개 받을 때까지" 기다리는 루프는 메시지가 그보다 적으면 타임아웃까지 기다린다. 테스트 시간이 늘면 이것부터 의심.

## 오해 → 실제 (테스트로 확인)
- 예측(그룹 내 분배, 노는 멤버, 그룹 독립, latest 가 할당 전 메시지를 놓침, assign 은 즉시 할당, close 시 즉시 리밸런스)이 전부 맞았다. 핵심 질문 "consumer 가 파티션보다 많으면?" → 남는 멤버는 할당 0개로 논다. (`test_more_consumers_than_partitions_leaves_some_idle`)

## 스스로 답해볼 질문
1. 같은 토픽을 "실시간 알림" 서비스와 "일 배치 집계" 가 둘 다 읽어야 한다. 그룹을 어떻게 잡나? 한쪽이 느리면 다른 쪽에 영향이 있나?
2. 파티션 6개 토픽을 consumer 10개로 읽고 있다. 처리량을 올리려면 무엇을 바꿔야 하나? 바꾸면 무엇이 깨질 수 있나? (01장 key 매핑)
3. `assign()` 으로 읽는 consumer 두 개가 같은 `group.id` 로 같은 파티션을 읽으면 무슨 일이 생기나?

## 대응 테스트
- [tests/test_03_consumer_groups.py](../tests/test_03_consumer_groups.py)

## 참고
- Consumer 개념 (그룹, 파티션 할당): https://kafka.apache.org/documentation/#intro_consumers
- Consumer API: https://docs.confluent.io/kafka-clients/python/current/api.html#consumer
- `auto.offset.reset`, `partition.assignment.strategy`, `session.timeout.ms`: https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
