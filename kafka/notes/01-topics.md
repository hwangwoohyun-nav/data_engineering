# 01. 토픽, 파티션, 오프셋

**한 줄 요약**: 토픽은 이름일 뿐이고 실체는 **파티션** 이다. 파티션은 브로커 디스크의 `<토픽>-<번호>/` 디렉터리에 놓인 추가 전용 로그(세그먼트 파일)이고, **오프셋은 그 파티션 안의 위치** 다. 그래서 순서는 파티션 안에서만 보장되고, 파티션은 늘릴 수만 있다.

## 핵심 개념
- **토픽 = 파티션의 묶음**: `create_topics([NewTopic(name, num_partitions=3, replication_factor=1)])`. `describe_topics(TopicCollection([name]))` 로 파티션마다 `leader/replicas/isr` 를 본다. 단일 브로커라 전부 node 1 이 리더.
- **토픽 설정은 브로커 기본값을 상속**: `describe_configs` 로 보면 `retention.ms=604800000`(7일), `cleanup.policy=delete`. 토픽을 만들 때 `config={...}` 로 덮어쓴다 (09장).
- **오프셋은 파티션별, 0부터**: 3 파티션에 3개씩 보내면 각 파티션이 `[0,1,2]`. `get_watermark_offsets(tp)` 는 `(low, high)`, high 는 "다음에 쓰일 오프셋" (= 쌓인 개수, 삭제 전이라면). 전역 오프셋이나 전역 순번은 없다.
- **순서 보장은 파티션 안에서만**: 한 파티션 100개는 보낸 순서 그대로 읽힌다. 3 파티션을 한 consumer 가 읽으면 전체 순서는 섞이지만 파티션별로 보면 각각 정렬돼 있다. "같이 순서를 지켜야 하는 것들은 같은 파티션(=같은 key)" 이 설계 원칙 (02장).
- **파티션은 늘리기만**: `create_partitions([NewPartitions(name, 4)])`. 줄이면 `INVALID_PARTITIONS`. 늘려도 기존 데이터는 재분배되지 않고 새 파티션은 비어 있다. key → 파티션 매핑이 바뀌므로 "같은 key 는 같은 파티션" 이 늘리기 전후로 깨진다.
- **디스크 구조**: `/var/lib/kafka/data/<토픽>-<파티션>/00000000000000000000.log|.index|.timeindex`. 파일 이름은 그 세그먼트의 첫 오프셋. 안 쓴 파티션의 .log 는 0 바이트. `kafka-dump-log.sh --files ...` 로 배치 단위(`baseOffset`/`lastOffset`)를 볼 수 있다.
- **그룹 없이 읽기**: `Consumer.assign([TopicPartition(name, p, offset)])` 는 그룹 조정 없이 그 파티션을 그 오프셋부터 읽는다. 디버깅/검증용. 그룹으로 나눠 읽는 건 03장.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_01_topics.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic demo --partitions 3
docker exec learn-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic demo
docker exec learn-kafka ls -la /var/lib/kafka/data/demo-0
docker exec learn-kafka /opt/kafka/bin/kafka-dump-log.sh --files /var/lib/kafka/data/demo-0/00000000000000000000.log
```

## 헷갈렸던 점 / 함정
- `describe_topics` 는 `list[str]` 이 아니라 `TopicCollection([...])` 을 받는다. `list_topics()` 는 옛 메타데이터 API, `describe_topics()` 는 Admin API (ISR·설정 등 더 자세하다).
- `advertised.listeners` 를 `localhost:19092` 로 광고하면 librdkafka 가 `::1` 을 먼저 시도해 "Connection refused" 로그가 반복되고 flush 가 밀린다 (producer 가 10개를 못 보내고 종료). `127.0.0.1` 로 광고하고 `bootstrap.servers` 도 `127.0.0.1` 로.
- `Consumer.consume(n, timeout)` 은 n 개가 모이거나 timeout 이 지나면 돌아온다. 메시지가 n 개보다 적으면 timeout 만큼 기다리므로 테스트가 느려진다. 개수를 정확히 알고 부른다.
- flush 전에 produce 한 10개가 **한 배치**(`baseOffset: 0 lastOffset: 9`)로 들어갔다. `linger.ms=0`(기본)이어도 전송 스레드가 돌기 전까지 쌓인 메시지는 묶인다 (02장).

## 오해 → 실제 (테스트로 확인)
- 예측(오프셋 파티션별 0부터, 순서는 파티션 안에서만, 파티션 축소 불가, `<토픽>-<파티션>` 디렉터리)은 전부 맞았다. 틀린 건 API 형태뿐: `describe_topics([name])` 이 아니라 `TopicCollection` 이 필요했다. (`test_topic_is_a_set_of_partitions`)

## 스스로 답해볼 질문
1. 주문 이벤트의 "생성 → 결제 → 배송" 순서를 지켜야 한다. 파티션이 12개일 때 무엇을 key 로 해야 하나? 파티션을 24개로 늘리면 무슨 일이 생기나?
2. `high watermark` 가 1000 인데 `low` 가 400 이라면 무슨 뜻인가? (09장)
3. 파티션 1개짜리 토픽을 consumer 3개가 읽을 수 있나? (03장)

## 대응 테스트
- [tests/test_01_topics.py](../tests/test_01_topics.py)

## 참고
- 토픽/파티션/로그 구조: https://kafka.apache.org/documentation/#intro_concepts_and_terms , https://kafka.apache.org/documentation/#log
- 토픽 설정 목록: https://kafka.apache.org/documentation/#topicconfigs
- AdminClient API: https://docs.confluent.io/kafka-clients/python/current/api.html#adminclient
