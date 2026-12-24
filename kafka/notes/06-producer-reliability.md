# 06. Producer 신뢰성: acks, 멱등, min.insync.replicas

**한 줄 요약**: `acks` 는 "누가 썼다고 해야 성공으로 칠 것인가", `min.insync.replicas` 는 "acks=all 이 성공하려면 ISR 이 최소 몇 개", `enable.idempotence` 는 "재시도해도 중복·순서 바뀜 없음". 셋을 같이 켜야(`acks=all` + `min.insync.replicas=2` + 멱등) 브로커 하나가 죽어도 유실·중복 없이 쓴다. 그리고 "성공 콜백" 과 "consumer 에게 보임" 은 다른 사건이다.

## 핵심 개념
- **`acks=0`**: 보내고 끝. 전달 보고의 `offset()` 이 `None`. 유실돼도 모른다. **`acks=1`**: 리더가 디스크(페이지 캐시)에 쓰면 성공. 리더가 바로 죽으면 유실. **`acks=all`(-1)**: ISR 전부가 쓰면 성공. 멱등 producer 는 이걸 강제한다.
- **`min.insync.replicas`**: 토픽에 3 을 걸고 브로커 하나를 죽여 ISR 이 2 가 되면 `acks=all` 쓰기는 `NOT_ENOUGH_REPLICAS`. 유실 대신 **실패를 돌려준다** 는 게 핵심. 운영 정석은 RF=3 + `min.insync.replicas=2` (한 대 죽어도 쓰기 가능, 두 대 죽으면 쓰기 거부).
- **재시도 가능 에러는 숨는다**: `NOT_ENOUGH_REPLICAS` 는 retriable 이라 기본(`retries=무한`) 설정에서는 `message.timeout.ms`(=`delivery.timeout.ms`) 까지 재시도만 하다가 `_MSG_TIMED_OUT` 으로 보고된다. 원인은 librdkafka 로그에만 남는다. `retries=0` 으로 두면 원래 에러가 콜백에 그대로 온다.
- **`enable.idempotence=true`**: producer 가 PID + 시퀀스 번호를 붙여 브로커가 중복을 걸러 낸다. `acks=all`, `max.in.flight.requests.per.connection<=5`, `retries=무한` 이 강제되고 어기면 **Producer 생성 시점에** `KafkaException`. 리더를 죽이며 3,000개를 보내도(재시도 포함) 중복·빠짐·순서 바뀜 없이 들어갔다. 비용은 거의 없으니 항상 켠다 (Java 클라이언트는 3.0 부터 기본 true, librdkafka 는 아직 false).
- **acks=1 의 "성공" 은 consumer 에게 보임을 뜻하지 않는다**: ISR < `min.insync.replicas` 인 동안 리더는 acks=1 쓰기를 받아 주지만(오프셋 1 할당) **high watermark 를 올리지 않는다** (Kafka 4.x, KIP-966 ELR 규칙). `get_watermark_offsets` 는 `(0, 1)`, consumer 는 `ok` 만 본다. 죽은 브로커가 돌아와 ISR 이 차면 HW 가 2 가 되고 그제야 보인다.

## 실습 순서
```bash
cd kafka && docker compose -f docker-compose.cluster.yml up -d --wait
uv run pytest tests/test_06_producer_reliability.py -v     # 약 1분
# 손으로: min.insync.replicas=3 토픽에 acks=all 로 쓰다가 브로커 하나를 죽여 본다
docker exec learn-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic strict --replication-factor 3 --partitions 1 --config min.insync.replicas=3
docker kill learn-kafka-2 && sleep 12
docker exec -i learn-kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic strict --request-required-acks all <<< "x"   # NotEnoughReplicasException
docker start learn-kafka-2
```

## 헷갈렸던 점 / 함정
- 리더를 죽인 **직후** 에 `get_watermark_offsets` 를 부르면 `OFFSET_NOT_AVAILABLE "Leader high watermark is not caught up"` 이 날 수 있다 (새 리더가 팔로워 fetch 를 받기 전). 테스트는 팔로워를 죽여 결정적으로 만들었다.
- 전달 보고의 `KafkaError.retriable()` 은 최종 보고 시점엔 False 다. "재시도 가능했던 에러" 인지는 에러 코드로 판단.
- `enable.idempotence` 는 **파티션 안** 의 중복만 막는다. producer 프로세스가 재시작되면 PID 가 바뀌어 다시 보낸 메시지는 중복이다. 재시작을 넘어서는 보장은 07장 트랜잭션.
- `kill` 픽스처(05장) 를 `from test_05_replication import kill` 로 가져다 썼다. pytest 는 import 된 픽스처도 인식한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: acks=0 의 전달 보고 오프셋은 -1 이다.
  **실제**: `None`. (`test_acks_levels`)
- **오해**: ISR 이 모자라면 콜백에 `NOT_ENOUGH_REPLICAS` 가 온다.
  **실제**: 기본 설정에선 재시도만 하다 `_MSG_TIMED_OUT`. `retries=0` 일 때만 원 에러가 보인다. (`test_min_insync_replicas_rejects_acks_all_when_isr_is_too_small`)
- **오해**: acks=1 로 성공한 메시지는 바로 읽을 수 있다.
  **실제**: ISR < min.insync.replicas 인 동안 HW 가 멈춰 consumer 에게 안 보인다. ISR 복구 뒤에 보인다. (같은 테스트)
- 맞은 예측: 멱등 + acks=1 은 생성 거부, 리더 failover 중 3,000개 중복·빠짐 없음.

## 스스로 답해볼 질문
1. RF=3, `min.insync.replicas=2`, `acks=all` 에서 브로커 1대가 죽었다. 쓰기는? 2대가 죽었다면? 그때 `acks=1` 로 바꾸면 무엇을 얻고 무엇을 잃나?
2. `delivery.timeout.ms` 를 10초로 줄인 producer 가 리더 failover(약 10초) 를 만나면 무슨 일이 생기나? 그 메시지는 유실인가 중복인가?
3. 멱등 producer 를 쓰는 서비스가 배포로 재시작됐다. 재시작 직전 콜백을 못 받은 메시지를 다시 보내면 중복인가?

## 대응 테스트
- [tests/test_06_producer_reliability.py](../tests/test_06_producer_reliability.py)

## 참고
- `acks`, `enable.idempotence`, `delivery.timeout.ms` (Java 문서, 의미는 같다): https://kafka.apache.org/documentation/#producerconfigs
- librdkafka 멱등 producer 설명: https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#idempotent-producer
- `min.insync.replicas`: https://kafka.apache.org/documentation/#topicconfigs_min.insync.replicas
- KIP-966 (ELR, HW 와 min.insync.replicas): https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas
