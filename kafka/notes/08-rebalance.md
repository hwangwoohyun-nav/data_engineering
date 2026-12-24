# 08. 리밸런스 심화

**한 줄 요약**: 리밸런스는 멤버가 들고 나거나 "죽은 것으로 판정" 될 때 파티션을 다시 나누는 일이다. 기본 **eager** 는 모두가 전부 내놓고(stop-the-world) 다시 받고, **cooperative-sticky** 는 옮기는 파티션만 내놓는다. `max.poll.interval.ms` 안에 poll 을 안 하면 하트비트가 살아 있어도 쫓겨난다. static membership 은 짧은 재시작 때 리밸런스를 피한다.

## 핵심 개념
- **콜백**: `subscribe(topics, on_assign=, on_revoke=, on_lost=)`. `on_assign` 의 파티션은 offset=-1001(INVALID, 커밋/`auto.offset.reset` 을 따름). 콜백 안에서 `tp.offset` 을 바꾸고 `c.assign(parts)` 하면 그 오프셋부터 읽는다 (재처리/리플레이에 쓴다).
- **eager (range, roundrobin)**: 멤버 B 가 합류하면 A 는 `revoke {0,1,2,3}` → `assign {2개}`. revoke~assign 사이 A 는 아무것도 못 읽는다. 멤버가 많고 자주 들락거리면 이 공백이 쌓인다.
- **cooperative-sticky**: A 는 `revoke {2개}` 만 받고 나머지 2개는 계속 읽는다. 2단계 프로토콜이라 B 는 1라운드에 `assign set()`, A 가 내놓은 뒤 2라운드에 `assign {2개}`. 설정은 `partition.assignment.strategy=cooperative-sticky`, 그룹 전원이 같아야 한다 (섞으면 eager 로 동작).
- **static membership (`group.instance.id`)**: static 멤버의 `close()` 는 LeaveGroup 을 보내지 않는다. `session.timeout.ms` 안에 같은 id 로 돌아오면 **같은 파티션을 그대로** 받고 다른 멤버는 콜백조차 안 받는다. 배포/재시작이 잦은 서비스용. 돌아오지 않으면 session.timeout 뒤에야 리밸런스.
- **`max.poll.interval.ms`** (기본 300초): 하트비트는 백그라운드 스레드가 보내므로 "처리가 느려 poll 을 못 하는" 상황은 session.timeout 으로 못 잡는다. 그래서 poll 간격을 따로 감시한다. 초과하면 librdkafka 가 스스로 그룹을 떠나고, 다음 `poll()` 이 `_MAX_POLL_EXCEEDED` 에러 메시지를 돌려주며, 그다음 poll 에서 `on_lost` (revoke 가 아니다) 가 불리고 곧바로 재가입한다. 그 사이 다른 멤버가 파티션을 가져가 처리 중이던 메시지는 **중복 처리** 된다.
- `session.timeout.ms`(기본 45초, 브로커 최소 6초) 는 "하트비트가 끊긴" 멤버를, `max.poll.interval.ms` 는 "poll 이 끊긴" 멤버를 잡는다. 둘은 다른 장애다.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_08_rebalance.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group <그룹> --members --verbose
```

## 헷갈렸던 점 / 함정
- "할당이 끝났다" 를 `sum(len(assignment)) == 전체` 로 판정하면 eager 에서 A 가 아직 4개를 들고 B 가 0개인 순간도 통과한다. 모든 멤버가 1개 이상인지도 본다.
- `on_lost`/`on_revoke` 콜백은 **poll 안에서** 실행된다. 콜백을 기다리는 루프가 poll 을 안 하면 영원히 안 온다.
- static 테스트에서 "A 가 리밸런스를 안 겪었다" 를 전체 revoke 목록으로 확인하면 B 가 처음 합류했을 때의 revoke 가 걸린다. 재시작 **이후** 이벤트만 센다.
- cooperative 로 바꿀 때 롤링 배포하면 eager 와 cooperative 멤버가 섞이는 구간이 생긴다. librdkafka 는 이 경우 eager 로 떨어진다. Java 는 두 전략을 나란히 적는 2단계 배포가 필요하다.

## 오해 → 실제 (테스트로 확인)
- **오해**: cooperative 에서 새 멤버 B 는 바로 2개를 받는다.
  **실제**: 먼저 빈 할당(`set()`)을 받고, A 가 revoke 한 뒤 2라운드에 받는다. (`test_cooperative_sticky_revokes_only_what_moves`)
- **오해**: max.poll 초과 시 `on_lost` 가 에러 메시지와 같은 poll 에서 불린다.
  **실제**: 에러 메시지가 먼저, 콜백은 그다음 poll 에서. (`test_exceeding_max_poll_interval_kicks_the_member`)
- 맞은 예측: eager 는 전부 revoke, static 재시작은 리밸런스 없음, 초과 시 `_MAX_POLL_EXCEEDED` + lost, on_assign 에서 오프셋 덮어쓰기.

## 스스로 답해볼 질문
1. 메시지 하나 처리에 10분 걸리는 배치형 consumer 가 있다. 어떤 설정을 얼마로 두어야 쫓겨나지 않나? 그 대가는?
2. 쿠버네티스에서 pod 가 재시작될 때 리밸런스를 피하려면 어떤 설정과 어떤 값(session.timeout 과의 관계)이 필요한가?
3. 리밸런스 중 `on_revoke` 에서 해야 할 일은? (04장 커밋과 연결)

## 대응 테스트
- [tests/test_08_rebalance.py](../tests/test_08_rebalance.py)

## 참고
- Consumer 리밸런스 프로토콜 (KIP-429 cooperative): https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol
- Static membership (KIP-345): https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+consumer+membership+to+reduce+rebalances
- `max.poll.interval.ms`, `session.timeout.ms`, `group.instance.id`, `partition.assignment.strategy`: https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
- confluent-kafka 리밸런스 콜백: https://docs.confluent.io/kafka-clients/python/current/api.html#confluent_kafka.Consumer.subscribe
