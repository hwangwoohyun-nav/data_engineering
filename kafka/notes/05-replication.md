# 05. 복제와 ISR

**한 줄 요약**: 파티션마다 리더 1 + 팔로워 N-1 이 있고, 리더를 따라잡은 복제본 집합이 **ISR** 이다. 리더가 죽으면 컨트롤러가 ISR 안에서 새 리더를 뽑아 쓰기/읽기가 이어진다(약 10초). RF=1 이면 그 브로커가 죽는 순간 파티션은 사라진 것과 같다. 돌아온 브로커는 ISR 에 다시 들어가지만 리더 자리는 돌려받지 않는다.

## 핵심 개념
- **`replication_factor=3`**: `describe_topics` 의 파티션마다 `leader`, `replicas=[1,2,3]`, `isr=[1,2,3]`. 브로커 수보다 큰 RF 는 `INVALID_REPLICATION_FACTOR`.
- **리더 크래시** (`docker kill` = SIGKILL): 브로커가 `broker.session.timeout.ms`(9초) 동안 하트비트를 못 보내면 컨트롤러가 **fencing** 하고, 그 브로커가 리더였던 파티션마다 ISR 에서 새 리더를 뽑는다. ISR 은 `[1,2,3]` → 살아 있는 2개. 그동안 producer 는 `NOT_LEADER_OR_FOLLOWER` 를 받고 메타데이터를 갱신해 재시도한다 (06장).
- **돌아오면**: 팔로워로 합류해 따라잡은 뒤 ISR 에 다시 들어간다 (테스트에서 약 5초). 리더는 그대로다. 원래 리더(preferred leader)로 되돌리는 건 `leader.imbalance.check.interval.seconds`(300초) 주기 또는 `kafka-leader-election.sh` 수동.
- **RF=1**: 유일한 복제본의 브로커가 죽으면 리더 없음 (`leader=-1`), produce 는 `message.timeout.ms` 뒤 실패. 복제는 처리량이 아니라 **가용성** 을 사는 것.
- **KRaft 컨트롤러**: 3 노드 쿼럼. 리더(진짜 컨트롤러)가 죽으면 남은 2 노드가 새 리더를 뽑는다 (과반 필요: 3 중 2). `kafka-metadata-quorum.sh describe --status` 의 `LeaderId` 가 그것. **클라이언트 메타데이터의 `controller`** 는 KRaft 에서는 응답한 브로커가 임의로 채우는 값이라 호출마다 바뀐다. 진짜 컨트롤러는 클라이언트에게 숨겨져 있다.
- `min.insync.replicas` 는 토픽/브로커 설정으로 "acks=all 쓰기가 성공하려면 ISR 이 최소 몇 개여야 하나". 여기서는 기본 1. 06장에서 올려 본다.

## 실습 순서
```bash
cd kafka && docker compose -f docker-compose.cluster.yml up -d --wait
uv run pytest tests/test_05_replication.py -v          # 약 1분 (브로커를 세 번 죽였다 살린다)
docker exec learn-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rf3 --partitions 3 --replication-factor 3
docker exec learn-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic rf3
docker kill learn-kafka-2 && sleep 12
docker exec learn-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic rf3   # Leader/Isr 변화
docker exec learn-kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
docker start learn-kafka-2
```

## 헷갈렸던 점 / 함정
- **AdminClient 의 낡은 메타데이터**: 죽은 브로커를 '컨트롤러' 로 기억한 클라이언트는 `topic.metadata.refresh.interval.ms`(기본 5분) 동안 모든 admin 요청에 `_TIMED_OUT "Timed out waiting for controller"` 를 낸다. 테스트는 2초로 줄여 한 번만 실패하고 회복하게 했다. producer/consumer 는 에러를 받으면 즉시 갱신하지만 admin 은 그런 트리거가 없다.
- **AdminClient 를 0.5초마다 새로 만들면 멈춘다**: 처음엔 관찰마다 새 클라이언트를 만들었는데 librdkafka 핸들이 쌓이며 `future.result()` 가 영원히 안 돌아왔다. 세션에 하나만 두고 `result(timeout=)` 로 묶는다.
- `request_timeout` 을 줘도 future 가 그 시간에 끝난다는 보장이 없다. 항상 `result(timeout=...)` 와 함께.
- `(s := f()) if s[0] ... else None` 는 조건식이 먼저 평가돼 `UnboundLocalError`. 같은 실수를 두 번 했다. 작은 함수로 쓴다.
- SIGTERM(`docker stop`) 은 **controlled shutdown** 이라 리더를 먼저 넘기고 죽어 fencing 대기가 없다. 크래시를 흉내 내려면 `docker kill`.

## 오해 → 실제 (테스트로 확인)
- **오해**: `describe_cluster().controller` 가 KRaft 컨트롤러다.
  **실제**: 호출 10번에 서로 다른 id 가 나온다. 진짜 쿼럼 리더는 `kafka-metadata-quorum.sh` 로만 보인다. (`test_client_visible_controller_is_not_the_kraft_leader`)
- **오해**: 브로커를 죽이면 컨트롤러가 바로(1~2초) 알아챈다.
  **실제**: 약 10초(`broker.session.timeout.ms=9000`) 뒤 fencing. 그 전까지 메타데이터는 죽은 브로커를 리더로 보여 준다. (`kill` 픽스처의 대기)
- 맞은 예측: ISR 에서 새 리더, ISR 축소→복구, 리더는 돌아온 브로커에게 안 넘어감, RF=1 은 리더 없음, 쿼럼 3 중 2 로 새 리더 선출.

## 스스로 답해볼 질문
1. 브로커 3대, RF=3 토픽에서 브로커 2대가 동시에 죽으면 쓰기가 되나? KRaft 쿼럼은? (과반)
2. RF=2 와 RF=3 의 차이를 "동시에 죽어도 되는 브로커 수" 로 말해 보라. `min.insync.replicas=2` 와 조합하면?
3. 돌아온 브로커가 ISR 에 다시 들어가는 조건은? 따라잡지 못하면 무슨 일이 생기나? (`replica.lag.time.max.ms`)

## 대응 테스트
- [tests/test_05_replication.py](../tests/test_05_replication.py)

## 참고
- 복제 설계: https://kafka.apache.org/documentation/#replication
- KRaft 와 컨트롤러 쿼럼: https://kafka.apache.org/documentation/#kraft
- `broker.session.timeout.ms`, `min.insync.replicas`, `leader.imbalance.check.interval.seconds`: https://kafka.apache.org/documentation/#brokerconfigs
- librdkafka `topic.metadata.refresh.interval.ms`: https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
