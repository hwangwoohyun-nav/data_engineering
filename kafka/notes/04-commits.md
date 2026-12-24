# 04. 오프셋 커밋과 전달 보장

**한 줄 요약**: 커밋 오프셋은 "**다음에 읽을 위치**" 를 그룹 이름으로 브로커(`__consumer_offsets`)에 저장한 것이다. **처리 후 커밋** 하면 크래시 때 중복(at-least-once), **처리 전 커밋** 하면 유실(at-most-once). 기본 auto commit 은 "poll 한 것 = 처리한 것" 으로 간주하므로 처리 중 죽으면 유실도 중복도 가능하다.

## 핵심 개념
- **커밋 값 = 메시지 오프셋 + 1**: `commit(message=m)` 에서 m.offset()=4 면 저장되는 건 5. `position()` 은 로컬 "다음 읽을 위치", `committed()` 는 브로커에 저장된 값(없으면 `-1001` = OFFSET_INVALID). admin 으로는 `list_consumer_group_offsets`.
- **auto commit (기본 `enable.auto.commit=true`, `auto.commit.interval.ms=5000`)**: `poll()` 안에서 주기적으로 "지금까지 poll 로 가져간 위치" 를 커밋한다. `close()` 도 커밋한다. 처리 여부는 모른다.
- **크래시 시나리오** (별도 프로세스에서 `os._exit` 로 close 없이 죽임):
  - 커밋 주기 전에 죽음 → 다음 멤버가 **전부 다시 읽는다** (중복).
  - 커밋 주기 뒤에 죽음 → 커밋 지점부터 이어 읽는다.
  - 죽은 멤버는 `session.timeout.ms`(기본 45초) 동안 파티션을 쥐고 있어 그동안 아무도 못 읽는다 (테스트는 6초 = 브로커 허용 최소 `group.min.session.timeout.ms`).
- **at-most-once**: `enable.auto.commit=false` 로 두고 poll 직후 `commit()` → 처리 중 죽으면 다시 안 온다.
- **at-least-once 정석**: `enable.auto.commit=false` + 처리 끝난 뒤 `commit(asynchronous=False)`. 또는 더 가볍게 **`enable.auto.offset.store=false` + 처리 후 `store_offsets(message=m)`**: auto commit 이 "store 한 데까지만" 커밋한다. 10개 poll 하고 6개 store 하면 커밋은 6, `close()` 도 6.
- **중복은 받는 쪽에서 처리**: at-least-once 가 기본이므로 소비 로직을 멱등하게(키 upsert, 처리 ID 기록) 만든다. 진짜 "정확히 한 번" 은 07장 트랜잭션.
- `commit(asynchronous=False)` 는 결과(`[TopicPartition(offset=...)]`)를 돌려주고 실패 시 예외. 비동기는 `None` 을 돌려주고 결과는 `on_commit` 콜백으로.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_04_commits.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
# CURRENT-OFFSET(커밋) / LOG-END-OFFSET / LAG 열을 본다 (11장)
```

## 헷갈렸던 점 / 함정
- **`close()` 없이 죽으면 커밋도 없고 리밸런스도 늦다**: Python 객체가 정상 소멸되면 librdkafka 가 close 를 대신 해 주므로(커밋+LeaveGroup) 테스트에서 "크래시" 를 흉내 내려면 별도 프로세스 + `os._exit` 가 필요했다. 첫 시도는 session.timeout 기본값 45초 때문에 테스트 하나에 45초가 걸렸다.
- auto commit 의 커밋 시점은 "interval 이 지난 뒤의 **다음 poll**" 이다. poll 을 멈추면 커밋도 멈춘다.
- `ConsumerGroupTopicPartitions` 도 `confluent_kafka` 최상위에 있다 (`admin` 이 아니라).
- `commit(message=m)` 은 "이 메시지까지 처리했다" 는 뜻이라 +1 을 저장한다. 직접 `offsets=[TopicPartition(t, p, off)]` 로 커밋할 때 off 에 메시지 오프셋을 그대로 넣으면 그 메시지를 한 번 더 읽는다.

## 오해 → 실제 (테스트로 확인)
- 예측(커밋 = +1, auto commit 은 처리와 무관, 커밋 전 크래시 = 중복, 처리 전 커밋 = 유실, store_offsets 패턴, close 가 커밋)이 전부 맞았다.
- 예측 못 한 것: 크래시한 멤버가 `session.timeout.ms` 동안 파티션을 쥐고 있어 다음 멤버가 그만큼 기다린다. 중복보다 먼저 체감되는 건 "45초 동안 아무것도 안 읽힘" 이다. (`test_crash_before_auto_commit_redelivers_all` 의 `> 5` 초 assert)

## 스스로 답해볼 질문
1. 메시지를 DB 에 insert 하고 커밋하는 consumer 가 insert 직후 죽었다. 재시작하면 무슨 일이 생기나? insert 를 어떻게 바꿔야 하나?
2. `auto.commit.interval.ms` 를 100 으로 줄이면 중복이 사라지나? 유실 가능성은?
3. 처리 결과를 다른 토픽에 쓰는 consumer 라면 "처리 후 커밋" 만으로 중복 없는 출력이 되나? (07장)

## 대응 테스트
- [tests/test_04_commits.py](../tests/test_04_commits.py)

## 참고
- Consumer offsets / 전달 보장: https://kafka.apache.org/documentation/#semantics
- `enable.auto.commit`, `enable.auto.offset.store`, `session.timeout.ms`: https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
- librdkafka 소비자 오프셋 관리 설명: https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#offset-management
