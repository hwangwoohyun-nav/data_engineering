# 09. 보존과 compaction

**한 줄 요약**: Kafka 는 메시지를 하나씩 지우지 않는다. `cleanup.policy=delete` 는 **세그먼트 파일을 통째로** 지우고(low watermark 가 뛴다), `compact` 는 inactive 세그먼트를 다시 써서 **key 별 최신 값만** 남긴다(오프셋은 그대로, 중간이 빈다). 둘 다 세그먼트 단위라 "언제 지워지나" 는 `segment.ms/bytes` 에 달려 있다.

## 핵심 개념
- **세그먼트**: 파티션 로그는 `<첫오프셋>.log` 파일들. 마지막(active) 세그먼트에만 쓴다. `segment.ms`(기본 7일) 또는 `segment.bytes`(1GB) 를 넘기면 **다음 쓰기 때** 새 세그먼트를 연다.
- **delete 정책**: `retention.ms`(7일)/`retention.bytes` 를 넘긴 세그먼트를 `log.retention.check.interval.ms`(5분) 마다 지운다. old0..4 가 든 세그먼트 0 이 사라지면 low watermark 가 5 로 뛴다. 디스크 파일은 `file.delete.delay.ms`(60초) 뒤에 실제 삭제.
- **active 세그먼트도 지워진다**: 쓰기가 멈춘 토픽은 active 세그먼트가 retention 을 넘기면 브로커가 **롤링한 뒤 지워** 빈 세그먼트만 남는다 (`(6, 6)`). 다시 쓰면 오프셋은 6 부터 이어진다.
- **지워진 오프셋을 읽으면**: `auto.offset.reset=earliest` 면 에러 없이 low watermark 로 **조용히** 옮겨 간다. `error` 로 두면 `_AUTO_OFFSET_RESET` 에러 메시지. "consumer 가 오래 멈췄다 돌아와 유실을 알아채야" 하면 `error` 또는 lag 모니터링(11장).
- **compact 정책**: cleaner 스레드가 inactive 세그먼트를 읽어 key 별 마지막 값만 새 세그먼트에 쓴다. `[k1 v1, k2 v1, k1 v2, k3 v1, k1 v3, k2 ∅]` → `[k3 v1 @3, k1 v3 @4, k2 ∅ @5]`. 오프셋 0,1,2 는 빈 구멍. low watermark 는 0 그대로.
- **tombstone** (value=None): "이 key 삭제" 표시. 첫 정리에선 남겨 두고(consumer 가 삭제를 볼 수 있게), `delete.retention.ms`(24시간) 가 지난 **다음 정리** 에서 없앤다.
- **정리 조건**: `min.cleanable.dirty.ratio`(0.5) 이상 더러워졌거나 `max.compaction.lag.ms` 를 넘긴 dirty 데이터가 있을 때. 새 데이터가 없으면 cleaner 는 돌지 않는다 (tombstone 제거도 안 된다).
- **compact 토픽 = 상태 테이블**: user0..2 의 balance 를 30번 갱신한 뒤 새 consumer 가 처음부터 읽으면 최신 3개만 받는다. 변경 이력은 없다. Kafka Streams/Connect 가 상태·오프셋을 저장하는 방식이고 `__consumer_offsets` 도 compact 토픽이다.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait            # 정리 주기를 1초로 줄인 설정 (compose 주석 참고)
uv run pytest tests/test_09_retention_compaction.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name <토픽> --describe
docker exec learn-kafka ls -la /var/lib/kafka/data/<토픽>-0/              # .log 파일과 .deleted
docker exec learn-kafka /opt/kafka/bin/kafka-dump-log.sh --files /var/lib/kafka/data/<토픽>-0/00000000000000000000.log --print-data-log
```

## 헷갈렸던 점 / 함정
- 테스트가 몇 초 안에 끝나도록 브로커의 `log.retention.check.interval.ms`, `log.cleaner.backoff.ms`, `log.segment.delete.delay.ms` 를 1초로 줄였다. 운영 기본값은 5분/15초/60초라 "retention 을 1시간으로 줄였는데 왜 안 지워지나" 는 대부분 **세그먼트가 안 굴러서** 다 (`segment.ms` 7일).
- compaction 은 active 세그먼트를 건드리지 않는다. "compact 토픽인데 중복 key 가 보인다" 는 정상이다. 정리 뒤에도 tombstone 은 한 번 더 남는다.
- `retention.ms` 를 아주 작게 주면 쓰기가 멈춘 토픽이 **완전히 빈다**. "active 세그먼트는 안 지운다" 고 믿고 있었다.
- `_PARTITION_EOF` 를 끝 신호로 쓰려면 `enable.partition.eof=true` 를 켜야 한다 (기본 false).

## 오해 → 실제 (테스트로 확인)
- **오해**: active 세그먼트는 retention 이 지나도 안 지운다 (쓰기가 있어야 롤링되니까).
  **실제**: 브로커가 롤링한 뒤 지운다. `(5, 6)` 이 아니라 `(6, 6)`, 빈 세그먼트 `00000000000000000006.log` 만 남는다. (`test_retention_deletes_whole_segments_not_messages`)
- **오해**: delete.retention.ms 가 지나면 tombstone 이 저절로 사라진다.
  **실제**: 새 dirty 데이터와 롤링이 있어 cleaner 가 **다시 돌아야** 사라진다. (`test_compaction_keeps_latest_value_per_key`)
- 맞은 예측: 세그먼트 단위 삭제와 low watermark 점프, earliest 로의 조용한 reset, key 별 최신값과 오프셋 구멍, compact 토픽의 스냅샷 성격.

## 스스로 답해볼 질문
1. 하루 1GB 가 쌓이는 토픽에 `retention.ms=1h` 를 걸었는데 디스크가 안 준다. 무엇부터 확인하나?
2. CDC(변경 데이터) 토픽을 compact 로 두면 무엇을 얻고 무엇을 잃나? 삭제된 행은 어떻게 표현하나?
3. `retention.bytes` 는 파티션당인가 토픽당인가? 파티션 12개 토픽에 10GB 를 걸면 최대 얼마를 쓰나?

## 대응 테스트
- [tests/test_09_retention_compaction.py](../tests/test_09_retention_compaction.py)

## 참고
- 로그 compaction 설계: https://kafka.apache.org/documentation/#compaction
- 토픽 설정 (`retention.ms`, `segment.ms`, `cleanup.policy`, `delete.retention.ms`, `min.cleanable.dirty.ratio`): https://kafka.apache.org/documentation/#topicconfigs
- 브로커 설정 (`log.retention.check.interval.ms`, `log.cleaner.backoff.ms`): https://kafka.apache.org/documentation/#brokerconfigs
