# 11. Consumer lag 과 운영

**한 줄 요약**: lag = **high watermark − 커밋 오프셋**, 파티션마다 따로. 되돌리는 방법은 셋: 살아 있는 consumer 는 `seek()`, 멈춘 그룹은 admin 의 `alter_consumer_group_offsets`(멤버가 있으면 `UNKNOWN_MEMBER_ID` 로 거부), 시각 기준은 `offsets_for_times`. 독(poison) 메시지는 DLQ 토픽으로 보내고 커밋해야 파티션이 안 막힌다.

## 핵심 개념
- **lag 계산**: `get_watermark_offsets(tp)[1]` − `list_consumer_group_offsets(...)` 의 offset. 커밋이 없으면(-1001) 전부가 lag. `kafka-consumer-groups.sh --describe` 의 `CURRENT-OFFSET / LOG-END-OFFSET / LAG` 열과 같은 숫자. 모니터링은 이 값을 파티션별로 내보내는 것 (Burrow, kafka-lag-exporter, 또는 직접).
- **`seek(TopicPartition(t, p, offset))`**: 이 consumer 의 읽기 위치만 바꾼다. **할당이 끝난 뒤** (poll 로 메시지를 받은 뒤) 에만 가능. 커밋은 그대로이므로 다음 커밋 때 덮어쓴다.
- **admin reset**: `alter_consumer_group_offsets([ConsumerGroupTopicPartitions(group, [TopicPartition(t, p, new)])])`. 멤버가 살아 있으면 예외 대신 결과의 `topic_partitions[i].error = UNKNOWN_MEMBER_ID`, 오프셋은 그대로. consumer 를 전부 내리고 그룹이 `EMPTY` 가 된 뒤에 한다. CLI: `kafka-consumer-groups.sh --reset-offsets --to-offset 10 --execute` (`--to-datetime`, `--shift-by`, `--to-earliest` 도 있다).
- **`offsets_for_times([TopicPartition(t, p, timestamp_ms)])`**: 그 시각 **이상** 인 첫 오프셋. 이후 메시지가 없으면 -1. "어제 10시부터 다시" 재처리의 시작점. `assign` 으로 거기서부터 읽거나 admin reset 에 넣는다.
- **그룹 수명**: 멤버가 다 나가면 `EMPTY` 지만 커밋은 `offsets.retention.minutes`(7일) 동안 남는다. `delete_consumer_groups` 는 커밋까지 지워 다음 consumer 가 `auto.offset.reset` 부터 시작하게 한다.
- **DLQ 패턴**: 처리 실패한 메시지를 `<토픽>.dlq` 에 원본 key/value + 헤더(`error`, `src_topic`, `src_offset`) 로 보내고 **원본은 커밋** 한다. 안 그러면 그 메시지에서 파티션이 영원히 막힌다. 재시도 토픽(`.retry`) 을 두어 N번 재시도 후 DLQ 로 보내는 변형도 흔하다.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_11_lag_operations.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group <그룹> --topic <토픽> --reset-offsets --to-earliest --dry-run
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group <그룹> --topic <토픽> --reset-offsets --to-datetime 2026-12-24T00:00:00.000 --execute
```

## 헷갈렸던 점 / 함정
- admin 오프셋 변경의 실패는 **future 예외가 아니라** 결과 객체 안의 파티션별 `error` 다. 확인 안 하면 "바꿨는데 안 바뀜" 이 된다.
- `seek()` 를 subscribe 직후(할당 전) 부르면 `_STATE`/`_UNKNOWN_PARTITION` 에러. `on_assign` 콜백 안에서 오프셋을 바꾸는 08장 방식이 더 깔끔하다.
- lag 0 이 "다 처리했다" 는 뜻은 아니다 (04장: auto commit 은 poll 기준). 반대로 lag 이 커도 트랜잭션(07장) 마커나 compaction(09장) 구멍 때문에 "읽을 메시지" 보다 숫자가 클 수 있다.
- DLQ 로 보낸 뒤 커밋을 잊으면 재시작 때 독 메시지를 또 DLQ 로 보낸다 (DLQ 중복).

## 오해 → 실제 (테스트로 확인)
- **오해**: 활성 그룹의 오프셋을 admin 으로 바꾸면 `KafkaException` 이 난다.
  **실제**: future 는 정상 반환, `topic_partitions[0].error` 가 `UNKNOWN_MEMBER_ID`, 오프셋은 안 바뀐다. (`test_admin_offset_reset_requires_an_inactive_group`)
- 맞은 예측: lag 산식과 CLI 일치, seek 재읽기, 시각 → 오프셋, 그룹 삭제 시 커밋 삭제, DLQ 헤더.

## 스스로 답해볼 질문
1. lag 이 계속 늘어나는 그룹이 있다. "consumer 가 느리다" 외에 어떤 원인들이 있나? (03, 07, 08장)
2. 재처리를 위해 그룹 오프셋을 어제로 되돌렸다. 출력이 멱등하지 않은 sink 라면 무슨 일이 생기나?
3. DLQ 토픽의 보존 기간과 파티션 수는 원본과 같아야 하나?

## 대응 테스트
- [tests/test_11_lag_operations.py](../tests/test_11_lag_operations.py)

## 참고
- Consumer group 관리 CLI: https://kafka.apache.org/documentation/#basic_ops_consumer_lag
- AdminClient `list_consumer_group_offsets` / `alter_consumer_group_offsets`: https://docs.confluent.io/kafka-clients/python/current/api.html#adminclient
- Consumer `seek`, `offsets_for_times`: https://docs.confluent.io/kafka-clients/python/current/api.html#consumer
- `offsets.retention.minutes`: https://kafka.apache.org/documentation/#brokerconfigs_offsets.retention.minutes
