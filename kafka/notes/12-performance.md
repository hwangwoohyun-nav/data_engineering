# 12. 성능: 배치, 압축, 파티션 수

**한 줄 요약**: Kafka 처리량의 단위는 메시지가 아니라 **요청(배치)** 이다. `linger.ms` 가 요청 수를, `compression.type` 이 바이트 수를 줄이고, 파티션 수가 consumer 병렬도의 상한을 정한다. 반대편 비용은 지연: linger 는 보내는 쪽에서, `fetch.min.bytes`/`fetch.wait.max.ms` 는 받는 쪽에서 기다리게 한다.

## 핵심 개념 (측정값: 104바이트 JSON 레코드 1,000개 / 500개)
- **압축은 배치 단위**: 같은 1,000개가 디스크에서 `none` 114KB → `snappy` 8.3KB, `lz4` 5.3KB, `gzip` 2.6KB, `zstd` 1.8KB. 반복 많은 JSON 이라 40~60배. 압축은 producer 가 하고 브로커는 그대로 저장(`compression.type=producer` 기본), consumer 가 푼다. consumer 설정은 필요 없다. 보통 **lz4/zstd** 를 고른다 (snappy/lz4 는 빠르고, gzip/zstd 는 작다).
- **linger 와 요청 수**: 500개를 `linger.ms=0` 으로 보내면 Produce 요청 500번, `linger.ms=100` 이면 **10번**. 요청마다 브로커 왕복·디스크 쓰기·복제가 붙으므로 처리량은 요청당 메시지 수에 비례한다. 대가는 최대 linger 만큼의 지연. librdkafka 의 `statistics.interval.ms` + `stats_cb` 로 `brokers[*].req["Produce"]`, `txmsgs` 를 읽어 확인했다.
- **배치 상한**: `batch.num.messages`(10,000) 와 `batch.size`(1MB) 중 먼저 걸리는 쪽에서 배치가 끊긴다. 10 으로 두면 500ms 를 기다려도 10개짜리 배치 10개.
- **파티션 = 병렬도 상한**: 메시지당 2ms 처리를 consumer 3개가 할 때, 파티션 1개면 1개만 일하고(나머지 둘은 03장처럼 논다), 파티션 3개면 셋이 나눠 처리 시간이 2배 이상 준다. 파티션을 늘리는 건 "지금 느린가" 가 아니라 "consumer 를 더 붙일 수 있나" 의 문제다. 너무 많으면 리더 선출·메타데이터·파일 핸들·end-to-end 지연이 는다.
- **fetch 설정**: `fetch.min.bytes`(1) 를 1MB, `fetch.wait.max.ms`(500) 를 1.5초로 두면 메시지 하나뿐인 조용한 토픽에서 첫 poll 이 1.5초 걸린다. 바쁜 토픽에서는 요청 수를 줄여 효율이 오르고, 조용한 토픽에서는 그대로 지연이 된다. `fetch.max.bytes`/`max.partition.fetch.bytes` 는 반대로 한 번에 가져올 상한.
- **측정 원칙**: 시간은 머신마다 다르니 테스트는 **비율** 과 **개수/바이트** 만 assert 한다.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_12_performance.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-producer-perf-test.sh --topic perf --num-records 100000 --record-size 200 --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 compression.type=lz4 linger.ms=20       # 공식 벤치 도구 (토픽은 미리 생성)
docker exec learn-kafka /opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic perf --messages 100000
```

## 헷갈렸던 점 / 함정
- `stats_cb` JSON 의 브로커 항목에는 `txmsgs` 가 없다. 메시지 수는 최상위 `txmsgs`, 요청 수는 `brokers[*].req` 의 요청 종류별 카운터(`Produce`, `Fetch`, `Metadata`...).
- `linger.ms=0` 이어도 produce 루프가 전송 스레드보다 빠르면 여러 개가 한 배치에 묶인다 (01장에서 10개가 한 배치). 테스트는 메시지마다 `poll(0.002)` 로 양보해 "거의 매번 전송" 을 만들었다.
- 압축률은 데이터에 달려 있다. 이미 압축된 payload(이미지, gzip 된 JSON)는 줄지 않고 CPU 만 쓴다.
- 파티션을 늘리면 key → 파티션 매핑이 바뀐다 (01장). 순서가 중요한 토픽은 처음부터 넉넉히 잡는다.

## 오해 → 실제 (테스트로 확인)
- 예측(압축 5배 이상, linger 로 요청 수 급감, batch.num.messages 상한, 파티션 병렬도, fetch.min.bytes 지연)은 전부 맞았다. 틀린 건 통계 JSON 의 구조뿐. 핵심 질문 "파티션을 늘리면 항상 빨라지나?" → consumer 가 파티션보다 적으면 아무 효과가 없고, 많으면 처리 시간이 비례해 준다. (`test_partitions_bound_consumer_parallelism`)

## 스스로 답해볼 질문
1. p99 지연 50ms 이하가 요구되는 토픽에서 `linger.ms` 를 얼마까지 올릴 수 있나? 압축은?
2. 하루 10억 건, 피크 초당 5만 건, consumer 한 개가 초당 2천 건을 처리한다. 파티션은 최소 몇 개? 여유는 얼마나?
3. 브로커 CPU 가 높다. 압축을 `producer` 에서 브로커 재압축(`compression.type=zstd` 토픽 설정) 으로 바꾸면 어떻게 되나?

## 대응 테스트
- [tests/test_12_performance.py](../tests/test_12_performance.py)

## 참고
- librdkafka 통계 JSON 필드: https://github.com/confluentinc/librdkafka/blob/master/STATISTICS.md
- `linger.ms`, `batch.size`, `batch.num.messages`, `compression.type`, `fetch.min.bytes`, `fetch.wait.max.ms`: https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
- 압축 설계: https://kafka.apache.org/documentation/#design_compression
- 파티션 수 고르기 (Confluent 블로그): https://www.confluent.io/blog/how-choose-number-topics-partitions-kafka-cluster/
