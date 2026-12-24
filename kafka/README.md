# Apache Kafka

한 줄 요약: 이벤트를 **파티션된 추가 전용 로그**에 쌓고, producer/consumer 가 오프셋으로 읽는 분산 메시지 플랫폼. 데이터 파이프라인의 "들어오는 입구" 이자 배치와 스트리밍을 잇는 버퍼라서 배운다.

- 버전: 브로커 `apache/kafka:4.4.0` (KRaft, ZooKeeper 없음, `docker-compose.yml` 로 고정), 클라이언트 `confluent-kafka[avro,json] 2.16.2` (librdkafka 2.16.0 포함), Schema Registry `cp-schema-registry 8.4.1`, 13장용 `pyspark 4.3.0` (`pyproject.toml`/uv.lock 으로 고정), Python 3.12, Java 17 (13장)
- 브로커 띄우기: `docker compose up -d --wait` (단일 노드 `127.0.0.1:19092` + Schema Registry `http://127.0.0.1:18081`). 내리기: `docker compose down -v`
- 05~06장은 3 브로커 클러스터도 필요: `docker compose -f docker-compose.cluster.yml up -d --wait` (호스트 `127.0.0.1:29092,29093,29094`, 단일 노드와 동시에 띄운다). 없으면 그 장만 skip
- 테스트: `uv sync && uv run pytest` (브로커가 없으면 skip). 테스트는 `learn-` 접두어 + uuid 토픽을 만들고 끝나면 지운다.
- 공식 문서: https://kafka.apache.org/documentation/ , confluent-kafka-python: https://docs.confluent.io/kafka-clients/python/current/overview.html , librdkafka 설정: https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md

## 목차

네 묶음으로 간다. **기본 모델** (00~04: 토픽/파티션/오프셋, producer, consumer group, 커밋) → **신뢰성** (05~08: 복제/ISR, acks/멱등, 트랜잭션, 리밸런스) → **데이터 다루기** (09~12: 보존/compaction, 스키마, lag/운영, 성능) → **바깥과 연결** (13: Spark).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: KRaft 단일 브로커와 클라이언트](notes/00-setup.md) | docker compose 로 브로커, 리스너/advertised listener, `AdminClient.describe_cluster`, produce → consume 왕복 | ZooKeeper 없이 어떻게 뜨나? | ✅ |
| 01 | [토픽, 파티션, 오프셋](notes/01-topics.md) | `create_topics`, 파티션 수, 메시지가 디스크에 어떻게 놓이나(세그먼트 파일), 오프셋은 파티션별, 파티션 늘리기(줄이기는 불가) | 토픽 하나에서 메시지 순서가 보장되나? | ✅ |
| 02 | [Producer](notes/02-producer.md) | `produce` 는 비동기(버퍼), `poll`/`flush` 와 delivery 콜백, key → 파티션(murmur2), key 없음 → sticky, `linger.ms`/`batch.size`, 직렬화는 내 몫 | key 없이 보내면 어느 파티션으로 가나? | ✅ |
| 03 | [Consumer 와 consumer group](notes/03-consumer-groups.md) | `subscribe` vs `assign`, `group.id`, 파티션 할당, 그룹 수 > 파티션 수면 노는 consumer, `auto.offset.reset`, 같은 토픽을 두 그룹이 독립적으로 읽기 | consumer 가 파티션보다 많으면? | ✅ |
| 04 | [오프셋 커밋과 전달 보장](notes/04-commits.md) | auto commit 이 커밋하는 시점, `commit(asynchronous=False)`, `committed()` vs `position()`, 처리 중 죽었을 때 at-least-once(중복) / at-most-once(유실) 재현 | 처리 도중 죽으면 그 메시지를 몇 번 읽나? | ✅ |
| 05 | [복제와 ISR](notes/05-replication.md) | 3 브로커 compose, `replication_factor=3`, `describe_topics` 로 leader/replicas/ISR, 브로커 하나 내리면 리더 선출·ISR 축소, 다시 올리면 복구 | 브로커 하나가 죽으면 토픽은? | ✅ |
| 06 | [Producer 신뢰성: acks, 멱등, min.insync.replicas](notes/06-producer-reliability.md) | `acks=0/1/all` 의 의미, `enable.idempotence`, `retries`/`delivery.timeout.ms`, `min.insync.replicas=2` 에서 브로커 2개 죽으면 `NOT_ENOUGH_REPLICAS` | acks=all 인데 유실되는 경우는? | ✅ |
| 07 | [트랜잭션과 exactly-once](notes/07-transactions.md) | `transactional.id`, `init/begin/commit/abort_transaction`, `isolation.level=read_committed` 가 abort 된 메시지를 숨김, `send_offsets_to_transaction` 으로 consume-transform-produce | abort 한 메시지는 디스크에 있나? consumer 에 보이나? | ✅ |
| 08 | [리밸런스 심화](notes/08-rebalance.md) | eager(range/roundrobin) vs `cooperative-sticky`, `on_assign`/`on_revoke` 콜백, static membership(`group.instance.id`), `max.poll.interval.ms` 초과 시 쫓겨남 | poll 을 오래 안 하면 무슨 일이 생기나? | ✅ |
| 09 | [보존과 compaction](notes/09-retention-compaction.md) | `retention.ms`/`segment.ms` 로 삭제 관측, `cleanup.policy=compact`, tombstone(null value), `min.cleanable.dirty.ratio`, compact 토픽 = 최신 상태 테이블 | compact 토픽에 같은 key 를 세 번 쓰면 몇 개가 남나? | ✅ |
| 10 | [직렬화와 Schema Registry](notes/10-schema-registry.md) | JSON vs Avro, compose 에 Schema Registry 추가, `AvroSerializer`/`AvroDeserializer`, wire format(magic byte + schema id), 호환성(BACKWARD) 위반 등록 실패 | 필드를 지우면 옛 consumer 는 어떻게 되나? | ✅ |
| 11 | [Consumer lag 과 운영](notes/11-lag-operations.md) | `get_watermark_offsets`, `list_consumer_group_offsets` 로 lag 계산, `alter_consumer_group_offsets` 로 오프셋 리셋(그룹이 비활성일 때만), `seek`, `offsets_for_times`, DLQ 패턴 | lag 은 어떻게 재고 어떻게 되돌리나? | ✅ |
| 12 | [성능: 배치, 압축, 파티션 수](notes/12-performance.md) | `compression.type`, 배치가 요청 수를 줄이는 것(`statistics.interval.ms` 통계), 파티션 수와 consumer 병렬도, `fetch.min.bytes`/`fetch.wait.max.ms` | 파티션을 늘리면 항상 빨라지나? | ✅ |
| 13 | [Spark Structured Streaming 과 연결](notes/13-spark.md) | pyspark 가 Kafka 를 source/sink 로 쓰기(`spark-sql-kafka` 패키지), `startingOffsets`, 체크포인트와 오프셋 관리(그룹 커밋 안 씀), key/value 는 binary (spark 10장과 연결) | Spark 는 consumer group 오프셋을 쓰나? | ✅ |

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경: KRaft 단일 브로커와 클라이언트](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [토픽, 파티션, 오프셋](notes/01-topics.md) | [test_01_topics.py](tests/test_01_topics.py) |
| 02 | [Producer](notes/02-producer.md) | [test_02_producer.py](tests/test_02_producer.py) |
| 03 | [Consumer 와 consumer group](notes/03-consumer-groups.md) | [test_03_consumer_groups.py](tests/test_03_consumer_groups.py) |
| 04 | [오프셋 커밋과 전달 보장](notes/04-commits.md) | [test_04_commits.py](tests/test_04_commits.py) |
| 05 | [복제와 ISR](notes/05-replication.md) | [test_05_replication.py](tests/test_05_replication.py) (3 브로커 클러스터 필요) |
| 06 | [Producer 신뢰성: acks, 멱등, min.insync.replicas](notes/06-producer-reliability.md) | [test_06_producer_reliability.py](tests/test_06_producer_reliability.py) (3 브로커 클러스터 필요) |
| 07 | [트랜잭션과 exactly-once](notes/07-transactions.md) | [test_07_transactions.py](tests/test_07_transactions.py) |
| 08 | [리밸런스 심화](notes/08-rebalance.md) | [test_08_rebalance.py](tests/test_08_rebalance.py) |
| 09 | [보존과 compaction](notes/09-retention-compaction.md) | [test_09_retention_compaction.py](tests/test_09_retention_compaction.py) |
| 10 | [직렬화와 Schema Registry](notes/10-schema-registry.md) | [test_10_schema_registry.py](tests/test_10_schema_registry.py) |
| 11 | [Consumer lag 과 운영](notes/11-lag-operations.md) | [test_11_lag_operations.py](tests/test_11_lag_operations.py) |
| 12 | [성능: 배치, 압축, 파티션 수](notes/12-performance.md) | [test_12_performance.py](tests/test_12_performance.py) |
| 13 | [Spark Structured Streaming 과 연결](notes/13-spark.md) | [test_13_spark.py](tests/test_13_spark.py) (Java 17, 첫 실행 시 jar 다운로드) |
