# 09. 커넥터와 전달 보장: Kafka source/sink, at-least-once vs exactly-once(트랜잭션), 단일 브로커 함정

**한 줄 요약**: Kafka 싱크의 기본은 at-least-once — 장애 복구 시 체크포인트 이후 보낸 레코드가 한 번 더 간다. exactly-once 는 Kafka 트랜잭션으로 "체크포인트마다 커밋" 하며, `read_committed` 소비자에게만 정확히 한 번으로 보인다. 둘 다 소스는 체크포인트의 오프셋에서 되감는다(07장).

## 핵심 개념
- **커넥터 jar**: PyFlink 휠에는 Kafka 커넥터가 없다. `flink-sql-connector-kafka-<connector>-<flink>.jar` 를 받아 `pipeline.jars=file:///…` 로 올린다. 2.4 용 빌드는 아직 없고 `5.0.0-2.2`(Flink 2.2 용) 가 2.4 에서 동작했다. jar 는 `jars/`(gitignore) 에 두고 테스트가 없으면 Maven Central 에서 받는다.
- **SQL source**: `WITH ('connector'='kafka', 'topic', 'properties.bootstrap.servers', 'properties.group.id', 'scan.startup.mode'='earliest-offset', 'format'='json')`. 테스트에서는 `'scan.bounded.mode'='latest-offset'` 으로 유한하게 만든다. `offset BIGINT METADATA FROM 'offset'`, `timestamp` 등 메타데이터 컬럼을 꺼낼 수 있다.
- **SQL sink**: `INSERT INTO kafka_table SELECT …`. `sink.delivery-guarantee` = `none | at-least-once(기본) | exactly-once`. exactly-once 는 `sink.transactional-id-prefix` 필수 + 체크포인트 필요 + `properties.transaction.timeout.ms` 가 브로커 `transaction.max.timeout.ms`(기본 15분) 이하.
- **DataStream**: `KafkaSource.builder().set_bootstrap_servers().set_topics().set_group_id().set_starting_offsets(KafkaOffsetsInitializer.earliest()).set_bounded(latest()).set_value_only_deserializer(SimpleStringSchema())`, `env.from_source(src, WatermarkStrategy, name)`. 싱크는 `KafkaSink.builder()…set_record_serializer(KafkaRecordSerializationSchema.builder().set_topic().set_value_serialization_schema()).set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)` 와 `ds.sink_to(sink)`.
- **장애 시 at-least-once**: 40개를 보내다 20번째에서 예외 → 복구 → 마지막 체크포인트 이후 보낸 레코드가 다시 간다. 테스트는 체크포인트 간격을 10분으로 둬 장애 전에 체크포인트가 없게 했고, 1~19 가 두 번 가서 토픽에 59개 안팎이 남는다(간격 200ms 로 돌리면 중복 0~2개로 타이밍에 따라 달라진다). 소비자가 멱등 처리(키 기준 upsert 등)를 해야 한다.
- **장애 시 exactly-once**: 같은 시나리오에서 `read_committed` 소비자는 정확히 1..40 을 한 번씩 본다. 장애 전 열려 있던 트랜잭션은 복구 시 abort 되고(`Aborting lingering transactions with prefixes [...]`), 체크포인트 때 커밋된 것만 보인다. 기본 소비자 격리 수준은 `read_uncommitted` 라 **소비자도 `isolation.level=read_committed` 로 맞춰야** exactly-once 가 완성된다.
- **testcontainers**: `testcontainers.community.kafka.KafkaContainer`(기본 이미지 `confluentinc/cp-kafka:7.6.0`) 가 ~8초에 뜬다. `get_bootstrap_server()` 로 주소. docker 가 없으면 모듈을 skip.

## 헷갈렸던 점 / 함정
- **브로커 하나짜리 테스트 Kafka 에서 exactly-once 가 멈춘다**: `__transaction_state` 토픽의 기본 복제 계수가 3 이라 만들어지지 않고, 프로듀서가 `Timeout expired after 60000ms while awaiting InitProducerId` 로 영원히 기다린다. 컨테이너에 `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1` 을 줘야 한다. at-least-once 는 이 설정 없이도 된다.
- **긴 체크포인트 간격 + exactly-once 싱크** 로 "커밋 전엔 안 보인다" 를 보려다 `InvalidProducerEpochException: Producer attempted to produce with an old epoch` 로 잡이 주기적으로 재시작하는 현상을 만났다(커넥터 5.0.0-2.2 + Flink 2.4 조합, 원인 미확인). 테스트에서 뺐다. 커넥터 버전은 가능하면 Flink 버전과 맞춘다.
- **REST 포트 고정은 조심**: `rest.port` 를 고정한 스크립트를 죽이면 JVM(`PythonGatewayServer`)이 포트를 쥔 채 남아 다음 MiniCluster 가 조용히 멈춘다. 디버깅용으로만 쓰고 끝나면 JVM 을 확인한다.
- `KafkaConsumer(..., consumer_timeout_ms=3000)` 로 "더 안 오면 끝" 을 만들어 테스트를 끝낸다. 토픽을 읽기 전에 Flink 잡의 `wait()` 가 끝나야 한다.
- JSON 포맷은 컬럼명과 JSON 키가 같아야 값이 들어온다. 다르면 에러 없이 `NULL`.

## 오해 → 실제
- **오해**: Kafka 싱크의 기본 전달 보장은 exactly-once 다.
  **실제**: at-least-once. 장애 복구 뒤 마지막 체크포인트 이후의 레코드가 중복으로 남는다(체크포인트가 없었으면 장애 전 레코드 전부). (`test_at_least_once_duplicates_on_failure_but_exactly_once_does_not`)
- **오해**: exactly-once 싱크를 쓰면 어떤 소비자든 중복을 못 본다.
  **실제**: `read_committed` 소비자만 그렇다. 테스트는 `isolation_level="read_committed"` 로 읽어 1..40 이 정확히 한 번임을 확인했다. (같은 테스트)
- **오해**: 테스트용 단일 브로커 Kafka 에서도 트랜잭션은 그냥 된다.
  **실제**: 트랜잭션 상태 로그 복제 계수를 1 로 내리지 않으면 `InitProducerId` 타임아웃으로 멈춘다. (`kafka` fixture 의 `with_env`)
- **오해**: Flink 2.4 용 커넥터가 없으면 Kafka 를 못 쓴다.
  **실제**: 2.2 용 `5.0.0-2.2` 가 2.4 런타임에서 source/sink/트랜잭션까지 동작했다. (`test_sql_kafka_source_and_at_least_once_sink` 외 전부)

## 스스로 답해볼 질문
1. exactly-once 싱크의 트랜잭션은 체크포인트 간격만큼 열려 있다. 간격을 1분으로 하면 소비자 지연과 `transaction.timeout.ms` 에 어떤 제약이 생기나?
2. 멱등 소비자(upsert 키)가 있다면 at-least-once 로 충분한가? exactly-once 가 여전히 필요한 경우는?
3. Kafka 소스의 오프셋은 Kafka 의 `__consumer_offsets` 가 아니라 Flink 체크포인트가 진실이다. 그러면 `group.id` 는 무엇에 쓰이나?

## 대응 테스트
- [tests/test_09_connector.py](../tests/test_09_connector.py)

## 참고
- Kafka SQL 커넥터 (옵션, delivery guarantee, 메타데이터): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/kafka/
- Kafka DataStream 커넥터 (KafkaSource/KafkaSink, DeliveryGuarantee): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/datastream/kafka/
- PyFlink 에 jar 올리기 (pipeline.jars): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/dependency_management/#jar-dependencies
- Flink Kafka 커넥터 릴리스 (Maven): https://central.sonatype.com/artifact/org.apache.flink/flink-sql-connector-kafka
- 종단 간 exactly-once 와 2PC: https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/
- testcontainers-python Kafka: https://testcontainers-python.readthedocs.io/en/latest/modules/kafka/README.html
