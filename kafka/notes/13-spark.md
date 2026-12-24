# 13. Spark Structured Streaming 과 연결

**한 줄 요약**: Spark 는 `format("kafka")` 로 Kafka 를 batch/streaming **source** 와 **sink** 로 쓴다. 읽은 DataFrame 의 key/value 는 **binary** 라 해석은 내 몫이고, 스트리밍 진행 상태(어디까지 읽었나)는 consumer group 커밋이 아니라 **체크포인트 디렉터리** 에 저장된다. 그래서 Spark 의 lag 은 `kafka-consumer-groups.sh` 로 못 본다.

## 핵심 개념
- **준비**: `pyspark==4.3.0` + `spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0` (Scala 2.13, 첫 실행 때 Maven 에서 받아 `~/.ivy2.5.2` 에 캐시), Java 17.
- **batch 읽기**: `spark.read.format("kafka").option("kafka.bootstrap.servers", ...).option("subscribe", topic).option("startingOffsets", "earliest").load()`. 스키마는 `key, value (binary), topic, partition, offset, timestamp, timestampType`. Kafka 파티션 1개 = Spark 파티션 1개 (`minPartitions` 로 더 쪼갤 수 있다). `startingOffsets/endingOffsets` 에 JSON `{"topic":{"0":3}}` 으로 [start, end) 범위를 못 박아 재처리할 수 있다.
- **쓰기**: `key`, `value` 열(string 또는 binary) 이 있는 DataFrame 을 `.write.format("kafka").option("topic", ...)`. 일반 consumer 가 그대로 읽는다. `topic` 열을 두면 행마다 다른 토픽으로.
- **streaming + 체크포인트**: `readStream` → `writeStream.option("checkpointLocation", dir)`. `offsets/<batch>` 파일에 배치마다 읽은 오프셋 범위가 남고, 재시작하면 거기서 이어 간다 (5개 처리 → 2개 추가 → 다시 돌리면 배치 1 에 새 2개만). `foreachBatch(fn)` 으로 마이크로배치마다 DataFrame 을 받는다.
- **consumer group 이 없다**: Spark 는 `assign` 으로 파티션을 직접 읽고 그룹에 join 하지도 커밋하지도 않는다. 브로커의 그룹 목록에 아무것도 안 생긴다. lag 모니터링은 체크포인트의 오프셋과 high watermark 를 직접 비교하거나 `StreamingQueryListener`/`query.lastProgress` 의 `sources[].endOffset` 으로.
- **트리거**: `trigger(availableNow=True)` 는 "지금 있는 것까지 처리하고 종료" (배치 잡처럼 스케줄 가능, Airflow 와 짝). `maxOffsetsPerTrigger=30` 이면 100개가 30/30/30/10 네 마이크로배치로 쪼개진다. availableNow 도 이 상한을 지킨다.
- **exactly-once**: Kafka → Spark → 멱등 sink(Delta 등) 조합이면 체크포인트 + 배치 id 로 재시작 중복을 막는다. Kafka sink 는 at-least-once (Spark 의 Kafka writer 는 트랜잭션을 안 쓴다).

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_13_spark.py -v           # 첫 실행은 jar 다운로드로 수십 초
uv run python -c "
from pyspark.sql import SparkSession
s = SparkSession.builder.master('local[2]').config('spark.jars.packages','org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0').getOrCreate()
s.read.format('kafka').option('kafka.bootstrap.servers','127.0.0.1:19092').option('subscribe','<토픽>').load().selectExpr('CAST(value AS STRING)','offset').show()"
```

## 헷갈렸던 점 / 함정
- 테스트 첫 버전은 "Spark 가 `spark-kafka-source-*` 그룹을 만든다" 고 가정했다. 그룹 목록에 아무것도 없다. `kafka.group.id` 옵션을 줘도 커밋은 안 한다 (ACL 용).
- `startingOffsets=latest` 는 batch 읽기에서 못 쓴다 (streaming 전용). batch 는 `earliest` 또는 JSON.
- value 를 `CAST(value AS STRING)` 없이 보면 bytes 다. Avro(10장) 라면 `from_avro` + Schema Registry 연동은 별도 라이브러리(Spark 내장 `from_avro` 는 wire format 의 앞 5바이트를 모른다 → `substring(value, 6, ...)` 로 잘라야 한다).
- Spark 의 Kafka 커넥터 jar 는 Scala 버전(2.13)이 pyspark 와 맞아야 한다. `_2.12` 를 쓰면 `NoSuchMethodError`.
- 체크포인트는 쿼리 하나에 하나. 같은 디렉터리를 다른 쿼리(다른 토픽/변환)가 쓰면 깨진다.

## 오해 → 실제 (테스트로 확인)
- **오해**: Spark 는 `spark-kafka-source-<uuid>` consumer group 을 만들고 오프셋만 커밋하지 않는다.
  **실제**: 그룹 자체를 만들지 않는다 (assign 모드). (`test_streaming_progress_lives_in_the_checkpoint_not_in_a_consumer_group`)
- 맞은 예측: value 는 binary, 체크포인트로 이어 읽기, availableNow 가 maxOffsetsPerTrigger 를 지킴, Kafka sink 를 일반 consumer 가 읽음.

## 스스로 답해볼 질문
1. Airflow 가 매시간 `availableNow` Spark 잡을 돌려 Kafka → Delta 로 적재한다. 잡이 중간에 죽으면 다음 실행에서 어떻게 되나? Delta 쪽 중복은? (deltalake 08장)
2. 토픽 파티션이 12개인데 Spark executor 코어가 4개면 한 마이크로배치의 task 는 몇 개이고 몇 라운드에 돌아가나?
3. Spark 잡의 lag 을 Grafana 에 띄우려면 어디서 숫자를 가져오나?

## 대응 테스트
- [tests/test_13_spark.py](../tests/test_13_spark.py)

## 참고
- Structured Streaming + Kafka 통합 가이드: https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html
- 트리거 (`availableNow`): https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#triggers
- 체크포인트와 복구: https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#recovering-from-failures-with-checkpointing
- 이 레포의 spark 주제 (Structured Streaming 10장 예정): ../../spark/README.md
