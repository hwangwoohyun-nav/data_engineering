# 15. Kafka 엔진: 스트리밍 적재

한 줄 요약: `ENGINE = Kafka` 테이블은 저장소가 아니라 **컨슈머 그룹을 감싼 스트림** 이다. 직접 `SELECT` 는 막혀 있고(플래그를 켜도 이 버전에선 오프셋을 커밋하지 않는다), 실제 소비는 **Materialized View 가 붙은 뒤** 백그라운드 스레드가 폴링 → 블록 → MV → MergeTree 로 흘려 보내며 그때 오프셋을 커밋한다. 블록 크기가 파트 수를 정하고, 깨진 메시지는 기본 모드에선 그 자리에서 소비를 막지만 `kafka_handle_error_mode = 'stream'` 이면 `_error`/`_raw_message` 가상 열로 흘러나와 따로 모을 수 있다.

## 핵심 개념

### 테이블 정의
```sql
CREATE TABLE kq (id UInt64, msg String) ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 't', kafka_group_name = 'g',
         kafka_format = 'JSONEachRow', kafka_max_block_size = 5, kafka_flush_interval_ms = 500
```
- `kafka_num_consumers` 는 코어 수(48) 까지(`Code: 36`). 한 컨슈머가 여러 파티션을 읽을 수 있으니 보통 1~2.
- `system.kafka_consumers`: 파티션 할당/현재 오프셋, `num_messages_read`, `num_commits`, `exceptions.text`, `is_currently_used`.

### 직접 SELECT
- 기본은 `Code: 620`(`stream_like_engine_allow_direct_select = 1` 로 허용). 허용해도 26.12 에선 두 번 SELECT 하면 **같은 메시지가 다시 나왔고** `num_commits = 0`, Kafka 쪽 커밋 오프셋도 없었다(`-1001`). 디버깅용으로만.

### 표준 패턴: Kafka → MV → MergeTree
- `CREATE MATERIALIZED VIEW mv TO sink AS SELECT id, msg, _topic, _partition, _offset, _timestamp, _key FROM kq`. MV 가 생기는 순간부터 소비가 시작되고, 플러시마다 커밋된다(Kafka 컨슈머 그룹의 committed offset 이 그대로 올라간다). 가상 열 `_topic/_partition/_offset/_timestamp/_key/_headers`(DESCRIBE 엔 안 보인다).
- 플러시 단위 = `kafka_max_block_size` 행 또는 `kafka_flush_interval_ms`. 블록 하나가 파트 하나가 되므로 작으면 파트가 폭증한다(5행이면 120행이 20개+ 파트). 운영에선 수만~수십만 행 / 수 초.
- 같은 Kafka 테이블에 MV 를 여러 개 걸어 분기할 수 있다(오류 라우팅 아래).

### 멈추기와 재개
- `DETACH TABLE kq` 로 소비가 멈춘다(`system.kafka_consumers` 에서 사라진다). `ATTACH` 하면 새 컨슈머가 같은 그룹에 들어가는데, 옛 멤버의 세션이 끝나야 파티션을 받으므로 수십 초 걸릴 수 있다.

### 깨진 메시지
- 기본(`kafka_handle_error_mode = 'default'`): 파싱 실패 메시지에서 예외가 나고(`exceptions.text` 에 `partition: 0, offset: 1`) 그 자리에서 다시 시도하며 **그 파티션 소비가 막힌다**.
- `'stream'`: 행마다 `_error`(빈 문자열이면 정상), `_raw_message` 가 붙어 나온다. MV 둘로 나눠 `WHERE length(_error) = 0` 은 sink 로, 나머지는 errors 테이블로.

### 쓰기
- Kafka 테이블에 `INSERT` 하면 프로듀서가 된다(토픽으로 발행 → 같은 토픽을 읽는 MV 가 받는다).

## 헷갈렸던 점 / 함정
- 호스트에서 브로커는 `127.0.0.1:19092`, ClickHouse 컨테이너는 `kafka:9092`(kafka_default 네트워크에 `docker network connect`).
- `auto.offset.reset` 기본이 earliest 라 새 그룹은 토픽 처음부터 읽는다. 테스트는 그룹 이름에 uuid 를 붙인다.
- 블록 크기 설정이 "정확히 N행" 을 보장하진 않는다(파티션/폴링 경계에 따라 더 작거나 약간 크다).

## 오해 → 실제
- 오해: Kafka 테이블을 두 번 SELECT 하면 두 번째는 비어 있다(소비됨). → 실제: 이 버전에선 같은 행이 다시 나왔다. 직접 SELECT 는 커밋하지 않는다. 소비는 MV 가 한다.
- 오해: 깨진 메시지는 기본적으로 건너뛴다. → 실제: 기본 모드는 그 오프셋에서 막힌다. 건너뛰려면 `stream` 모드로 `_error` 를 걸러야 한다.

## 대응 테스트
- [tests/test_15_kafka_engine.py](../tests/test_15_kafka_engine.py) (kafka 주제의 브로커가 없으면 skip)

## 참고
- Kafka 엔진: https://clickhouse.com/docs/engines/table-engines/integrations/kafka
- 가이드(Kafka → ClickHouse): https://clickhouse.com/docs/integrations/kafka/kafka-table-engine
- system.kafka_consumers: https://clickhouse.com/docs/operations/system-tables/kafka_consumers
- 설정(`stream_like_engine_allow_direct_select`, `kafka_handle_error_mode`): https://clickhouse.com/docs/operations/settings/settings#stream_like_engine_allow_direct_select
