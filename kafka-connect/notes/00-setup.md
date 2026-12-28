# 00. 환경: Connect 워커, REST API, 원천 DB

**한 줄 요약**: Kafka Connect 워커는 상태를 자기 디스크가 아니라 **Kafka 의 compacted 내부 토픽 3개**(configs/offsets/statuses) 에 두고, REST(8083) 로 커넥터를 다룬다. Debezium 이미지는 그 워커에 소스 커넥터 15종과 JDBC/MongoDB/Elasticsearch sink, SMT, (켜면) Apicurio Avro 컨버터와 Groovy 스크립팅, Jolokia 를 얹은 것이다. 원천 PG 는 `wal_level=logical`, MySQL 은 `binlog_format=ROW`+GTID 가 전제다.

## 핵심 개념

### 스택 (docker-compose.yml)
| 서비스 | 이미지 | 호스트 포트 | 역할 |
|---|---|---|---|
| kafka | apache/kafka:4.4.0 (KRaft) | 19480 | 브로커. `auto.create.topics.enable=false` |
| connect | `Dockerfile`(quay.io/debezium/connect:3.8.0.Final + Groovy 4.0.32) | 18083 REST, 18778 Jolokia | Connect 워커 (distributed, 그룹 `learn-connect`) |
| apicurio | apicurio/apicurio-registry:3.4.1 | 18085 | 스키마 레지스트리 (03장). `/apis/ccompat/v7` 는 Confluent 호환 API |
| postgres | postgres:19.0 | 15450 | 원천. `inventory` DB, `wal_level=logical`, `max_slot_wal_keep_size=1GB` |
| mysql | mysql:9.7.4 | 13306 | 원천 (08장). ROW binlog, GTID ON, 사용자 `debezium` |
| sink | postgres:19.0 | 15451 | JDBC sink 목적지 (09장). `sinkdb` |
| connect-2 / connect-eos / debezium-server | 프로필 scale / eos / server | 18084 / 18086 / - | 12장 다중 워커, 10장 exactly-once, 14장 Debezium Server |

- Debezium 이미지의 entrypoint 는 `BOOTSTRAP_SERVERS`/`GROUP_ID`/`*_STORAGE_TOPIC`/`KEY_CONVERTER` 같은 짧은 환경 변수와 `CONNECT_<KEY>` 를 `connect-distributed.properties` 로 바꿔 쓴다 (`CONNECT_OFFSET_FLUSH_INTERVAL_MS` → `offset.flush.interval.ms`). 이 레포는 오프셋 flush 를 1초, 리밸런스 지연을 10초로 줄였다.
- `ENABLE_APICURIO_CONVERTERS=true`/`ENABLE_DEBEZIUM_SCRIPTING=true` 는 `/kafka/external_libs/<x>/*.jar` 를 **모든 커넥터 플러그인 디렉터리에 심링크** 한다. Connect 는 플러그인 디렉터리마다 격리된 클래스로더를 쓰므로 컨버터/SMT 가 커넥터와 같은 디렉터리에 있어야 그 커넥터가 쓸 수 있다. 스크립팅 디렉터리에는 `debezium-scripting` jar 만 있고 Groovy 런타임은 없어서 Dockerfile 이 `groovy`/`groovy-json`/`groovy-jsr223` 를 더한다.

### 워커가 REST 로 알려 주는 것
- `GET /` → `{"version":"4.4.0","commit":...,"kafka_cluster_id":...}`. Connect 런타임은 Kafka 배포본의 일부라 버전이 Kafka 버전이고, `kafka_cluster_id` 는 `AdminClient.describe_cluster()` 의 cluster_id 와 같다.
- `GET /connector-plugins` 는 기본으로 **커넥터만**(type source/sink) 준다. `?connectorsOnly=false`(KIP-769) 를 붙여야 converter/header_converter/transformation/predicate 까지 나온다. Debezium 3.8.0.Final 커넥터 15종 + JDBC sink 외에 Kafka 가 내장한 MirrorMaker 2 커넥터(`MirrorSourceConnector` 4.4.0) 와 SMT(`RegexRouter`, `InsertHeader`, predicates) 도 플러그인으로 보인다.
- `GET /admin/loggers` / `GET /admin/loggers/<name>` 로 런타임 로그 레벨을 보고 `PUT` 으로 바꾼다 (12장). `root` 는 목록에 있을 수도 없을 수도 있지만 단건 조회는 된다.
- Jolokia(`:18778/jolokia`) 는 JVM 의 JMX MBean 을 HTTP/JSON 으로 노출한다. 12장에서 `debezium.postgres:type=connector-metrics` 를 읽는다.

### 내부 토픽 3개
| 토픽 | 기본 파티션 | 내용 |
|---|---|---|
| `_learn_connect_configs` | 1 | 커넥터/태스크 설정. 순서가 중요해 파티션 1 |
| `_learn_connect_offsets` | 25 | 소스 커넥터의 오프셋 (`{"server":prefix}` → `{lsn, txId, ...}`, 05장) |
| `_learn_connect_statuses` | 5 | 커넥터/태스크 상태 (RUNNING/FAILED/…) |

전부 `cleanup.policy=compact`: 키별 마지막 값만 있으면 되는 KV 저장소다. 브로커의 auto create 가 꺼져 있어도 워커가 AdminClient 로 직접 만든다 (복제 계수는 Debezium 이미지 기본 1).

### 원천 DB 전제
- PostgreSQL: `wal_level=logical`(없으면 커넥터가 `logical decoding requires wal_level >= logical` 로 실패), `max_replication_slots`/`max_wal_senders`, 커넥터 사용자는 `REPLICATION`(슬롯 생성/스트리밍) + 테이블 SELECT + publication 생성 권한(테이블 소유자 또는 superuser). 테스트 스택은 superuser `postgres` 로 붙고 전용 역할 `debezium` 도 만들어 둔다. `max_slot_wal_keep_size=1GB` 는 커넥터가 오래 멈췄을 때 WAL 이 디스크를 다 먹지 않게 하는 안전장치다 (대신 슬롯이 무효화돼 재스냅샷이 필요해진다, 05장).
- MySQL: `log_bin=ON`, `binlog_format=ROW`(문장이 아니라 바뀐 행), `binlog_row_image=FULL`(before/after 전체), `gtid_mode=ON`(장애 조치 뒤에도 위치 추적). 사용자 권한은 Debezium 문서의 최소 집합 SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT (+ 스냅샷 잠금 LOCK TABLES).

## 헷갈렸던 점 / 함정
- Debezium 이미지에는 **Confluent Avro 컨버터가 없다**. `/kafka/external_libs/apicurio` 의 Apicurio 컨버터(`io.apicurio.registry.utils.converter.AvroConverter`) 만 있고, 그것도 `ENABLE_APICURIO_CONVERTERS=true`(또는 `APICURIO_REGISTRY` 환경 변수) 를 줘야 플러그인 디렉터리에 심링크돼 `/connector-plugins` 에 나타난다. 그래서 스키마 레지스트리도 Confluent 가 아니라 Apicurio Registry 를 띄웠다.
- Apicurio Registry 3.x 의 health 엔드포인트는 관리 포트(9000) 쪽이라 8080 의 `/health/ready` 는 404 다. healthcheck 는 `/apis/registry/v3/system/info` 로 한다.
- 포트는 다른 주제와 겹치지 않게 골라야 한다 (19095 는 prometheus 주제가 먼저 썼다 → 19480).
- Debezium 이미지의 `/kafka/config/connect-distributed.properties` 는 컨테이너 기동 때 `config.orig` 에서 복사되고 환경 변수로 덮어써진다. 이미지 자체엔 없다.

## 오해 → 실제
- **오해**: `ENABLE_DEBEZIUM_SCRIPTING` 만 켜면 Apicurio 컨버터도 같이 심링크될 것이고 `/connector-plugins?connectorsOnly=false` 에 `AvroConverter` 가 보인다.
  **실제**: 리소스별로 따로 켜야 한다. 처음엔 컨버터 목록에 JsonConverter/StringConverter/Debezium 의 CloudEventsConverter 만 있었고 `ENABLE_APICURIO_CONVERTERS=true` 로 재기동한 뒤에야 나타났다 (`test_connector_plugins_include_debezium_sources_jdbc_sink_and_smts`).
- **오해**: `GET /admin/loggers` 목록에 `root` 가 항상 있다.
  **실제**: 첫 기동 땐 없었고(`org.eclipse.jetty...ROOT` 만) 재기동 뒤엔 있었다. `GET /admin/loggers/root` 단건 조회는 항상 INFO 를 준다 (`test_worker_admin_endpoints`).
- **오해**: Jolokia `/version` 의 `agentType` 은 `value` 바로 아래다.
  **실제**: `value.config.agentType` 이다 (`test_worker_admin_endpoints`).
- 나머지(내부 토픽 1/25/5 파티션 + compact, auto.create false, 커넥터 버전, PG wal_level/슬롯 0/REPLICATION 역할, MySQL ROW/FULL/GTID/권한, Apicurio ccompat 200) 는 예측대로.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- Kafka Connect 개요/워커 설정/REST: https://kafka.apache.org/documentation/#connect , https://kafka.apache.org/documentation/#connectconfigs , https://kafka.apache.org/documentation/#connect_rest
- KIP-769 (`/connector-plugins?connectorsOnly=false`): https://cwiki.apache.org/confluence/display/KAFKA/KIP-769%3A+Connect+APIs+to+list+all+connector+plugins+and+retrieve+their+configuration+definitions
- Debezium 컨테이너 이미지(환경 변수, external_libs): https://github.com/debezium/container-images/tree/main/connect/3.8 , Debezium 설치: https://debezium.io/documentation/reference/3.8/install.html
- PostgreSQL 커넥터 전제(권한/WAL): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#setting-up-postgresql , MySQL 커넥터 전제: https://debezium.io/documentation/reference/3.8/connectors/mysql.html#setting-up-mysql
- Apicurio Registry 3 + Debezium: https://debezium.io/documentation/reference/3.8/configuration/avro.html
