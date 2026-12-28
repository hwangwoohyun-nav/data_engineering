# 14. Debezium Server: Kafka 없이 CDC, 그리고 비교

**한 줄 요약**: Debezium Server 는 Kafka Connect 워커 대신 **Quarkus 앱 안에 Debezium Engine** 을 넣은 독립 실행형이다. 같은 소스 커넥터(PG/MySQL…) 를 쓰되, 결과를 Kafka 가 아니라 HTTP·Pub/Sub·Kinesis·Redis·Pulsar·NATS 같은 **sink** 로 바로 보낸다. 설정은 `application.properties` 하나(`debezium.source.*`, `debezium.sink.*`, `debezium.format.*`), 오프셋은 파일(`FileOffsetBackingStore`) 이나 다른 저장소, 워커/그룹/리밸런스/REST/DLQ 는 없다. 실험: PG → HTTP sink(호스트 `:18099`) 로 레코드마다 POST 하나, 재시작은 파일 오프셋+슬롯으로 이어받고, 엔드포인트가 죽으면 `debezium.sink.http.retries` 만큼 재시도한다.

## 핵심 개념

### 구성
```properties
debezium.sink.type=http
debezium.sink.http.url=http://host.docker.internal:18099/events
debezium.sink.http.retries=60            # 기본 5
debezium.sink.http.retry.interval.ms=1000
debezium.source.connector.class=io.debezium.connector.postgresql.PostgresConnector
debezium.source.offset.storage.file.filename=/debezium/data/offsets.dat
debezium.source.offset.flush.interval.ms=1000
debezium.source.database.hostname=postgres  …  debezium.source.topic.prefix=dbzserver
debezium.source.slot.name=dbz_server  debezium.source.publication.name=dbz_server_pub  debezium.source.publication.autocreate.mode=filtered
debezium.source.schema.include.list=learn_14_.*
debezium.source.snapshot.mode=no_data
debezium.format.value=json   debezium.format.key=json          # json | avro | protobuf | cloudevents | binary
```
- `debezium.source.*` 는 Kafka Connect 에 주던 커넥터 설정과 **동일한 키**(접두어만 붙인다). 비밀은 `${LEARN_KC_PG_PASSWORD}` 처럼 환경 변수 보간.
- 컨테이너 `quay.io/debezium/server:3.8.0.Final`, `/debezium/config/application.properties`, `/debezium/data`(오프셋/히스토리). 로그에 `Starting Debezium Engine`, `HttpChangeConsumer ... Using sink URL`.
- 엔진은 Connect 의 `WorkerConfig` 를 재사용해 기동 로그에 `bootstrap.servers = [localhost:9092]` 같은 **기본값 덤프가 찍히지만 Kafka 연결은 없다**. MySQL 소스의 schema history 는 `debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory` + 파일로.

### HTTP sink 동작
- 레코드마다 `POST /events`, `content-type: application/json`(헤더 이름은 소문자, Java HttpClient 가 HTTP/2 업그레이드 헤더를 함께 보낸다). 본문은 Debezium 엔벨로프(`json` 포맷 기본은 Connect 스키마 포함: `{"schema":…, "payload":{before, after, source{connector:"postgresql", name:"dbzserver"}, op}}`; `debezium.format.value.schemas.enable=false` 로 끈다). CloudEvents 로 보내려면 `debezium.format.value=cloudevents`.
- `c/u/d` 가 각각 POST 하나. **tombstone(null 값) 은 보내지 않는다**(Kafka compaction 용 개념). 키는 본문에 없다(Kafka sink 라면 레코드 키).
- 엔드포인트가 2xx 를 주면 오프셋이 전진한다(`offset.flush.interval.ms`). 실패하면 `retries` 횟수까지 `retry.interval.ms` 간격으로 같은 레코드를 재시도 — 그동안 뒤 레코드는 기다린다(순서 보존, at-least-once). 재시도가 바닥나면 엔진이 멈추고 프로세스가 종료되어 재시작(오케스트레이터) 뒤 오프셋부터 다시 간다.

### 오프셋과 재시작
`/debezium/data/offsets.dat` 는 **Java 직렬화된 `HashMap<byte[],byte[]>`**(매직 `AC ED`) 라 사람이 읽거나 고칠 수 없다. 되감기/수정은 파일 삭제(=재스냅샷 또는 `snapshot.mode` 에 따라 현재 위치부터) 또는 Java 코드로. 컨테이너를 `stop/start` 하면 파일 오프셋 + PG 슬롯에서 이어받아 다운타임의 INSERT 를 중복 없이 보냈다. 볼륨을 잃으면 오프셋도 잃는다 → 운영에선 Redis/JDBC/Kafka 오프셋 저장소(`debezium.source.offset.storage=…`) 를 쓴다.

### Kafka Connect + Debezium vs Debezium Server
| | Kafka Connect 워커 (00~13장) | Debezium Server |
|---|---|---|
| 실행 단위 | 워커 클러스터(그룹), 커넥터/태스크 | 프로세스 하나 = 커넥터 하나(engine) |
| 목적지 | Kafka 토픽 (→ 싱크 커넥터로 2차 전달) | HTTP/Pub/Sub/Kinesis/EventHubs/Pulsar/Redis/NATS/RabbitMQ/… 직접 |
| 오프셋/히스토리 | Connect 내부 토픽 (복제·compaction) | 파일/Redis/JDBC/Kafka 선택 |
| 운영 API | REST(생성/일시정지/재시작/오프셋 수정/로거) | 없음(설정 파일 + 재시작). Quarkus health/metrics 엔드포인트(`/q/health`, `/q/metrics`) |
| 고가용성 | 리밸런스로 태스크 이동 | 오케스트레이터(k8s) 재시작에 의존; 동시 2개 실행 금지(슬롯 충돌) |
| 오류 처리 | errors.tolerance/DLQ/ErrantRecordReporter | sink 별 retry, 실패 시 중단 |
| 변환 | SMT 체인 + predicate | 같은 SMT 사용 가능(`debezium.transforms=…`), 포맷 변환은 `debezium.format.*` |
| 버퍼링/재생 | Kafka 가 흡수(소비자 여럿, 재생) | sink 의 특성에 의존(HTTP 는 재생 불가) |
| 적합 | 여러 소비자, 재생/감사, 대규모 | Kafka 가 없거나 한 목적지로 가볍게(서버리스 연계, 엣지) |

### 선택 체크리스트 (이 주제 전체의 마무리)
1. **소비자가 여럿이거나 재생이 필요한가** → Kafka(Connect). 한 목적지뿐이고 Kafka 운영이 부담 → Debezium Server.
2. **전달 보장**: Kafka 까지 exactly-once 가 필요하면 EOS 워커(10장); 그 외엔 at-least-once + 멱등 소비(PK/LSN, outbox 헤더 id).
3. **순서**: 키 = PK(행 단위) 면 충분한가, 집합체/고객 단위(`message.key.columns`, outbox aggregateid) 가 필요한가.
4. **스키마**: Avro+레지스트리(03장) 인가 JSON 인가; 타입 모드(decimal/time) 를 소비자와 합의.
5. **원천 영향**: 슬롯 WAL 보존(`max_slot_wal_keep_size`), heartbeat(11장), REPLICA IDENTITY FULL 의 WAL 비용(06장), 스냅샷 잠금(MySQL).
6. **운영**: 오프셋 백업/수정 경로(05장), 리밸런스 지연·메트릭(12장), DLQ 재처리(11장), 슬롯 수 상한.

## 헷갈렸던 점 / 함정
- `schema.include.list` 는 정규식 **전체 일치** 라 `learn_14` 는 `learn_14_abc` 와 안 맞는다 → `learn_14_.*`.
- 호스트의 HTTP 서버로 보내려면 `extra_hosts: host.docker.internal:host-gateway` 와 `0.0.0.0` 바인딩이 필요하다.
- 슬롯/publication 이름이 설정 파일에 고정이라 테스트 픽스처가 끝에 직접 지운다(uuid 태그 기반 정리에 안 걸린다). 두 인스턴스를 같은 슬롯으로 띄우면 두 번째가 `replication slot is active` 로 실패한다.

## 오해 → 실제
- **오해**: Debezium Server 로그엔 Kafka 관련 문자열이 전혀 없다. **실제**: 엔진이 Connect 의 WorkerConfig 기본값(`bootstrap.servers = [localhost:9092]`) 을 덤프한다. 연결은 없다 (`test_server_runs_without_kafka_and_owns_a_slot`).
- **오해**: `source.connector` 는 Connect 때처럼 `"postgres"`. **실제**: `"postgresql"` (엔진 경로의 커넥터 이름) (`test_changes_are_posted_as_debezium_envelopes`).
- **오해**: HTTP 헤더는 `Content-Type` 대소문자 그대로. **실제**: 소문자 `content-type` + HTTP/2 업그레이드 헤더 (`test_changes_are_posted_as_debezium_envelopes`).
- 나머지(슬롯/filtered publication, 레코드당 POST 와 c/u/d 엔벨로프·tombstone 없음, 직렬화 오프셋 파일과 재시작 이어받기·중복 없음, 엔드포인트 복구 뒤 재시도 전달) 는 예측대로.

## 대응 테스트
- [tests/test_14_debezium_server.py](../tests/test_14_debezium_server.py) (약 30초; 테스트가 `docker compose --profile server` 로 컨테이너를 띄우고 끝나면 컨테이너·볼륨·슬롯을 지운다. 이미지 `quay.io/debezium/server:3.8.0.Final` 이 없으면 skip)

## 참고
- Debezium Server: https://debezium.io/documentation/reference/3.8/operations/debezium-server.html (HTTP sink: `#_http_client`, 오프셋/히스토리 저장소: `#_source_configuration`, 포맷: `#_format_configuration`)
- Debezium Engine(내장 라이브러리): https://debezium.io/documentation/reference/3.8/development/engine.html
- 컨테이너 이미지: https://quay.io/repository/debezium/server
- Connect vs Server 아키텍처: https://debezium.io/documentation/reference/3.8/architecture.html
