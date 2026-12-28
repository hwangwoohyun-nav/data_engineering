# 01. Kafka Connect 모델: 커넥터, 태스크, 워커, 생명주기

**한 줄 요약**: 커넥터(Connector) 는 "무엇을 어떻게 나눌지" 를 정하는 설정 단위고, 실제로 데이터를 읽고 쓰는 건 태스크(Task) 다. 워커(Worker) 는 둘을 실행하는 JVM 프로세스이며 REST 로 커넥터를 만들고 pause/stop/resume/restart/update/delete 한다. `pause` 는 태스크를 배치한 채 폴링만 멈추고, `stop` 은 태스크를 아예 해제한다. 커넥터를 지워도 데이터 토픽·오프셋·DB 슬롯은 남는다.

## 핵심 개념

### 세 층
- **커넥터**: `POST /connectors {"name", "config"}` → 201 + `{name, config, tasks:[], type}`. `connector.class` 가 소스인지 싱크인지에 따라 `type` 이 `source`/`sink`. 커넥터 인스턴스는 설정을 검증하고 `tasks.max` 를 상한으로 태스크 설정 목록을 만든다. **몇 개를 만들지는 커넥터가 정한다**: Debezium PostgreSQL 커넥터는 WAL 스트림이 하나라 `tasks.max=3` 을 줘도 태스크는 `{"connector": name, "task": 0}` 하나다.
- **태스크**: 소스면 `poll()` 로 레코드를 만들어 Kafka 에 쓰고, 싱크면 `put()` 으로 받는다. 상태는 `GET /connectors/{n}/status` 의 `tasks[].state` 와 `worker_id`(어느 워커가 돌리는지, `IP:8083`).
- **워커**: 같은 `group.id` 와 내부 토픽을 공유하는 워커들이 한 Connect 클러스터. 커넥터/태스크는 워커들에 분배된다 (12장).
- `GET /connectors?expand=status&expand=info` 한 번으로 모든 커넥터의 상태와 설정을 받는다.

### 생명주기 (REST)
| 호출 | connector.state | tasks | 의미 |
|---|---|---|---|
| `PUT /pause` | PAUSED | 그대로 1개, PAUSED | 태스크는 배치된 채 `poll()` 만 멈춤. DB 연결·슬롯 **유지**(`active=true`). 멈춘 동안의 변경은 WAL 에 쌓였다가 `resume` 뒤 흘러나옴 |
| `PUT /stop` (KIP-875) | STOPPED | **[]** | 태스크 해제. DB 연결이 끊겨 슬롯 `active=false`. 이 상태에서만 오프셋을 수정/삭제할 수 있다 (05장) |
| `PUT /resume` | RUNNING | 다시 생성 | 오프셋 토픽의 위치부터 이어 받는다 — 스냅샷 없이 `[1,2,3]` 이 그대로 |
| `POST /restart?includeTasks=true&onlyFailed=false` | 202 + 현재 상태 스냅샷(`RESTARTING`) | 재시작 | 설정 변경 없이 재기동 |
| `PUT /config` | RUNNING | 재시작 | 없으면 생성, 있으면 교체 → 커넥터·태스크 재시작. 응답은 `{name, config, tasks, type}` |
| `DELETE` | 204 | 삭제 | 목록에서 먼저 빠지고 status 는 잠깐 뒤 404 (status 토픽 반영 지연) |

### 검증과 오류
- `PUT /connector-plugins/{class}/config/validate` 는 만들지 않고 검사만 한다: `error_count`, `configs[].value.errors`(예: `database.hostname` "A value is required"). `definition.type == "PASSWORD"` 인 필드의 값은 응답에서 `null` 로 가려진다.
- 반대로 `GET /connectors/{n}/config` 와 `GET /connectors/{n}` 은 설정을 **평문 그대로** 돌려준다 (비밀번호 포함). 운영에선 config provider(`${file:/path:key}`, `${env:VAR}`) 로 비밀을 설정에서 빼낸다.
- 같은 이름으로 다시 만들면 `409 Connector ... already exists`, 없는 클래스는 `400 Failed to find any class that implements Connector`.

### 토픽 생성과 추적
- 브로커 `auto.create.topics.enable=false` 여도 **워커의 `topic.creation.enable=true`(기본) + 커넥터의 `topic.creation.default.replication.factor/partitions`** 로 소스 커넥터가 토픽을 만든다 (KIP-158). 둘 다 없으면 첫 레코드에서 `UNKNOWN_TOPIC_OR_PARTITION` 으로 멈춘다.
- `GET /connectors/{n}/topics` 는 커넥터가 실제로 레코드를 쓴 토픽 목록(KIP-558, status 토픽에 기록), `PUT /topics/reset` 은 비운다 (비동기, 몇 초).
- 삭제해도 데이터 토픽, 오프셋(내부 토픽), PG 의 replication slot(`slot.drop.on.stop=false` 기본) 과 publication 은 남는다. 같은 `topic.prefix`/`slot.name` 으로 다시 만들면 이어서 받는다 (05장). **지운 커넥터의 슬롯은 WAL 을 계속 붙잡으므로** 직접 `pg_drop_replication_slot` 해야 한다.

## 헷갈렸던 점 / 함정
- 상태 변경(pause/stop/delete/topics reset) 은 전부 비동기다. REST 가 202/204 를 돌려준 뒤 status 토픽에 반영될 때까지 몇 초가 걸리므로 `wait_for` 로 기다린다.
- `tasks.max` 는 상한일 뿐이다. 태스크 수를 늘려 병렬화하려면 커넥터가 그걸 지원해야 한다 (Debezium 소스는 거의 1, JDBC sink 는 파티션 수만큼).
- pause 상태에서도 슬롯이 active 이므로 PG 는 WAL 을 계속 보존한다. 오래 pause 하면 디스크가 찬다 — 멈출 거면 stop 도 마찬가지(슬롯은 inactive 지만 남음). 진짜로 WAL 을 놓으려면 슬롯을 지워야 한다.

## 오해 → 실제
- **오해**: validate 응답에서 PASSWORD 값은 `"[hidden]"` 문자열로 가려진다.
  **실제**: `null` 이다. 그리고 `GET /config` 는 아예 평문으로 준다 (`test_validate_reports_missing_required_fields_without_creating`, `test_connector_config_endpoint_returns_password_in_plain_text`).
- **오해**: `PUT /topics/reset` 뒤 바로 `GET /topics` 가 `[]` 다.
  **실제**: 몇 초 뒤에 비워진다 (`test_connector_creates_topic_itself_and_reports_active_topics`).
- **오해**: `DELETE` 뒤 목록에서 빠지면 `GET /status` 도 바로 404.
  **실제**: 목록에서 빠진 직후엔 status 가 잠깐 더 남는다 (`test_delete_leaves_topic_and_slot_behind`).
- 나머지(tasks.max=3 → 1 태스크, pause 는 슬롯 active + 레코드 없음, stop 은 tasks [] + 슬롯 inactive, resume 은 스냅샷 없이 이어 받음, 409/400, 삭제 뒤 토픽/슬롯/publication 잔존) 는 예측대로.

## 대응 테스트
- [tests/test_01_connect_model.py](../tests/test_01_connect_model.py)

## 참고
- Connect REST API: https://kafka.apache.org/documentation/#connect_rest , 커넥터 개발 모델(Connector/Task): https://kafka.apache.org/documentation/#connect_developing
- KIP-875 (stop, 오프셋 API): https://cwiki.apache.org/confluence/display/KAFKA/KIP-875%3A+First-class+offsets+support+in+Kafka+Connect , KIP-158 (topic.creation): https://cwiki.apache.org/confluence/display/KAFKA/KIP-158%3A+Kafka+Connect+should+allow+source+connectors+to+set+topic-specific+settings+for+new+topics , KIP-558 (active topics): https://cwiki.apache.org/confluence/display/KAFKA/KIP-558%3A+Track+the+set+of+actively+used+topics+by+connectors+in+Kafka+Connect
- Config provider: https://kafka.apache.org/documentation/#connectconfigs_config.providers
- Debezium PostgreSQL 커넥터 속성(`slot.drop.on.stop`, `tasks.max`): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-connector-properties
