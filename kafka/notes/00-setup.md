# 00. 환경: KRaft 단일 브로커와 클라이언트

**한 줄 요약**: Kafka 4.x 는 ZooKeeper 없이 **KRaft** 로만 뜬다. 한 컨테이너가 브로커 + 컨트롤러를 겸하고(combined mode), 클라이언트는 `bootstrap.servers` 로 붙은 뒤 브로커가 알려주는 **advertised listener** 주소로 다시 연결한다. 그래서 컨테이너 안/밖 주소를 리스너 두 개로 따로 광고해야 한다.

## 핵심 개념
- **KRaft**: 메타데이터(토픽/파티션/리더)를 ZooKeeper 대신 브로커 내부의 Raft 쿼럼(`controller`)이 가진다. `process.roles=broker,controller` 면 한 프로세스가 둘 다. `AdminClient.describe_cluster()` 의 `controller` 가 그 노드다.
- **리스너 vs advertised 리스너**: `listeners` 는 소켓을 여는 주소, `advertised.listeners` 는 "클라이언트야, 나한테 이 주소로 와" 라고 메타데이터에 실어 보내는 주소. 클라이언트는 bootstrap 서버에서 메타데이터를 받은 뒤 **advertised 주소로** 파티션 리더에 붙는다. 컨테이너 내부는 `kafka:9092`, 호스트는 `localhost:19092` 로 따로 광고한 이유.
- **`auto.create.topics.enable=false`**: 기본값은 true 라 오타 토픽이 저절로 생긴다. 학습 환경에서는 끄고 `AdminClient.create_topics` 로 명시적으로 만든다. 없는 토픽을 `list_topics(topic=...)` 로 조회해도 파티션 0개짜리 메타데이터만 돌아오고 토픽은 안 생긴다.
- **produce 는 비동기**: `produce()` 는 로컬 버퍼에 넣고 즉시 돌아온다. `flush()` 가 전부 전달될 때까지 기다리고, 남은 개수를 돌려준다(0 이면 전부 전달). 전달 결과는 `on_delivery` 콜백으로 받는다.
- **값은 bytes**: `produce(value="hello")` 처럼 str 을 넘기면 UTF-8 로 인코딩해 보내고, consumer 는 항상 `bytes` 를 돌려준다. 직렬화/역직렬화는 내 몫 (10장).
- **버전**: `confluent_kafka.version()` 은 파이썬 패키지(str), `libversion()` 은 같이 들어 있는 librdkafka(tuple). 둘이 다를 수 있다 (2.16.2 / 2.16.0).

## 실습 순서
```bash
cd kafka
docker compose up -d --wait                       # 브로커 (healthcheck 통과까지 대기)
uv run pytest tests/test_00_setup.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec learn-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --version   # 4.4.0
docker compose down -v                            # 데이터까지 삭제
```

## 헷갈렸던 점 / 함정
- 컨테이너 포트만 열고 `advertised.listeners` 를 `kafka:9092` 로 두면 호스트에서 bootstrap 은 되는데 그 다음 연결(`kafka:9092`)이 DNS 실패로 끊긴다. "connect 는 되는데 produce 가 안 된다" 의 1순위 원인.
- `cp -r _template kafka` 로 시작하면 `_template/.venv` 까지 따라온다. `.venv/bin/pytest` 의 shebang 이 템플릿 venv 를 가리켜 `ModuleNotFoundError` 가 난다. `rm -rf .venv && uv sync`.
- 호스트 포트를 9092 가 아니라 19092 로 둔 이유: 이 머신에 다른 서비스가 많아 충돌을 피하려고. 컨테이너 안에서는 9092 그대로.
- `list_topics(topic="없는토픽")` 은 예외가 아니라 파티션 0개 메타데이터를 돌려준다. 토픽 존재 확인은 `list_topics().topics` 에 키가 있는지로.

## 오해 → 실제 (테스트로 확인)
- **오해**: `confluent_kafka.version()` 도 `libversion()` 처럼 `(str, int)` 튜플이다.
  **실제**: `version()` 은 `"2.16.2"` 문자열, `libversion()` 만 `("2.16.0", 34603263)` 튜플. (`test_client_version_is_pinned`)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- KRaft: https://kafka.apache.org/documentation/#kraft
- apache/kafka Docker 이미지 설정: https://kafka.apache.org/documentation/#docker
- 리스너 설정: https://kafka.apache.org/documentation/#listener_configuration
- confluent-kafka-python API: https://docs.confluent.io/kafka-clients/python/current/api.html
