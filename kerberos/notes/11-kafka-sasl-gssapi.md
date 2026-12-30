# 11. Kafka SASL/GSSAPI

**한 줄 요약**: Kafka 는 SASL 핸드셰이크 안에 GSSAPI 토큰을 실어 보낸다. 브로커는 JAAS 의 `Krb5LoginModule` 로 keytab(`kafka/localhost`) 에 로그인해 acceptor 가 되고, 클라이언트는 TGT 로 `kafka/<bootstrap 호스트>` 서비스 티켓을 받아 보낸다. 인증된 프린시펄은 `sasl.kerberos.principal.to.local.rules` 로 `User:<이름>` 이 되어 ACL 의 주체가 된다. 인증은 연결할 때 한 번이라 TGT 가 만료돼도 기존 연결은 산다 — `connections.max.reauth.ms`(KIP-368) 를 켠 리스너만 재인증하다 끊긴다.

## 핵심 개념
- **핸드셰이크** (`test_gssapi_authentication`): `security_protocol=SASL_PLAINTEXT, sasl_mechanism=GSSAPI`. kafka-python 로그 `Authenticated as alice@LEARN.LOCAL to kafka/localhost@LEARN.LOCAL via SASL / GSSAPI`, KDC 로그 `TGS_REQ … alice for kafka/localhost`, 브로커 로그 `Successfully authenticated client: authenticationID=alice@LEARN.LOCAL`. 서비스 프린시펄은 `sasl_kerberos_service_name + '/' + bootstrap 의 호스트 문자열` 이라 IP 로 붙으면 `kafka/127.0.0.1 not found`; `sasl_kerberos_domain_name="localhost"` 나 `sasl_kerberos_name=gssapi.Name(...)` 으로 덮는다. 그래서 compose 는 HOST 리스너를 `localhost:19490` 으로 **광고** 한다(IP 로 광고하면 메타데이터 뒤 재연결이 깨진다).
- **실패는 전부 "Unable to bootstrap"**: 티켓 없음(`No Kerberos credentials available`), 잘못된 서비스 이름(`Server other/localhost not found`), 브로커가 안 켠 메커니즘(PLAIN → 브로커 `Failed authentication … (Unsupported SASL mechanism PLAIN)`, 클라이언트엔 `socket disconnected`) 모두 `KafkaTimeoutError` 로 끝나고 진짜 이유는 `kafka.net.*` 로거에 있다. `bootstrap_timeout_ms`(기본 30초) 를 줄여야 빨리 끝난다.
- **ACL 과 이름 매핑** (`test_acls_and_principal_mapping`): `StandardAuthorizer` + `allow.everyone.if.no.acl.found=false` 라 ACL 없는 alice 는 Metadata 의 DESCRIBE 부터 거부된다(`kafka-authorizer.log`: `Principal = User:alice is Denied operation = DESCRIBE`). ACL 주체는 Kerberos 프린시펄이 아니라 매핑된 이름이다: `RULE:[1:$1@$0](bob@LEARN\.LOCAL)s/.*/robert/` 로 bob 은 `User:robert`, `DEFAULT` 는 기본 realm 이면 첫 컴포넌트(`admin/admin@LEARN.LOCAL` → `admin`, super.users). kafka-python 3 producer 는 기본 멱등이라 WRITE ACL 없는 bob 은 `InitProducerId` 의 `ClusterAuthorizationFailed` 에 먼저 걸리고, `enable_idempotence=False` 면 `TopicAuthorizationFailed`. 소비엔 토픽 READ + 그룹 READ.
- **티켓 만료와 재인증** (`test_ticket_expiry_and_reauth`): 25초짜리 TGT 로 두 리스너에 붙인다. `connections.max.reauth.ms=0`(HOST) 은 TGT 만료 뒤에도 produce 가 된다(세션은 이미 인증됨). REAUTH(19491, `listener.name.reauth.gssapi.connections.max.reauth.ms=10000`) 는 브로커가 세션 수명 `min(10000, 티켓 남은 시간)` 을 주고 kafka-python 이 `Scheduling SASL re-authentication in …s` 로 재인증한다. 티켓이 살아 있는 동안은 조용히 지나가고, 만료 직전 재인증은 `SASL re-authentication failed: … Ticket expired` → 연결이 끊겨 produce 가 타임아웃. 새 연결도 `Ticket expired`. **재로그인 = kinit**: 같은 producer 객체가 다음 재연결에서 새 TGT 를 집어 되살아난다. (Java 클라이언트는 keytab 이면 `sasl.kerberos.min.time.before.relogin` 으로 자동 재로그인.)

## 실습 순서
```bash
cd kerberos && scripts/kafka-keytab.sh           # kafka/localhost 프린시펄 + .kerberos/kafka/kafka.keytab
docker compose --profile kafka up -d --wait kafka  # apache/kafka 4.4, HOST 127.0.0.1:19490(재인증 없음) / REAUTH 19491(10초)
kinit admin/admin   # super user: 토픽·ACL 관리
uv run python -c "from kafka import KafkaAdminClient; print(KafkaAdminClient(bootstrap_servers='localhost:19490', security_protocol='SASL_PLAINTEXT', sasl_mechanism='GSSAPI').describe_cluster())"
docker exec learn-kdc-kafka tail /opt/kafka/logs/kafka-authorizer.log
uv run pytest tests/test_11_kafka_sasl_gssapi.py -v     # 약 1분 (티켓 만료 대기)
```

## 헷갈렸던 점 / 함정
- apache/kafka 이미지는 Alpine + JDK 25 이고 MIT 라이브러리가 없다. JVM 자체 Kerberos 구현이 `-Djava.security.krb5.conf=/etc/krb5.conf` 를 읽으므로 `kdc/krb5.conf` 를 마운트한다(`includedir` 디렉터리도 tmpfs 로). 환경 변수 `KAFKA_LISTENER_NAME_HOST_GSSAPI_SASL_JAAS_CONFIG` 가 `listener.name.host.gssapi.sasl.jaas.config` 로 변환된다. compose 안의 `$1` 은 `$$1` 로 쓴다.
- 내부(PLAINTEXT) 리스너의 브로커 자신은 `User:ANONYMOUS` 라 super.users 에 넣어야 컨트롤러/내부 요청이 돈다. 운영에선 내부 리스너도 SASL 로.
- `describe_acls`/`delete_acls` 의 `ResourcePatternFilter` 는 `pattern_type` 에 `ACLResourcePatternType` 을 꼭 준다(None 이면 IllegalArgumentError).
- kafka-python 은 연결마다 `KRB5CCNAME` 의 기본 캐시로 컨텍스트를 만든다. 사용자를 바꾸려면 환경 변수를 바꾸고 새 클라이언트를 만든다.
- 재인증 테스트에서 "만료 전엔 Ticket expired 가 없다" 는 예측은 틀렸다 — 브로커가 세션 수명을 티켓 만료에 맞춰 줄이므로 만료 직전에 한 번 더 재인증하다 실패한다.
- 인증 실패 로그(`Failed authentication with … (Unsupported SASL mechanism PLAIN)`) 와 ACL 거부(`kafka-authorizer.log`) 는 stdout 이 아니라 컨테이너 안 `/opt/kafka/logs/` 에 있다.

## 오해 → 실제 (테스트로 확인)
- **오해**: TGT 가 만료되면 Kafka 연결도 끊긴다.
  **실제**: 재인증을 켜지 않은 리스너에선 기존 연결이 계속 된다. 새 연결만 실패. (`test_ticket_expiry_and_reauth`)
- **오해**: 재인증 리스너에선 티켓이 살아 있는 동안엔 "Ticket expired" 가 안 나온다.
  **실제**: 세션 수명이 티켓 만료로 잘려 만료 직전 재인증이 실패하며 나온다. (`test_ticket_expiry_and_reauth`)
- **오해**: ACL 엔 `User:bob@LEARN.LOCAL` 처럼 프린시펄을 쓴다.
  **실제**: 매핑 규칙을 거친 이름(`User:robert`) 이다. (`test_acls_and_principal_mapping`)

## 대응 테스트
- [tests/test_11_kafka_sasl_gssapi.py](../tests/test_11_kafka_sasl_gssapi.py)

## 참고
- Kafka SASL/GSSAPI 설정: https://kafka.apache.org/documentation/#security_sasl_kerberos
- 프린시펄 매핑 규칙(`sasl.kerberos.principal.to.local.rules`): https://kafka.apache.org/documentation/#brokerconfigs_sasl.kerberos.principal.to.local.rules
- 재인증(`connections.max.reauth.ms`, KIP-368): https://cwiki.apache.org/confluence/display/KAFKA/KIP-368%3A+Allow+SASL+Connections+to+Periodically+Re-Authenticate
- ACL/StandardAuthorizer: https://kafka.apache.org/documentation/#security_authz
- kafka-python SASL 설정: https://kafka-python.readthedocs.io/en/master/apidoc/KafkaProducer.html
- apache/kafka 이미지 환경 변수: https://github.com/apache/kafka/blob/trunk/docker/examples/README.md
