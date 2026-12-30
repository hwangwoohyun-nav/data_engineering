# 05. SPNEGO 와 HTTP Negotiate

**한 줄 요약**: 브라우저/HTTP 클라이언트의 Kerberos SSO 는 `401 WWW-Authenticate: Negotiate` → `Authorization: Negotiate <base64 토큰>` 한 번의 왕복이다. 토큰은 Kerberos AP-REQ 를 **SPNEGO**(RFC 4178, OID 1.3.6.1.5.5.2) 로 한 겹 감싼 negTokenInit 이고, 서버는 negTokenResp(AP-REP) 를 200 응답의 `WWW-Authenticate` 에 실어 돌려준다. 클라이언트는 URL 호스트로 `HTTP@<host>` 서비스 티켓을 받아 보내므로 서버엔 `HTTP/<host>` keytab 이 있어야 한다. WebHDFS(12장)·Trino/Presto·Kafka REST 등이 전부 이 방식이다.

## 핵심 개념
- **SPNEGO 토큰 해부** (`test_spnego_token_anatomy_with_pyspnego`): negTokenInit = GSS 프레이밍 `60 82 … 06 06 2b 06 01 05 05 02`(SPNEGO OID) + `mechTypes`(지원 mech OID 목록, Kerberos 는 1.2.840.113554.1.2.2) + `mechToken`(첫 mech 의 토큰을 **미리** 실어 왕복을 아낀다, optimistic). negTokenResp = `negState`(0 accept-completed, 1 accept-incomplete, 2 reject, 3 request-mic) + `supportedMech` + `responseToken`(AP-REP) + `mechListMIC`. pyspnego 의 `spnego.client(hostname, service, protocol="negotiate")` 는 SPN `HTTP/localhost4`, `negotiated_protocol == "kerberos"`, 양쪽 `session_key` 동일(32 바이트). `protocol="kerberos"` 면 포장 없이 krb5 토큰이 바로 나온다.
- **mech 협상** (`test_mechanism_negotiation_states`): python-gssapi 로 `mech=SPNEGO` initiator 를 만들면 완료 전 `mech` 는 SPNEGO, 완료 뒤엔 협상된 krb5 로 바뀐다. acceptor 자격 증명(기본 mechs = SPNEGO + krb5) 은 포장 없는 krb5 토큰도 받지만, `mechs=[krb5]` 로만 만든 acceptor 는 SPNEGO 토큰을 "No credentials were supplied" 로 거부한다. 서버가 모르는 mech(NTLM) 만 제시하면 reject(2) + "An unsupported mechanism was requested". 클라이언트가 `[NTLM, krb5]` 순서로 제시하고 토큰은 안 실으면 서버는 krb5 를 고르되 **request-mic(3)** 로 답하고, 이후 accept-incomplete(1) 응답에 `mechListMIC`(세션 키로 mechTypes DER 을 서명) 를 붙인다. 클라이언트도 MIC 를 보내야 완료되며 틀린 MIC 는 "invalid Message Integrity Check". 첫 선호 mech 가 아닌 것이 골라질 때 다운그레이드(강한 mech 를 목록에서 지우는 중간자) 를 막는 장치다.
- **HTTP 401 왕복** (`test_http_401_negotiate_round_trip`): 인증 없는 요청 → `401 WWW-Authenticate: Negotiate`(토큰 없는 challenge). requests-gssapi `HTTPSPNEGOAuth()` 는 그 401 을 보고 `Authorization: Negotiate <base64 negTokenInit>` 로 같은 요청을 다시 보낸다(`r.history == [401]`). 서버는 SPNEGO acceptor(`Credentials(usage="accept", name=Name("HTTP@localhost4", hostbased_service), store={"keytab": …})`) 로 검증하고 `initiator_name` 으로 사용자를 안다. 200 응답의 `WWW-Authenticate: Negotiate <negTokenResp>` 가 상호 인증 재료. 라이브러리 없이도 gssapi 토큰을 base64 로 헤더에 실으면 된다. 서비스 티켓은 캐시에 남아 다음 요청은 KDC 에 가지 않는다 (KDC 로그의 TGS 줄 수가 그대로).
- **상호 인증 모드** (`test_mutual_authentication_modes`): 기본 `DISABLED` 는 서버 토큰을 보지 않는다. `REQUIRED` 는 200 이어도 서버 토큰이 없으면 `MutualAuthenticationError` (본문도 지운 `SanitizedResponse`). `OPTIONAL` 은 있으면 검증, 없으면 통과.
- **opportunistic 과 대상 이름** (`test_opportunistic_and_target_name`): `opportunistic_auth=True` 는 401 을 기다리지 않고 첫 요청부터 토큰을 보낸다. 대상 SPN 은 기본 `HTTP@<URL 호스트>` 라 IP 로 접속하면 `HTTP/127.0.0.1@REALM` 티켓을 요청하다 "Server … not found in Kerberos database" 로 실패하고 **조용히 401** 로 끝난다(예외 없음, 로그에만). `target_name="HTTP@localhost4"` 로 고정하면 된다(프록시/LB 뒤 실제 이름). `creds=` 로 다른 사용자의 자격 증명을 줄 수 있다.
- **실패 진단** (`test_failures_no_ticket_and_stale_keytab`): TGT 가 없으면 클라이언트가 토큰을 못 만들어 401 그대로. SPNEGO 의 오류는 "SPNEGO cannot find mechanisms to negotiate" 뿐이라 원인이 안 보이고, `mech=KRB5` 로 해 보면 "No Kerberos credentials available (default cache: …)" 가 나온다. 서비스 키를 회전한 뒤 서버가 옛 keytab 을 쓰면 클라이언트는 정상 토큰을 보내지만 서버가 "Request ticket server HTTP/localhost4@… kvno 3 not found in keytab; keytab is likely out of date" 로 거부하고 클라이언트는 401 만 본다. 원인은 서버 로그에만 있다.

## 실습 순서
```bash
cd kerberos && export KRB5_CONFIG=$PWD/config/krb5.conf KRB5CCNAME=FILE:/tmp/cc
kadmin -p admin/admin -w learn-admin-pw0 -q "addprinc -randkey HTTP/localhost4"
kadmin -p admin/admin -w learn-admin-pw0 -q "ktadd -k /tmp/http.keytab HTTP/localhost4"
kinit alice
uv run python - <<'PY'
import spnego
from spnego._spnego import unpack_token
c = spnego.client(hostname="localhost", service="HTTP", protocol="negotiate")
t = c.step(); print(unpack_token(t).mech_types)   # ['1.2.840.113554.1.2.2']
PY
uv run pytest tests/test_05_spnego_http_negotiate.py -v
```

## 헷갈렸던 점 / 함정
- 이 장의 서비스 호스트 이름은 `localhost4`(/etc/hosts 의 127.0.0.1 별칭) 다. `HTTP/localhost` 는 12장 Kerberos HDFS 의 WebHDFS 가 keytab 으로 들고 있어서 여기서 만들고 지우고 회전시키면 그쪽이 깨진다.
- **requests-gssapi 1.4.0 의 상호 인증 구멍**: 서버가 깨진 토큰을 `WWW-Authenticate` 에 보내도 `REQUIRED` 가 통과한다. python-gssapi 가 `step()` 오류를 미루는데(04장) 라이브러리는 step 의 반환값만 보고 `.complete` 를 확인하지 않는다. 테스트에서 `auth.context["localhost"].complete` 를 읽으면 그제야 "Invalid token was supplied" 가 난다. 상호 인증이 중요하면 직접 `.complete` 를 확인하거나 TLS 에 기대야 한다.
- pyspnego 0.13 에서 `NegotiateOptions.use_gssapi` 를 주면 "Protocol negotiate is not available" 이다. gssapi 프록시는 `kerberos` 만 제공하고 SPNEGO 포장은 pyspnego 자체 구현(negotiate 프록시) 이 한다. 옵션 없이 쓰면 된다.
- `acquire_cred_with_password` 로 받은 자격 증명의 기본 mechs 는 krb5 하나다. SPNEGO initiator 에 쓰려면 `mechs=[SPNEGO, KRB5]` 로 획득한다.
- `principal` 픽스처는 이름에 uuid 를 붙이므로 프로토콜이 이름을 정하는 `HTTP/localhost4` 는 `exact=True` 로 만든다. 탐색용으로 만든 `HTTP/localhost4` 가 남아 있으면 "already exists" 로 픽스처가 실패한다.
- requests 는 재시도에 같은 PreparedRequest 객체를 쓰므로 `r.history[0].request.headers` 에도 나중에 붙인 Authorization 이 보인다. 첫 요청에 헤더가 없었다는 증거는 서버 쪽 기록으로 본다.
- 서버 핸들러 안에서 `Credentials(...)` 획득 실패가 try 밖에 있으면 핸들러가 죽어 클라이언트는 `RemoteDisconnected` 를 본다. keytab 관련 오류는 획득 시점에 나므로(04장) 획득도 try 안에.

## 오해 → 실제 (테스트로 확인)
- **오해**: 클라이언트가 [NTLM, krb5] 를 제시하면 서버는 그냥 krb5 를 골라 accept-incomplete 로 답한다.
  **실제**: 첫 선호가 아니므로 request-mic(3) 로 답하고 양쪽이 mechListMIC 를 교환해야 완료된다. (`test_mechanism_negotiation_states`)
- **오해**: `REQUIRED` 상호 인증은 서버 토큰이 틀리면 반드시 예외다.
  **실제**: 없으면 예외, 깨진 토큰이면 통과(지연 예외 미확인). (`test_mutual_authentication_modes`)
- **오해**: TGT 가 없으면 요청 자체가 예외로 끝난다.
  **실제**: `SPNEGOExchangeError` 는 삼켜지고 401 응답이 그대로 돌아온다. 로그 레벨 ERROR 에만 원인이 남는다. (`test_failures_no_ticket_and_stale_keytab`)
- **오해**: 옛 keytab 오류는 04장처럼 "Cannot find key for … kvno N in keytab" 이다.
  **실제**: acceptor 이름을 hostbased 로 줬을 때는 "Request ticket server … kvno 3 not found in keytab; keytab is likely out of date". 같은 상황에 문구가 둘이다. (같은 테스트)

## 대응 테스트
- [tests/test_05_spnego_http_negotiate.py](../tests/test_05_spnego_http_negotiate.py)

## 참고
- RFC 4178 (SPNEGO): https://www.rfc-editor.org/rfc/rfc4178 , RFC 4559 (HTTP Negotiate): https://www.rfc-editor.org/rfc/rfc4559
- pyspnego: https://github.com/jborean93/pyspnego
- requests-gssapi: https://github.com/pythongssapi/requests-gssapi
- MIT GSSAPI 가이드(SPNEGO, cred store, set_neg_mechs): https://web.mit.edu/kerberos/krb5-latest/doc/appdev/gssapi.html
