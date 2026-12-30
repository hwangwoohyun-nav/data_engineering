# 04. GSSAPI

**한 줄 요약**: 애플리케이션은 Kerberos 를 직접 다루지 않고 **GSSAPI**(RFC 2743/4121) 로 쓴다. 이름(`Name`) → 자격 증명(`Credentials`: initiator 는 ccache 의 TGT, acceptor 는 keytab) → **보안 컨텍스트**(`SecurityContext`) 를 토큰 왕복으로 세우면(AP-REQ/AP-REP), 그 뒤 메시지는 **세션 키** 로 `wrap`(기밀성)/`get_signature`(MIC, 무결성) 한다. 이 틀 위에 SPNEGO/HTTP(05장), SASL/Kafka(11장), Hadoop RPC(12장) 가 다 올라간다.

## 핵심 개념
- **이름** (`test_names_principal_vs_hostbased`): `Name("svc/host@REALM", NameType.kerberos_principal)` 또는 호스트 기반 `Name("svc@host", NameType.hostbased_service)`. 후자는 `canonicalize(MechType.kerberos)` 로 `svc/host@REALM` 이 된다 (HTTP 클라이언트가 `HTTP@www.example.com` 으로 쓰는 이유).
- **자격 증명** (`test_credentials_sources`): `Credentials(usage="initiate")` 는 `KRB5CCNAME` 캐시의 TGT (lifetime = TGT 남은 시간, mechs 에 krb5 + SPNEGO). 다른 캐시/keytab 은 cred store 확장 `store={"ccache": …}` / `{"keytab": …}`. acceptor(`usage="accept"`) 는 keytab 에 그 이름의 키가 있는지 **획득 시점에** 검사하고(없으면 "Key table file … not found" / "No key table entry"), lifetime 은 None. TGT 가 없으면 획득 시점에 "No credentials cache found". `raw.acquire_cred_with_password` 는 kinit 없이 비밀번호로 TGT 를 MEMORY 에 받고(`Credentials(base=…)` 로 감싼다), `raw.store_cred_into({"ccache": …}, creds, mech=KRB5)` 로 파일 캐시에 내보낼 수 있다.
- **핸드셰이크** (`test_handshake_tokens_mutual_auth_and_context_attributes`): initiator `step()` → 토큰1(AP-REQ, 티켓이 통째로 들어 있어 700 바이트쯤) → acceptor `step(토큰1)` → 토큰2(AP-REP, 150 바이트) → initiator `step(토큰2)`. 토큰은 RFC 2743 프레이밍 `0x60 <len> OID(1.2.840.113554.1.2.2) <id>` 이고 id 는 AP-REQ `01 00`, AP-REP `02 00`, KRB-ERROR `03 00`. **상호 인증** 플래그가 없으면 토큰 하나로 끝나고 서버는 자기를 증명하지 않는다. 컨텍스트 속성: `initiator_name`/`target_name`, `actual_flags`(요청 중 실제 합의된 것), `lifetime`(= 서비스 티켓 남은 시간; acceptor 는 clockskew 300초를 더해 본다), `raw.krb5_get_tkt_flags`(티켓 플래그), `krb5_extract_authtime_from_sec_context`. `export()` 로 다른 프로세스에 넘길 수 있고 **원본은 소비** 된다. `krb5_export_lucid_sec_context` 로 세션 키(subkey, aes256 32 바이트) 를 꺼내 양쪽이 같은 키임을 확인했다 — 이것도 컨텍스트를 소비한다.
- **메시지 보호** (`test_wrap_unwrap_and_mic`): `wrap(data, encrypt=True)` 는 RFC 4121 wrap 토큰(`05 04` 로 시작) 에 암호문, `encrypt=False` 면 평문 + 체크섬(평문이 보인다). `get_signature`(MIC 28 바이트) 는 데이터와 분리된 서명. 양방향 모두 같은 컨텍스트로.
- **replay / 순서** (`test_replay_and_out_of_sequence_detection`): acceptor 는 AP-REQ 의 authenticator 해시를 **replay cache**(`KRB5RCACHEDIR/krb5_<uid>.rcache2`, 5분 창) 에 넣고 같은 게 또 오면 `Request is a replay`. per-message 토큰은 순서 번호로 gap(`An expected per-message token was not received`), 역순(`A later token has already been processed`), 중복(`duplicate of an earlier token`) 을 구분한다 — `replay_detection`/`out_of_sequence_detection` 플래그를 요청했을 때만. 플래그 없이는 역순/중복이 그냥 통과한다.
- **채널 바인딩** (`test_channel_bindings`): `raw.ChannelBindings(application_data=…)` 로 TLS 세션 같은 바깥 채널과 인증을 묶는다. 양쪽이 다 주는데 다르면 거부, 한쪽만 주면 MIT 는 통과시킨다 (initiator 가 안 보냈으면 검사할 것이 없다).
- **keytab 불일치** (`test_keytab_mismatch_errors`): 다른 서비스의 키로 풀면 `Cannot decrypt ticket for A using keytab key for B`; acceptor 이름을 비우면 keytab 에서 티켓의 서비스 이름을 찾고 없으면 `Request ticket server … not found in keytab (ticket kvno N)`; 회전 뒤 옛 keytab 은 `Cannot find key for … kvno N in keytab`. GSSAPI 는 Kerberos 오류를 major `Unspecified GSS failure` + minor 문자열로 준다 — 진단은 **minor 메시지** 를 본다.

## 실습 순서
```bash
cd kerberos && export KRB5_CONFIG=$PWD/config/krb5.conf KRB5CCNAME=FILE:/tmp/cc KRB5RCACHEDIR=/tmp
kadmin -p admin/admin -w learn-admin-pw0 -q "addprinc -randkey gsvc/localhost"
kadmin -p admin/admin -w learn-admin-pw0 -q "ktadd -k /tmp/gsvc.keytab gsvc/localhost"
kinit alice
uv run python - <<'PY'
from gssapi import Name, NameType, Credentials, SecurityContext, RequirementFlag as RF
tn = Name("gsvc/localhost@LEARN.LOCAL", NameType.kerberos_principal)
s = SecurityContext(creds=Credentials(usage="accept", name=tn, store={"keytab": "/tmp/gsvc.keytab"}), usage="accept")
c = SecurityContext(name=tn, usage="initiate", flags=RF.mutual_authentication | RF.confidentiality)
c.step(s.step(c.step())); print(s.initiator_name, c.lifetime)
print(s.unwrap(c.wrap(b"hello", True).message))
PY
uv run pytest tests/test_04_gssapi.py -v
```

## 헷갈렸던 점 / 함정
- **python-gssapi 의 step() 은 오류를 미룬다**: 처리에 실패해도 상대에게 보낼 오류 토큰(KRB-ERROR) 이 생기면 그 토큰을 돌려주고 예외는 그 컨텍스트의 **다음 호출**(`.complete` 등) 에서 난다 (`__DEFER_STEP_ERRORS__`). 반환 토큰만 보고 "성공" 으로 착각하기 쉽다. 완료 판단은 항상 `.complete`.
- `KRB5RCACHEDIR` 같은 환경 변수는 프로세스 시작 전에 있어야 한다. 테스트 안에서 `os.environ` 으로 바꿔도 libkrb5 가 못 봤다 (conftest 가 import 시점에 `.kerberos/` 로 고정).
- `export()` 와 `krb5_export_lucid_sec_context` 는 둘 다 컨텍스트를 **소비** 한다. 뒤에 쓰면 "No context has been established".
- `store_cred_into` 는 mech 를 줘야 하고, raw 핸들을 `Credentials(base=…)` 로 감싼 뒤엔 raw 핸들로 저장하면 "A required input parameter could not be read" 가 난다. 감싼 객체를 넘긴다.
- 토큰 프레이밍의 길이 필드는 가변(DER) 이라 OID 오프셋이 토큰마다 다르다 (AP-REQ 는 `60 82 xx xx`, AP-REP/KRB-ERROR 는 `60 xx`).
- 모듈 공용 TGT(`kinit -l 1h`) 를 쓰므로 마지막 테스트가 keytab 을 회전한 뒤 `kdestroy` + `kinit` 으로 새 티켓을 받는다. 캐시의 옛 서비스 티켓은 kvno 가 달라 새 keytab 으로도 못 푼다 (03장).

## 오해 → 실제 (테스트로 확인)
- **오해**: AP-REQ 를 재전송하면 acceptor 의 `step()` 이 바로 예외를 던진다.
  **실제**: 오류 토큰을 돌려주고 예외는 미뤄진다. 이것 때문에 탐색 때 "replay 가 검출 안 된다" 고 한참 헤맸다 (strace 로 rcache 읽기까지 확인한 뒤에야 python-gssapi 의 지연 예외를 알았다). (`test_replay_and_out_of_sequence_detection`)
- **오해**: 채널 바인딩을 한쪽만 주면 불일치로 거부된다.
  **실제**: 양쪽이 다 주고 다를 때만 거부. (`test_channel_bindings`)
- **오해**: acceptor 의 컨텍스트 수명은 initiator 와 같다.
  **실제**: clockskew(300초) 만큼 더 길다. (`test_handshake_tokens_mutual_auth_and_context_attributes`)
- **오해**: lucid 컨텍스트 export 는 조회 함수라 여러 번 불러도 된다.
  **실제**: 컨텍스트를 삭제한다. (같은 테스트)

## 대응 테스트
- [tests/test_04_gssapi.py](../tests/test_04_gssapi.py)

## 참고
- python-gssapi 문서: https://pythongssapi.github.io/python-gssapi/ (high-level API: https://pythongssapi.github.io/python-gssapi/gssapi.html)
- cred store 확장(ccache/keytab): https://web.mit.edu/kerberos/krb5-latest/doc/appdev/gssapi.html#credential-store-extensions
- MIT GSSAPI 가이드(replay cache, 채널 바인딩, lucid, tkt flags): https://web.mit.edu/kerberos/krb5-latest/doc/appdev/gssapi.html
- replay cache: https://web.mit.edu/kerberos/krb5-latest/doc/basic/rcache_def.html
- RFC 2743 (GSSAPI v2), RFC 4121 (Kerberos V5 GSSAPI mech, 토큰 형식): https://www.rfc-editor.org/rfc/rfc2743 , https://www.rfc-editor.org/rfc/rfc4121
