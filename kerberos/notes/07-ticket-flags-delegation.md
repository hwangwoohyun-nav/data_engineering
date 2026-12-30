# 07. 티켓 플래그와 위임

**한 줄 요약**: 티켓 안의 **플래그**(F forwardable, P proxiable, R renewable, I initial, A pre-authent, T transited-checked, O ok-as-delegate, f forwarded) 는 클라이언트의 요청(`kinit -f/-p/-r`) 과 KDC 의 프린시펄 정책(`-allow_forwardable` 등) 의 교집합이다. **위임** 은 initiator 가 forwardable TGT 로 KDC 에서 "forwarded TGT" 를 받아 AP-REQ 에 실어 보내는 것이고(acceptor 의 `delegated_creds`), 서비스가 사용자 대신 다른 서비스에 붙을 수 있게 된다. 사용자 TGT 없이 사용자 이름만으로 하는 **S4U2Self** 는 MIT 에서 되지만, 그 티켓으로 다른 서비스까지 가는 **S4U2Proxy** 는 DB2 백엔드엔 위임 허용 목록이 없어 거절된다.

## 핵심 개념
- **플래그** (`test_ticket_flags`): `kinit -f -p -r 1d` → TGT `FPRIA`. 서비스 티켓은 TGT 의 F/P/R/A 를 물려받고 I 가 빠지며 `T` 가 붙는다. `+ok_as_delegate` 서비스의 티켓엔 `O`. `kinit -R` 로 갱신한 TGT 는 TGS 로 받았어도 `I` 를 유지한다(`FPRIAT`). `-F -P` 로 끄면 `RIA`. KDC 정책 `-allow_forwardable` 사용자는 `-f` 를 요청해도 **조용히** F 없는 TGT(`RI`) 를 받는다(오류 아님). `-requires_preauth` 면 `A` 가 빠진다. GSSAPI 의 `krb5_get_tkt_flags` 비트(RFC 4120 TicketFlags: 0x40000000 F, 0x20000000 f, 0x10000000 P, 0x00800000 R, 0x00400000 I, 0x00200000 A, 0x00080000 T, 0x00040000 O) 가 `klist -f` 글자에 대응한다.
- **GSSAPI 위임** (`test_gssapi_delegation`): forwardable TGT + `RequirementFlag.delegate_to_peer` → `actual_flags` 에 delegate, acceptor `delegated_creds` 는 alice 의 자격 증명(수명 = 원래 TGT 의 남은 시간). `store_cred_into` 로 캐시에 넣으면 `Ff` 플래그가 붙은 alice 의 TGT 이고, 서비스는 그걸로 **alice 로서** 다른 서비스에 붙는다(acceptor 의 `initiator_name` 이 alice, 티켓에 `f`). TGT 가 forwardable 이 아니면(`kinit -F` 또는 `-allow_forwardable` 사용자) 위임 요청은 **조용히 무시** 된다(`actual_flags` 에 없고 `delegated_creds` None). `RequirementFlag.ok_as_delegate` 는 "KDC 가 티켓에 O 를 찍어 준 서비스에만 위임" 하는 정책 플래그다: plain 서비스엔 안 하고 `+ok_as_delegate` 서비스엔 한다. 클라이언트가 서비스마다 신뢰 여부를 하드코딩하지 않아도 되는 방법(브라우저가 쓴다).
- **S4U2Self / S4U2Proxy** (`test_s4u2self_and_s4u2proxy`): 서비스 자신의 initiator 자격 증명은 cred store `client_keytab` + `ccache` 로 kinit 없이 얻는다. `raw.acquire_cred_impersonate_name(service_creds, alice)` 가 S4U2Self(protocol transition): 사용자 TGT 없이 **자기 앞으로** alice 의 서비스 티켓을 받아, 자기 acceptor 에 대면 `initiator_name` 이 alice 다(웹 SSO 가 다른 방식으로 사용자를 인증한 뒤 Kerberos 세계로 넘어갈 때). 없는 사용자는 "Client not found in Kerberos database". 그 티켓으로 **다른** 서비스에 가는 S4U2Proxy 는 KDC 의 "누가 어디로 위임 가능" 목록이 필요한데 MIT 의 DB2 백엔드엔 없어(LDAP 백엔드의 `krbAllowedToDelegateTo` 만, 2019 krb5 메일링리스트 답변) `+ok_to_auth_as_delegate` 를 줘도 "KDC can't fulfill requested option". FreeIPA/AD 에서 하는 제약 위임은 여기까지가 한계.

## 실습 순서
```bash
cd kerberos && export KRB5_CONFIG=$PWD/config/krb5.conf KRB5CCNAME=FILE:/tmp/cc
kinit -f -p -r 1d alice && klist -f | grep Flags            # FPRIA
kadmin -p admin/admin -w learn-admin-pw0 -q "addprinc -randkey +ok_as_delegate web/localhost"
kvno web/localhost && klist -f | grep -A1 web | grep Flags    # FPRATO
kadmin -p admin/admin -w learn-admin-pw0 -q "modprinc -allow_forwardable alice"; kinit -f alice; klist -f | grep Flags   # RI
kadmin -p admin/admin -w learn-admin-pw0 -q "modprinc +allow_forwardable alice"
uv run pytest tests/test_07_ticket_flags_delegation.py -v
```

## 헷갈렸던 점 / 함정
- 위임이 안 될 때 오류가 없다. `delegate_to_peer` 를 요청했는데 TGT 가 forwardable 이 아니면 핸드셰이크는 성공하고 `delegated_creds` 만 None 이다. 반드시 `actual_flags` 를 본다.
- `delegated_creds` 는 acceptor 프로세스의 메모리에만 있다. 다른 프로세스/프레임워크로 넘기려면 `store_cred_into` 로 캐시에 써야 하고, 그 캐시의 TGT 수명은 원래 사용자의 TGT 를 넘지 못한다.
- S4U2Self 로 받은 티켓은 서비스 **자기 자신** 앞으로만 유효하다. 다른 서비스에 쓰려다 "KDC can't fulfill requested option" 을 보면 S4U2Proxy 제약 위임 설정(이 KDC 에선 불가) 문제다. 1.20+ 는 S4U 에 PAC 도 요구한다(README-1.21).
- 이 KDC(1.21, DB2) 에선 `+ok_to_auth_as_delegate` 유무와 무관하게 S4U2Self 티켓이 forwardable 이었다. 문서상 "forwardable 티켓을 받을 수 있게 하는" 플래그지만 DB2 백엔드에선 차이를 못 봤다(테스트는 "없어도 forwardable" 만 단정).
- `kinit -R` 한 TGT 에 `I` 가 남는다. "initial 이 없으면 TGS 로 받은 것" 이라는 단순 규칙은 갱신 티켓엔 안 맞는다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `-allow_forwardable` 사용자가 `kinit -f` 하면 오류가 난다.
  **실제**: 성공하고 F 만 빠진다. (`test_ticket_flags`)
- **오해**: 갱신한 TGT 는 TGS 응답이므로 I 플래그가 없다.
  **실제**: `FPRIAT` 로 I 가 유지된다. (`test_ticket_flags`)
- **오해**: `+ok_to_auth_as_delegate` 만 주면 S4U2Proxy 가 된다.
  **실제**: DB2 백엔드엔 위임 대상 목록이 없어 "KDC can't fulfill requested option". (`test_s4u2self_and_s4u2proxy`)

## 대응 테스트
- [tests/test_07_ticket_flags_delegation.py](../tests/test_07_ticket_flags_delegation.py)

## 참고
- 프린시펄 속성(allow_forwardable, ok_as_delegate, ok_to_auth_as_delegate): https://web.mit.edu/kerberos/krb5-latest/doc/admin/admin_commands/kadmin_local.html#add-principal
- klist 플래그 글자: https://web.mit.edu/kerberos/krb5-latest/doc/user/user_commands/klist.html
- GSSAPI 위임/S4U(`gss_acquire_cred_impersonate_name`, cred store `client_keytab`): https://web.mit.edu/kerberos/krb5-latest/doc/appdev/gssapi.html
- S4U2Proxy 는 LDAP 백엔드만(krb5 메일링리스트, 2019-02): https://mailman.mit.edu/pipermail/kerberos/2019-February/022222.html
- RFC 4120 TicketFlags: https://www.rfc-editor.org/rfc/rfc4120#section-5.3 , MS-SFU(S4U2Self/S4U2Proxy): https://learn.microsoft.com/en-us/openspecs/windows_protocols/ms-sfu/
