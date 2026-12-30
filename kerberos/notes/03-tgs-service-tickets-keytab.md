# 03. TGS 교환, 서비스 티켓, keytab

**한 줄 요약**: 서비스에 붙으려면 TGT 를 들고 KDC(TGS) 에 가서 **서비스 키로 암호화된 티켓** 과 새 **세션 키** 를 받는다(TGS 교환). 서비스는 자기 **keytab** 의 키로 티켓을 풀 뿐 KDC 에 묻지 않는다. 그래서 키 버전(**kvno**) 이 어긋나면 — keytab 을 다시 받지 않은 서버, 회전 전 티켓을 쥔 클라이언트 — 인증이 깨진다.

## 핵심 개념
- **서비스 프린시펄과 ktadd** (`test_ktadd_randomizes_key_and_writes_keytab`): `addprinc -randkey svc/host` 로 만들고 `ktadd -k 파일 svc/host` 로 keytab 을 뽑는다. ktadd 는 **키를 새로 뽑아(randkey) 쓰는 것** 이라 kvno 가 1 → 2 로 오르고 KDC 의 키도 바뀐다. 키를 그대로 내보내는 `-norandkey` 는 `extract-keys(e)` 권한이 필요한데 kadm5.acl 의 `*` 에 `e` 는 안 들어간다 (`kadmin.local` 은 된다). keytab 파일은 0600, 항목은 (프린시펄, kvno, etype, 키, 시각) — `klist -k -t -e`, pykrb5 `kt_resolve` 반복. 기본 keytab 은 `krb5.keytab`(`KRB5_KTNAME`).
- **keytab 으로 kinit** (`test_kinit_with_keytab`): `kinit -kt 파일 svc/host` / `get_init_creds_keytab`. 비밀번호 대신 keytab 의 키로 preauth 한다. KDC 쪽 키가 바뀌면(`cpw -randkey`) 옛 keytab 은 "Preauthentication failed".
- **TGS 교환** (`test_tgs_exchange_and_ticket_reuse_from_cache`, `kvno` 명령 + `KRB5_TRACE`): 캐시에 서비스 티켓이 없으면(`Matching credential not found`) TGT 와 **TGT 세션 키로 만든 authenticator**(subkey 생성) 로 TGS-REQ 를 보내고, TGS-REP 로 `alice -> svc` 자격 증명(새 세션 키 + 서비스 키로 암호화된 티켓) 을 받아 캐시에 저장한다. KDC 로그 `TGS_REQ … ISSUE: … etypes {rep, tkt, ses}, alice for svc`. 서비스 티켓 수명은 TGT 만료를 넘지 못하고 플래그(F/R/A) 는 TGT 를 따른다. **두 번째 요청부터는 KDC 에 가지 않고** 캐시의 티켓을 재사용한다 (만료까지). 없는 서비스는 `Server … not found in Kerberos database`(KDC 로그 `LOOKING_UP_SERVER`).
- **서비스 쪽 검증 = 복호화** (`test_service_decrypts_ticket_with_keytab_and_key_rotation_breaks_old_tickets`): `kvno -k keytab svc` 는 받은 티켓을 keytab 의 키로 풀어 본다 ("keytab entry valid"). 이게 서비스가 하는 전부다 — KDC 와 통신하지 않는다. 티켓 헤더의 kvno 로 keytab 에서 키를 고른다.
- **키 회전과 kvno 불일치**: `ktadd` 를 다시 하면 keytab 에 새 kvno 항목이 **추가** 되고 옛 항목은 남는다 → 캐시에 남은 옛 티켓도 계속 풀린다(무중단 회전의 원리). `k5srvutil delold` 로 옛 항목을 지우면 옛 티켓은 "keytab entry invalid / Wrong principal in request while decrypting ticket" 이고 클라이언트는 `kdestroy` 뒤 새 티켓을 받아야 한다. 반대로 서비스가 **회전 전 keytab** 을 그대로 쓰면 새 티켓(kvno+1) 을 못 푼다 = "keytab 을 배포하지 않은 서버" 장애. 운영 규칙: 새 keytab 을 모든 서버에 배포 → 티켓 수명(10h) 이 지나면 옛 항목 삭제.
- **서비스 이름** (`test_service_name_is_case_sensitive_and_sname_canonicalizes`): 프린시펄 이름은 **대소문자 구분** (`HOST/kdc`, `host/KDC` 는 다른 프린시펄 → not found). `kvno -S host KDC` 처럼 호스트 기반 이름을 만들면(`krb5_sname_to_principal`) 호스트명을 소문자로 정규화하고 realm 은 비워 KDC 가 채운다(`host/kdc@`). `dns_canonicalize_hostname = false` 라 DNS 로 바꾸지는 않는다 — 운영에선 이 설정과 CNAME/역조회가 "서비스 이름이 왜 다르지" 의 원인.
- **티켓 etype 과 수명** (`test_ticket_etype_follows_service_key_and_lifetime_follows_service_maxlife`): 티켓은 서비스 키로 암호화되므로 etype 이 **서비스 키** 를 따르고(aes128 만 가진 서비스 → tkt aes128), 세션 키는 클라이언트 목록에서 KDC 가 고른다(aes256). 서비스의 `-maxlife 5m` 은 서비스 티켓 수명을 5분으로 자른다.
- **비밀번호로 keytab 만들기** (`test_ktutil_builds_user_keytab_from_password`): `ktutil` 의 `addent -password -p alice -k <kvno> -e aes256-cts-hmac-sha1-96` → `wkt`. 비밀번호 + salt(기본 `REALM+이름`) 로 string-to-key 한 키라 KDC 키와 같다 (`c_string_to_key(ctx, 18, pw, b"LEARN.LOCALalice")` 와 바이트 일치, pykrb5 `kt_add_entry` 로도 가능). kvno 는 KDC 의 현재 값을 적어야 한다.

## 실습 순서
```bash
cd kerberos && export KRB5_CONFIG=$PWD/config/krb5.conf KRB5CCNAME=FILE:/tmp/cc
kadmin -p admin/admin -w learn-admin-pw0 -q "addprinc -randkey svc/localhost"
kadmin -p admin/admin -w learn-admin-pw0 -q "ktadd -k /tmp/svc.keytab svc/localhost"   # kvno 2 (randkey)
klist -k -t -e /tmp/svc.keytab
kinit alice; KRB5_TRACE=/dev/stderr kvno svc/localhost 2>&1 | grep -E "TGS|Storing"   # TGS 교환
kvno svc/localhost                                 # 캐시 재사용 (KDC 안 감)
kvno -k /tmp/svc.keytab svc/localhost              # 서비스 쪽 검증
kadmin -p admin/admin -w learn-admin-pw0 -q "ktadd -k /tmp/svc.keytab svc/localhost"   # 회전 → kvno 3 추가
k5srvutil delold -f /tmp/svc.keytab; kvno -k /tmp/svc.keytab svc/localhost             # 옛 티켓 invalid
kdestroy; kinit alice; kvno -k /tmp/svc.keytab svc/localhost
printf 'addent -password -p alice -k 1 -e aes256-cts-hmac-sha1-96\nlearn-user-pw0\nwkt /tmp/alice.keytab\nquit\n' | ktutil
kinit -kt /tmp/alice.keytab alice
uv run pytest tests/test_03_tgs_service_tickets_keytab.py -v
```

## 헷갈렸던 점 / 함정
- `ktadd` 가 키를 바꾼다는 걸 잊으면 "다른 서버의 keytab 이 갑자기 안 된다". 여러 호스트에 같은 서비스 키를 나눠 줄 땐 한 번 뽑은 keytab 파일을 복사하거나 `-norandkey`(e 권한) 를 쓴다.
- `kvno -k` 의 "keytab entry invalid" 와 오류 문구는 **stderr** 로 간다. 성공 줄은 stdout.
- `klist -f -e` 를 함께 주면 플래그와 Etype 이 한 줄(`Flags: FRAT`, Etype 은 다음 줄) 이 아니라 각각 따로 나온다. 파싱은 플래그 따로, etype 따로.
- 서비스 티켓 플래그에 `T`(transit policy checked) 가 붙는다. 교차 realm(08장) 에서 의미가 있다.
- `kvno -S host KDC` 의 출력은 `host/kdc@: kvno = N` 처럼 realm 이 비어 보이지만 캐시엔 `host/kdc@LEARN.LOCAL` 로 저장된다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `ktadd` 는 KDC 에 있는 키를 그대로 keytab 으로 내보낸다.
  **실제**: 새 키를 뽑고(kvno +1) 그 키를 쓴다. 그대로 내보내려면 `-norandkey` + `e` 권한. (`test_ktadd_randomizes_key_and_writes_keytab`)
- **오해**: keytab 에서 옛 kvno 를 지우면 "kvno N not found in keytab" 같은 오류가 난다.
  **실제**: `kvno -k` 는 "Wrong principal in request while decrypting ticket" 이라고 한다 (1.19 클라이언트). 문구만 보고 이름 문제로 오해하기 쉽다. (`test_service_decrypts_ticket_with_keytab_and_key_rotation_breaks_old_tickets`)
- **오해**: `kadmin()` 헬퍼의 admin/admin 은 `*` 권한이라 `ktadd -norandkey` 도 된다.
  **실제**: ``Operation requires ``extract-keys'' privilege``. `*` 에 `e` 는 포함되지 않는다. (같은 테스트)

## 대응 테스트
- [tests/test_03_tgs_service_tickets_keytab.py](../tests/test_03_tgs_service_tickets_keytab.py)

## 참고
- keytab: https://web.mit.edu/kerberos/krb5-latest/doc/basic/keytab_def.html
- kadmin ktadd/ktremove: https://web.mit.edu/kerberos/krb5-latest/doc/admin/admin_commands/kadmin_local.html#ktadd
- kvno: https://web.mit.edu/kerberos/krb5-latest/doc/user/user_commands/kvno.html
- ktutil: https://web.mit.edu/kerberos/krb5-latest/doc/admin/admin_commands/ktutil.html
- k5srvutil: https://web.mit.edu/kerberos/krb5-latest/doc/admin/admin_commands/k5srvutil.html
- 호스트 기반 서비스 이름과 정규화: https://web.mit.edu/kerberos/krb5-latest/doc/admin/princ_dns.html
- RFC 4120 §3.3 TGS 교환: https://www.rfc-editor.org/rfc/rfc4120#section-3.3
