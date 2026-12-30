# 06. 암호화 타입과 키

**한 줄 요약**: 프린시펄의 "비밀번호" 는 KDC 에 저장되지 않는다. **string-to-key**(PBKDF2 + salt → DK) 로 만든 **암호화 타입(enctype) 별 키** 가 저장되며, 같은 비밀번호라도 enctype 과 salt(기본은 `REALM+이름`) 가 다르면 키가 다르다. 티켓은 **서비스의 키** 로, 세션 키는 **클라이언트와 KDC 가 협상한 타입** 으로 만들어지므로 한 티켓에 etype 이 둘 보인다(`klist -e` 의 skey/tkt). 키 회전은 kvno 로 구분하고, `-keepold` 로 옛 키를 남기면 이미 발급된 티켓이 계속 열린다.

## 핵심 개념
- **기본 키와 이름** (`test_default_keys_and_enctype_names`): MIT 1.21 기본 `supported_enctypes` 는 `aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal` 이라 새 프린시펄은 키 2개(18, 17). 이름 ↔ 번호는 `krb5.enctype_to_name`/`string_to_enctype`(별칭 `aes256-cts` = `aes256-sha1` = 18, 패밀리 `aes256-sha2` = 20, `rc4-hmac` = 23). `addprinc -e "타입:salt,…"` 로 원하는 키 집합을 만든다.
- **string-to-key 와 salt** (`test_string_to_key_and_salts`): `c_string_to_key(etype, pw, salt)` 결과가 KDC 가 저장한 키와 같다 (`kadmin.local ktadd -norandkey` 로 꺼내 비교). salt 종류: `normal` = `REALM` + 이름 구성요소 연결(구분자 없음, 예 `LEARN.LOCALalice`), `norealm` = 이름만, `onlyrealm` = realm 만, `special` = 16 바이트 무작위(DB 에 저장되고 `kdb5_util dump` 와 `getprinc` 의 `:special` 로 보인다). 클라이언트는 salt 를 알 필요가 없다. KDC 가 **PA-ETYPE-INFO2** 로 `etype + salt + params` 를 보내 주고(`KRB5_TRACE` 의 `Selected etype info`), 그걸로 키를 만들어 타임스탬프를 암호화한다. aes 의 string-to-key 는 PBKDF2-HMAC-SHA1(4096회) 결과를 그대로 쓰지 않고 `DK(tmp, "kerberos")` 로 한 번 더 파생한다. 비밀번호를 바꾸면 kvno 가 오르고, 같은 비밀번호로 되돌리면 키는 같아진다(결정적).
- **세션 키 vs 티켓 키** (`test_session_key_vs_ticket_key`): 티켓은 서비스(TGT 는 krbtgt) 의 키로 암호화되므로 tkt etype 은 **서비스 키의 타입**(sha384 키만 있는 서비스 → `aes256-cts-hmac-sha384-192`). 세션 키는 클라이언트가 보낸 etype 목록(`default_tkt_enctypes`/`permitted_enctypes`, pykrb5 `set_etype_list`) 과 KDC 의 허용 목록 교집합에서 **클라이언트 선호 순** 으로 고른다 (aes128 만 보내면 skey aes128, tkt 는 여전히 aes256). 클라이언트 허용 목록에 프린시펄 키 타입이 하나도 없으면 AS 단계에서 "Generic preauthentication failure" (암호화 타임스탬프를 만들 키가 없다).
- **KDC permitted_enctypes** (`test_kdc_permitted_enctypes`): KDC 의 `[libdefaults] permitted_enctypes` 는 발급 가능한 타입을 제한한다. aes128 만 허용하면 TGT 의 tkt/skey 가 둘 다 aes128 로 바뀌고(krbtgt 에 aes128 키가 있으므로), aes256 키뿐인 사용자는 로그인 실패, sha384 키뿐인 서비스는 `KDC has no support for encryption type`. 옛 타입을 끊을 때 이 설정 한 줄로 어디가 깨지는지 드러난다.
- **deprecated 타입** (`test_deprecated_enctypes`): des 는 1.18 에서 제거됐고 des3/rc4 는 deprecated. `getprinc` 와 KDC 로그에 `DEPRECATED:arcfour-hmac` 으로 표시되고 1.21 KDC 는 아직 받아 준다(`allow_des3`/`allow_rc4` 기본 true). 그런 프린시펄도 장기 키만 옛 타입이지 TGT/세션 키는 aes256 이다. 클라이언트가 경고를 찍는다: 1.21 "deprecated and will be disabled"(둘 다), 1.19 는 des3 만 "weak and will be disabled" (stdout 으로).
- **키 회전과 kvno** (`test_key_rotation_keepold_purgekeys`): `ktadd` 는 키를 새로 뽑으며 kvno 가 오른다. `cpw -randkey -keepold` 는 새 kvno 를 만들되 옛 키를 남기고, `ktadd -norandkey` 로 뽑은 keytab 에는 kvno 2 와 3 이 다 들어간다. 이미 발급된 kvno 2 티켓은 옛 keytab 으로 계속 열리고(AP 교환에 KDC 는 관여하지 않는다) 새 kvno 3 티켓은 옛 keytab 으로 못 연다. `purgekeys -keepkvno 3` 으로 KDC 의 옛 키를 지워도 keytab 에 옛 키가 있으면 이미 나간 티켓은 여전히 열린다. 무중단 회전 순서: keepold 회전 → 새 keytab 배포 → 옛 티켓 수명(10h) 뒤 purgekeys.

## 실습 순서
```bash
cd kerberos && export KRB5_CONFIG=$PWD/config/krb5.conf
kadmin -p admin/admin -w learn-admin-pw0 -q "addprinc -pw pw -e aes256-cts:special,aes128-cts:norealm u6"
kadmin -p admin/admin -w learn-admin-pw0 -q "getprinc u6" | grep Key:
echo pw | KRB5_TRACE=/dev/stderr KRB5CCNAME=MEMORY:x kinit u6 2>&1 | grep "Selected etype info"
docker exec learn-kdc kdb5_util dump /tmp/d && docker exec learn-kdc grep u6@ /tmp/d | tr '\t' '\n' | tail -4
uv run pytest tests/test_06_enctypes_keys.py -v
```

## 헷갈렸던 점 / 함정
- `kinit` 에는 etype 을 고르는 옵션이 없다(`-e` 없음). 클라이언트 쪽은 krb5.conf 의 `default_tkt_enctypes`/`permitted_enctypes` 나 pykrb5 `get_init_creds_opt_set_etype_list` 로 좁힌다. 테스트는 `KRB5_CONFIG` 를 임시 파일로 바꿔 돌린다.
- 원격 `kadmin ktadd -norandkey` 는 ACL `e`(extract-keys) 가 필요하다. 테스트는 컨테이너의 `kadmin.local` 로 뽑아 `docker cp` 한다.
- `kdb5_util dump` 의 키 레코드는 탭 구분이고 끝이 `<salt type> <salt len> <salt hex> -1;` 이다. salt type: 0 normal, 1 v4, 2 norealm, 3 onlyrealm, 4 special. 키 데이터는 마스터 키로 암호화돼 있어 dump 만으로는 키를 못 읽는다.
- deprecated 경고는 kinit 이 **stdout** 에 찍는다. stderr 만 보면 못 잡는다.
- 옛 keytab 오류 문구가 상황에 따라 다르다: acceptor 이름을 주면 `Cannot find key for … kvno N in keytab`(04장), 여기선 `kvno 3 not found in keytab; keytab is likely out of date`.
- pykrb5 `string_to_enctype(ctx, str)` 은 str 을 받는다(`c_string_to_key` 는 bytes).

## 오해 → 실제 (테스트로 확인)
- **오해**: 서비스 키가 sha384 뿐이면 세션 키도 sha384 가 된다.
  **실제**: 세션 키는 클라이언트 선호(aes256-sha1) 를 따르고 티켓 키만 sha384. (`test_session_key_vs_ticket_key`)
- **오해**: KDC 에서 `purgekeys` 로 옛 키를 지우면 그 키로 만든 티켓은 즉시 못 쓴다.
  **실제**: 서비스 keytab 에 옛 키가 남아 있으면 만료 전까지 계속 열린다. 발급 뒤 KDC 는 관여하지 않는다. (`test_key_rotation_keepold_purgekeys`)
- **오해**: `-e aes256-cts:special` 의 salt 는 클라이언트도 알아야 하니 설정이 필요하다.
  **실제**: KDC 가 ETYPE-INFO2 로 보내 준다. 클라이언트 설정은 없다. (`test_string_to_key_and_salts`)
- **오해**: 1.21 KDC 는 rc4 로그인을 거부한다.
  **실제**: 경고만 찍고 허용한다(`allow_rc4` 기본 true). (`test_deprecated_enctypes`)

## 대응 테스트
- [tests/test_06_enctypes_keys.py](../tests/test_06_enctypes_keys.py)

## 참고
- 암호화 타입 목록과 상태: https://web.mit.edu/kerberos/krb5-latest/doc/admin/enctypes.html
- `supported_enctypes`/salt 타입(kdc.conf, Keysalt lists): https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/kdc_conf.html#keysalt-lists
- `permitted_enctypes`/`default_tkt_enctypes`/`allow_des3`/`allow_rc4`(krb5.conf): https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/krb5_conf.html#libdefaults
- RFC 3962 (AES string-to-key: PBKDF2 + DK), RFC 8009 (aes-sha2): https://www.rfc-editor.org/rfc/rfc3962 , https://www.rfc-editor.org/rfc/rfc8009
- kadmin `cpw -keepold`/`purgekeys`/`ktadd -norandkey`: https://web.mit.edu/kerberos/krb5-latest/doc/admin/admin_commands/kadmin_local.html
