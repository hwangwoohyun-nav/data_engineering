# 01. 프린시펄과 kadmin

**한 줄 요약**: KDC 의 DB 항목이 **프린시펄**(`primary/instance@REALM`) 이고, 그걸 만들고 고치는 창구가 **kadmin** 이다. `kadmin.local` 은 DB 파일을 직접 열고, 네트워크 `kadmin` 은 `kadmin/admin` 서비스 티켓으로 kadmind(749) 에 붙으며 `kadm5.acl` 이 누가 무엇을 할 수 있는지 정한다. 속성·만료·정책(길이/클래스/history/lockout) 은 전부 KDC 쪽에서 강제된다.

## 핵심 개념
- **이름 구조** (`test_principal_name_structure`): `primary[/instance…]@REALM`. 사용자 `alice`, 서비스 `HTTP/web.learn.local`, 관리자 `admin/admin` 이 관례. realm 을 빼면 `default_realm` 이 붙고, realm 은 **대소문자를 구분** 한다 (`alice@learn.local` 은 다른 realm → "Cannot find KDC").
- **네트워크 kadmin** (`test_remote_kadmin_authenticates_with_kadmin_admin_service_ticket`): `kadmin -p admin/admin -w 비밀번호 -q "…"` 는 TGT 를 거치지 않고 **AS 교환으로 `kadmin/admin` 서비스 티켓을 바로** 받아(`MEMORY:kadm5_0` 캐시) kadmind 와 GSS-API 로 통신한다. 비밀번호가 틀리면 "Preauthentication failed while initializing kadmin interface". `kadmin.local` 은 인증 없이 `root/admin` 으로 기록된다 (`Last modified: … (root/admin@LEARN.LOCAL)`).
- **kadm5.acl** (`test_kadm5_acl_restricts_operations`): `<principal> <권한> [<target>]`. 권한 문자 `a`dd `d`elete `m`odify `c`hange-password `i`nquire `l`ist `p`(자기 비번) `x`/`*` 전부, `e`xtract(= `*` 에 안 들어감). 와일드카드 `*` 는 **컴포넌트 단위** 다 (`*/admin`, `*@REALM`). `kdc/kadm5.acl` 에 `*/readonly@LEARN.LOCAL il`(조회/목록만) 과 `*/pwadmin@LEARN.LOCAL ci *@LEARN.LOCAL`(인스턴스 없는 사용자의 비밀번호만) 을 두었다. 권한 밖 명령은 ``Operation requires ``add'' privilege`` 처럼 거부된다. ACL 파일은 kadmind 가 **시작할 때** 읽는다 (바꾸면 재시작).
- **getprinc 필드** (`test_getprinc_fields_and_kvno_after_password_change`): `Expiration date`/`Password expiration date`/`Maximum ticket life`/`Maximum renewable life`/`Last modified (누가)`/`Attributes`/`Policy`/`Number of keys`/`Key: vno N, etype`/`MKey: vno`. 새 프린시펄은 `REQUIRES_PRE_AUTH`(kdc.conf `default_principal_flags = +preauth`) 와 키 2개(vno 1). **비밀번호를 바꾸면 모든 키의 kvno 가 1 오른다** (`cpw -pw`, `cpw -randkey`, `cpw -e etype:salt` 로 키 종류 선택). `-randkey` 뒤엔 비밀번호로 못 들어간다 (서비스 계정). `renprinc` 로 이름을 바꿔도 키/kvno 는 유지.
- **속성과 만료** (`test_attributes_and_expiry_block_kinit`): `modprinc -allow_tix`(DISALLOW_ALL_TIX, 비활성화) → `KRB5KDC_ERR_CLIENT_REVOKED`(-1765328366, "credentials have been revoked"); `-expire 2020-01-01` → `KRB5KDC_ERR_NAME_EXP`(-1765328383, "entry in database has expired"); `+needchange`(REQUIRES_PWCHANGE) 나 `-pwexpire` 지난 날짜 → `KRB5KDC_ERR_KEY_EXP`(-1765328361, "Password has expired"). CLI `kinit` 은 KEY_EXP 를 받으면 `kadmin/changepw` 티켓을 받아 **그 자리에서 새 비밀번호를 받아 바꾼다** ("Password expired.  You must change it now."); pykrb5 처럼 prompter 가 없으면 예외. `-maxlife 1h` 는 프린시펄별 티켓 수명 상한 (KDC `max_life` 안에서 더 줄인다).
- **비밀번호 정책** (`test_password_policy_length_classes_history`): `addpol -minlength 8 -minclasses 2 -history 3 -maxlife 30d` 뒤 `addprinc -policy`. 짧으면 "Password is too short", 클래스 부족 "does not contain enough character classes", 직전 3개 재사용 "New password was used previously"(kpasswd) / "Cannot reuse password"(kadmin cpw: **관리자 변경도 정책을 받는다**). `maxlife` 는 `Password expiration date` 를 채운다. history 정책을 처음 쓰면 kadmind 가 `kadmin/history@REALM` 프린시펄을 만들어 옛 키를 그 키로 암호화해 둔다.
- **kpasswd 와 set_password** (`test_pykrb5_set_password_and_delete`): 본인 비밀번호 변경은 RFC 3244 kpasswd 프로토콜(464 포트). 자격 증명은 TGT 가 아니라 `kadmin/changepw` **서비스 티켓**(AS 교환으로 직접, 수명 5분) 이어야 한다. TGT 를 주면 "Failed reading application request"(result 3 Authentication error). pykrb5: `get_init_creds_password(…, in_tkt_service=b"kadmin/changepw")` → `set_password(ctx, creds, newpw)`. 비밀번호가 만료됐어도 이 티켓은 발급된다 (그래서 kinit 이 바꿀 수 있다).
- **lockout** (`test_lockout_after_failed_attempts_and_unlock`): 정책 `-maxfailure 3 -failurecountinterval 5m -lockoutduration 10m`. 3번 틀리면(`Failed password attempts: 3`) 4번째는 **맞는 비밀번호여도** CLIENT_REVOKED. `modprinc -unlock` 으로 풀거나 lockoutduration 이 지나야 한다. 성공하면 카운트가 0 으로 돌아간다. 정책이 없는 프린시펄은 카운트만 오르고(5) 잠기지 않는다.
- **삭제**: `delprinc` 뒤 캐시의 TGT 는 만료까지 살아 있지만 새 AS 는 C_PRINCIPAL_UNKNOWN.

## 실습 순서
```bash
cd kerberos && export KRB5_CONFIG=$PWD/config/krb5.conf KRB5CCNAME=MEMORY:x
kadmin -p admin/admin -w learn-admin-pw0 -q "listprincs"                 # 네트워크 kadmin (18749)
kadmin -p admin/admin -w learn-admin-pw0 -q "addpol -minlength 8 -minclasses 2 -history 3 -maxfailure 3 -lockoutduration 10m strict"
kadmin -p admin/admin -w learn-admin-pw0 -q "addprinc -policy strict -pw Longer-pw1 carol"
kadmin -p admin/admin -w learn-admin-pw0 -q "getprinc carol"
kpasswd carol                                                             # 본인 비밀번호 변경 (464)
kadmin -p admin/admin -w learn-admin-pw0 -q "modprinc +needchange carol"; kinit carol   # 로그인하면서 강제 변경
kadmin -p admin/admin -w learn-admin-pw0 -q "modprinc -unlock carol"
kadmin -p admin/admin -w learn-admin-pw0 -q "delprinc -force carol"; kadmin -p admin/admin -w learn-admin-pw0 -q "delpol -force strict"
uv run pytest tests/test_01_principals_kadmin.py -v
```

## 헷갈렸던 점 / 함정
- `kadmin -q "modprinc -expire '2020-01-01' x"` 처럼 **따옴표를 붙이면** kadmin 의 파서가 따옴표째 날짜로 봐서 "Invalid date specification" 이다. 그리고 이 오류는 rc 0 + usage 출력이라 헬퍼가 `Invalid|usage:` 문구를 잡아야 한다.
- kadmin 의 실패 메시지는 `<명령>: <이유> while <동작>` 꼴로 stderr 에 나오고 rc 는 0 인 경우가 많다 (`kadmin()` 헬퍼가 문구로 판정).
- `getprinc` 의 `MKey: vno 1` 줄이 `Key: vno` 정규식에 걸린다 (`^Key:` 로 앵커).
- kinit 이 비밀번호를 강제 변경할 때 "Password changed." 는 찍지 않는다 (kpasswd 만 찍는다).
- kinit 과 kadmin 의 비밀번호 오류 문구가 다르다: kinit "Password incorrect", kadmin "Preauthentication failed while initializing kadmin interface".

## 오해 → 실제 (테스트로 확인)
- **오해**: `kadm5.acl` 의 target 에 `learn-*@REALM` 처럼 부분 와일드카드를 쓸 수 있다.
  **실제**: `*` 는 컴포넌트 전체만 대신한다 (문서: "Each component of the name may be wildcarded using the * character"). `learn-*` 는 아무것도 매치하지 않아 전부 거부됐다. (`test_kadm5_acl_restricts_operations`)
- **오해**: `krb5.set_password` 에 TGT 를 주면 된다.
  **실제**: `kadmin/changepw` 서비스 티켓이어야 한다. TGT 는 "Failed reading application request"(Authentication error). (`test_pykrb5_set_password_and_delete`)
- **오해**: 관리자의 `cpw` 는 정책(history) 을 건너뛴다.
  **실제**: "Cannot reuse password" 로 똑같이 거부된다. (`test_password_policy_length_classes_history`)
- **오해**: 비밀번호 history 는 프린시펄 항목 안에 그냥 저장된다.
  **실제**: 처음 history 정책을 쓰는 순간 `kadmin/history@REALM` 이 생기고 옛 키는 그 키로 암호화된다. 00장의 "내장 프린시펄 4개" 단정이 깨졌다. (`test_kdc_realm_has_builtin_principals`)

## 대응 테스트
- [tests/test_01_principals_kadmin.py](../tests/test_01_principals_kadmin.py)

## 참고
- kadmin: https://web.mit.edu/kerberos/krb5-latest/doc/admin/admin_commands/kadmin_local.html
- kadm5.acl: https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/kadm5_acl.html
- 프린시펄 관리/정책: https://web.mit.edu/kerberos/krb5-latest/doc/admin/database.html
- 계정 lockout: https://web.mit.edu/kerberos/krb5-latest/doc/admin/lockout.html
- kpasswd: https://web.mit.edu/kerberos/krb5-latest/doc/user/user_commands/kpasswd.html , RFC 3244: https://www.rfc-editor.org/rfc/rfc3244
- 프린시펄 이름/realm: https://web.mit.edu/kerberos/krb5-latest/doc/admin/realm_config.html
