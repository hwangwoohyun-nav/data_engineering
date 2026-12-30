# 00. 환경과 KDC

**한 줄 요약**: Kerberos 는 **비밀번호를 네트워크에 보내지 않고** 제3자(KDC) 가 발급한 **티켓** 으로 클라이언트와 서비스가 서로를 확인하는 프로토콜이다. 클라이언트는 KDC 의 AS 에서 TGT 를, TGS 에서 서비스 티켓을 받고, 서비스는 자기 키로 티켓을 풀어 상대를 믿는다. 이 주제는 MIT krb5 1.21 KDC 를 docker 에 띄우고 호스트의 CLI/pykrb5/python-gssapi 로 그 교환을 하나씩 확인한다.

## 핵심 개념
- **세 당사자**: 클라이언트(사용자 `alice`), **KDC**(Key Distribution Center = AS + TGS + 프린시펄 DB), 서비스(`HTTP/localhost` 같은 서비스 프린시펄). KDC 는 모든 프린시펄의 **장기 키**(비밀번호에서 유도) 를 가진 유일한 곳이다. 서비스는 keytab 에 자기 키만 가진다.
- **realm 과 프린시펄**: realm `LEARN.LOCAL` 은 하나의 KDC DB 가 관리하는 이름 공간. 프린시펄은 `이름[/인스턴스]@REALM`. realm 을 만들면(`kdb5_util create -s`) `K/M`(마스터 키), `krbtgt/LEARN.LOCAL`(TGS 자신, TGT 는 이 키로 암호화), `kadmin/admin`, `kadmin/changepw` 네 개가 생긴다 (`test_kdc_realm_has_builtin_principals`). 호스트별 `kadmin/<host>`·`kiprop/<host>` 는 자동으로 안 생긴다.
- **구성**: `docker-compose.yml` 의 `learn-kdc`(debian trixie, krb5 1.21) 가 `krb5kdc`(88/udp+tcp) 와 `kadmind`(749 관리, 464 비밀번호 변경) 를 띄운다. 호스트 포트 18800/18749/18464. `kdc/entrypoint.sh` 가 첫 기동 때 realm 을 만들고 `admin/admin`, `alice`, `bob` 을 넣는다. KDC 설정은 `kdc/kdc.conf`(realm 별 DB/stash/ACL 경로, `max_life 10h`, `max_renewable_life 7d`, `default_principal_flags = +preauth`), 권한은 `kdc/kadm5.acl`(`*/admin@LEARN.LOCAL *`).
- **클라이언트 설정 `config/krb5.conf`**: 테스트와 CLI 는 `KRB5_CONFIG` 로 이 파일을 본다. `[realms]` 에 KDC 주소를 직접 적고 `dns_lookup_kdc/realm = false`, 서비스 호스트가 전부 `localhost` 이므로 `rdns = false`, `dns_canonicalize_hostname = false`(이름을 적은 그대로 쓴다). `default_ccache_name = FILE:/tmp/learn-krb5cc_%{uid}` (`test_host_client_config_is_ours`). 호스트 `/etc/krb5.conf`(KEYRING 캐시, sssd include) 는 건드리지 않는다.
- **AS 교환 = kinit** (`test_kinit_cli_gets_tgt_and_trace_shows_as_exchange`, `KRB5_TRACE` 로 본 것): 두 왕복이다.
  1. 인증 정보 없는 AS-REQ → KDC 가 `KDC_ERR_PREAUTH_REQUIRED`(-1765328359) 와 함께 `PA-ETYPE-INFO2`(어떤 etype, 어떤 **salt** 로 키를 만들지: 기본 salt 는 `REALM+이름` = `LEARN.LOCALalice`) 와 `PA-FX-COOKIE` 를 돌려준다.
  2. 클라이언트가 비밀번호 → string-to-key 로 만든 키로 **현재 시각을 암호화**(`PA-ENC-TIMESTAMP`) 해 다시 보냄 → KDC 가 같은 키로 풀어 시각이 맞으면 AS-REP(= krbtgt 키로 암호화된 **TGT** + 클라이언트 키로 암호화된 **세션 키**). 비밀번호 자체는 어디에도 안 간다. 기본은 UDP 로 보낸다(`Sending initial UDP request to dgram 127.0.0.1:18800`).
  KDC 로그에는 `NEEDED_PREAUTH` → `ISSUE: authtime …, etypes {rep=…, tkt=…, ses=…}` 로 남고, 틀린 비밀번호는 `preauth (encrypted_timestamp) verify failure` + `PREAUTH_FAILED` (`test_kdc_log_records_as_requests`). 로그의 `AS_REQ (8 etypes {…})` 는 클라이언트가 제안한 암호화 타입 목록이다 (des3/arcfour 는 `DEPRECATED:` 표시).
- **자격 증명 캐시(ccache)** (`test_kinit_with_pykrb5_and_read_back_ccache`): TGT 와 세션 키가 `FILE:` 캐시(모드 0600) 에 들어간다. pykrb5 로 같은 일을 하면 `get_init_creds_password` → `cc_initialize` → `cc_store_cred`. 받은 creds 는 `client`/`server`(krbtgt)/`keyblock`(세션 키, etype 18 = aes256-cts-hmac-sha1-96, 32 바이트)/`times`(10h, renew 7d)/`ticket`(암호문, 클라이언트는 못 읽음) 을 가진다. CLI `klist -e -f` 는 `Flags: FRIA`(Forwardable, Renewable, Initial, preAuthenticated) 와 `Etype (skey, tkt)` 를 보여준다.
- **KDC 쪽 키**: `getprinc alice` 의 `Key: vno 1, aes256-cts-hmac-sha1-96` / `aes128-cts-hmac-sha1-96` 두 개 = `supported_enctypes` 기본값. 06장에서 바꾼다.
- **오류 코드** (`test_wrong_password_and_unknown_principal_errors`): 비밀번호 틀림 `KRB5KDC_ERR_PREAUTH_FAILED`(-1765328360, "Preauthentication failed"), 없는 사용자 `KRB5KDC_ERR_C_PRINCIPAL_UNKNOWN`(-1765328378, "Client 'x@REALM' not found in Kerberos database"), 모르는 realm `KRB5_REALM_UNKNOWN`(-1765328230, "Cannot find KDC for realm"). pykrb5 는 `Krb5Error.err_code` 로 준다.
- **kdestroy** 는 캐시 파일을 지운다. 그 뒤 `klist` 는 "No credentials cache found" 로 실패한다 (`test_kdestroy_removes_ccache`).

## 실습 순서
```bash
cd kerberos
docker compose up -d --build --wait
export KRB5_CONFIG=$PWD/config/krb5.conf KRB5CCNAME=FILE:/tmp/krb5cc_learn
kinit alice                                   # learn-user-pw0 (anaconda3/bin/kinit, libkrb5 1.19)
klist -e -f
KRB5_TRACE=/dev/stderr kinit alice            # AS 교환 두 왕복 보기
docker exec learn-kdc kadmin.local -q listprincs
docker exec learn-kdc kadmin.local -q "getprinc alice"
docker logs learn-kdc | grep AS_REQ
kdestroy
uv sync && uv run pytest tests/test_00_setup.py -v
docker compose --profile '*' down -v
```

## 헷갈렸던 점 / 함정
- 호스트 python 패키지(gssapi/krb5) 는 pip 가 anaconda 의 `krb5-config` 로 빌드해 `RPATH=/home/cauly/anaconda3/lib` 의 **libkrb5 1.19.2** 에 링크됐다. CLI 도 anaconda 것(`KRB5_BIN`). KDC 는 1.21. 클라이언트와 KDC 버전이 달라도 프로토콜은 같다.
- `KRB5_CONFIG` 는 라이브러리가 **컨텍스트를 만들 때** 읽는다. conftest 가 import 시점에 환경 변수를 고정하고 `KRB5CCNAME`/`KRB5_KTNAME` 은 지운다. 호스트의 기본 캐시는 `KEYRING:persistent:%{uid}` 라 그대로 두면 테스트 티켓이 커널 키링에 남는다.
- docker 가 UDP 88 을 포워딩하므로 클라이언트가 UDP 로 보내도 된다. 응답은 docker-proxy 의 주소에서 오지만 libkrb5 는 "Response was not from primary KDC" 만 적고 받아들인다.
- KDC 의 `[logging]` 은 `kdc.conf` 와 `krb5.conf` 양쪽에 쓸 수 있는데 둘 다 `STDERR` 로 두면 **같은 줄이 두 번** 찍힌다. kdc.conf 에만 둔다.
- `kdc.conf` 에 `spake_preauth_kdc_challenge` 만 넣고 `krb5.conf` 에 `spake_preauth_groups` 가 없으면 KDC 가 "preauth spake failed to initialize" 를 찍는다. SPAKE 는 02장에서 `includedir /etc/krb5.conf.d/` 로 켠다.
- `kadmin.local` 은 오류(없는 프린시펄 등) 를 stderr 로만 내고 rc 0 인 경우가 있어 `getprinc` 헬퍼가 출력을 본다.

## 오해 → 실제 (테스트로 확인)
- **오해**: realm 을 만들면 `kadmin/<호스트>`, `kiprop/<호스트>` 프린시펄도 같이 생긴다.
  **실제**: `K/M`, `krbtgt/REALM`, `kadmin/admin`, `kadmin/changepw` 네 개뿐이다. kadmind 는 `kadmin/admin` 키로 일하고 `kiprop/<host>` 는 iprop 복제를 쓸 때 직접 만든다. (`test_kdc_realm_has_builtin_principals`)
- **오해**: 없는 realm 은 `KRB5_REALM_CANT_RESOLVE` 다.
  **실제**: `KRB5_REALM_UNKNOWN`(-1765328230, "Cannot find KDC for realm"). `CANT_RESOLVE` 는 KDC 주소는 알지만 DNS 로 못 풀 때다. (`test_wrong_password_and_unknown_principal_errors`)
- **오해**: KDC 로그의 ISSUE 줄은 `etypes {rep=… tkt=…}` 처럼 공백 구분이다.
  **실제**: `etypes {rep=…(18), tkt=…(18), ses=…(18)}, client for server` 로 쉼표 구분이고 세션 키(`ses`) 도 적는다. (`test_kdc_log_records_as_requests`)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- MIT Kerberos 문서: https://web.mit.edu/kerberos/krb5-latest/doc/
- krb5.conf: https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/krb5_conf.html
- kdc.conf: https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/kdc_conf.html
- KDC 설치 가이드(kdb5_util create, kadm5.acl): https://web.mit.edu/kerberos/krb5-latest/doc/admin/install_kdc.html
- kinit/klist/kdestroy: https://web.mit.edu/kerberos/krb5-latest/doc/user/user_commands/kinit.html
- KRB5_TRACE 등 환경 변수: https://web.mit.edu/kerberos/krb5-latest/doc/admin/env_variables.html
- RFC 4120 (Kerberos V5, AS/TGS 교환): https://www.rfc-editor.org/rfc/rfc4120
- pykrb5: https://github.com/jborean93/pykrb5
