# Kerberos

한 줄 요약: **비밀번호를 네트워크에 보내지 않고 티켓으로 인증하는 프로토콜**. 클라이언트는 KDC 에서 TGT → 서비스 티켓을 받고 서비스는 자기 키(keytab) 로 티켓을 풀어 상대를 믿는다. Hadoop/HDFS/Spark/Kafka/PostgreSQL/Trino 같은 데이터 플랫폼의 "보안 모드" 가 전부 Kerberos(GSSAPI/SASL/SPNEGO) 위에 있고, 시계·DNS·keytab kvno·위임 같은 함정이 운영 사고의 단골이라 배운다.

- 버전: KDC `MIT krb5 1.21`(debian trixie, `kdc/Dockerfile` → `learn-kdc:1.21`), 호스트 클라이언트 `libkrb5 1.19.2`(anaconda, CLI 와 python 바인딩이 이걸 쓴다), `python-gssapi 1.12.0`, `pykrb5 0.10.0`, `requests-gssapi 1.4.0`, `pyspnego 0.13.0` (`pyproject.toml`/uv.lock 으로 고정), Python 3.12
- KDC: `docker compose up -d --build --wait` (realm `LEARN.LOCAL`, KDC `127.0.0.1:18800` udp/tcp, kadmin `18749`, kpasswd `18464`; 관리자 `admin/admin`, 사용자 `alice`/`bob`, 비밀번호는 `.env.example` 기본값). 08장 `--profile other`(`OTHER.LOCAL`, 18801/18750/18465), 09장 `--profile replica`(18802), 10장 `scripts/pg-keytab.sh` 뒤 `--profile pg`(PostgreSQL 19 `127.0.0.1:15490`), 11장 `scripts/kafka-keytab.sh` 뒤 `--profile kafka`(Kafka 4.4 `19490`/재인증 `19491`), 12장 `scripts/hdfs-keytab.sh` 뒤 `--profile hdfs`(Hadoop 3.5 NN+DN 한 컨테이너, RPC `19820`/WebHDFS HTTPS `19871`/DN `9865`·`9866`). 내리기: `docker compose --profile '*' down -v`
- 테스트: `uv sync && uv run pytest` (KDC 가 없으면 skip). 테스트는 `KRB5_CONFIG=config/krb5.conf` 로 호스트 `/etc/krb5.conf` 를 피하고, 캐시/keytab 은 tmp 에, 프린시펄은 `learn-*` 이름으로 만들고 지운다.
- 공식 문서: https://web.mit.edu/kerberos/krb5-latest/doc/ , RFC 4120: https://www.rfc-editor.org/rfc/rfc4120 , python-gssapi: https://pythongssapi.github.io/python-gssapi/ , pykrb5: https://github.com/jborean93/pykrb5

## 목차

네 묶음으로 간다. **프로토콜** (00~03: 환경/KDC, 프린시펄과 kadmin, AS 교환·사전 인증·캐시, TGS 교환·서비스 티켓·keytab) → **API 와 응용 계층** (04~05: GSSAPI, SPNEGO/HTTP Negotiate) → **보안 속성과 운영** (06~09: 암호화 타입과 키, 티켓 플래그와 위임, 교차 realm, KDC 운영/복제) → **데이터 플랫폼 연계** (10~14: PostgreSQL, Kafka, Hadoop/HDFS, Spark, 정리와 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 KDC](notes/00-setup.md) | 세 당사자와 realm, docker KDC(krb5kdc/kadmind), `krb5.conf`/`kdc.conf`/`kadm5.acl`, kinit/klist/kdestroy, pykrb5 로 kinit, `KRB5_TRACE` 로 본 AS 교환 두 왕복(preauth 필요 → 암호화 타임스탬프), ccache, 오류 코드, KDC 로그 | 비밀번호는 정말 네트워크에 안 가나? | ✅ |
| 01 | [프린시펄과 kadmin](notes/01-principals-kadmin.md) | 이름 구조(`primary/instance@REALM`), `kadmin.local` vs 네트워크 `kadmin`(admin/admin, kadm5.acl 권한 문자), addprinc/getprinc/modprinc/delprinc/randkey, 속성(`DISALLOW_*`, `REQUIRES_PRE_AUTH`), 만료(`expire`/`pwexpire`), 정책(minlength/minclasses/history/maxlife/lockout), `kpasswd`/`cpw`, 비밀번호 변경 뒤 kvno | 비밀번호 5번 틀리면 어떻게 되나? | ✅ |
| 02 | [AS 교환, 사전 인증, 자격 증명 캐시](notes/02-as-exchange-preauth-ccache.md) | AS-REQ/REP 필드, `requires_preauth` 끈 프린시펄의 오프라인 공격면, PA-ENC-TIMESTAMP vs SPAKE vs FAST, etype-info2/salt, 수명(`-l`/`-r`, `max_life` 로 잘림), 갱신(`kinit -R`, renew_till), 만료 뒤, 시계 skew(clockskew), ccache 타입(FILE/DIR/MEMORY/KEYRING), `KRB5CCNAME`, `kswitch`, 캐시 설정 항목(`X-CACHECONF`) | 시계가 10분 틀리면 왜 못 붙나? | ✅ |
| 03 | [TGS 교환, 서비스 티켓, keytab](notes/03-tgs-service-tickets-keytab.md) | 서비스 프린시펄, `ktadd`(kvno 증가)/`ktutil`/`klist -k`/`kinit -kt`, `kvno` 명령으로 TGS 교환, 캐시에 쌓이는 서비스 티켓(재사용, TGS 재요청 없음), 서비스 쪽 복호화(`krb5_rd_req` 급), kvno 불일치(`ktadd` 뒤 옛 keytab), 서비스 이름 정규화 | 서비스는 KDC 에 물어보지 않고 어떻게 티켓을 믿나? | ✅ |
| 04 | [GSSAPI](notes/04-gssapi.md) | python-gssapi `Name`/`Credentials`/`SecurityContext`, 토큰 왕복(initiator/acceptor), 상호 인증, flags, `wrap`/`unwrap`/`get_signature`(기밀성·무결성·순서), cred store(ccache/keytab/client_keytab), 수명, acceptor 가 keytab 없을 때, 채널 바인딩 | 티켓을 받은 뒤 통신 암호화는 누구 키로 하나? | ✅ |
| 05 | [SPNEGO 와 HTTP Negotiate](notes/05-spnego-http-negotiate.md) | pyspnego 로 negTokenInit/negTokenResp 해부(mech 목록, OID), `WWW-Authenticate: Negotiate` 401 흐름, requests-gssapi(`HTTPSPNEGOAuth`, 상호 인증 헤더, opportunistic), `HTTP/<host>` 프린시펄과 호스트 이름 정규화, 서비스 쪽 검증 서버 직접 구현 | 브라우저 SSO 는 어떻게 비밀번호 없이 로그인되나? | ✅ |
| 06 | [암호화 타입과 키](notes/06-enctypes-keys.md) | aes-sha1 vs aes-sha2, des3/rc4 deprecated(`allow_weak_crypto`), string-to-key(PBKDF2+salt, `c_string_to_key` 로 재현), `supported_enctypes`/`-e`, `permitted_enctypes`/`default_tkt_enctypes` 협상, 세션 키 vs 티켓 키 etype, 키 회전과 kvno, `getprinc` 의 Key 목록 | 같은 비밀번호인데 키가 왜 다르나? | ✅ |
| 07 | [티켓 플래그와 위임](notes/07-ticket-flags-delegation.md) | forwardable/proxiable/renewable/initial/preauth/`ok_as_delegate`, `kinit -f`/`-F`, KDC 의 `DISALLOW_FORWARDABLE`, GSSAPI 위임(`delegate` flag → acceptor 의 delegated creds), S4U2Self(`acquire_cred_impersonate_name`)/S4U2Proxy 제약 위임(`+ok_to_auth_as_delegate`, `allowed_to_delegate_to`) | 서비스가 사용자 대신 다른 서비스에 붙으려면? | ✅ |
| 08 | [교차 realm 신뢰](notes/08-cross-realm.md) | 두 번째 KDC(`OTHER.LOCAL`), `krbtgt/OTHER.LOCAL@LEARN.LOCAL` 공유 키, 단방향/양방향, `[capaths]`, 캐시에 쌓이는 교차 realm TGT, `transited`, `[domain_realm]` 로 서비스의 realm 찾기, 신뢰 없는 realm 오류 | 다른 realm 의 서비스에 붙을 때 KDC 두 개를 어떻게 거치나? | ✅ |
| 09 | [KDC 운영과 복제](notes/09-kdc-operations.md) | `kdb5_util dump/load`, 마스터 키와 stash, `kprop`/`kpropd` 복제본과 `kdc` 목록 failover(primary 죽어도 TGT 발급), 로그 읽기, lockout 풀기, 만료된 프린시펄 정리, `kadmin` 원격 백업 | 주 KDC 가 죽으면 로그인이 되나? | ✅ |
| 10 | [PostgreSQL GSSAPI 인증](notes/10-postgresql-gssapi.md) | `postgres/localhost` keytab, `pg_hba.conf` `gss`(`krb_realm`, `include_realm`, `map`/`pg_ident.conf`), psycopg `gssencmode`(GSS 암호화 전송), `pg_stat_gssapi`, 티켓 없을 때 오류, 위임(`gssdelegation`) | DB 비밀번호 없이 어떻게 접속되나? | ✅ |
| 11 | [Kafka SASL/GSSAPI](notes/11-kafka-sasl-gssapi.md) | 브로커 JAAS keytab(`kafka/localhost`), `SASL_PLAINTEXT`, kafka-python `sasl_mechanism=GSSAPI`, `sasl.kerberos.service.name`, 프린시펄 → 사용자 이름 규칙(`sasl.kerberos.principal.to.local.rules`), ACL 로 권한, 티켓 만료와 재로그인 | 브로커는 클라이언트가 누구인지 어떻게 아나? | ✅ |
| 12 | [Hadoop/HDFS Kerberos](notes/12-hadoop-hdfs.md) | `hadoop.security.authentication=kerberos`, NameNode/DataNode 프린시펄과 keytab(`_HOST`), SASL 데이터 전송 보호, `auth_to_local` 규칙, UGI(keytab 로그인), 위임 토큰, WebHDFS SPNEGO, 티켓 없을 때 오류 | DataNode 는 블록 요청이 누구 것인지 어떻게 믿나? | ✅ |
| 13 | [Spark 와 Kerberos](notes/13-spark-kerberos.md) | `spark-submit --principal/--keytab`, 드라이버의 UGI 로그인과 executor 로 가는 위임 토큰, 토큰 갱신, `spark.kerberos.*`, Kerberos HDFS 읽기/쓰기, 장기 스트리밍 잡의 keytab 재로그인 | executor 는 keytab 없이 어떻게 HDFS 를 읽나? | ⬜ |
| 14 | [정리: 진단과 비교](notes/14-troubleshooting-comparison.md) | 흔한 장애 진단 체크리스트(시계, DNS/역조회, kvno, 만료, 위임, 대소문자 realm), `KRB5_TRACE`/KDC 로그 읽기, AD/FreeIPA 와 MIT 의 차이(PAC, LDAP 백엔드), Keycloak/LDAP 연계 개요, OIDC/OAuth 와의 비교와 선택 기준 | 언제 Kerberos 대신 OIDC 를 쓰나? | ⬜ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 KDC](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [프린시펄과 kadmin](notes/01-principals-kadmin.md) | [test_01_principals_kadmin.py](tests/test_01_principals_kadmin.py) |
| 02 | [AS 교환, 사전 인증, 자격 증명 캐시](notes/02-as-exchange-preauth-ccache.md) | [test_02_as_exchange_preauth_ccache.py](tests/test_02_as_exchange_preauth_ccache.py) |
| 03 | [TGS 교환, 서비스 티켓, keytab](notes/03-tgs-service-tickets-keytab.md) | [test_03_tgs_service_tickets_keytab.py](tests/test_03_tgs_service_tickets_keytab.py) |
| 04 | [GSSAPI](notes/04-gssapi.md) | [test_04_gssapi.py](tests/test_04_gssapi.py) |
| 05 | [SPNEGO 와 HTTP Negotiate](notes/05-spnego-http-negotiate.md) | [test_05_spnego_http_negotiate.py](tests/test_05_spnego_http_negotiate.py) |
| 06 | [암호화 타입과 키](notes/06-enctypes-keys.md) | [test_06_enctypes_keys.py](tests/test_06_enctypes_keys.py) |
| 07 | [티켓 플래그와 위임](notes/07-ticket-flags-delegation.md) | [test_07_ticket_flags_delegation.py](tests/test_07_ticket_flags_delegation.py) |
| 08 | [교차 realm 신뢰](notes/08-cross-realm.md) | [test_08_cross_realm.py](tests/test_08_cross_realm.py) |
| 09 | [KDC 운영과 복제](notes/09-kdc-operations.md) | [test_09_kdc_operations.py](tests/test_09_kdc_operations.py) |
| 10 | [PostgreSQL GSSAPI](notes/10-postgresql-gssapi.md) | [test_10_postgresql_gssapi.py](tests/test_10_postgresql_gssapi.py) |
| 11 | [Kafka SASL/GSSAPI](notes/11-kafka-sasl-gssapi.md) | [test_11_kafka_sasl_gssapi.py](tests/test_11_kafka_sasl_gssapi.py) |
| 12 | [Hadoop/HDFS Kerberos](notes/12-hadoop-hdfs.md) | [test_12_hadoop_hdfs.py](tests/test_12_hadoop_hdfs.py) |
