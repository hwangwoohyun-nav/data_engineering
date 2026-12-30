# 00. 환경과 구성 요소

**한 줄 요약**: OpenLDAP(slapd) 은 **데이터 DB(`dc=learn,dc=local`, mdb)·설정 DB(`cn=config`)·모니터 DB(`cn=Monitor`)** 세 개의 "데이터베이스" 를 한 프로세스가 서비스하고, 그 입구 정보는 누구나 읽는 **rootDSE** 에 있다. 설정도 LDAP 엔트리라 `ldapmodify` 로 바꾼다.

## 핵심 개념

- **왜 LDAP 인가**: 데이터 플랫폼의 거의 모든 도구(Grafana·Trino·Airflow·Superset·MinIO·Keycloak·PostgreSQL·Linux 로그인)가 "LDAP 으로 인증/그룹 매핑" 옵션을 갖는다. 디렉터리는 읽기가 압도적으로 많고 계층(DIT) 으로 조직된 작은 엔트리를 빠르게 찾는 데 특화된 DB 이며, 프로토콜(LDAPv3, RFC 4510~4519) 이 곧 API 다.
- **환경**: 공식 OpenLDAP 도커 이미지는 없다(osixia 는 방치, bitnami 는 유료화). Debian trixie 의 `slapd 2.6.10` 을 [Dockerfile](../Dockerfile) 로 직접 빌드하고, [entrypoint.sh](../scripts/entrypoint.sh) 가 첫 기동 때 `slapadd -n0`(설정) 과 `slapadd -n1`(시드 데이터) 로 초기화한 뒤 `slapd -h "ldap:/// ldaps:/// ldapi:///" -d stats` 로 전경 실행한다. 호스트 포트 `127.0.0.1:13890`(ldap)/`:13896`(ldaps).
- **세 리스너**: `ldap://`(389 평문), `ldaps://`(636 TLS), `ldapi://`(유닉스 소켓; 같은 호스트 프로세스가 비밀번호 없이 **SASL EXTERNAL + peercred(uid/gid)** 로 인증). 컨테이너 안 root 의 `ldapsearch -Y EXTERNAL -H ldapi:///` 가 `cn=config` 를 관리하는 이유가 이 ACL 이다: `to * by dn.exact=gidNumber=0+uidNumber=0,cn=peercred,cn=external,cn=auth manage`.
- **rootDSE**(DN 이 빈 엔트리, base 검색): `namingContexts`(이 서버가 가진 suffix), `configContext`(`cn=config`), `monitorContext`, `subschemaSubentry`(`cn=Subschema`), `supportedLDAPVersion`, `supportedControl`/`supportedExtension`/`supportedFeatures`(OID 목록: StartTLS `1.3.6.1.4.1.1466.20037`, Password Modify `…4203.1.11.1`, WhoAmI `…4203.1.11.3`, Paged Results `1.2.840.113556.1.4.319`). 익명으로 읽을 수 있도록 frontend ACL 에 `to dn.base="" by * read` 가 있다. OpenLDAP 은 `vendorName`/`vendorVersion` 을 넣지 않는다.
- **cn=config**(동적 설정, `slapd.d/` 아래 LDIF 파일 트리): `cn=config`(olcGlobal: 로그 레벨·TLS·serverID) → `cn=module{0}`(동적 모듈 back_mdb/back_monitor) → `cn=schema,cn=config` 아래 `{0}core…{3}nis`(스키마도 엔트리) → `olcDatabase={-1}frontend`(전역 기본값·ACL) / `{0}config`(설정 DB 의 rootdn `cn=admin,cn=config`) / `{1}mdb`(suffix·rootdn·인덱스·ACL) / `{2}monitor`. 이름의 `{n}` 은 **순서**이며, ACL 평가·오버레이 적용 순서가 이 숫자다.
- **두 관리자는 서로 남**: `cn=admin,dc=learn,dc=local` 은 mdb DB 의 rootdn 이라 `cn=config` 를 보면 `noSuchObject(32)` 이고, `cn=admin,cn=config` 는 디렉터리에서는 일반 사용자라 ACL 대로 `userPassword` 가 안 보인다. rootdn 은 자기 DB 안에서만 ACL/제한을 건너뛴다.
- **cn=Monitor**(back-monitor): `cn=Connections`(현재/누적 연결), `cn=Operations`(Bind/Search/Add… 별 initiated/completed), `cn=Statistics`, `cn=Threads` 등. 속성(`monitorCounter`, `monitorOpCompleted`) 은 cn=Subschema 에 공개되지 않는 **운영 속성**이라 `+` 로 요청해야 하고, ldap3 는 스키마에 없는 이름을 지정하면 거부한다 → `attributes=["*", "+"]`. ACL 로 admin 만 읽게 했고 나머지는 `noSuchObject`.
- **시드 DIT**: `dc=learn,dc=local` 아래 `ou=people`(alice/bob/carol/dave: inetOrgPerson+posixAccount), `ou=groups`(groupOfNames 3 + posixGroup 2), `ou=services`(svc-grafana/svc-trino/svc-etl: simpleSecurityObject). 테스트는 시드를 읽기/bind 에만 쓰고 쓰기 실험은 모듈 전용 `ou=learn-NN-<uuid>` 에서 한다.
- **ldap3 와 CLI 의 대응**: `Server(get_info=ALL)` 이 rootDSE 와 cn=Subschema 를 읽어 `server.info`/`server.schema` 를 채우고, 그 스키마로 값을 변환한다(`uidNumber` → int, `supportedLDAPVersion` → `[3]`, 타임스탬프 → datetime; 스키마에 없는 `olcRootPW` 는 bytes). 같은 검색을 `ldapsearch -x -LLL -D … -w … -b … 필터 속성` 으로 하면 LDIF 로 나온다. `conn.result` 가 `{result: 코드, description: 이름, message: 서버 메시지}` 다.
- **디스크**: 데이터는 `/var/lib/ldap/data.mdb`(+`lock.mdb`) 한 파일(LMDB, `olcDbMaxSize` 1GB 사전 예약), 설정은 `/etc/ldap/slapd.d/cn=config/*.ldif`. `slapcat -n1`/`-n0` 은 slapd 가 떠 있어도 된다(LMDB 는 다중 읽기 트랜잭션) 하고 `entryUUID`/`entryCSN` 같은 운영 속성까지 덤프하므로 백업은 slapcat 으로 한다.
- **stats 로그**: 연산마다 `conn=N op=M SRCH base="…" scope=2 … filter="…"` / `SEARCH RESULT … nentries=0` 한 줄씩 남는다. 무엇을 누가 얼마나 검색하는지 보는 첫 번째 도구.

## 헷갈렸던 점 / 함정

- **docker 기본 `nofile` 한도(10억) 에서 slapd 가 기동 중 멈춘다**: 배너만 찍고 리스닝을 안 하며 healthcheck 가 영원히 실패한다. slapd 가 fd 한도만큼 테이블을 준비하기 때문. compose 에 `ulimits: nofile: 65536` 을 준다.
- **빈 비밀번호 bind 는 두 겹으로 막힌다**: ldap3 는 `password=""` 를 서버에 보내기 전에 `LDAPPasswordIsMandatoryError` 를 내고, 서버도 기본값에서 "DN + 빈 비밀번호"(unauthenticated bind, RFC 4513 5.1.2) 를 `unwillingToPerform(53)` 으로 거부한다(`olcAllows: bind_anon_cred` 를 켜야 허용). 그래도 앱이 `user=None` 으로 bind 하면 익명 bind 가 **성공**하므로(whoami 빈 값), "bind 성공 = 로그인 성공" 으로 보는 앱 코드는 사용자명이 비어 있지 않은지 먼저 확인해야 한다.
- **없는 DN 도 `invalidCredentials(49)`**: 계정 존재 여부를 노출하지 않는다. 디버깅은 서버 로그(`RESULT tag=97 err=49`) 로.
- **ldap3 `return_empty_attributes=True`(기본)**: 요청했지만 엔트리에 없는 속성이 `[]` 로 들어온다. `"x" not in attrs` 로 "없음" 을 판단하면 틀린다.
- **ldap3 `check_names=True`(기본)** 는 검색 속성 이름을 cn=Subschema 와 대조한다. monitor 처럼 스키마에 공개되지 않은 속성은 `check_names=False` 로도 지정할 수 없고 `*`/`+` 로만 받는다.
- 익명 whoami 응답은 ldap3 에서 `None` 으로 온다.

## 오해 → 실제

- **오해**: `Server.info.vendor_name` 이 "OpenLDAP" 으로 나온다.
  **실제**: 비어 있다. OpenLDAP 은 rootDSE 에 `vendorName`/`vendorVersion` 을 넣지 않는다(389ds/AD 는 넣는다). 버전은 `slapd -VV` 나 로그 배너로 본다. `test_root_dse_is_readable_anonymously_and_lists_contexts` 의 `"vendorName" not in dse`.
- **오해**: 익명으로 `cn=Monitor` 를 읽으면 `insufficientAccessRights(50)` 이 난다.
  **실제**: `noSuchObject(32)`. ACL 로 읽기가 없는 엔트리는 존재 자체를 숨긴다(disclose 권한이 없으면 32). 디렉터리 admin 이 `cn=config` 를 봐도 똑같이 32 다. `test_monitor_is_hidden_from_anonymous_and_users`, `test_directory_admin_cannot_read_cn_config_…`.
- **오해**: DN 과 빈 비밀번호로 bind 하면 서버가 거부하는 것을 ldap3 로 본다.
  **실제**: 서버까지 가지 않는다. ldap3 가 클라이언트에서 `LDAPPasswordIsMandatoryError` 를 내고, 서버 쪽 거부(53) 는 `ldapwhoami -w ""` 로 확인했다. `test_dn_with_empty_password_is_refused_by_client_and_server`.
- 맞은 예측: slapd 실행 중 `slapcat` 가능, 잘못된 비밀번호는 49.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- OpenLDAP 2.6 Administrator's Guide: https://www.openldap.org/doc/admin26/
- 설정(cn=config) 개요: https://www.openldap.org/doc/admin26/slapdconf2.html
- 모니터 백엔드: https://www.openldap.org/doc/admin26/monitoringslapd.html
- RFC 4512 (디렉터리 정보 모델, rootDSE 5.1): https://www.rfc-editor.org/rfc/rfc4512
- RFC 4513 (bind 종류, unauthenticated bind 5.1.2): https://www.rfc-editor.org/rfc/rfc4513
- ldap3 문서: https://ldap3.readthedocs.io/ (Server: https://ldap3.readthedocs.io/en/latest/server.html , Connection: https://ldap3.readthedocs.io/en/latest/connection.html)
