# 15. 운영과 비교

**한 줄 요약**: 백업은 slapd 가 도는 중에도 `slapcat -n0`(설정) + `slapcat -n1`(데이터) 로 일관된 LDIF 를 뜨고, 복원은 새 서버에서 `slapadd -n0` → `slapadd -q -n1`(entryUUID/CSN 까지 그대로라 복제도 이어진다). 10만 엔트리를 넣는 가장 빠른 길은 **오프라인 `slapadd -q`**(3천 건 기준 ldapadd 4초 vs 0.03초) 다. 크기·부하는 `olcDbMaxSize` 와 `cn=Monitor`(olmMDB*, 연산/연결 카운터) 로 보고, 변경 추적은 `auditlog`(LDIF 파일) 또는 `accesslog`(별도 DB, delta-syncrepl 재료) 오버레이로, 유휴 연결은 `olcIdleTimeout` 으로 끊는다.

## 핵심 개념

- **온라인 백업/복원**: `slapcat` 은 mdb 의 읽기 트랜잭션이라 서비스 중에도 안전하다(`-n0` 엔 base64 된 `olcRootPW::` 가 들어간다). 복원은 빈 `slapd.d/` 와 **설정에 적힌 모든 `olcDbDirectory`** 를 먼저 만든 뒤(accesslog DB 디렉터리가 없으면 overlay 가 "logdb <suffix> missing or invalid" 로 db_open 실패) `slapadd -n0 -F … -l config.ldif` → `slapadd -q -n1 -l data.ldif`. `-q` 는 검사를 줄이고 fsync 를 미뤄 빠르지만 중간에 죽으면 DB 를 버려야 한다.
- **대량 적재**: `ldapadd` 는 엔트리마다 프로토콜 왕복·ACL·오버레이(unique/refint/ppolicy/accesslog)·트랜잭션 커밋을 거친다. `slapadd -q` 는 그걸 다 건너뛰고 인덱스까지 한 번에 쓴다. 단, slapd 를 멈추거나 그 DB 를 아직 열지 않은 상태여야 하고(여기선 1회용 컨테이너), 부모 엔트리가 LDIF 에 먼저 있어야 한다. 온라인으로 꼭 해야 하면 ldapadd 를 여러 연결로 병렬화하고 인덱스를 나중에 `slapindex` 로.
- **mdb 크기**: `olcDbMaxSize`(기본 1 GiB 여기선) 는 mmap 상한이라 `data.mdb` 는 sparse 로 자라고 `cn=Database 1,cn=Databases,cn=Monitor` 의 `olmMDBPagesMax`(= maxsize/4096)·`olmMDBPagesUsed`·`olmMDBEntries` 로 사용량을 본다. 꽉 차면 쓰기가 `MDB_MAP_FULL`(80) → maxsize 를 키우고 재시작(온라인 변경도 되지만 열린 reader 가 있으면 반영이 늦다).
- **cn=Monitor**: `cn=<연산>,cn=Operations`(monitorOpInitiated/Completed), `cn=Current,cn=Connections`(현재 연결 수, 연결마다 `cn=Connection N`), `cn=Waiters`, `cn=Threads`. 검색 5번이면 Completed 가 5 늘고 연결을 열면 Current 가 1 늘어난다. Prometheus 는 openldap_exporter 가 이 트리를 긁는다.
- **auditlog**: `olcOverlay=auditlog` + `olcAuditlogFile` 로 add/modify/delete 를 LDIF 로 파일에 덧붙인다(`# add 1735… cn=admin,…` 처럼 epoch 와 수행자 주석 + `changetype`). 재생(`ldapmodify -f`) 할 수 있고 싸지만 파일 하나라 회전·보안은 직접.
- **accesslog**: 별도 DB(`olcDatabase=mdb`, `olcSuffix: cn=accesslog`, `olcRootDN: cn=accesslog`, 인덱스 `reqStart/reqDN/reqResult eq`) 를 만들고 주 DB 에 `olcOverlay=accesslog`(`olcAccessLogDB: cn=accesslog`, `olcAccessLogOps: writes`, `olcAccessLogSuccess: TRUE`, `olcAccessLogPurge: 07+00:00 01+00:00` = 7일 지난 것을 하루마다 정리). 변경마다 `reqStart=<시각>,cn=accesslog` 엔트리(`reqType`, `reqDN`, `reqAuthzID`, `reqResult`, `reqMod: description:= v2` + entryCSN/modifiersName 같은 운영 속성 변경) 가 쌓이고 contextCSN 을 가져 delta-syncrepl 의 원천이 된다. 실패한 연산은 `olcAccessLogSuccess: TRUE` 면 빠진다.
- **idle timeout/제한**: `olcIdleTimeout: 2`(초) 면 2초 쉰 연결을 서버가 끊어 SYNC 클라이언트는 다음 연산에서 예외(활동이 있으면 유지). 그 밖에 `olcSizeLimit/olcTimeLimit`(02장), `olcConnMaxPending`, `olcThreads`, `olcSockbufMaxIncoming`, ppolicy(07장).
- **로그**: 컨테이너는 `-d stats,filter` 를 stderr 로 쓴다. 운영은 `olcLogLevel: stats`(syslog local4) 가 기본이고 `sync` 를 더하면 복제 추적, `acl` 은 디버깅에만(아주 시끄럽다).
- **보안 점검표**: 익명 읽기 끄기(`by users read`), `userPassword` 는 `by self write by anonymous auth by * none`, `olcPasswordHash: {ARGON2}`(04장), TLS 강제 `olcSecurity: ssf=128`(09장), ppolicy 잠금(07장), 서비스 계정은 읽기 전용·필요 속성만(13장), `cn=config` 는 ldapi 로만, 복제 계정의 `userPassword read`(10장) 외엔 금지, accesslog/auditlog 로 변경 추적, `slapcat` 정기 백업.

## 다른 디렉터리와의 비교

- **Active Directory**: LDAP 로 읽을 수 있지만 로그인 이름은 `sAMAccountName`/`userPrincipalName`, 그룹은 `group` objectClass + `member`, `memberOf` 는 내장 연결 속성(OpenLDAP 은 memberof/dynlist 오버레이), 고유 ID 는 `objectGUID`(binary)/`objectSid`, 비밀번호 변경은 `unicodePwd` 를 LDAPS 로만, 페이징이 기본 1000, 스키마 확장은 포리스트 전체, Kerberos 와 묶여 있다. 앱의 "LDAP 연동" 설정이 AD 예시로 돼 있으면 필터/속성 이름을 바꿔야 한다.
- **389 Directory Server / FreeIPA**: 389 는 OpenLDAP 과 같은 LDAP 서버지만 설정이 `cn=config` 대신 자체 플러그인·`dsconf` 이고 복제가 다중 마스터 기본. FreeIPA 는 389 + Kerberos + DNS + CA + 웹 UI 로 "리눅스용 AD". 리눅스 계정 통합이 목표면 FreeIPA+sssd 가 14장의 nslcd 조합보다 낫다.
- **Keycloak**: LDAP 는 저장소/인증 백엔드이고 Keycloak 은 그 위의 IdP(OIDC/SAML 토큰 발급, SSO, MFA). keycloak 주제처럼 LDAP 를 user federation 으로 붙여 "계정 원천은 LDAP, 앱 로그인은 OIDC" 로 쓴다. 앱이 OIDC 를 지원하면 13장식 직접 LDAP 연동보다 그쪽이 낫다(비밀번호가 앱을 거치지 않는다).
- **Vault**: 비밀(secret) 저장소. LDAP 는 Vault 의 auth method(사용자 → 정책) 이거나 LDAP secrets engine(서비스 계정 비밀번호 로테이션) 의 대상이다. 역할이 다르다.
- **선택 기준**: 사람·그룹의 "원천" 이 필요하면 LDAP(OpenLDAP/389/AD), 앱 SSO·토큰이면 Keycloak 같은 IdP 를 그 위에, 리눅스 로그인이면 sssd(+FreeIPA), 비밀 관리면 Vault.

## 헷갈렸던 점 / 함정

- **olcAccess 가 없는 DB 는 frontend 규칙으로 떨어진다**: 부트스트랩의 frontend 는 rootDSE/Subschema 만 `by * read` 라 새로 만든 accesslog DB 는 admin 조차 base 검색이 32(존재 자체를 숨김). DB 에 `olcAccess` 를 꼭 준다.
- Debian 의 `ldapadd` 엔 `-q`(비동기) 옵션이 없고, 이미지엔 `bc` 가 없다. `slapcat -a` 필터로 부모만 뽑을 때 suffix 는 `dcObject+organization` 이라 `objectClass=domain` 에 안 걸린다.
- `reqMod` 같은 accesslog 속성은 octetString 이라 ldap3 가 bytes 로 준다.

## 오해 → 실제

- 전부 예측대로였다(복원 후 entryUUID 보존, slapadd ≫ ldapadd, maxsize = 페이지 수×4096, Monitor 카운터, auditlog 주석, accesslog add/modify 만, idle timeout).

## 대응 테스트
- [tests/test_15_operations_comparison.py](../tests/test_15_operations_comparison.py)

## 참고
- Maintenance (백업/복원): https://www.openldap.org/doc/admin26/maintenance.html
- slapadd(8)/slapcat(8): https://www.openldap.org/software/man.cgi?query=slapadd
- Monitoring (cn=Monitor): https://www.openldap.org/doc/admin26/monitoringslapd.html
- slapo-accesslog(5): https://www.openldap.org/software/man.cgi?query=slapo-accesslog , slapo-auditlog(5): https://www.openldap.org/software/man.cgi?query=slapo-auditlog
- slapd-mdb(5) maxsize: https://www.openldap.org/software/man.cgi?query=slapd-mdb
- Security Considerations: https://www.openldap.org/doc/admin26/security.html
