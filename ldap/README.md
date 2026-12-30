# LDAP (OpenLDAP 2.6 + ldap3)

한 줄 요약: **LDAP 은 "사용자·그룹·서비스 계정이 누구이고 어디에 속하는지" 를 계층 디렉터리(DIT) 에 담고 프로토콜 자체가 API 인 읽기 중심 DB** 다. Grafana·Trino·Airflow·Superset·MinIO·Keycloak·PostgreSQL·Linux 로그인까지 "LDAP 으로 인증/그룹 매핑" 이 늘 요구되는데, bind DN/검색 필터/ACL/TLS/복제가 어떻게 맞물리는지 모르면 설정이 왜 안 되는지 알 수 없어 배운다. 서버는 OpenLDAP(slapd), 클라이언트는 순수 파이썬 ldap3 와 ldap-utils CLI.

- 버전: 서버 `slapd 2.6.10`(Debian trixie 패키지, 공식 이미지가 없어 [Dockerfile](Dockerfile) 로 `learn-openldap:2.6.10` 빌드), 클라이언트 `ldap3 2.9.1`(+pyasn1 0.6.5; python-ldap 은 libldap 헤더가 필요해 이 머신에 안 깔린다), `requests`(13장), Python 3.12. `pyproject.toml`/uv.lock 으로 고정
- 띄우기: `cp .env.example .env` 뒤 `docker compose up -d --build --wait` (ldap `127.0.0.1:13890`, ldaps `:13896`, rootdn `cn=admin,dc=learn,dc=local`/`LEARN_LDAP_ADMIN_PASSWORD`, 설정 rootdn `cn=admin,cn=config` 같은 비밀번호, 시드 사용자 alice/bob/carol/dave 와 서비스 계정 비밀번호 `LEARN_LDAP_USER_PASSWORD`). 내리기: `docker compose down -v`. docker 기본 nofile 한도에서 slapd 가 멈추므로 compose 가 `ulimits` 를 준다
- 프로필(그 장에서만, 없으면 skip): `--profile repl`(10~11장 ldap2/ldap3 `:13891`/`:13892`), `--profile apps`(13장 Grafana `:13900` + PostgreSQL `:13901`), `--profile nss`(14장 nslcd+sshd 클라이언트 `:13922`, `client/` 빌드). 전부: `docker compose --profile repl --profile apps --profile nss up -d --build --wait`
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 모듈마다 `ou=learn-NN-<uuid>` 를 만들고 끝나면 지운다. 시드 엔트리는 읽기/bind 에만 쓴다. 다른 서버는 `LEARN_LDAP_HOST/PORT` (실제 운영 디렉터리에 절대 돌리지 않는다: cn=config 를 바꾼다)
- CLI: `docker exec learn-ldap ldapsearch -x -LLL -H ldap://localhost -D cn=admin,dc=learn,dc=local -w <pw> -b dc=learn,dc=local '(uid=alice)'`, 설정은 `docker exec learn-ldap ldapsearch -Y EXTERNAL -H ldapi:/// -Q -b cn=config`
- 공식 문서: https://www.openldap.org/doc/admin26/ , man pages: https://www.openldap.org/software/man.cgi , RFC 4510~4519 (LDAPv3): https://www.rfc-editor.org/rfc/rfc4510 , ldap3: https://ldap3.readthedocs.io/

## 목차

네 묶음으로 간다. **모델과 연산** (00~03: 환경/구성 요소, 정보 모델, 검색, 쓰기와 LDIF) → **인증과 인가** (04~07: bind/비밀번호, ACL, 그룹/오버레이, 비밀번호 정책) → **서버 운영** (08~11: cn=config/스키마/인덱스, TLS, syncrepl 복제, 멀티 프로바이더/참조) → **클라이언트와 연계** (12~15: ldap3 심화, 앱 연계, Linux 계정, 운영/비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 구성 요소](notes/00-setup.md) | docker 빌드 slapd 2.6.10, cn=config 부트스트랩(slapadd -n0/-n1), ldap/ldaps/ldapi 리스너와 peercred, rootDSE(namingContexts/supportedControl·Extension), cn=config 트리와 두 rootdn 의 경계, cn=Monitor, 시드 DIT, ldap3 Server/Connection ↔ ldapsearch, slapcat/mdb 파일, stats 로그, nofile 함정 | rootDSE 는 누가 읽을 수 있고 무엇을 알려 주나? | ✅ |
| 01 | [디렉터리 정보 모델](notes/01-data-model.md) | DIT/DN/RDN/엔트리, 속성 문법·매칭 규칙(대소문자·공백), 다중값·단일값, objectClass 종류(abstract/structural/auxiliary)·MUST/MAY·상속, 구조적 objectClass 하나·변경 불가, 스키마 조회(cn=Subschema), 운영 속성(entryUUID/entryCSN/createTimestamp/modifiersName/hasSubordinates/structuralObjectClass), DN 정규화와 비교 | DN 은 대소문자를 구분하나? | ✅ |
| 02 | [검색](notes/02-search.md) | base/one/sub/children scope, 필터 문법(= ~= >= <= substring presence extensible NOT/AND/OR), 값 이스케이프, 속성 선택(* + 1.1), 크기/시간 제한(frontend 500·rootdn 예외·olcLimits·sizeLimitExceeded 와 부분 결과), paged results, 서버 정렬/VLV(sssvlv), 인덱스 없는 검색 경고, typesOnly, 별칭 | 결과가 500개에서 잘리면 클라이언트는 어떻게 아나? | ✅ |
| 03 | [쓰기 연산과 LDIF](notes/03-write-ldif.md) | add/modify(add·replace·delete 값 단위)/delete/modrdn(rename·move·deleteoldrdn), 비어있지 않은 엔트리 삭제, 스키마 위반 코드(65/17/20/16/67), 구조적 objectClass 변경 금지, 한 modify 의 원자성, LDIF changetype 과 ldapmodify, ldap3 raise_exceptions | modify 하나에 담긴 변경 둘 중 하나가 실패하면? | ✅ |
| 04 | [인증과 비밀번호](notes/04-authentication.md) | anonymous/unauthenticated/simple bind, SASL EXTERNAL(ldapi peercred)·DIGEST-MD5, userPassword 해시({SSHA}/{ARGON2}/pw-sha2·olcPasswordHash·평문 저장), passwd extended op(ldappasswd·self change), compare 연산, whoami, "검색 뒤 bind" 패턴, 서비스 계정, lastbind | 앱이 빈 비밀번호를 그대로 bind 에 넘기면? | ✅ |
| 05 | [접근 제어(ACL)](notes/05-acl.md) | olcAccess 문법(to what by who level control), what(dn.base/one/subtree/regex·attrs·filter·val), who(* anonymous users self dn group set peername), 레벨(none disclose auth compare search read write manage)·entry/children 의사 속성, 첫 매치·순서·{n} 삽입, break/stop/continue, rootdn 예외, 그룹 위임, slapacl 디버깅 | 사용자가 자기 비밀번호를 읽을 수 있나? | ✅ |
| 06 | [그룹, 멤버십, 오버레이](notes/06-groups-overlays.md) | groupOfNames vs groupOfUniqueNames vs posixGroup(memberUid), member 필터, memberOf 오버레이(동적·검색 전용), refint(삭제·이름 변경 때 member 정리), dynlist(memberURL 동적 그룹), nestgroup 중첩, unique 오버레이, 그룹 설계 | 사용자를 지우면 그룹의 member 도 지워지나? | ✅ |
| 07 | [비밀번호 정책(ppolicy)](notes/07-ppolicy.md) | ppolicy 오버레이, pwdPolicy(길이·history·expiry·grace·lockout·failureCountInterval), 기본 정책과 pwdPolicySubentry, 잠금(pwdAccountLockedTime)·해제, pwdMustChange/pwdReset, 만료 경고 컨트롤, 운영 속성(pwdChangedTime/pwdFailureTime/pwdHistory), rootdn 예외 | 잠긴 계정은 맞는 비밀번호로도 못 들어오나? | ✅ |
| 08 | [cn=config, 스키마 확장, 인덱스](notes/08-config-schema-index.md) | cn=config 트리(olcGlobal/olcDatabase{n}/olcOverlay{n}), 온라인 변경(olcLogLevel·olcSizeLimit)과 재시작 뒤 유지, 모듈 로드, 커스텀 스키마(OID·attributeTypes·objectClasses) 추가, olcDbIndex 추가와 기존 데이터(slapindex), 틀린 설정 거부, slapcat -n0 백업 | 인덱스를 추가하면 기존 엔트리도 바로 인덱싱되나? | ✅ |
| 09 | [TLS](notes/09-tls.md) | ldaps vs StartTLS, 인증서 검증(CA·SAN·hostname)·ldap3 Tls(validate), olcSecurity ssf=128(평문 simple bind 거부·ldapi 는 olcLocalSSF), olcTLSVerifyClient 와 클라이언트 인증서 SASL EXTERNAL, 프로토콜 최소 버전/암호 스위트, 인증서 교체 | 평문 389 로 bind 하면 비밀번호가 그대로 가나? | ✅ |
| 10 | [복제 syncrepl](notes/10-syncrepl.md) | syncprov 오버레이(provider), consumer olcSyncrepl(refreshOnly/refreshAndPersist·searchbase·attrs), contextCSN·entryCSN, 복제 계정 ACL, 전파 지연, consumer 쓰기 → referral(olcUpdateRef), consumer 중단 후 따라잡기, 삭제 전파·sessionlog, 초기 적재 | consumer 에 쓰면 어떻게 되나? | ✅ |
| 11 | [멀티 프로바이더와 참조](notes/11-multiprovider-referral.md) | olcMultiProvider·olcServerID·양방향 syncrepl, 양쪽 쓰기 수렴, 동시 수정 충돌(entryCSN 큰 쪽), 삭제/추가 충돌, referral 엔트리(ref·manageDsaIT)·ldap3 auto_referrals, back_ldap 프록시/chain, 토폴로지(hub·delta-syncrepl) | 두 서버에서 같은 속성을 동시에 바꾸면? | ✅ |
| 12 | [ldap3 클라이언트 심화](notes/12-ldap3-advanced.md) | 전략(SYNC/ASYNC/RESTARTABLE/REUSABLE/SAFE_SYNC), ServerPool(failover/round robin), 타임아웃, 추상화 계층(ObjectDef/Reader/Writer/Cursor), Entry 커밋, 컨트롤·확장 연산 직접 구성, LDIF/JSON 내보내기, MOCK_SYNC 오프라인 테스트, raise_exceptions, python-ldap 비교 | 서버가 재시작되면 Connection 은 어떻게 되나? | ✅ |
| 13 | [앱 연계](notes/13-apps.md) | Grafana LDAP(ldap.toml bind DN·search filter·group→role·사용자 sync), PostgreSQL pg_hba ldap(simple bind vs search+bind), 공통 패턴(서비스 계정·search 필터·그룹 매핑·TLS·로그로 추적) | 앱의 LDAP 로그인은 어떤 순서로 진행되나? | ✅ |
| 14 | [Linux 계정 연동](notes/14-linux-nss-pam.md) | posixAccount/posixGroup, nslcd(libnss-ldapd)+PAM 컨테이너, getent passwd/group, id, su 로그인, sudoers-ldap, 홈 디렉터리(pam_mkhomedir), SSH 공개키(ldapPublicKey + AuthorizedKeysCommand), 캐시 | uidNumber 가 겹치면? | ✅ |
| 15 | [운영과 비교](notes/15-operations-comparison.md) | 백업/복원(slapcat/slapadd·온라인), 대량 적재(slapadd vs ldapadd), mdb 크기/maxsize, cn=Monitor 지표, accesslog/auditlog 오버레이, 로그 레벨, idle timeout/제한, 보안 점검표, Active Directory 차이(sAMAccountName/내장 memberOf/objectGUID), 389ds/FreeIPA/Keycloak/Vault 비교와 선택 기준 | 10만 엔트리를 넣는 가장 빠른 방법은? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 구성 요소](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
