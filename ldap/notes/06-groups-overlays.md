# 06. 그룹, 멤버십, 오버레이

**한 줄 요약**: LDAP 그룹은 그냥 **DN(또는 uid 문자열) 목록을 가진 엔트리**라 "이 사용자가 속한 그룹" 은 역방향 조회가 없고 멤버 삭제도 자동 정리가 없다. 그 빈틈을 **오버레이**(memberof: 역방향 속성 저장, refint: 참조 정리, dynlist: 필터로 계산되는 그룹, unique: 값 유일성) 가 메우는데, 오버레이는 **켠 이후의 변경**에만 작동하고 cn=config 에서 지울 수 없다.

## 핵심 개념

- **그룹 objectClass**: `groupOfNames`(`member` DN, **MUST 라 빈 그룹 불가** → 65 "requires attribute 'member'"), `groupOfUniqueNames`(`uniqueMember`), `posixGroup`(`gidNumber` + `memberUid` **문자열**, Linux 용). 멤버 값은 존재 검사가 없다(없는 DN·없는 uid 도 들어간다).
- **멤버십 조회 방향**: 기본은 그룹에서 `(member=<DN>)`/`(memberUid=alice)` 로 찾는다(그룹 타입마다 다른 속성이라 `(|(member=…)(uniqueMember=…))`). 앱이 "사용자의 그룹" 을 자주 물으면 `member`/`memberUid` 인덱스(08장) 와 memberOf 가 필요하다.
- **memberof 오버레이**(slapo-memberof, 2.5 부터 deprecated 지만 널리 쓰임): `olcMemberOfGroupOC: groupOfNames`/`olcMemberOfMemberAD: member`/`olcMemberOfMemberOfAD: memberOf`. 그룹의 member 변경(add/modify/delete/modrdn) 때 멤버 엔트리에 **운영 속성 `memberOf`** 를 저장한다(`*` 엔 안 오고 `+` 또는 이름 지정; 필터 `(memberOf=…)` 가능; 클라이언트가 직접 못 쓴다). **slapadd 로 넣은 데이터와 오버레이를 켜기 전 그룹엔 memberOf 가 없다** — 기존 데이터는 그룹을 다시 써 주거나(`slapcat`→`slapadd` 는 소용없음) 다시 적재해야 한다. **중첩은 안 푼다**(outer⊃inner⊃g3 이면 g3 의 memberOf 는 inner 뿐).
- **refint 오버레이**: `olcRefintAttribute: member uniqueMember manager` 의 값이 가리키는 엔트리가 **삭제/rename** 되면 그 값을 지우거나 바꾼다. 작업은 **별도 스레드에서 비동기**라 삭제 직후 바로 읽으면 아직 남아 있을 수 있다(테스트는 `wait_for`). 마지막 멤버가 사라지면 스키마(MUST) 때문에 `olcRefintNothing` 의 placeholder DN 으로 바꾼다. memberof 의 `olcMemberOfRefInt: TRUE` 는 동기지만 마지막 멤버는 못 지운다.
- **dynlist 오버레이**: `olcDynListAttrSet: groupOfURLs memberURL member` — `groupOfURLs`(dyngroup 스키마) 엔트리의 `memberURL: ldap:///ou=people,…??one?(departmentNumber=data)` 를 **읽을 때마다** 평가해 `member` 를 채운다(저장 안 함). compare 와 2.5+ 는 `(member=<DN>)` 필터도 된다. 속성 기반 그룹(부서·직함) 에 적합하고 memberOf 는 만들지 않는다(`member+memberOf@groupOfNames` 구문으로 memberOf 를 동적으로 계산하게 할 수도 있다).
- **unique 오버레이**: `olcUniqueURI: ldap:///<base>?mail,uidNumber?sub` 범위 안에서 그 속성 값이 겹치면 add/modify 를 `constraintViolation(19)` "non-unique attributes found with (|(uid=dup)(mail=g1@x))" 로 거부. 매칭 규칙으로 비교한다(`G1@X` 도 중복). uid/mail/uidNumber 중복 방지의 표준 수단.
- **오버레이 설정은 cn=config 엔트리**: `olcOverlay={n}<이름>,olcDatabase={1}mdb,cn=config`(모듈 `olcModuleLoad` 먼저, 스키마가 필요하면 `ldapadd -Y EXTERNAL -H ldapi:/// -f /etc/ldap/schema/dyngroup.ldif`). `{n}` 은 적용 순서. 온라인으로 추가/수정은 되지만 **삭제는 안 된다** → 이 레포는 [config/slapd.ldif](../config/slapd.ldif) 부트스트랩에 넣어 새 환경도 같게 했다.
- **설계 지침**: 앱 연동은 groupOfNames + memberOf(또는 AD 처럼 내장 memberOf) 를 기대하는 경우가 많다. posixGroup 은 Linux(14장) 전용으로 두고, 둘 다 필요하면 같은 cn 으로 두 엔트리를 두거나 `rfc2307bis` 스키마(posixGroup 에 member 허용) 를 쓴다.

## 헷갈렸던 점 / 함정

- ldap3 는 세션 시작 때 읽은 스키마로 이름을 검사하므로 오버레이/모듈이 등록한 `memberOf`, `olcMemberOf` 를 모른다 → `server.get_info_from_server(conn)` 으로 다시 읽는다(conftest `ensure_module`).
- `olcDynListAttrSet` 은 설정 시점에 objectClass 가 있어야 한다("unable to find ObjectClass groupOfURLs") → 스키마 먼저.
- `memberUid`/`member` 에 있는 값이 실제 엔트리인지 확인하는 것은 디렉터리가 아니라 운영자의 몫이다(unique 오버레이도 존재 검사는 안 한다).

## 오해 → 실제

- **오해**: refint 는 삭제 응답이 올 때 이미 member 를 정리해 뒀다.
  **실제**: 비동기라 잠깐 뒤에 반영된다(마지막 멤버 → placeholder 교체는 `wait_for` 로 확인). `test_refint_cleans_member_on_delete_and_rename`.
- 맞은 예측: 빈 groupOfNames 65, 시드 그룹엔 memberOf 없음, rename 반영, dynlist 읽기/compare, memberOf 비중첩, unique 19.

## 대응 테스트
- [tests/test_06_groups_overlays.py](../tests/test_06_groups_overlays.py)

## 참고
- Overlays (Administrator's Guide): https://www.openldap.org/doc/admin26/overlays.html
- slapo-memberof(5): https://www.openldap.org/software/man.cgi?query=slapo-memberof , slapo-refint(5): https://www.openldap.org/software/man.cgi?query=slapo-refint
- slapo-dynlist(5): https://www.openldap.org/software/man.cgi?query=slapo-dynlist , slapo-unique(5): https://www.openldap.org/software/man.cgi?query=slapo-unique
- RFC 4519 (groupOfNames 등), RFC 2307 (posixGroup): https://www.rfc-editor.org/rfc/rfc4519 , https://www.rfc-editor.org/rfc/rfc2307
