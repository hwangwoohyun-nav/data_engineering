# 08. cn=config, 스키마 확장, 인덱스

**한 줄 요약**: slapd 의 설정은 `cn=config` 라는 **LDAP 트리이자 디스크의 LDIF 파일 묶음**(`slapd.d/`) 이라 `ldapmodify` 로 바꾸면 **즉시 적용되고 재시작 뒤에도 남는다**. 스키마(`cn=schema,cn=config`) 와 인덱스(`olcDbIndex`) 도 같은 방식으로 온라인 추가하며, 인덱스를 추가하면 기존 엔트리도 백그라운드에서 재색인된다. 다만 검증이 느슨한 곳(사용 중인 스키마 삭제) 이 있어 설정을 깨뜨릴 수 있다.

## 핵심 개념

- **트리 = 파일**: `cn=config`(olcGlobal) → `cn=module{0}` → `cn=schema` → `cn={n}<이름>`(스키마 하나가 엔트리 하나, `olcObjectClasses`/`olcAttributeTypes` 는 `{n}( OID NAME … )` 문자열 다중값) → `olcDatabase={-1}frontend`/`{0}config`/`{1}mdb`(+ `olcOverlay={n}…` 자식) / `{2}monitor`. 디스크엔 `cn=config/olcDatabase={1}mdb.ldif`, `cn=config/olcDatabase={1}mdb/olcOverlay={0}memberof.ldif` 처럼 같은 구조로 놓인다. **파일을 직접 고치지 말고** LDAP 으로 바꾼다(서버가 바로 되쓴다; 직접 고치면 CRC 경고/불일치).
- **온라인 변경과 영속**: frontend `olcSizeLimit` 을 replace 하면 다음 검색부터 적용되고, 파일에도 바로 기록돼 `docker restart` 뒤에도 유지된다. 백업은 `slapcat -n0`(설정 DB; base64 된 `olcRootPW::` 도 포함) → `slapadd -n0 -F <새 디렉터리>` 로 복원.
- **검증과 원자성**: 모르는 값(`olcLogLevel: bogus` → 80 "unknown level", `olcSizeLimit: lots`, `olcDbIndex: noSuchAttr eq` → "index attribute … undefined", 없는 디렉터리의 DB 추가) 은 거부되고 이전 값이 유지된다.
- **커스텀 스키마**: `cn=learn,cn=schema,cn=config`(objectClass `olcSchemaConfig`) 에 `olcAttributeTypes`/`olcObjectClasses` 를 넣어 add. 서버는 RDN 에 순서를 붙여 `cn={5}learn` 으로 만들므로 **이후 modify 는 그 DN 으로**. OID 는 자기 arc(IANA PEN `1.3.6.1.4.1.<번호>`) 아래에서 attribute `.1.x`/objectClass `.2.x` 식으로 배정한다(테스트는 가짜 arc 99999). 추가 직후 ldap3 `server.get_info_from_server()` 로 다시 읽으면 바로 쓸 수 있고, `EQUALITY caseExactIA5Match`/`SINGLE-VALUE` 같은 정의가 그대로 강제된다. 없는 속성을 참조하는 objectClass 는 80 "AttributeType not found", 스키마 엔트리 **삭제는 53**.
- **함정: 사용 중인 정의 삭제가 허용된다**: `olcObjectClasses` 가 참조하는 `olcAttributeTypes` 값을 delete 하면 성공하고, 그 순간 디스크 설정이 불일치해 `slapcat -n0` 이 "AttributeType not found … bad configuration file" 로 실패하며 **재시작하면 slapd 가 뜨지 않는다**. 되돌리려면 같은 정의를 add 한다(값은 끝 `{n}` 으로 들어간다). 스키마 변경 전엔 `slapcat -n0` 로 백업, 변경 뒤엔 `slapcat -n0 > /dev/null` 로 무결성 확인.
- **인덱스**: `olcDbIndex: mail eq,sub` 를 mdb 에 add 하면 slapd 가 **기존 엔트리를 백그라운드로 재색인**한다(수초; 끝나면 `-d filter` 로그의 "(mail) not indexed" 가 사라지고 substring 검색도 인덱스를 탄다). 지우면 인덱스 DB 도 사라져 다시 풀스캔. 오프라인 대안은 `slapindex -F … -n1`(slapd 중지 상태). 자주 쓰는 필터 속성(mail, member, memberUid, memberOf, uidNumber, entryUUID/entryCSN(복제)) 은 모두 인덱스를 둔다. `olcDbIndex` 변경도 파일에 기록된다.
- **ldap3 재접속**: 서버 재시작 뒤 `SYNC` 연결은 끊긴다. conftest 의 세션 `admin`/`config` 는 `client_strategy=RESTARTABLE` 로 만들어 다음 연산에서 자동으로 다시 붙는다(12장).

## 헷갈렸던 점 / 함정

- `slapcat -n0` 출력에서 `olcRootPW` 는 `::`(base64) 로 나온다.
- 스키마 값 삭제는 서버가 붙인 `{n}` 접두사가 든 **저장된 값**으로 해야 한다(재추가하면 번호가 바뀐다).
- refint 의 `olcRefintAttribute` 에 여러 이름을 한 값에 적으면 2.6 이 경고하고 곧 금지 → 값 하나에 이름 하나(부트스트랩도 고쳤다).

## 오해 → 실제

- **오해**: 사용 중인 속성 정의 삭제는 53/80 으로 거부된다.
  **실제**: 성공한다(그리고 설정이 깨진다). `test_custom_schema_added_online`.
- **오해**: 커스텀 스키마 엔트리는 add 한 DN 그대로 쓸 수 있다.
  **실제**: `cn={5}learn` 으로 바뀐다(모르면 32). 같은 테스트.
- 맞은 예측: 온라인 변경 즉시 적용·영속, 틀린 값 80 거부, 인덱스 자동 재색인.

## 대응 테스트
- [tests/test_08_config_schema_index.py](../tests/test_08_config_schema_index.py)

## 참고
- Configuring slapd (cn=config): https://www.openldap.org/doc/admin26/slapdconf2.html
- slapd-config(5): https://www.openldap.org/software/man.cgi?query=slapd-config , slapd-mdb(5) index: https://www.openldap.org/software/man.cgi?query=slapd-mdb
- Schema Specification (OID, 확장): https://www.openldap.org/doc/admin26/schema.html
- slapindex(8), slapcat(8): https://www.openldap.org/software/man.cgi?query=slapindex , https://www.openldap.org/software/man.cgi?query=slapcat
