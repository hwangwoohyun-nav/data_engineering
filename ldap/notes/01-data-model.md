# 01. 디렉터리 정보 모델

**한 줄 요약**: 엔트리는 **DN 으로 자리가 정해지고 objectClass 로 모양(MUST/MAY) 이 정해지는 다중값 속성 집합**이며, 값 비교는 "문자열 같음" 이 아니라 속성마다 붙은 **매칭 규칙**(caseIgnore/integer/IA5…) 으로 한다. 스키마는 서버가 강제하고 ldap3 는 그 스키마를 읽어 클라이언트에서 한 번 더 검사한다.

## 핵심 개념

- **DIT / DN / RDN**: 엔트리는 트리(DIT) 의 노드. DN 은 RDN 을 아래→위로 쉼표로 이은 것(`uid=alice,ou=people,dc=learn,dc=local`), RDN 은 `속성=값`(복수 속성은 `+` 로 묶는다). RDN 의 속성 값은 **엔트리 안에 반드시 있어야** 한다(naming attribute) — slapd 는 add 때 없으면 자동으로 넣어 주고(다른 값이 있으면 다중값으로 덧붙임), modify 로 그 값을 없애면 `namingViolation(64)`.
- **DN 비교와 정규화**: 속성 이름은 대소문자 무시, 값은 그 속성의 매칭 규칙(uid/ou/dc/cn 은 caseIgnore) 으로 비교하고 쉼표 뒤 공백은 무시한다(RFC 4514). 서버는 DN 을 **저장된 원형**으로 돌려준다. 특수 문자(`,` `+` `"` `\` `<` `>` `;`, 맨 앞 `#`/공백) 는 `\` 로 이스케이프하고(ldap3 `escape_rdn`), 서버는 응답 DN 에서 `\2C`/`\2B` 16진 형태로 돌려주는데 둘은 같은 DN 이다.
- **속성 = 타입 + 값들**: 속성 타입은 문법(syntax, 예 DirectoryString `1.3.6.1.4.1.1466.115.121.1.15`, INTEGER, Octet String) 과 매칭 규칙(EQUALITY/ORDERING/SUBSTR), SINGLE-VALUE 여부, 상위 타입(`cn` ⊂ `name`), USAGE(userApplications/directoryOperation) 를 갖는다. 값 저장은 입력한 그대로(`Alice Kim`), 비교만 규칙대로: `(cn=ALICE   KIM)`(연속 공백 무시), `(mail=Alice@LEARN.local)`(caseIgnoreIA5), `(uidNumber=010001)`(integerMatch 는 앞 0 무시) 전부 매치한다. `userPassword` 는 Octet String 이라 바이트 비교.
- **다중값이 기본**: 같은 매칭 규칙상 같은 값을 두 번 넣으면 `attributeOrValueExists(20)`, SINGLE-VALUE 속성(uidNumber) 에 둘째 값은 `constraintViolation(19)`.
- **objectClass 세 종류**: `ABSTRACT`(top) / `STRUCTURAL`(person, organizationalUnit…: 엔트리의 "종류", **하나의 상속 체인만**, 만든 뒤 변경 불가 `objectClassModsProhibited(69)`) / `AUXILIARY`(posixAccount: 나중에 붙이거나 뗄 수 있음). MUST 가 빠지면 `objectClassViolation(65)`("object class 'person' requires attribute 'sn'"), MAY 에 없는 속성은 65("attribute 'mail' not allowed"). 서로 다른 체인 둘(inetOrgPerson+organizationalUnit) 은 "invalid structural object class chain", auxiliary 만 있으면 "no structural object class provided".
- **상속**: `inetOrgPerson ⊂ organizationalPerson ⊂ person ⊂ top`. 엔트리의 objectClass 값에는 **넣은 것만** 저장되지만(상위 클래스를 자동 추가하지 않는다) 필터 `(objectClass=person)` 은 하위 클래스 엔트리에 매치한다. `structuralObjectClass` 운영 속성이 체인의 맨 아래 클래스를 말해 준다.
- **운영 속성**(RFC 4512 3.4, `+` 로 요청): `entryUUID`(불변 식별자, 복제·외부 시스템 동기화 키), `entryCSN`(`시각.마이크로초Z#count#serverID#mod`, 복제 순서/충돌 해결용), `createTimestamp`/`creatorsName`/`modifyTimestamp`/`modifiersName`, `structuralObjectClass`, `hasSubordinates`, `subschemaSubentry`. 클라이언트가 쓰면 19 "no user modification allowed". `entryDN` 은 `+` 에도 안 오고 이름을 지정해야 온다.
- **속성 옵션(태그)**: `description;lang-ko` 처럼 `;` 뒤에 옵션을 붙이면 같은 타입의 하위 속성이 된다. `description` 을 요청하면 태그 붙은 것도 함께 오고, 필터는 태그를 무시한다.
- **스키마 조회**: `cn=Subschema` 를 읽으면 `objectClasses`/`attributeTypes`/`matchingRules`/`ldapSyntaxes` 가 온다. ldap3 `Server(get_info=ALL)` 의 `server.schema.object_classes["inetOrgPerson"]`(`.kind`, `.superior`, `.must_contain`, `.may_contain`), `server.schema.attribute_types["uidNumber"]`(`.single_value`, `.equality`(리스트), `.syntax`, `.no_user_modification`, `.usage == "DIRECTORY_OPERATION"`).

## 헷갈렸던 점 / 함정

- **ldap3 는 서버보다 먼저 거른다**: 스키마에 없는 속성 이름(`favoriteColor`) 은 `LDAPAttributeError`, INTEGER 속성에 `10001.0` 같은 필터 값은 `LDAPInvalidValueError`, 쉼표 뒤 공백이 있는 DN 은 `LDAPInvalidDnError` 로 **서버에 보내기 전에** 예외가 난다(서버는 다 받아 준다/의미 있게 거부한다). "서버가 어떻게 반응하나" 를 볼 때는 CLI 로 확인한다.
- **ldap3 의 `#`**: RFC 4514 는 값 맨 앞의 `#` 만 이스케이프 대상이지만 ldap3 `parse_dn` 은 가운데 `#` 도 거부한다. 서버가 돌려준 DN(`cn=a #1,…`) 을 `parse_dn` 하면 깨지므로 conftest 의 서브트리 삭제는 이스케이프 안 된 쉼표 수로 깊이를 잰다.
- `parse_dn` 은 `\2C` 를 `,` 로 풀어 주지 않는다. 두 표기의 동일성은 서버에 물어서(base 검색) 확인했다.
- objectClass 에 상위 클래스를 같이 적어도(`person`+`inetOrgPerson`) 오류가 아니다. 반대로 `top` 을 안 적어도 `(objectClass=top)` 에 매치한다.
- ldap3 의 `equality`/`superior` 는 리스트다(`["caseIgnoreMatch"]`).

## 오해 → 실제

- **오해**: RDN 속성 값을 엔트리에 안 넣고 add 하면 `namingViolation(64)`.
  **실제**: 성공하고 slapd 가 RDN 값을 속성에 채운다(`cn=ghost` → `cn: ghost`; `cn: other` 가 있으면 `['other', 'ghost2']`). 64 는 modify 로 RDN 값을 없앨 때(replace 로 다른 값만 남기거나 속성 통째 삭제) 만 난다. 속성 통째 삭제도 `notAllowedOnRDN(67)` 이 아니라 64 다. `test_rdn_value_must_be_present_in_entry`, `test_rdn_attribute_value_cannot_be_removed_by_modify`.
- **오해**: `entryDN` 은 다른 운영 속성처럼 `+` 로 온다.
  **실제**: `+` 응답에 없고 이름을 지정해야 온다(계산되는 가상 속성). `test_operational_attributes`.
- **오해**: 서버가 돌려주는 DN 은 보낸 이스케이프 형태(`\,`) 그대로다.
  **실제**: `\2C`, `\2B` 16진 형태로 돌아온다. `test_special_characters_in_dn_and_filter`.
- 맞은 예측: DN 비교의 대소문자 무시와 저장 원형 반환, 구조적 objectClass 둘/auxiliary 만 → 65, `(uidNumber=010001)` 매치, SINGLE-VALUE 19/중복 20, createTimestamp 쓰기 19, 상속 필터 매치와 objectClass 값은 넣은 것만, `description;lang-ko` 동반 반환, RDN 값 replace 64.

## 대응 테스트
- [tests/test_01_data_model.py](../tests/test_01_data_model.py)

## 참고
- RFC 4512 (정보 모델: 엔트리/속성/objectClass/운영 속성/서브스키마): https://www.rfc-editor.org/rfc/rfc4512
- RFC 4514 (DN 문자열 표현과 이스케이프): https://www.rfc-editor.org/rfc/rfc4514
- RFC 4517 (문법과 매칭 규칙), RFC 4519 (표준 속성/objectClass): https://www.rfc-editor.org/rfc/rfc4517 , https://www.rfc-editor.org/rfc/rfc4519
- OpenLDAP 스키마 안내: https://www.openldap.org/doc/admin26/schema.html
- ldap3 스키마 객체: https://ldap3.readthedocs.io/en/latest/schema.html
