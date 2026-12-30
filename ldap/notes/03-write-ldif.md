# 03. 쓰기 연산과 LDIF

**한 줄 요약**: 쓰기는 add / modify(속성 **값 단위** add·delete·replace·increment) / delete(리프만) / modrdn(rename·move, 서브트리 포함) 네 가지뿐이고, **한 연산은 원자적**이지만 연산 사이의 원자성은 Assertion 컨트롤이나 LDAP 트랜잭션(RFC 5805) 으로 따로 만든다. LDIF 는 이 연산들의 텍스트 표현이며 `ldapmodify` 는 기본적으로 첫 오류에서 멈춘다.

## 핵심 개념

- **add**: 있는 DN 은 `entryAlreadyExists(68)`, 부모가 없으면 `noSuchObject(32)` + `matchedDN`(존재하는 가장 가까운 조상, `result["dn"]`), objectClass 가 없으면 65 "no objectClass attribute"(ldap3 는 `LDAPObjectClassError` 로 먼저 막는다).
- **delete 는 리프만**: 자식이 있으면 `notAllowedOnNonLeaf(66)`. 서브트리 삭제 연산은 없다(클라이언트가 깊은 것부터 지운다; AD 의 tree delete 컨트롤은 OpenLDAP 에 없다). 없는 엔트리는 32.
- **modify 는 값 단위**: `add`(값 추가, 있으면 20), `delete`(값 지정 삭제, 없으면 `noSuchAttribute(16)`; 값 없이 쓰면 속성 통째 삭제, 없으면 16), `replace`(전체 교체; 빈 목록이면 삭제이고 **없어도 성공** — 멱등하게 지우려면 replace), `increment`(RFC 4525, 정수 속성만, `supportedFeatures 1.3.6.1.1.14`; 비정수면 19). 한 modify 에 같은 속성의 변경을 여러 개 넣으면 순서대로 적용된다.
- **한 modify 는 원자적**: 변경 목록 중 하나가 스키마 위반(65)/없는 값(16) 이면 **전체가 거부**되고 앞의 변경도 적용되지 않는다. 하지만 modify 두 번은 각각 독립이다.
- **modrdn**(`modify_dn`): `newrdn` + `deleteoldrdn`(0 이면 옛 RDN 값이 속성에 남는다) + `newSuperior`(이동). mdb 는 **자식이 있는 엔트리도 rename/move** 하며(서브트리 전체 DN 이 바뀜) `entryUUID` 는 유지된다. 없는 newSuperior 는 32.
- **낙관적 동시성 — Assertion 컨트롤**(RFC 4528, `1.3.6.1.1.12`, 값은 BER 인코딩한 필터): "`(description=v1)` 일 때만 modify" 처럼 쓰고, 안 맞으면 `assertionFailed(122)` 로 거부. ldap3 엔 헬퍼가 없어 `parse_filter`→`compile_filter`→`build_control` 로 직접 만든다. delete 에도 쓸 수 있다.
- **LDAP 트랜잭션**(RFC 5805, 확장 연산 start `1.3.6.1.1.21.1`/end `.21.3`, 연산마다 Transaction Specification 컨트롤 `.21.2`): start 의 응답 식별자는 OpenLDAP 에서 **빈 문자열**(연결당 트랜잭션 하나). 안의 modify 는 success 를 돌려주지만 **end 전까지 보이지 않고**, end 의 `commit FALSE` 면 전부 취소된다. 하나의 연결 안에서만 유효하다.
- **LDIF**(RFC 2849): `dn:` 로 시작하는 레코드를 빈 줄로 구분, `changetype: add|modify|delete|modrdn`, modify 안은 `replace:/add:/delete:` 블록을 `-` 로 구분, 비ASCII·앞뒤 공백 값은 `attr:: base64`, 긴 줄은 다음 줄 **앞에 공백 하나**로 이어 쓴다(folding). changetype 이 없는 LDIF 는 `ldapadd`(= `ldapmodify -a`).
- **ldapmodify 는 첫 오류에서 멈춘다**: 앞 레코드는 이미 적용된 채 종료 코드가 그 오류 코드(예 32) 다. `-c` 로 계속 진행(오류 레코드만 건너뜀). 대량 변경은 "멈춘 지점부터 재실행" 이 가능하도록 멱등(replace) 하게 쓴다.
- ldap3 `raise_exceptions=True` 면 결과 코드가 `LDAPEntryAlreadyExistsResult`/`LDAPNoSuchObjectResult` 같은 예외로 온다(0건 검색은 예외가 아니다). `response_to_ldif()` 로 검색 결과를 LDIF(`version: 1`, base64) 로 내보낸다.

## 헷갈렸던 점 / 함정

- **2.6.10 에서 관찰한 rename 실패**: 새 부모 ou 보다 **먼저 만들어진**(entry id 가 작은) 엔트리를 `newSuperior` 로 그 ou 에 옮긴 뒤 **부모 ou 를 rename** 하면 `other(80)` "DN index add failed" 가 나고 데이터는 그대로다. 부모가 먼저 만들어졌으면 성공하고, 옮긴 자식을 한 번 rename 한 뒤에도 성공한다. (ITS#10088 의 "DN index add failed" 는 511 바이트 키 한도 이야기라 다른 경우.) 같은 ou 를 다른 이름으로 다시 만드는 식으로 우회한다.
- 트랜잭션 start 응답의 `responseValue` 가 `b""` 라 "값이 없다" 고 오해하기 쉽다. 그대로 컨트롤 값으로 쓴다(`encode_control_value=False`).
- `MODIFY_DELETE` 로 "없으면 말고" 를 하려면 안 된다(16). 멱등 삭제는 `MODIFY_REPLACE, []`.

## 오해 → 실제

- **오해**: mdb 는 자식이 있는 엔트리의 modrdn 을 `notAllowedOnNonLeaf(66)` 로 거부한다.
  **실제**: 서브트리 rename 을 지원한다(`test_subtree_rename_is_supported_by_mdb`). 다만 위 함정의 조건에서는 80 이 난다(`test_quirk_rename_parent_after_moving_in_an_older_child`).
- **오해**: 트랜잭션 식별자는 비어 있지 않은 바이트열이다.
  **실제**: OpenLDAP 은 `b""` 를 돌려주고 그 값으로 abort/commit 이 모두 동작한다. `test_ldap_transaction_abort_discards_all`.
- 맞은 예측: modify 원자성, delete 는 리프만(66), 68/32(matchedDN)/16, replace 빈 목록 성공, increment, Assertion 122, 트랜잭션 abort 로 둘 다 취소, ldapmodify 첫 오류 중단과 `-c`.

## 대응 테스트
- [tests/test_03_write_ldif.py](../tests/test_03_write_ldif.py)

## 참고
- RFC 4511 (add/modify/delete/modifyDN 4.6~4.9): https://www.rfc-editor.org/rfc/rfc4511
- RFC 2849 (LDIF), RFC 4525 (increment), RFC 4528 (Assertion), RFC 5805 (Transactions): https://www.rfc-editor.org/rfc/rfc2849 , https://www.rfc-editor.org/rfc/rfc4525 , https://www.rfc-editor.org/rfc/rfc4528 , https://www.rfc-editor.org/rfc/rfc5805
- ldapmodify(1): https://www.openldap.org/software/man.cgi?query=ldapmodify
- ldap3 modify/modify_dn: https://ldap3.readthedocs.io/en/latest/modify.html , https://ldap3.readthedocs.io/en/latest/modifydn.html
- ITS#10088 (DN index add failed, 긴 DN): https://lists.openldap.org/hyperkitty/list/openldap-bugs@openldap.org/thread/UQHS3VTCS43RC5YQZWGTLUEYJJWKVWCB
