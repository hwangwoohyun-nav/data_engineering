# 02. 검색

**한 줄 요약**: 검색 요청은 **base + scope + 필터 + 속성 목록 (+ 제한/컨트롤)** 이고, 서버는 "일반 사용자에겐 500개(frontend `olcSizeLimit`)" 처럼 제한을 걸어 **결과 코드 4(sizeLimitExceeded) 와 함께 잘린 결과**를 준다. paged results 로 나눠 받아도 총량 제한은 그대로이고, 결과 순서는 보장되지 않는다.

## 핵심 개념

- **scope**: `base`(그 엔트리 하나) / `one`(LEVEL, 직계 자식만) / `sub`(SUBTREE, base 포함 전체) / `children`(base 를 뺀 서브트리; OpenLDAP 확장, ldap3 에는 상수가 없고 CLI `-s children`).
- **필터 문법**(RFC 4515): `(attr=value)` equality, `(cn=*li*)` substring(initial/any/final), `(mail=*)` presence, `(uidNumber>=10003)` ordering(해당 속성에 ORDERING 규칙이 있을 때만), `(sn~=Kym)` approx(OpenLDAP 기본 metaphone), `(uid:caseExactMatch:=alice)` extensible match(매칭 규칙 지정), `(ou:dn:=people)` DN 구성 요소 매치, `&`/`|`/`!` 로 결합. 값의 `( ) * \ NUL` 은 `\XX` 로 이스케이프(ldap3 `escape_filter_chars`; 사용자 입력을 그대로 넣으면 **LDAP 인젝션**).
- **매칭 규칙이 없는 비교는 Undefined**: `mail` 엔 ORDERING 규칙이 없어 `(mail>=a)` 는 오류가 아니라 **0건**이다. "안 나온다" 가 필터 오류일 수 있으니 스키마의 EQUALITY/ORDERING/SUBSTR 를 확인한다.
- **속성 선택**: 목록 생략/`*` 사용자 속성, `+` 운영 속성, `1.1` 속성 없이 DN 만(존재 확인·개수 세기), 이름 나열. `typesOnly=True` 면 값 없이 이름만 온다.
- **크기 제한**: frontend `olcSizeLimit 500` 은 모든 DB 의 기본값. 넘으면 **500개를 보낸 뒤** `sizeLimitExceeded(4)`. 클라이언트 `size_limit` 은 서버 한도보다 작을 때만 의미가 있고 크게 요청해도 500. **rootdn 은 제한을 받지 않는다**(관리자 계정으로 테스트하면 운영 문제를 못 본다). 사용자/그룹별 한도는 DB 의 `olcLimits: dn.exact="…" size=10`(`time=`, `size.pr=`, `size.prtotal=` 도) 로 온라인 변경.
- **paged results**(RFC 2696, 컨트롤 `1.2.840.113556.1.4.319`): 100개씩 끊어 받되 OpenLDAP 은 **총량(prtotal) 에 sizelimit 을 그대로 적용**해 6번째 페이지에서 0건 + 4 를 준다. 즉 페이지는 메모리/네트워크 분할이지 한도 우회가 아니다. ldap3 `paged_size`/`paged_cookie` 또는 `conn.extend.standard.paged_search(generator=True)`(cookie 를 대신 돌린다).
- **순서는 보장되지 않는다**: 결과는 보통 entry id(추가 순) 순서지만 계약이 아니다. 서버 정렬(Server Side Sort `1.2.840.113556.1.4.473`) 은 `sssvlv` 오버레이가 있어야 하고 없으면 critical 컨트롤은 `unavailableCriticalExtension(12)`, 비critical 은 **조용히 무시**(응답 컨트롤도 없음). 정렬은 클라이언트에서 하는 게 보통이다.
- **인덱스**: `olcDbIndex uid eq` 처럼 선언된 속성만 인덱스를 타고, 나머지는 후보가 전체 엔트리(풀스캔). 2.6 은 `-d filter` 디버그 레벨에서 `<= mdb_equality_candidates: (mail) not indexed` 를 찍는다(`stats` 만으로는 안 보인다). 앱이 쓰는 필터 속성(mail, memberUid, member…) 은 인덱스를 추가한다(08장).
- **별칭**(alias): `objectClass: alias` + `aliasedObjectName` 엔트리를 `dereference_aliases=DEREF_ALWAYS` 로 검색하면 실제 엔트리(원래 DN) 가 나온다. 거의 안 쓰지만 "검색 결과에 base 밖의 DN 이 섞여 나오는" 원인이 될 수 있다.

## 헷갈렸던 점 / 함정

- **ldap3 `search()` 의 반환값은 성공 여부가 아니다**: 엔트리가 하나라도 오면 True(sizeLimitExceeded 여도), 0건이면 success 여도 False. 성공 판단은 `conn.result["result"]`/`description` 으로 한다. conftest `search()` 도 이렇게 고쳤다.
- `-d` 와 `olcLogLevel` 은 다른 출력이다: `-d`(기동 플래그) 는 stderr(docker logs), `olcLogLevel` 은 syslog. 컨테이너엔 syslog 가 없으니 `olcLogLevel` 을 아무리 바꿔도 docker logs 엔 안 나온다. compose 는 `LDAP_DEBUG=stats,filter`.
- `olcLimits` 를 지울 때는 서버가 붙인 `{0}` 접두사가 포함된 값으로 delete 해야 한다.
- paged results 의 마지막 페이지는 "100개 + 코드 4" 가 아니라 **0개 + 코드 4** 다.

## 오해 → 실제

- **오해**: 인덱스 없는 검색 경고는 로그 레벨과 무관하게 항상 찍힌다.
  **실제**: 2.6 에서는 `filter` 디버그 레벨에서만 나온다(`-d stats` 는 아무것도 안 찍고, `-d filter` 로 띄운 일회용 컨테이너에서 확인). `test_unindexed_search_is_logged`(compose 를 `stats,filter` 로 바꿨다).
- **오해**: ldap3 `search()` 가 False 면 실패다.
  **실제**: 0건이면 False, 잘린 500건이면 True. `test_size_limit_for_users_but_not_rootdn`.
- 맞은 예측: 사용자 500/rootdn 무제한/클라이언트 한도 10, paged 총 500, 정렬 critical 12·비critical 무시, `(mail>=a)` 0건, `olcLimits` 로 bob 만 10, alias deref.

## 대응 테스트
- [tests/test_02_search.py](../tests/test_02_search.py)

## 참고
- RFC 4511 (search 연산 4.5), RFC 4515 (필터 문자열): https://www.rfc-editor.org/rfc/rfc4511 , https://www.rfc-editor.org/rfc/rfc4515
- RFC 2696 (Simple Paged Results): https://www.rfc-editor.org/rfc/rfc2696 , RFC 2891 (Server Side Sort): https://www.rfc-editor.org/rfc/rfc2891
- slapd-config limits/sizelimit: https://www.openldap.org/doc/admin26/limits.html
- ldapsearch(1): https://www.openldap.org/software/man.cgi?query=ldapsearch
- ldap3 검색/paged: https://ldap3.readthedocs.io/en/latest/searches.html , https://ldap3.readthedocs.io/en/latest/standard.html#paged-search
