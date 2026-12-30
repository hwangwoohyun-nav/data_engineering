# 05. 접근 제어 (ACL)

**한 줄 요약**: `olcAccess: to <무엇> by <누가> <레벨> [control]` 목록을 **위에서부터 첫 번째로 매치되는 `to` 절**이 결정하고, 그 안에서 **첫 번째로 매치되는 `by` 절**의 레벨이 결과다(아무 `by` 도 안 맞으면 none). rootdn 은 ACL 을 아예 안 거친다. 기본값 `to * by self write by * read` 는 "누구나 다 읽고 사용자는 자기 엔트리를 통째로 고친다" 라 그대로 두면 안 된다.

## 핵심 개념

- **what(`to`)**: `*`, `dn.base|one|subtree|children|regex="…"`, `attrs=a,b`(`attrs=entry`/`children` 의사 속성: 엔트리 자체·자식 추가/삭제 권한), `filter=(…)`, `val=`. 범위가 좁은 규칙을 **앞에** 둔다(뒤에 두면 `to *` 가 먼저 먹어 효과가 없다).
- **who(`by`)**: `*`(모두) / `anonymous` / `users`(인증된 모두) / `self`(그 엔트리 자신) / `dn.exact|subtree|regex=` / `group.exact="cn=…"`(groupOfNames 의 member; `group/<oc>/<attr>` 로 다른 그룹 타입) / `set=` / `peername.ip=` / `ssf=`. 순서대로 평가해 첫 매치가 적용된다.
- **레벨**(누적: 오른쪽이 왼쪽을 포함) `none < disclose < auth < compare < search < read < write(= add + delete 포함) < manage`. 2.5+ 는 `add`/`delete` 를 따로 줄 수 있다("추가만 되고 삭제는 안 됨"). `auth` 는 bind 에만 쓰인다(compare 엔 모자라다). 필터에 쓰려면 그 속성에 `search` 가 있어야 한다(없으면 매치 자체가 안 된다).
- **`none` 과 `disclose`**: `none` 이면 **존재도 숨긴다**(base 검색 32, 숨겨진 서브트리 안을 base 로 검색해도 32, 바깥에서 서브트리 검색하면 빈 결과). `disclose` 는 "있지만 못 본다"(50). 오류 코드로 디렉터리 구조를 캐내지 못하게 하려면 none.
- **entry 의사 속성**: 속성 read 를 줘도 `entry` 에 read 가 없으면 엔트리 자체가 안 보인다(32). `to attrs=uid,… by * read` 처럼 속성만 열 때는 `attrs=entry,uid,…`. add/delete 는 부모의 `children` + 대상의 `entry` 에 write(or add/delete).
- **control**: 기본 `stop`(매치되면 끝). `break` 는 매치돼도 **다음 `to` 절로 계속** 가서 나중 절이 결과를 바꿀 수 있다(예: `by dn.exact=dave none break` 뒤의 `by users read` 가 dave 에게 read 를 준다). `continue` 는 같은 절의 다음 `by` 로.
- **rootdn 은 ACL 밖**: `cn=admin,dc=…` 은 userPassword 도 읽고 뭐든 쓴다. 그래서 앱 서비스 계정에 rootdn 을 주면 안 되고, 관리자 테스트로는 ACL 문제를 못 본다.
- **기본 ACL 의 함정**: `to * by self write` 는 사용자가 **자기 `uidNumber`/`gidNumber`/`objectClass`** 까지 바꾸게 한다(Linux 연동이면 root 가 될 수 있다). 안전한 뼈대:
  ```
  to attrs=userPassword by self write by anonymous auth by * none
  to attrs=entry,uid,uidNumber,gidNumber,homeDirectory,loginShell,objectClass by * read   # self write 에서 뺀다
  to * by self write by users read                                                      # 익명 read 제거
  ```
  거기에 "그룹 위임" `to dn.subtree="ou=…" attrs=description by group.exact="cn=data-eng,…" write by users read by * none` 처럼 범위 좁은 규칙을 앞에 끼운다.
- **온라인 변경**: `olcAccess` 는 `cn=config` 의 `olcDatabase={1}mdb` 속성이라 `modify` 로 바꾸면 즉시 적용된다(서버가 `{n}` 번호를 붙인다; 특정 위치에 끼우려면 `{n}` 을 지정해 add, 전체 교체는 replace). 테스트는 모듈 끝에 원본을 replace 로 되돌린다.
- **슬랩 디버깅**: `slapacl -F /etc/ldap/slapd.d -b <대상 DN> -D <bind DN> attr/level …` 이 slapd 가 떠 있어도(LMDB 읽기) 평가 결과를 **stderr** 로 찍는다(`read access to mail: ALLOWED`). 규칙을 바꾸기 전에 누가 무엇을 잃는지 확인하는 도구.

## 헷갈렸던 점 / 함정

- 서브트리 검색 결과가 비어 있는 것과 32 가 나는 것의 차이는 "검색 base 를 볼 수 있는가" 다.
- `slapacl` 출력은 stdout 이 아니라 stderr.
- `group.exact` 는 그룹 멤버십을 **매 연산마다** 읽는다(캐시 없음). 큰 그룹 + 많은 요청이면 비용.

## 오해 → 실제

- **오해**: 속성 read 만 주면 익명이 그 속성을 볼 수 있다.
  **실제**: `entry` 에 read 가 없으면 32. `attrs=entry,uid,…`. `test_safer_default_acl_protects_posix_attributes`.
- **오해**: `by * none` 인 서브트리를 서브트리 검색하면 빈 결과다.
  **실제**: base 가 그 안이면 32, 바깥 base 면 빈 결과. `test_none_hides_existence_disclose_reveals_it`.
- 맞은 예측: 기본 ACL 의 self write 로 uidNumber 변경 가능, 첫 매치(뒤에 둔 규칙 무효), none 32/disclose 50, add 레벨, break, slapacl.

## 대응 테스트
- [tests/test_05_acl.py](../tests/test_05_acl.py)

## 참고
- Access Control (Administrator's Guide): https://www.openldap.org/doc/admin26/access-control.html
- slapd.access(5): https://www.openldap.org/software/man.cgi?query=slapd.access
- slapacl(8): https://www.openldap.org/software/man.cgi?query=slapacl
