# 10. syncrepl 복제

**한 줄 요약**: OpenLDAP 복제는 **consumer 가 provider 를 검색(pull)** 하는 syncrepl 이다. provider 에 `syncprov` 오버레이를 올리고 consumer 의 DB 에 `olcSyncrepl` 한 줄을 넣으면 전체 트리가 entryUUID/entryCSN 그대로 복사되고, `refreshOnly` 는 interval 마다 폴링, `refreshAndPersist` 는 연결을 유지해 즉시 반영한다. consumer 는 "그림자(shadow)" DB 라 **rootdn 조차** 쓸 수 없고(53 또는 `olcUpdateRef` 로 referral 10), 죽었다 살아나면 contextCSN 기준으로 따라잡는다. `searchbase/filter/attrs` 로 부분 복제도 된다.

## 핵심 개념

- **provider**: `olcOverlay=syncprov`(`olcSpCheckpoint: 100 10` = 100 연산 또는 10분마다 contextCSN 기록, `olcSpSessionLog: 100` = 최근 삭제를 기억해 present 단계 없이 증분 가능). 복제 계정 `cn=replicator,ou=services` 는 `userPassword` 를 포함해 **모든 속성을 read** 할 수 있어야 한다(ACL `by dn.exact=… read`). 안 주면 비밀번호 없는 복제본이 생긴다.
- **consumer**: `olcDatabase={1}mdb` 에 `olcSyncrepl: rid=001 provider=ldap://ldap:389 bindmethod=simple binddn="…" credentials=… searchbase="dc=learn,dc=local" type=refreshOnly interval=00:00:00:03 retry="3 +" timeout=5`. 온라인으로 add/replace/delete 할 수 있고 바로 동작한다. `rid` 는 서버 안에서 유일한 3자리.
- **복사되는 것**: 엔트리 전부 + 운영 속성(`entryUUID`, `entryCSN`, `createTimestamp`…). 끝나면 suffix 의 `contextCSN` 이 provider 값과 같아진다(복제 지연 = 두 값의 차이; 모니터링 포인트).
- **refreshOnly vs refreshAndPersist**: 전자는 interval(최소 `dd:hh:mm:ss`) 마다 재검색(기본 1일!), 후자는 Sync 컨트롤로 연결을 유지해 add/modify/modrdn/delete 가 수십 ms 안에 전파된다. 운영은 거의 항상 refreshAndPersist.
- **그림자 DB**: syncrepl 이 붙은 DB 는 shadow 다. **rootdn 포함 모든 외부 쓰기**가 `53 "shadow context; no update referral"` 로 거부되고, `olcUpdateRef: ldap://ldap:389` 를 두면 `10 referral` + `ldap://ldap:389/<dn>` 를 돌려준다(클라이언트가 따라가도록; ldap3 는 기본 `auto_referrals=True` 라 compose 호스트명으로 재접속하다 "invalid server address" 로 죽으므로 테스트는 끈다). `olcUpdateRef` 는 `olcSyncrepl` 뒤에 와야 한다(80 "must appear after syncrepl or updatedn").
- **분기(divergence)**: 복제를 잠시 끄고 consumer 에 쓰면 그 값은 provider 가 그 엔트리를 다시 바꿀 때까지 남는다(엔트리 단위로 provider 가 덮어쓴다; 역방향은 없다). consumer 가 로컬 쓰기를 한 흔적은 자기 serverID 의 contextCSN 값(`…#002#…`) 으로 남는다.
- **따라잡기**: consumer 를 내려 둔 사이의 add/modify/delete 는 올라오면 syncprov 세션 로그(또는 present 단계) 로 모두 반영된다. 사라진 엔트리도 지워진다.
- **부분 복제**: `searchbase="ou=people,…" filter="(objectClass=inetOrgPerson)" attrs="uid,cn,sn,mail,objectClass"` 로 사람만, 비밀번호 없이 복제. 상위 엔트리(dc=learn, ou=people) 는 `objectClass: glue` 로 만들어지는데 **일반 검색엔 빈 결과로 숨고** `manageDSAit` 컨트롤(`2.16.840.1.113730.3.4.2`) 이나 slapcat 으로만 보인다. attrs 에 없는 MUST 속성(uidNumber) 이 빠져도 스키마 검사 없이 들어간다.

## 헷갈렸던 점 / 함정

- consumer 와 provider 의 **CA 가 서로 다르면**(이 환경은 컨테이너마다 자체 CA) `starttls=critical` 복제가 안 된다. 학습 환경은 평문 `ldap://ldap:389`(compose 내부망). 운영은 같은 CA + `tls_cacert=`.
- cn=config 는 없는 속성에 빈 `REPLACE` 를 주면 16 noSuchAttribute 다(일반 DB 는 no-op).
- consumer 에 `memberof`/`unique`/`ppolicy` 같은 오버레이가 provider 와 똑같이 있으면 복제된 값이 그대로 들어와(memberOf 도 속성으로 복제) 문제없지만, consumer 쪽에서 재계산하는 오버레이는 두지 않는 게 원칙이다.

## 오해 → 실제

- **오해**: consumer 의 rootdn 은 로컬에 쓸 수 있어 조용히 분기한다.
  **실제**: rootdn 도 53/referral 로 거부된다. 분기는 복제 설정을 뺀 동안에만 생긴다. `test_refreshonly_polls_on_interval_and_shadow_rejects_writes`.
- **오해**: 부분 복제의 glue 상위 엔트리는 `objectClass: glue` 로 검색된다.
  **실제**: glue 로 만들어지긴 하지만 일반 검색엔 안 나온다(manageDSAit/slapcat). `test_fractional_replica_with_filter_and_attrs`.
- 맞은 예측: UUID/CSN 보존·contextCSN 일치, refreshOnly 폴링과 53/referral, refreshAndPersist 즉시 전파, 다운타임 따라잡기, attrs 밖 속성 없음.

## 대응 테스트
- [tests/test_10_syncrepl.py](../tests/test_10_syncrepl.py) (`docker compose --profile repl up -d` 필요)

## 참고
- Replication (Administrator's Guide): https://www.openldap.org/doc/admin26/replication.html
- slapd-config(5) olcSyncrepl: https://www.openldap.org/software/man.cgi?query=slapd-config
- slapo-syncprov(5): https://www.openldap.org/software/man.cgi?query=slapo-syncprov
- RFC 4533 (LDAP Content Synchronization): https://www.rfc-editor.org/rfc/rfc4533
