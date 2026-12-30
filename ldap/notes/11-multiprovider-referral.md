# 11. 멀티 프로바이더 복제와 referral

**한 줄 요약**: 두 서버가 서로를 consumer 로 두고(`olcSyncrepl` 양방향) `olcMultiProvider: TRUE` 를 켜면 **양쪽 모두 쓸 수 있는** 멀티 프로바이더(옛 이름 mirror mode/MMR) 가 된다. 충돌은 **entryCSN 이 더 큰(나중) 쪽이 양쪽에서 이기는** 단순 규칙으로 수렴하고 같은 DN 을 양쪽에서 각각 만들면 나중 엔트리만 남는다. 분산의 다른 축인 referral 은 `ref` 속성(objectClass `referral`) 엔트리와 `olcReferral`(모르는 suffix) 로 "다른 서버로 가라" 고 알려 줄 뿐 서버가 대신 가 주지는 않는다(그건 chain 오버레이).

## 핵심 개념

- **설정**: 각 서버는 유일한 `olcServerID`(1/2; CSN 의 `#001#`/`#002#` 자리에 박힌다) 와 `syncprov` 를 갖고, DB 에 `olcSyncrepl: rid=… provider=ldap://<상대>:389 … type=refreshAndPersist` 와 `olcMultiProvider: TRUE`(2.4 의 `olcMirrorMode`) 를 둔다. MultiProvider 가 없으면 10장처럼 그림자 DB 가 되어 쓰기가 거부된다. 둘을 한 modify 로 넣으면 중간에 쓰기 거부 구간이 없다. 되돌릴 때는 `olcMultiProvider` 와 `olcSyncrepl` 을 함께 지운다.
- **양방향**: 어느 쪽에 add/modify/delete 해도 수십 ms 안에 상대에 반영되고 두 서버의 `contextCSN` 은 serverID 별 값 두 개(`#001`, `#002`) 가 모두 같아진다. 복제 계정은 양쪽 모두에 있어야 한다(여기선 seed 가 복제되어 있다).
- **충돌 해결**: 분단(여기선 양쪽 복제를 잠시 끈다) 중에 같은 속성을 다르게 바꾸면 재연결 뒤 **entryCSN 이 큰 변경이 양쪽에서 이긴다**(syncrepl 은 받은 엔트리의 entryCSN 이 로컬보다 오래되면 버린다). 속성 단위 병합이 아니라 **엔트리 단위** 다(두 쪽이 서로 다른 속성을 고쳐도 나중 엔트리가 통째로 이긴다; 그래서 `delta-syncrepl`/accesslog 가 속성 단위로 더 정확하다). 시계가 어긋난 서버는 "항상 지거나 항상 이기는" 노드가 되므로 NTP 필수.
- **같은 DN 을 양쪽에서 add**: entryUUID 가 다른 두 엔트리가 되는데, 수렴 뒤엔 **나중 CSN 쪽 엔트리 하나만**(그 UUID, 그 속성) 남고 먼저 만든 쪽은 사라진다. 조용히 사라지므로 로그(`syncrepl_entry … be_delete`) 외엔 흔적이 없다.
- **referral 엔트리**: `objectClass: referral + extensibleObject`, `ref: ldap://ldap2:389/ou=people,…`. 하위 검색은 그 자리에서 `searchResultReference`(ldap3 `conn.response` 의 `type == "searchResRef"`, URL 에 `??sub` 처럼 범위가 붙는다) 를 돌려주고, 그 엔트리를 base 로 검색/수정하면 `10 referral` + `…??base`. 엔트리 자체를 다루려면 `manageDSAit` 컨트롤(`2.16.840.1.113730.3.4.2`). 클라이언트가 따라가는 건 선택이다(ldap3 는 기본 `auto_referrals=True` 라 따라가려다 compose 호스트명을 못 풀어 "invalid server address" 로 죽으니 끈다).
- **기본 referral**: `cn=config` 의 `olcReferral: ldap://ldap:389` 를 두면 내가 갖지 않은 suffix(`dc=example,dc=com`) 검색이 32 대신 10 + `ldap://ldap:389/dc=example,dc=com??sub` 가 된다.

## 헷갈렸던 점 / 함정

- 10장이 남긴 consumer 의 로컬 변경(CSN `#002`) 은 멀티 프로바이더를 켜는 순간 **main 쪽으로 밀려 들어간다**(나중 CSN 이므로). 픽스처가 먼저 지운다. 복제본을 provider 로 승격할 땐 이런 잔여 변경을 먼저 살핀다.
- 모든 노드에 `unique`/`ppolicy` 같은 오버레이가 있으면 복제로 들어오는 변경엔 적용되지 않으므로(syncrepl 은 내부 신원) 노드마다 검사 결과가 달라질 수 있다.

## 오해 → 실제

- 전부 예측대로였다(양방향 쓰기, 나중 CSN 승리, 같은 DN add 는 나중 쪽 UUID 만 생존, searchResRef `??sub`, olcReferral 10).

## 대응 테스트
- [tests/test_11_multiprovider_referral.py](../tests/test_11_multiprovider_referral.py) (`--profile repl`)

## 참고
- Replication: N-Way Multi-Provider / delta-syncrepl: https://www.openldap.org/doc/admin26/replication.html
- Constructing a Distributed Directory Service (referrals, chaining): https://www.openldap.org/doc/admin26/referrals.html
- slapd-config(5) olcMultiProvider/olcReferral/olcServerID: https://www.openldap.org/software/man.cgi?query=slapd-config
- RFC 4511 §4.5.3 SearchResultReference, RFC 3296 (ref / ManageDsaIT): https://www.rfc-editor.org/rfc/rfc3296
