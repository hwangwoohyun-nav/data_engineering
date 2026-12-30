# 08. 교차 realm 신뢰

**한 줄 요약**: 다른 realm 의 서비스에 붙으려면 내 KDC 에서 **교차 realm TGT**(`krbtgt/OTHER.LOCAL@LEARN.LOCAL`) 를 받아 상대 KDC 에 내민다. 그 프린시펄을 **두 KDC 에 같은 비밀번호(= 같은 키, 같은 kvno)** 로 만드는 것이 "신뢰" 이고, 방향마다 프린시펄이 따로다(`krbtgt/<목적지>@<출발지>`). 서비스가 어느 realm 인지는 클라이언트가 `[domain_realm]` 으로 정한다. 이 장은 두 번째 KDC(`docker compose --profile other`, `OTHER.LOCAL`, `127.0.0.1:18801`) 로 실험한다.

## 핵심 개념
- **신뢰 없음** (`test_without_trust`): `kvno host/kdc2@OTHER.LOCAL` → "Server krbtgt/OTHER.LOCAL@LEARN.LOCAL not found in Kerberos database". 클라이언트가 자기 KDC 에 교차 TGT 를 요청하는데 그 프린시펄이 없다. 반대 방향은 `krbtgt/LEARN.LOCAL@OTHER.LOCAL`.
- **단방향 신뢰** (`test_one_way_trust`): 양쪽 `kadmin.local` 에 `addprinc -pw <같은 비밀번호> -e aes256-cts:normal krbtgt/OTHER.LOCAL@LEARN.LOCAL`. 캐시에는 ① 자기 realm TGT(플래그 I) → ② 교차 TGT `krbtgt/OTHER.LOCAL@LEARN.LOCAL`(TGS 로 받아 I 없음, `FRAT`) → ③ 서비스 티켓 `host/kdc2@OTHER.LOCAL` 순으로 쌓인다. LEARN KDC 로그엔 "alice@LEARN.LOCAL for krbtgt/OTHER.LOCAL@LEARN.LOCAL", OTHER KDC 로그엔 "alice@LEARN.LOCAL for host/kdc2@OTHER.LOCAL". 서비스의 acceptor 는 `initiator_name` 을 `alice@LEARN.LOCAL` 로 본다. **권한 부여는 realm 까지 봐야 한다** (OTHER 의 alice 와 다른 사람). 반대 방향은 여전히 안 된다.
- **서비스 realm 결정** (`test_service_realm_resolution`): `svc/host@REALM` 처럼 명시하거나, 클라이언트 `[domain_realm]` 매핑(`.other.local = OTHER.LOCAL` 같은 접미사, 또는 호스트 단위) 으로 정한다. 매핑이 없는 호스트는 빈 realm(`host/kdc2@`, referral realm) 으로 두고 KDC 에 canonicalize 를 요청하는데(`KRB5_TRACE`: "Server has referral realm; starting with host/kdc2@LEARN.LOCAL … referrals on"), 이 MIT KDC 는 `kdc2` 에 referral 을 주지 않아 기본 realm 에서 찾다 "Server host/kdc2@LEARN.LOCAL not found". 해결은 **클라이언트** krb5.conf 에 `kdc2 = OTHER.LOCAL` 을 넣는 것.
- **capaths** (`test_capaths_direct_path_first`): `[capaths]` 에 엉뚱한 중간 realm(THIRD.LOCAL) 을 적어도 성공한다. MIT 클라이언트는 먼저 자기 KDC 에 목적지 교차 TGT 를 **직접** 요청하고, 그게 되면 capaths 를 쓰지 않는다(중간 realm 은 직접 경로가 없을 때의 경로). 두 realm 뿐인 환경에선 capaths 가 필요 없다.
- **신뢰 키 불일치** (`test_trust_key_mismatch`): OTHER 쪽만 `cpw` 하면 LEARN 은 교차 TGT 를 발급하지만(캐시에 남는다) OTHER 가 못 풀어 클라이언트는 "KDC returned error string: PROCESS_TGS", OTHER 로그는 "PROCESS_TGS: authtime 0,  <unknown client> for host/kdc2@OTHER.LOCAL, No matching key in entry". **비밀번호를 같게 되돌려도 안 된다**: `cpw` 로 kvno 가 1 → 3 이 되고 옛 키가 지워져, kvno 1 로 암호화된 교차 TGT 를 열 키가 없다. 양쪽을 같은 kvno/키로 다시 맞춰야 한다(테스트는 삭제 후 재생성). 신뢰 키 회전은 양쪽을 함께, `-keepold` 로.
- **양방향** (`test_two_way_trust`): `krbtgt/LEARN.LOCAL@OTHER.LOCAL` 을 양쪽에 더 만들면 OTHER 의 사용자도 LEARN 서비스에 간다. `listprincs` 에 방향별 프린시펄이 각각 보인다.

## 실습 순서
```bash
cd kerberos && docker compose --profile other up -d --wait kdc2
export KRB5_CONFIG=$PWD/config/krb5.conf KRB5CCNAME=FILE:/tmp/cc
for c in learn-kdc "learn-kdc2 -r OTHER.LOCAL"; do docker exec $c kadmin.local -q "addprinc -pw trust-pw -e aes256-cts:normal krbtgt/OTHER.LOCAL@LEARN.LOCAL"; done
kinit alice && kvno host/kdc2@OTHER.LOCAL && klist -f     # krbtgt/OTHER.LOCAL@LEARN.LOCAL 이 캐시에
docker logs learn-kdc2 --since 1m 2>&1 | grep "alice@LEARN.LOCAL for host/kdc2"
uv run pytest tests/test_08_cross_realm.py -v
```

## 헷갈렸던 점 / 함정
- 컨테이너 entrypoint 의 `kadmin.local`/`krb5kdc`/`kadmind` 에 `-r $REALM` 이 없어 kdc2 가 "Can not fetch master key" 로 죽었다. krb5.conf 의 `default_realm` 이 LEARN.LOCAL 이라 OTHER.LOCAL DB 를 만들고도 LEARN 으로 붙으려 했다. 이미지를 다시 빌드하고 `kerberos_kdc2-data` 볼륨을 지운 뒤 다시 띄웠다.
- `getprinc` 출력에서 `"Key: vno 1" in out` 은 `MKey: vno 1` 에도 걸린다. `conftest.getprinc(...)["keys"]` 를 쓴다.
- 신뢰 프린시펄을 `-e` 없이 `cpw` 하면 기본 `supported_enctypes` 대로 키가 두 개(aes256/aes128) 생긴다. 양쪽 키 집합이 달라도 kvno 와 첫 키가 맞으면 된다.
- 단방향 신뢰의 "방향" 은 사용자의 realm → 서비스의 realm 이다. `krbtgt/B@A` 는 "A 의 사용자가 B 로 간다".

## 오해 → 실제 (테스트로 확인)
- **오해**: KDC 의 `[domain_realm]` 에 `kdc2 = OTHER.LOCAL` 이 있으니 realm 없는 `host/kdc2` 요청에 referral 을 준다.
  **실제**: referral 없이 "Server host/kdc2@LEARN.LOCAL not found". 클라이언트 설정으로 풀어야 했다. (`test_service_realm_resolution`)
- **오해**: `[capaths]` 에 적은 중간 realm 을 반드시 거친다.
  **실제**: 직접 경로가 있으면 그걸 먼저 쓴다. (`test_capaths_direct_path_first`)
- **오해**: 신뢰 비밀번호를 양쪽 다 같게 하면(순서 무관) 다시 된다.
  **실제**: kvno 까지 같아야 한다. 한쪽만 cpw 한 뒤엔 재생성 또는 keepold 가 필요했다. (`test_trust_key_mismatch`)

## 대응 테스트
- [tests/test_08_cross_realm.py](../tests/test_08_cross_realm.py)

## 참고
- 교차 realm 설정(공유 krbtgt 키, capaths): https://web.mit.edu/kerberos/krb5-latest/doc/admin/realm_config.html#cross-realm-authentication
- `[capaths]`/`[domain_realm]`: https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/krb5_conf.html#capaths
- RFC 4120 §1.2 (realm 간 인증, transited): https://www.rfc-editor.org/rfc/rfc4120#section-1.2
- KDC referral(RFC 6806): https://www.rfc-editor.org/rfc/rfc6806
