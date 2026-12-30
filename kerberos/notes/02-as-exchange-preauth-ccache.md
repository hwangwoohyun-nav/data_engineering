# 02. AS 교환, 사전 인증, 자격 증명 캐시

**한 줄 요약**: AS 교환은 "클라이언트가 자기 장기 키를 안다" 는 걸 KDC 에 증명하는 단계다. 사전 인증(preauth) 이 없으면 누구나 사용자 키로 암호화된 AS-REP 를 받아 **오프라인 공격** 할 수 있고, 암호화 타임스탬프 → FAST(armor) → SPAKE 순으로 그 공격면이 줄어든다. 받은 TGT 는 수명/갱신/시작 시각이 붙은 채 ccache(FILE/DIR/MEMORY) 에 들어가고, 시계 skew 는 AS 에선 자동 보정되지만 TGS/AP 에선 그대로 실패한다.

## 핵심 개념
- **preauth 없는 AS** (`test_without_preauth_as_is_one_roundtrip_and_reply_is_offline_attackable`): `-requires_preauth` 프린시펄은 **왕복 한 번** 에 AS-REP 를 받는다 (`Sending initial UDP request` 1회, 플래그에 `A` 없음). 비밀번호가 틀려도 KDC 는 응답을 주고 클라이언트의 **복호화 단계에서** 실패하므로 KDC 로그엔 ISSUE 만 남고 PREAUTH_FAILED 가 없다 = 공격자가 AS-REP 를 모아 사전 공격(AS-REP roasting) 할 수 있다. 그래서 `default_principal_flags = +preauth`.
- **암호화 타임스탬프 → FAST → SPAKE**:
  - 타임스탬프(PA-ENC-TIMESTAMP, pa_type 2, 00장): 2 왕복. 암호문이 네트워크에 노출되므로 도청자는 여전히 오프라인 공격이 가능하다.
  - **FAST**(RFC 6113, `test_fast_armor_wraps_preauth`): 이미 가진 TGT(`kinit -T armor_ccache`, 또는 호스트 keytab) 로 **armor 키** 를 만들어 preauth 를 그 안에 싸서 보낸다. 안쪽 preauth 는 타임스탬프가 아니라 **PA-ENCRYPTED-CHALLENGE(138)**: armor 키와 사용자 키를 합친 키로 암호화하므로 암호문만으로는 사전 공격이 안 된다. 트레이스 `Using FAST due to armor ccache negotiation result` / `FAST armor key` / `FAST reply key`. pykrb5 는 `get_init_creds_opt_set_fast_ccache_name` + `set_fast_flags(1 = REQUIRED)`.
  - **SPAKE**(RFC 9654 계열 PAKE, `test_spake_preauth_when_kdc_offers_it`): KDC `krb5.conf` 에 `spake_preauth_groups = edwards25519` 를 주면 KDC 가 `PA-SPAKE(151)` 를 제안하고 클라이언트(1.19 도 지원) 는 그걸 고른다. **3 왕복**(인증 없는 요청 → SPAKE support → SPAKE response). 비밀번호에서 나온 키가 암호문으로 노출되지 않아 도청자도 오프라인 공격을 못 한다. KDC 로그는 중간 단계를 `PREAUTH_FAILED … More preauthentication data is required` 로 적는데 실패가 아니다.
  - 캐시엔 `fast_avail`(KDC 가 FAST 지원) 과 `pa_type` 이 설정 항목(`X-CACHECONF`) 으로 남아 다음 kinit 이 참고한다 (`klist -C`, `krb5.cc_get_config`).
- **`kinit -S 서비스`** (`test_kinit_S_gets_service_ticket_directly_from_as`): TGT 대신 서비스 티켓을 AS 교환으로 바로 받는다 (kadmin 이 `kadmin/admin` 을 받는 방식). 캐시에 krbtgt 가 없다.
- **수명과 갱신** (`test_lifetime_renew_and_kdc_caps`): 요청(`-l`, `-r`) 은 KDC `max_life`(10h)/`max_renewable_life`(7d) 와 프린시펄 `maxlife` 로 **잘린다** (20h → 10h, 30d → 7d). `kinit -R`/`get_renewed_creds` 는 비밀번호 없이 TGT 로 새 TGT 를 받고(새 starttime, 같은 renew_till) 플래그 `R`. `-r` 없이 받은 티켓은 renew_till 이 없어 `kinit -R` 이 `KDC can't fulfill requested option`(KRB5KDC_ERR_BADOPTION). 프린시펄이 `-allow_renewable` 이면 `-r` 을 줘도 **조용히** 갱신 불가 티켓(renew_till 0) 을 준다.
- **만료** (`test_expired_ticket_is_rejected_for_tgs`): `-l 1s` 뒤 `kvno` 는 캐시의 TGT 만료를 보고 KDC 에 가지도 않고 `Ticket expired`.
- **postdated** (`test_postdated_ticket_is_invalid_until_validated`): `kinit -s 1h` 는 시작 시각이 미래인 티켓을 플래그 `d`(postdated)+`i`(invalid) 로 준다. 시작 전엔 `Ticket not yet valid` 이고 시작 뒤 `kinit -v`(validate) 로 KDC 에서 유효화해야 쓴다.
- **ccache 타입** (`test_ccache_types_file_memory_dir`): `FILE:`(파일 0600), `MEMORY:`(프로세스 안에서만, 다른 프로세스엔 "No credentials cache found"), `DIR:`(디렉터리 하나에 프린시펄별 `tkt*` 파일 + `primary` 파일; `klist -A`, `kswitch -p`, `cc_cache_match`, `cc_support_switch`). anaconda 빌드엔 `KEYRING:`(리눅스 커널 키링) 이 없다 ("Unknown credential cache type") — 호스트 `/etc/krb5.conf` 의 기본값을 그대로 못 쓰는 이유.
- **시계 skew** (`test_clock_skew_as_is_corrected_but_tgs_is_not`, 컨테이너 안 `faketime`): 클라이언트 시계를 +10분 틀어도 **AS 는 성공** 한다. 첫 응답(KRB-ERROR) 에 KDC 시각이 실려 와서 libkrb5 가 오프셋을 배우고 타임스탬프를 KDC 시각으로 만든다 (트레이스의 `Encrypted timestamp (for <KDC 시각>)` 이 트레이스 시각보다 600초 작다). 그 오프셋은 **FILE 캐시 헤더에 저장** 되어 같은 가짜 시계 프로세스의 TGS 는 성공하지만, 정상 시계 프로세스가 그 캐시를 쓰면 거꾸로 -10분이 되어 `Clock skew too great`(KDC 로그 `PROCESS_TGS … Clock skew too great`). TGS-REQ/AP-REQ 의 authenticator 는 `clockskew`(기본 300초) 안이어야 한다 (+4분은 통과). 즉 "kinit 은 되는데 서비스 접속만 안 되면 시계부터 본다".

## 실습 순서
```bash
cd kerberos && export KRB5_CONFIG=$PWD/config/krb5.conf
KRB5CCNAME=FILE:/tmp/armor kinit alice
KRB5CCNAME=FILE:/tmp/cc KRB5_TRACE=/dev/stderr kinit -T FILE:/tmp/armor bob 2>&1 | grep -i fast   # FAST
KRB5CCNAME=FILE:/tmp/cc klist -C                              # fast_avail / pa_type 설정 항목
kinit -l 1h -r 2d alice; klist -f; kinit -R; klist -f         # 수명/갱신
kinit -s 1h alice; klist -f; kvno host/kdc                    # postdated: Ticket not yet valid
KRB5CCNAME=DIR:/tmp/dircc kinit alice; KRB5CCNAME=DIR:/tmp/dircc kinit bob; KRB5CCNAME=DIR:/tmp/dircc klist -A; kswitch -p alice
docker exec learn-kdc sh -c "printf '[libdefaults]\n spake_preauth_groups = edwards25519\n' > /etc/krb5.conf.d/spake.conf"; docker restart learn-kdc
KRB5_TRACE=/dev/stderr kinit alice 2>&1 | grep -i spake       # SPAKE 3 왕복
docker exec learn-kdc sh -c "echo learn-user-pw0 | KRB5CCNAME=FILE:/tmp/c faketime -f '+10m' kinit alice && KRB5CCNAME=FILE:/tmp/c kvno host/kdc"  # 시계 skew
uv run pytest tests/test_02_as_exchange_preauth_ccache.py -v
```

## 헷갈렸던 점 / 함정
- `klist` 는 설정 항목(X-CACHECONF) 을 숨긴다. `klist -C` 로 보고, 출력은 `config: fast_avail(krbtgt/…) = yes` 꼴이다.
- `klist` 의 날짜 형식은 로케일을 따른다 (`LANG=C` 면 `12/30/26 10:42:42`). 파싱할 땐 로케일을 고정한다.
- pykrb5 `cc_store_cred` 로 만든 캐시엔 `fast_avail` 항목이 없어 그 캐시를 armor 로 쓰면 "negotiation result" 대신 "Upgrading to FAST due to presence of PA_FX_FAST in reply" 경로로 간다 (결과는 같다). CLI kinit 이 만든 캐시엔 있다.
- TGS 교환을 강제하려면 **캐시에 없는 서비스** 여야 한다. 같은 서비스로 두 번 `kvno` 하면 두 번째는 캐시에서 꺼내고 KDC 에 안 간다 (03장).
- 컨테이너 안 `faketime` 은 `-f '+10m'` 형식이고, kinit 의 비밀번호는 `echo pw | kinit` 로 넣는다 (sh -c 안에서).
- 컨테이너 클라이언트 트레이스에 `Error loading plugin module pkinit` 가 찍히는 건 krb5-pkinit 패키지가 없어서다 (무해).
- `kinit -r 0` 은 "Bad lifetime value". 갱신 불가 티켓은 `-r` 을 빼거나 프린시펄에 `-allow_renewable`.

## 오해 → 실제 (테스트로 확인)
- **오해**: 클라이언트 시계가 10분 틀리면 kinit 부터 "Clock skew too great" 로 실패한다.
  **실제**: AS 는 KRB-ERROR 의 KDC 시각으로 오프셋을 보정해 **성공** 한다. 실패는 TGS(와 서비스의 AP-REQ) 에서 난다. 그리고 보정값이 FILE 캐시에 저장되므로 정상 시계 프로세스가 그 캐시를 쓰면 반대로 깨진다. (`test_clock_skew_as_is_corrected_but_tgs_is_not`)
- **오해**: FAST armor 안에서도 preauth 는 암호화 타임스탬프(pa_type 2) 다.
  **실제**: PA-ENCRYPTED-CHALLENGE(138) 로 바뀐다. 캐시의 `pa_type` 도 138. (`test_fast_armor_wraps_preauth`)
- **오해**: SPAKE 성공 로그엔 PREAUTH_FAILED 가 없다.
  **실제**: 중간 단계가 `preauth (spake) verify failure: More preauthentication data is required` + `PREAUTH_FAILED` 로 찍히고 그 다음 ISSUE 가 온다. 로그 모니터링에서 오탐이 날 수 있다. (`test_spake_preauth_when_kdc_offers_it`)
- **오해**: `klist` 가 만료된 티켓을 `>>>Expired<<<` 로 표시한다.
  **실제**: 1.19 klist 는 표시 없이 만료 시각만 보여준다. (`test_expired_ticket_is_rejected_for_tgs`)

## 대응 테스트
- [tests/test_02_as_exchange_preauth_ccache.py](../tests/test_02_as_exchange_preauth_ccache.py)

## 참고
- kinit 옵션(-l/-r/-s/-v/-T/-S): https://web.mit.edu/kerberos/krb5-latest/doc/user/user_commands/kinit.html
- ccache 타입: https://web.mit.edu/kerberos/krb5-latest/doc/basic/ccache_def.html
- klist/kswitch: https://web.mit.edu/kerberos/krb5-latest/doc/user/user_commands/klist.html
- krb5.conf `spake_preauth_groups`/`clockskew`: https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/krb5_conf.html
- SPAKE preauth 설계: https://web.mit.edu/kerberos/krb5-latest/doc/admin/spake.html
- FAST (RFC 6113): https://www.rfc-editor.org/rfc/rfc6113
- 시계 skew 와 KDC 시각 오프셋: https://web.mit.edu/kerberos/krb5-latest/doc/admin/troubleshoot.html
