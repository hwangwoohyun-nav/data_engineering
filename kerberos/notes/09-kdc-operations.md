# 09. KDC 운영과 복제

**한 줄 요약**: KDC 의 DB 는 `kdb5_util dump` 한 줄짜리 텍스트로 백업하고 `load -update` 로 되살린다. 모든 키를 감싸는 **마스터 키** 는 `stash` 파일(keytab 형식) 에 있어 사람 없이 뜨고, 잃어도 마스터 비밀번호로 다시 만든다. 가용성은 **복제본 KDC** 로 얻는다: primary 가 `kprop` 으로 덤프를 밀어 넣고(`kpropd` 가 load), 클라이언트는 `kdc =` 목록의 다음 KDC 로 넘어가 TGT/서비스 티켓을 계속 받는다. 단, 쓰기(kadmin, 비밀번호 변경) 는 primary 뿐이다.

## 핵심 개념
- **dump / load / tabdump** (`test_dump_load_tabdump`): 덤프는 `kdb5_util load_dump version 7` 머리글 + 프린시펄당 `princ\t…` 한 줄(키는 마스터 키로 암호화된 채). 실수로 지운 프린시펄은 `kdb5_util load -update <dump>` 로 그 항목만 되살린다(`-update` 없는 load 는 DB 통째 교체). `kdb5_util tabdump <type>` 은 표 보고서(`princ_tktpolicy`: name, expiration, pw_expiration, max_life, max_renew_life; `-H` 머리글 생략, `-c` CSV). 만료 없음은 epoch 0(`1970-01-01T00:00:00Z`).
- **마스터 키와 stash** (`test_master_key_and_stash`): `kdb5_util list_mkeys` → `K/M@LEARN.LOCAL` KVNO 1 aes256. `/var/lib/krb5kdc/stash`(0600) 는 keytab 형식(`klist -kte` 로 `K/M@LEARN.LOCAL` 이 보인다). stash 를 치우면 `kadmin.local` 은 "Can not fetch master key (error: No such file or directory)" 지만 떠 있는 KDC 는 메모리의 키로 계속 TGT 를 준다. `kdb5_util stash -P <마스터 비밀번호>` 로 다시 만든다 — 마스터 키는 비밀번호+realm 에서 결정적으로 나오므로 같은 키. 마스터 비밀번호를 잃으면 덤프가 있어도 못 쓴다.
- **kprop 복제** (`test_kprop_replication`): 복제본은 `kpropd -S -P 754` 가 받은 덤프를 `kdb5_util load` 한 읽기 전용 KDC. `/etc/krb5kdc/kpropd.acl` 에 허용된 primary 의 `host/kdc@LEARN.LOCAL` 만 보낼 수 있고, primary 의 `kprop -f <dump> kdc-replica` 는 host/kdc keytab 으로 `host/kdc-replica` 에 인증한다. kprop 전엔 복제본이 새 프린시펄을 모르고, 뒤엔 `AS_REQ … ISSUE` 로 TGT 를 준다. **비밀번호 변경도 다음 kprop 까지 복제본엔 안 간다**(복제본에 새 비밀번호로 kinit 하면 "Password incorrect"). 운영에선 cron 으로 주기적 kprop 또는 iprop(증분 전파, `iprop_enable`) 을 쓴다.
- **failover** (`test_kdc_failover`): krb5.conf `[realms]` 의 `kdc =` 를 여러 줄 적으면 첫 KDC 가 죽었을 때 다음으로 간다(`KRB5_TRACE`: 18800 → 18802 로 UDP 재시도). TGT·서비스 티켓은 계속 발급되지만 `kadmin` 은 "Cannot contact any KDC"/연결 거부, `kpasswd` 도 실패한다(`admin_server`/`kpasswd_server` 는 primary 하나). primary 만 아는 설정은 "Cannot contact any KDC for realm".
- **로그와 lockout 해제** (`test_logs_and_lockout`): KDC 로그는 요청 종류·결과를 한 줄에 쓴다: `PREAUTH_FAILED: user for krbtgt/…, Preauthentication failed` 2번 뒤 `LOCKED_OUT: … Client's credentials have been revoked`(맞는 비밀번호도). `getprinc` 의 `Failed password attempts`/`Last failed authentication` 으로 확인하고 `modprinc -unlock` 으로 푼다. kadmind 로그엔 `Request: kadm5_modify_principal, <who>, success, client=admin/admin@…` 로 감사 기록이 남는다.
- **만료 프린시펄 정리** (`test_expired_principals_cleanup`): 만료된 계정의 kinit 은 "Client's entry in database has expired". kadmin 엔 "만료된 것 지우기" 가 없으므로 `tabdump -H princ_tktpolicy` 로 expiration 열을 읽어 지난 것만 골라 `delprinc` 한다(0 = 만료 없음 제외).

## 실습 순서
```bash
cd kerberos && docker compose --profile replica up -d --wait kdc-replica
docker exec learn-kdc sh -c 'kdb5_util dump /var/lib/krb5kdc/replica_datatrans && kprop -P 754 -f /var/lib/krb5kdc/replica_datatrans kdc-replica'
docker exec learn-kdc-replica kadmin.local -q listprincs
docker exec learn-kdc kdb5_util tabdump princ_tktpolicy
docker exec learn-kdc kdb5_util list_mkeys
docker stop learn-kdc; KRB5_CONFIG=... (kdc 두 줄) kinit alice; docker start learn-kdc
uv run pytest tests/test_09_kdc_operations.py -v
```

## 헷갈렸던 점 / 함정
- 복제본 컨테이너의 `kdb5_util stash` 는 DB 가 없으면 "Cannot open DB2 database" 로 실패한다. 복제본은 `kdb5_util create -s` 로 빈 DB+stash 를 먼저 만들고(같은 마스터 비밀번호 → 같은 마스터 키) kprop 의 load 로 덮는다. 첫 덤프(`from_master` 파일) 가 오기 전엔 krb5kdc 를 띄우지 않는다.
- debian slim 의 `/etc/services` 엔 `krb5_prop`(754) 이 없어 kpropd 가 "getaddrinfo: Servname not supported" 로 죽는다. `kpropd -P 754`, `kprop -P 754`.
- `/etc/krb5.keytab` 과 `kpropd.acl` 은 컨테이너 파일시스템이라 컨테이너를 재생성하면 사라진다(볼륨은 `/var/lib/krb5kdc` 만). entrypoint 가 없을 때마다 다시 만든다 — 그래서 host/kdc 의 kvno 가 재생성마다 오른다.
- `kdb5_util tabdump -H` 는 머리글을 **생략** 한다(표시가 아님).
- stash 를 다시 만들면 바이트가 다르다(keytab 의 timestamp). 같은 키인지는 `klist -kte` 나 KDC 동작으로 본다.
- `docker compose build` 뒤 `up` 은 이미지가 바뀐 primary 도 재생성한다. 실행 중인 다른 테스트/세션이 있으면 끊긴다.

## 오해 → 실제 (테스트로 확인)
- **오해**: stash 가 없으면 KDC 가 바로 멈춘다.
  **실제**: 떠 있는 KDC 는 계속 돌고 kadmin.local 만 "Can not fetch master key". 재시작하면 못 뜬다. (`test_master_key_and_stash`)
- **오해**: primary 가 죽어도 복제본이 있으면 비밀번호 변경까지 된다.
  **실제**: 티켓 발급만 된다. kadmin/kpasswd 는 실패. (`test_kdc_failover`)
- **오해**: 복제본은 primary 의 변경을 바로 본다.
  **실제**: kprop 이 돌기 전엔 옛 DB 다 (새 프린시펄 없음, 옛 비밀번호). (`test_kprop_replication`)

## 대응 테스트
- [tests/test_09_kdc_operations.py](../tests/test_09_kdc_operations.py)

## 참고
- 복제 KDC 설치(kprop/kpropd/kpropd.acl): https://web.mit.edu/kerberos/krb5-latest/doc/admin/install_kdc.html#install-the-replica-kdcs
- 증분 전파(iprop): https://web.mit.edu/kerberos/krb5-latest/doc/admin/database.html#incremental-database-propagation
- kdb5_util(dump/load/stash/tabdump/list_mkeys): https://web.mit.edu/kerberos/krb5-latest/doc/admin/admin_commands/kdb5_util.html
- 덤프 파일 형식: https://web.mit.edu/kerberos/krb5-latest/doc/formats/dumpfile.html
- 계정 lockout: https://web.mit.edu/kerberos/krb5-latest/doc/admin/lockout.html
