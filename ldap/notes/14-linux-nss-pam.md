# 14. Linux 계정 연동 (NSS / PAM / SSH)

**한 줄 요약**: 리눅스가 LDAP 사용자를 "자기 계정" 으로 보게 하려면 두 층이 필요하다 — **NSS**(`getent passwd/group`, `id` 가 `posixAccount`/`posixGroup` 을 읽는 것; `libnss-ldapd` + `nslcd` 데몬) 와 **PAM**(로그인 때 비밀번호를 LDAP bind 로 검증; `libpam-ldapd`). 둘 다 `nslcd.conf` 의 base/filter 를 그대로 서버에 질의하므로 LDAP 변경이 **재시작·캐시 없이 즉시** 보이고, `pam_mkhomedir` 가 첫 로그인에 홈을 만들며, sshd `AuthorizedKeysCommand` 로 `sshPublicKey` 를 LDAP 에서 꺼내 키 로그인도 된다.

## 핵심 개념

- **클라이언트 컨테이너**(`client/Dockerfile`, `--profile nss`, ssh `:13922`): Debian trixie + `nslcd libnss-ldapd libpam-ldapd openssh-server`. `/etc/nsswitch.conf` 의 `passwd/group/shadow: files ldap`, `/etc/nslcd.conf`(entrypoint 가 env 로 생성) 에 `uri ldap://ldap`, `base passwd ou=people,…`, `base group ou=groups,…`, `filter passwd (objectClass=posixAccount)`. `/run/nslcd` 는 nslcd 소유여야 소켓을 만든다. 익명 읽기 ACL 이라 `binddn` 없이 동작(운영은 서비스 계정 + TLS).
- **NSS**: `getent passwd alice` → `alice:*:10001:10001:Alice Kim:/home/alice:/bin/bash`(비밀번호 자리는 `*`, shadow 는 `(objectClass=shadowAccount)` 로 따로 조회·없으면 기본값). `getent group engineers` → `memberUid` 가 멤버. 열거(`getent passwd` 전체) 도 된다. 서버 로그엔 `(&(objectClass=posixAccount)(uid=alice))` 가 nslcd.conf 그대로 찍힌다.
- **uidNumber 충돌**: 6장 `unique` 오버레이(`ou=people` 의 `uidNumber`/`mail`) 가 같은 uidNumber 의 add 를 19 로 막는다. `uid` 는 목록에 없어 같은 로그인 이름 엔트리가 둘 생길 수 있고 그러면 `getent passwd alice` 는 **검색 순서상 첫 엔트리**(먼저 만든 것) 를 돌려준다 → uid 도 unique 목록에 넣는 게 맞다.
- **PAM 로그인**: sshd(`UsePAM yes`, `PasswordAuthentication yes`) → `pam_ldap` → nslcd 가 **사용자 DN 으로 bind** 해 검증(서버 로그 `BIND dn="uid=bob,…"`; ppolicy 잠금/만료도 그대로 적용). `pam_mkhomedir.so skel=/etc/skel umask=0077` 이 첫 로그인에 `drwx------` 홈을 만든다. `loginShell` 이 `/usr/sbin/nologin` 이면 인증은 통과해도 세션이 거부된다.
- **SSH 공개키**: openssh-lpk 스키마(`config/openssh-lpk.ldif`: `ldapPublicKey` AUXILIARY, `sshPublicKey`) 를 올리고 사용자에 objectClass+키를 넣으면, sshd `AuthorizedKeysCommand /usr/local/bin/ldap-keys %u`(`AuthorizedKeysCommandUser nobody`) 가 `ldapsearch -o ldif-wrap=no … sshPublicKey` 로 키를 돌려줘 비밀번호 없이 로그인. 키를 지우면 즉시 거부.
- **즉시 반영**: 새 posixAccount 는 바로 `getent`/ssh 가 되고 `memberUid` 추가는 바로 `id -Gn` 에 보인다. nslcd 에는 캐시가 없다(그래서 LDAP 가 죽으면 로그인·`ls -l` 의 이름 해석까지 멈춘다) → 운영은 `nscd`/`unscd` 나 캐시·오프라인 로그인이 있는 **sssd** 를 쓴다.
- **sudoers-ldap**: Debian trixie 의 `sudo` 는 LDAP 지원 없이 빌드되고 `sudo-ldap` 패키지도 사라졌다(sssd 의 sudo provider 로 대체). 여기선 다루지 않는다.

## 헷갈렸던 점 / 함정

- OpenSSH 9.8+ `PerSourcePenalties` 가 인증 실패 뒤 같은 출발지 연결을 잠시 끊어 버린다(`kex_exchange_identification: Connection closed`). 테스트 컨테이너는 `PerSourcePenalties no`.
- `ldapsearch` 는 76자에서 줄을 접으므로 긴 키는 `-o ldif-wrap=no` 가 없으면 잘린다.
- `docker exec` 로 heredoc/stdin 을 넘길 땐 `-i`.

## 오해 → 실제

- 전부 예측대로였다(`*` 비밀번호 자리, unique 19, PAM bind + mkhomedir, 키 로그인, 즉시 반영).

## 대응 테스트
- [tests/test_14_linux_nss_pam.py](../tests/test_14_linux_nss_pam.py) (`docker compose --profile nss up -d --build`)

## 참고
- nslcd.conf(5): https://arthurdejong.org/nss-pam-ldapd/nslcd.conf.5
- nss-pam-ldapd: https://arthurdejong.org/nss-pam-ldapd/
- RFC 2307 (posixAccount/posixGroup, nis.schema): https://www.rfc-editor.org/rfc/rfc2307
- sshd_config AuthorizedKeysCommand: https://man.openbsd.org/sshd_config#AuthorizedKeysCommand
- pam_mkhomedir(8): https://man7.org/linux/man-pages/man8/pam_mkhomedir.8.html
