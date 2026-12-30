# 14. ACL, 보안, 메모리 관리

**한 줄 요약**: Redis 6+ 의 ACL 은 사용자마다 **명령(카테고리)·키 패턴·채널 패턴** 을 `-@all` 에서 시작해 더해 가는 규칙이고, `requirepass` 는 그냥 `default` 사용자의 비밀번호다. 규칙을 바꿔도 **이미 인증된 연결은 살아 있고**(비밀번호 교체·`off` 포함), 끊기는 건 `DELUSER` 와 "허용되지 않게 된 채널을 구독 중인 연결" 뿐이다. 메모리 단편화는 크기가 제각각인 값을 넣었다 **듬성듬성 지울 때** jemalloc 페이지에 구멍이 남아 생기고(`allocator_frag_ratio`), `activedefrag yes` 가 값을 옮겨 메워 준다. 단 RSS(`mem_fragmentation_ratio`) 는 바로 안 줄어든다.

## 핵심 개념

### ACL 규칙 (`ACL SETUSER <user> <rule>...`)
- 상태: `on`/`off`, `>pw`(추가)/`<pw`(제거)/`#sha256`/`nopass`/`resetpass`. 비밀번호는 SHA-256 해시로만 저장된다(`ACL LIST`/`GETUSER` 에 `#…`).
- 명령: `+cmd`/`-cmd`/`+@category`/`-@category`/`+cmd|sub`(서브커맨드 단위, 예 `+acl|whoami`), `allcommands`=`+@all`, `nocommands`=`-@all`. 새 사용자는 `-@all` 이다. 카테고리는 `ACL CAT`(30 개) / `ACL CAT dangerous`(`keys`, `flushall`, `debug`, `config|set`, `acl|setuser` …), 명령이 어느 카테고리인지는 `COMMAND INFO <cmd>` 의 `acl_categories`.
- 키: `~pattern`(`allkeys`=`~*`, `resetkeys`), 7.0+ `%R~pattern`(읽기만)/`%W~pattern`(쓰기만). 채널: `&pattern`(`allchannels`, `resetchannels`); 7.0 부터 `acl-pubsub-default resetchannels` 라 새 사용자는 채널이 없다.
- 7.0+ selector `(~pattern +cmd …)`: 루트 규칙과 **OR** 로 평가되는 추가 권한 묶음 — "`log:*` 에서는 LPUSH 만" 같은 조합. `ACL GETUSER` 의 `selectors`.
- 거부 응답은 `NOPERM`(redis-py `NoPermissionError`): 명령이면 `has no permissions to run the 'del' command`, 키면 `No permissions to access a key`, 채널이면 `… a channel`. 인증 실패는 `WRONGPASS invalid username-password pair or user is disabled`(`AuthenticationError`), 인증 안 한 연결은 `NOAUTH`.
- `ACL DRYRUN <user> <cmd> [args]` 는 연결 없이 권한만 평가해 `OK` 또는 거부 문장을 준다. `ACL WHOAMI`, `ACL USERS`, `ACL GENPASS [bits]`(기본 256 비트 = 16진수 64 자), `ACL DELUSER`.
- `+@read` 만 준 사용자는 **PING 도 못 한다**(`@fast @connection`) 고 `ACL WHOAMI` 도 못 한다(`@slow`). 애플리케이션 사용자엔 보통 `+@connection` 을 같이 준다. redis-py 는 접속 때 `CLIENT SETINFO` 를 보내는데 거부돼도 무시한다(ACL LOG 에는 남는다).

### ACL LOG
- 거부된 시도가 `ACL LOG [count]` 에 남는다: `reason`(`command`/`key`/`channel`/`auth`), `context`(`toplevel`/`multi`/`lua`/`module`), `object`(명령 이름, 키, 채널, 인증은 `AUTH`/`HELLO`), `username`, `age-seconds`, `client-info`(그 시점의 `CLIENT INFO` 문자열, redis-py 는 dict 로), `entry-id`, `timestamp-created/last-updated`. 같은 (사용자, 이유, 대상, 연결) 은 새 항목 대신 `count` 가 오른다. `ACL LOG RESET`. 길이는 `acllog-max-len`(기본 128).
- redis-py 는 `HELLO 3 AUTH user pw` 로 인증하므로 실패 항목의 object 는 `HELLO` 이고 그때 `client-info` 의 `lib-name` 은 아직 비어 있다(SETINFO 는 인증 뒤).

### 변경이 기존 연결에 미치는 영향 (테스트로 확인)
| 변경 | 이미 인증된 연결 | 새 인증 |
|---|---|---|
| 비밀번호 교체 `>new <old` | 그대로 | 옛 비밀번호 거부 |
| `off` | 그대로 | `user is disabled` |
| 채널 권한 축소 `resetchannels &…` | **구독 중이던 연결만 끊김**(보통 연결은 유지) | 그 채널 `SUBSCRIBE` 거부 |
| `ACL DELUSER` | **전부 끊김** | 거부 |
- 끊긴 뒤 redis-py 는 조용히 재연결하므로 "끊김" 은 다음 명령의 `AuthenticationError`(사용자 없음) 나 Pub/Sub 의 `NoPermissionError`(다시 SUBSCRIBE 하다가) 로 보인다. 권한을 뺏었는데 세션을 확실히 끝내야 하면 `CLIENT KILL USER <name>` 을 같이 친다.

### 저장: aclfile vs CONFIG REWRITE
- 두 방식 중 하나만 쓴다. `aclfile /path/users.acl` 을 쓰면 `ACL SAVE`(파일로 전부 덮어쓰기, `default` 포함) / `ACL LOAD`(파일로 되돌리기 — 저장 안 한 변경은 **사라진다**) 를 쓰고, `redis.conf` 안의 `user …` 줄은 거부된다. aclfile 이 없으면 `ACL SAVE/LOAD` 는 `This Redis instance is not configured to use an ACL file …` 오류이고 `CONFIG REWRITE` 가 `redis.conf` 에 `user` 줄을 써 준다.
- 이 실습의 `redis.conf` 는 compose 가 `:ro` 로 마운트해 `CONFIG REWRITE` 가 `Rewriting config file: Permission denied` 다 → 만든 사용자는 재시작하면 사라진다. 설정 파일 없이 띄운 서버(`redis-server --port …`) 는 `The server is running without a config file`.

### requirepass, protected-mode, protected configs
- `requirepass pw` = `ACL SETUSER default >pw`(`ACL LIST` 에 `user default on … #sha`). `AUTH pw` 는 `AUTH default pw` 다. 비우면 다시 `nopass`. 기존 연결은 그대로, 새 연결은 인증 전 명령이 `NOAUTH`(RESP3 HELLO 는 `HELLO must be called with the client already authenticated …`).
- `protected-mode yes`(기본) 는 "default 사용자에 비밀번호가 없고 `bind` 를 명시하지 않았을 때" **loopback/unix 소켓이 아닌 새 연결** 을 `DENIED Redis is running in protected mode …` 로 거부한다. 기존 연결은 영향 없다. 호스트 → 컨테이너는 docker 브리지라 loopback 이 아니므로 켜는 순간 호스트에서 못 끄고, 컨테이너 안 `redis-cli`(loopback) 로 끈다. 이 실습은 `protected-mode no` + 호스트 포트를 `127.0.0.1` 에만 매핑해 대신한다.
- `enable-protected-configs no`(7.0+ 기본): `dir`/`dbfilename`/`dbfilename` 같이 RCE 에 악용되던 설정은 `CONFIG SET` 이 `can't set protected config`. `enable-debug-command`/`enable-module-command` 도 같은 축(이 실습은 DEBUG 를 켰다). `rename-command` 대신 ACL 로 `-@dangerous` 를 주는 게 권장.
- TLS 는 `tls-port`/인증서 설정으로 켜고(이 장에선 안 다룸), 네트워크 격리 + ACL + TLS 가 기본 묶음이다.

### 메모리 보기
- `MEMORY USAGE key [SAMPLES n]`: 키 sds + robj + 값의 바이트. 5 자 문자열 40, 1000 자 1054, 정수 12345 는 29(robj 안에 인코딩). 집합형은 표본 5 개로 추정하므로 정확히는 `SAMPLES 0`. 필드 100 개 해시는 listpack(826 바이트, 필드당 ~8) 이고 600 개는 `hash-max-listpack-entries 512` 를 넘어 hashtable(24 KB, 필드당 ~40) — 작은 집합형을 listpack 범위에 두는 게 메모리 설계의 핵심이다.
- `MEMORY STATS`: `total.allocated` = `dataset.bytes` + `overhead.total`(클라이언트 버퍼, 복제 백로그, 딕셔너리 테이블 …), `dataset.percentage`, `keys.count`/`keys.bytes-per-key`, `peak.allocated`, `fragmentation`(= RSS/allocated), `allocator-fragmentation.ratio`, `rss-overhead.ratio`. `MEMORY DOCTOR` 는 사람용 진단 문장(redis-py 는 `latency_doctor` 처럼 `NotImplementedError` → `execute_command`), `MEMORY PURGE` 는 jemalloc 의 dirty page 를 OS 에 돌려준다.

### 단편화와 activedefrag
- `INFO memory` 의 비율 셋: `allocator_frag_ratio` = 할당기가 쥔 active / 실제 allocated(**할당기 안의 구멍**), `allocator_rss_ratio` = RSS / active(할당기가 OS 에 안 돌려준 빈 페이지), `mem_fragmentation_ratio` = RSS / used_memory(둘을 합친 바깥 지표). 1.5 를 넘으면 단편화를 의심하되 어느 비율이 큰지 먼저 본다.
- 재현: 200~1200 바이트 값 30 만 개(245 MB) 를 넣으면 비율 1.0 이지만 **하나 걸러** 지우면 used 125 MB / RSS 250 MB, `allocator_frag_ratio` 1.9, `allocator_frag_bytes` 121 MB. 같은 size class 의 페이지에 산 객체가 하나씩 남아 페이지를 못 비우기 때문이다.
- `activedefrag yes` + `active-defrag-ignore-bytes`(기본 100 MB 이상일 때만)/`active-defrag-threshold-lower`(기본 10 %)/`-upper`(100 %)/`active-defrag-cycle-min/max`(CPU 1~25 %) 를 켜면 메인 스레드가 조각난 값을 새 자리로 **복사해 옮긴다**(`active_defrag_hits`/`active_defrag_key_hits`, 20 만 번) → 2 초 만에 `allocator_frag_ratio` 1.03. used_memory 는 그대로이고 RSS 는 아직 250 MB 라 `mem_fragmentation_ratio` 는 2.0 그대로 — 빈 페이지를 OS 에 돌려주는 건 jemalloc decay/`MEMORY PURGE` 가 나중에 한다(몇 초 뒤 32 MB 로 내려갔다). jemalloc 이어야 하고(`mem_allocator`), 값을 옮기는 동안 CPU 를 쓰니 운영에선 cycle 을 낮게 둔다.

### 클라이언트 버퍼·프로토콜 한도
- `client-output-buffer-limit <class> <hard> <soft> <soft-seconds>`: 기본 `normal 0 0 0`(무제한), `replica 256mb 64mb 60`, `pubsub 32mb 8mb 60`. 서버가 보낼 응답이 클라이언트 쪽(소켓 버퍼 포함) 에 안 빠지고 `omem` 에 쌓여 hard 를 넘거나 soft 를 soft-seconds 동안 넘으면 **연결을 끊는다**(`client_output_buffer_limit_disconnections`, 로그 `scheduled to be closed ASAP for overcoming of output buffer limits`). 느린 구독자가 서버 메모리를 먹는 걸 막는 장치라 Pub/Sub 은 "안 읽으면 끊긴다 + 메시지 유실" 이다. 작은 메시지는 커널 소켓 버퍼가 받아 주므로 omem 에 안 보인다.
- `proto-max-bulk-len`(기본 512 MB, 최소 1 MB): 선언된 벌크 길이가 넘으면 `-ERR Protocol error: invalid bulk length` 를 보내고 **끊는다**. 값을 아직 보내는 중이던 redis-py 는 오류 문장 대신 `ConnectionError`(Broken pipe) 를 본다. `client-query-buffer-limit`(1 GB) 은 누적 질의 버퍼 한도.
- `maxclients`(13장), `maxmemory`(07장) 와 함께 "클라이언트 하나가 서버를 죽이지 못하게" 하는 한도들이다.

## 헷갈렸던 점 / 함정
- **redis-py `acl_setuser()` 의 `enabled` 기본값은 `False`** 다. 비밀번호만 바꾸려고 `acl_setuser(u, passwords=["+pw"])` 를 부르면 사용자가 `off` 가 된다. 항상 `enabled=True` 를 주거나 `execute_command("ACL","SETUSER",…)` 로 규칙 문자열을 그대로 보낸다.
- redis-py 의 Pub/Sub 은 연결이 끊기면 **조용히 재연결해 다시 SUBSCRIBE** 한다. 출력 버퍼 한도로 끊긴 뒤 `get_message()` 는 새 `subscribe` 응답을 주고 사이 메시지는 사라져 있다.
- 호스트에서 `CONFIG SET protected-mode yes` 를 치면 그 다음 새 연결부터 호스트에선 못 붙는다. 되돌리는 건 컨테이너 안 redis-cli.
- `ACL LOAD` 는 파일에 없는 변경을 버린다. `ACL SAVE` 먼저.
- 단편화 지표는 `mem_fragmentation_ratio` 하나로 보면 틀린다. 데이터를 대량 삭제한 직후엔 defrag 가 끝나도 RSS 때문에 2.0 이고, 실제 할당기 단편화는 `allocator_frag_ratio` 다.
- `MEMORY USAGE` 기본은 표본 5 개 추정이다. 큰 해시/집합의 정확한 값은 `SAMPLES 0`.

## 오해 → 실제
- 오해: `protected-mode yes` 로 바꾸면 이미 붙어 있던 비 loopback 연결도 다음 명령부터 `DENIED` 된다. → 실제: 검사는 **연결을 받을 때** 한 번이다. 기존 연결은 계속 쓰고 새 연결만 거부된다.
- 오해: 작은 문자열 하나는 56 바이트쯤. → 실제: 5 자 문자열 키+값이 40 바이트, 정수 값은 29 바이트(robj 에 int 인코딩, 키 sds 포함).
- 오해: Pub/Sub 구독자에게 20 KB × 30 = 600 KB 를 보내면 hard limit 200 KB 에 걸려 끊긴다. → 실제: 안 끊겼다. 커널 소켓 버퍼가 그만큼 받아 줘서 서버 `omem` 은 0 이었다. 한 번에 500 KB 를 보내니 바로 끊겼다.
- 오해: `+@read` 를 준 사용자는 PING 은 당연히 된다. → 실제: PING 은 `@connection`, `ACL WHOAMI` 는 `@slow` 라 거부된다.
- 오해: activedefrag 가 끝나면 `mem_fragmentation_ratio` 가 1 근처로 내려온다. → 실제: `allocator_frag_ratio` 만 1.03 으로 내려오고 RSS 는 남아 2.0 그대로다.
- 오해(예측 맞음): 비밀번호 교체와 `off` 는 기존 연결을 안 끊고, `DELUSER` 와 채널 권한 회수는 끊는다.

## 테스트
- [tests/test_14_acl_security_memory.py](../tests/test_14_acl_security_memory.py)

## 참고
- https://redis.io/docs/latest/operate/oss_and_stack/management/security/acl/
- https://redis.io/docs/latest/commands/acl-setuser/ , https://redis.io/docs/latest/commands/acl-log/ , https://redis.io/docs/latest/commands/acl-dryrun/
- https://redis.io/docs/latest/operate/oss_and_stack/management/security/ (protected mode, protected configs)
- https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/memory-optimization/
- https://redis.io/docs/latest/commands/memory-usage/ , https://redis.io/docs/latest/commands/memory-stats/ , https://redis.io/docs/latest/commands/memory-purge/
- https://redis.io/docs/latest/operate/oss_and_stack/management/config-file/ (activedefrag, client-output-buffer-limit, proto-max-bulk-len)
- https://redis.io/docs/latest/develop/pubsub/ (출력 버퍼 한도와 구독자)
