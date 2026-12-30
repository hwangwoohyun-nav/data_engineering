# 10. 복제 (replication)

**한 줄 요약**: 복제는 **비동기** 다 — `SET` 의 OK 는 마스터 메모리에 들어갔다는 뜻이고 복제본에 닿았는지는 `WAIT n timeout` 이 돌려주는 수로만 안다. 마스터는 `(replid, offset)` 으로 데이터 역사를 식별하고, 끊겼다 돌아온 복제본은 backlog(기본 1 MB) 안이면 **부분 재동기**(PSYNC), 아니면 RDB 를 통째로 받는 **전체 동기**를 한다. 복제본은 읽기 전용이고, 만료·eviction 은 마스터가 `DEL` 로 전파한다. `FAILOVER` 는 쓰기를 멈추고 역할을 교대하는 안전한 수동 승격이다.

## 핵심 개념

### 붙이기와 보기
- `REPLICAOF host port`(설정 `replicaof`), 해제는 `REPLICAOF NO ONE`. 마스터 비밀번호는 `masterauth`. NAT/도커에선 `replica-announce-ip/port`.
- `ROLE`: 마스터 `["master", offset, [[ip, port, offset], …]]`, 복제본 `["slave", host, port, state, offset]`. `INFO replication`: 마스터는 `connected_slaves`, `slave0: ip,port,state,offset,lag`, `master_replid`, `master_repl_offset`, `repl_backlog_*`; 복제본은 `master_host/port`, `master_link_status up|down`, `master_sync_in_progress`, `slave_repl_offset`, `slave_read_only`, `master_replid2`/`second_repl_offset`(승격 전 역사). `INFO stats` 의 `sync_full`/`sync_partial_ok`/`sync_partial_err` 가 재동기 종류를 센다.
- 8.x 전체 동기: `PSYNC is not possible, initialize RDB channel` — RDB 는 별도 연결(RDB channel)로 흘려보내고 그동안 쌓인 스트림은 복제본이 버퍼링(`replica-full-sync-buffer-limit`). `repl-diskless-sync yes`(마스터가 디스크를 거치지 않고 자식이 소켓으로 전송) + `repl-diskless-sync-delay 5`(복제본이 더 오길 기다리는 시간, 실험에선 0). 복제본은 `repl-diskless-load disabled` 라 받은 RDB 를 디스크에 쓰고 읽는다.

### replid / offset / backlog
- 마스터가 처음 뜨거나 복제본이 승격될 때 새 `replid` 가 생긴다. offset 은 복제 스트림 바이트 수(복제본이 없어도 증가). 같은 `(replid, offset)` = 같은 데이터.
- 복제본은 `PSYNC <replid> <offset+1>` 로 요청한다. 마스터의 backlog(`repl-backlog-size`, 링 버퍼, `repl_backlog_first_byte_offset`/`histlen`) 안에 있으면 그 뒤 스트림만 보내고(`sync_partial_ok`), 아니면 `sync_partial_err` + 전체 동기.
- **얌전한 재시작(SHUTDOWN)** 은 RDB 에 replid/offset 을 저장해 두므로 부분 재동기가 된다(save 포인트 필요, AOF 로 재시작하면 안 됨). 전체 동기 때 디스크에 쓴 RDB 에도 들어 있어 그 뒤 `kill -9` 되어도 backlog 안이면 부분 재동기가 된다. 끊긴 사이 backlog(1 MB) 보다 많이 쓰면(3 MB) 전체 동기.
- 승격된 복제본은 옛 replid 를 `master_replid2` 로, 전환 시점을 `second_repl_offset`(= 옛 offset + 1) 로 기억해 **옛 마스터의 다른 복제본과 옛 마스터 자신**이 부분 재동기로 붙을 수 있다.

### 비동기 복제와 WAIT
- `WAIT numreplicas timeout(ms)` 는 이 연결이 보낸 쓰기까지 ack 한 복제본 수를 돌려준다(timeout 0 은 무한). 2 개를 요구했는데 1 개뿐이면 timeout 뒤 1. **직접 붙은 복제본만** 센다(체인 복제본은 안 셈). `WAITAOF numlocal numreplicas timeout` 은 fsync 까지 확인 — 마스터 AOF 가 꺼져 있으면 numlocal 은 에러, 복제본 AOF 가 꺼져 있으면 0.
- WAIT 는 강한 일관성이 아니다: failover 때 ack 받은 쓰기도 잃을 수 있고, Sentinel/Cluster 가 "가장 앞선 복제본" 을 고르려 노력할 뿐.
- `min-replicas-to-write N` + `min-replicas-max-lag M`: lag ≤ M 초인 복제본이 N 개 미만이면 쓰기에 `NOREPLICAS Not enough good replicas to write`(읽기는 됨). 유실 창을 제한하는 best-effort.

### 읽기 전용 복제본과 stale 데이터
- `replica-read-only yes`(기본): 쓰기는 `READONLY You can't write against a read only replica`. `no` 로 바꾸면 로컬에만 쓰이고 마스터·하위 복제본엔 안 간다(일관성 깨짐, 7.0 부터 쓸 이유 없음 — `SORT_RO`, `EVAL_RO` 등).
- `replica-serve-stale-data yes`(기본): 링크가 끊겨도 옛 데이터로 응답. `no` 면 `MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'`(INFO/CONFIG 등은 됨).
- 만료는 마스터 주도(07장), `replica-ignore-maxmemory yes` 라 복제본은 eviction 을 안 한다.
- 체인(sub-replica) A→B→C: C 는 A 의 스트림을 그대로 받는다(B 의 로컬 쓰기는 안 감).

### FAILOVER (6.2, 비클러스터 수동 승격)
- `FAILOVER [TO host port [FORCE]] [TIMEOUT ms] | ABORT`: ① `CLIENT PAUSE WRITE` ② 대상 복제본이 offset 을 따라잡길 기다림(`master_failover_state waiting-for-sync`) ③ 자신을 복제본으로 강등(`failover-in-progress`) ④ `PSYNC FAILOVER` 로 대상에게 승격을 지시, 거부되면 롤백 ⑤ 클라이언트 재개. 끝나면 `no-failover`.
- 옛 마스터는 새 마스터의 **읽기 전용 복제본**이 되고 replid2 덕에 부분 재동기로 붙는다. 옛 마스터에 붙어 있던 다른 복제본은 그대로 옛 마스터(이제 복제본) 밑의 체인이 되므로 `REPLICAOF` 를 손으로 바꿔 줘야 한다. 진행 중엔 `REPLICAOF` 가 막힌다.

### 운영 메모
- 마스터가 영속성 없이 자동 재시작되면 빈 데이터셋으로 떠서 복제본까지 비워 버린다 → 영속성을 끄려면 자동 재시작도 끈다.
- 복제본 승격 뒤엔 스스로 만료를 시작하고 maxmemory 도 적용한다. `repl-timeout 60`, `repl-ping-replica-period 10`.

## 헷갈렸던 점 / 함정
- redis-py 로 복제본에 `SHUTDOWN` 을 보낼 땐 `client.shutdown()` 을 쓴다(`execute_command("SHUTDOWN")` 은 연결 재시도 중 `ConnectionError`).
- 보조 서버를 명령줄로 띄우면 기본 save 포인트가 없는 게 아니라 **있다**(`--save ''` 로 꺼야 함). 부분 재동기 실험엔 일부러 save 포인트를 줬다.
- `FAILOVER` 실험을 Sentinel 이 지켜보는 스택에서 하면 Sentinel 이 "마스터가 복제본이 됐다" 를 도달 불가로 보고 자체 failover 를 시작한다. 그래서 이 장은 단일 노드 + 컨테이너 안 보조 복제본(호스트 16380~16382) 으로 했다.

## 오해 → 실제
- 오해: `SET` 이 OK 면 복제본에도 있다 → 실제: 비동기. `WAIT 1 1000` 이 1 을 돌려준 뒤에야 복제본 GET 이 보장됐다.
- 오해: 복제본을 `kill -9` 하면 재시작 때 전체 동기를 한다 → 실제: 전체 동기 때 디스크에 받은 RDB 에 replid/offset 이 들어 있어 backlog 안이면 부분 재동기.
- 오해: `FAILOVER` 뒤 옛 마스터의 다른 복제본도 새 마스터로 옮겨진다 → 실제: 옛 마스터 밑에 그대로(체인). 수동 `REPLICAOF`.
- 오해: 체인 복제본도 `WAIT` 의 수에 들어간다 → 실제: 직접 복제본만(1).

## 대응 테스트
- [tests/test_10_replication.py](../tests/test_10_replication.py)

## 참고
- https://redis.io/docs/latest/operate/oss_and_stack/management/replication/
- https://redis.io/docs/latest/commands/wait/ , https://redis.io/docs/latest/commands/waitaof/
- https://redis.io/docs/latest/commands/failover/ , https://redis.io/docs/latest/commands/replicaof/ , https://redis.io/docs/latest/commands/role/
