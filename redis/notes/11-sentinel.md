# 11. Sentinel

**한 줄 요약**: Sentinel 은 마스터를 감시하다가 **quorum 만큼의 Sentinel 이 "죽었다" 고 동의하면(o_down) 전체 Sentinel 의 과반에게 리더로 뽑힌 하나가** 복제본 하나를 승격시키고(`REPLICAOF NO ONE`) 나머지를 새 마스터로 돌린다. 클라이언트는 Sentinel 에게 "지금 마스터가 누구냐" 고 물어 붙는다(redis-py `Sentinel.master_for`). 마스터가 죽고 새 마스터가 뜨기까지(down-after 2 초 + 선출/승격 ≈ 3 초) 쓰기는 **에러로 실패**하고, OK 를 받았지만 복제되기 전의 쓰기는 **조용히 사라질 수 있다**(이번엔 0 건). 돌아온 옛 마스터는 **8 초 동안** 마스터인 채 쓰기를 받다가 복제본으로 강등되며 그 쓰기도 사라진다.

## 핵심 개념

### 구성과 상태 보기
- `sentinel monitor <name> <ip> <port> <quorum>` + `down-after-milliseconds`(기본 30 초, 실험 2 초), `failover-timeout`(기본 3 분, 실험 10 초), `parallel-syncs`(한 번에 새 마스터와 동기할 복제본 수). Sentinel 은 알게 된 것(myid, `known-replica`, `known-sentinel`, `config-epoch`, `current-epoch`, failover 로 바뀐 마스터 주소)을 **자기 설정 파일에 되쓴다** → 파일이 쓰기 가능해야 하고(compose 는 `/data` 에 복사), 재시작하면 그 파일로 상태를 잇는다.
- 복제본은 마스터의 `INFO replication` 으로, 다른 Sentinel 은 마스터/복제본의 `__sentinel__:hello` 채널(2 초마다 publish) 로 자동 발견한다. 한 Sentinel 에서 `SENTINEL RESET <pattern>` 으로 목록을 비우면 1~2 초 안에 다시 채운다.
- `SENTINEL MASTERS|MASTER <name>|REPLICAS <name>|SENTINELS <name>|GET-MASTER-ADDR-BY-NAME <name>|CKQUORUM <name>|MYID|IS-MASTER-DOWN-BY-ADDR`, `INFO sentinel`(`master0:name=…,status=ok,address=…,slaves=2,sentinels=3`), `ROLE` → `["sentinel", [감시 중인 이름들]]`. Sentinel 은 데이터 명령이 없다(`SET` → `unknown command`).
- `SENTINEL SET <name> <option> <value>` 는 **그 Sentinel 에만** 적용되고 바로 파일에 되쓴다(다른 Sentinel 은 옛 값). `quorum 0` 은 `Invalid argument`. `SENTINEL DEBUG` 로 내부 주기(INFO-PERIOD 10 초, PING-PERIOD 1 초, ASK-PERIOD 1 초, PUBLISH-PERIOD 2 초, ELECTION-TIMEOUT 10 초 …) 를 바꿀 수 있다(실험 단축용).

### 장애 판정과 failover 순서 (마스터 kill 뒤 3.3 초에 `+switch-master`)
1. 각 Sentinel: PING 응답이 `down-after-milliseconds` 동안 없으면 `+sdown`(주관적 다운, 셋 다 낸다).
2. `IS-MASTER-DOWN-BY-ADDR` 로 서로 물어 quorum(2) 이상이 sdown 이면 `+odown master … #quorum 2/2`(객관적 다운).
3. `+new-epoch N` → `+vote-for-leader <runid> N`: 전체 Sentinel 의 **과반**(3 중 2) 표를 받은 하나가 `+elected-leader`. quorum 은 odown 판정에만 쓰이고 승격 권한은 과반이다(`CKQUORUM` 이 둘을 따로 말한다).
4. 리더: `+failover-state-select-slave` → `+selected-slave`(우선순위 → 복제 offset → runid 순, `replica-priority 0` 은 제외) → `+failover-state-send-slaveof-noone`(`MULTI; REPLICAOF NO ONE; CONFIG REWRITE; CLIENT KILL TYPE normal; EXEC`) → `+failover-state-wait-promotion` → INFO 에 `role:master` 가 보이면 `+promoted-slave` → `+failover-state-reconf-slaves` → 나머지 복제본에 `+slave-reconf-sent/inprog/done`(parallel-syncs 만큼씩) → `+failover-end` → `+switch-master <name> <old ip port> <new ip port>`.
5. 다른 Sentinel 은 hello 로 더 높은 config-epoch 를 보고 `+config-update-from` → `+switch-master`. 리더가 못 끝내면 `failover-timeout` 뒤 다른 Sentinel 이 이어받고, 실패한 Sentinel 은 2 × failover-timeout 동안 다시 시작하지 않는다(로그 `Next failover delay`).
- 사라졌던 옛 마스터는 `known-replica` 로 남아 돌아오면 `+convert-to-slave`. 복제본 설정 파일로 뜬 노드가 엉뚱한 마스터를 가리키면 `+fix-slave-config`.

### 쓰기는 어떻게 되나
- 마스터가 죽은 순간부터 `+switch-master` 까지(3.3 초) redis-py `master_for` 클라이언트의 쓰기는 `ConnectionError`(연결 거부) → Sentinel 이 s_down 으로 보기 시작하면 `MasterNotFoundError` 로 실패하고, 새 주소가 알려지자마자 자동으로 새 마스터에 붙는다(연결마다 Sentinel 에 주소를 묻는다). 788 건 성공 / 카운터 788: ack 받은 쓰기 유실은 0 건이었지만 복제가 비동기라 **보장은 아니다**.
- `min-replicas-to-write 1`(+`min-replicas-max-lag`) 을 마스터에 두면 복제본이 모두 떠난 고립 마스터는 `NOREPLICAS` 로 쓰기를 거부한다 → 옛 마스터에 고정 주소로 붙은 클라이언트의 쓰기 사고를 줄인다.
- 옛 마스터가 마스터 설정으로 다시 뜨면 Sentinel 은 "역할이 바뀐 노드" 를 publish-period × 4 = **8 초** 지켜본 뒤에야 `+convert-to-slave` 한다(새 설정이 오길 기다리는 보호). 그 8 초 동안 그 노드는 쓰기를 받고, 강등되면서 새 마스터의 데이터로 덮인다.

### quorum 과 과반
- Sentinel 3 중 2 를 멈추고 마스터를 죽이면: `+sdown` 만 나고 `+odown` 은 없다(quorum 2 미달). `CKQUORUM` → `NOQUORUM 1 usable Sentinels. Not enough available Sentinels to reach the specified quorum … Not enough available Sentinels to reach the majority and authorize a failover`.
- 남은 하나의 quorum 을 1 로 낮추면 `+odown #quorum 1/1` → `+try-failover` → 자기에게 투표 → 과반을 못 채워 election-timeout(= min(ELECTION-TIMEOUT, failover-timeout)) 뒤 `-failover-abort-not-elected`. **quorum 을 낮춰도 과반 없이는 승격 못 한다.**
- 나머지 Sentinel 이 돌아오면(설정 파일에서 상태 복구) 2 초 뒤 sdown → odown → 선출 → 전환.

### redis-py
- `Sentinel([(host, port)…], socket_timeout, min_other_sentinels=0, sentinel_kwargs)` → `discover_master(name)`/`discover_slaves(name)`, `master_for(name, **redis_kwargs)`(`SentinelConnectionPool`: 연결할 때마다 `get_master_address()` 로 Sentinel 에 묻고, 응답이 `READONLY` 면 강등된 노드로 보고 재발견), `slave_for(name)`(복제본 라운드로빈, 없으면 마스터). s_down/o_down 인 마스터는 돌려주지 않고 `MasterNotFoundError`, `num-other-sentinels < min_other_sentinels` 여도 마찬가지.
- 일반 `Redis` 클라이언트에도 `sentinel_masters()/sentinel_slaves()/sentinel_sentinels()/sentinel_get_master_addr_by_name()/sentinel_set()/sentinel_failover()` 가 있다(`flags` 를 `is_master/is_sdown/is_odown` 불리언으로도 풀어 준다).

## 헷갈렸던 점 / 함정
- Sentinel 이 알려주는 주소로 클라이언트가 붙으므로 **클라이언트가 닿는 주소**를 Sentinel 도 봐야 한다(브리지 네트워크의 컨테이너 IP 는 호스트에서 못 붙는다 → host 네트워크, 아니면 `replica-announce-ip`/`sentinel announce-ip`).
- 복제본/마스터 설정 파일이 읽기 전용이면 Sentinel 이 보내는 `CONFIG REWRITE` 가 실패한다(로그 `CONFIG REWRITE failed: Permission denied`). 동작엔 문제없지만 컨테이너가 재시작되면 파일대로(마스터/`replicaof 16390`) 떠서 Sentinel 이 다시 고쳐야 한다(`+convert-to-slave`/`+fix-slave-config`, 8 초 창 포함).
- 승격/재설정 때 Sentinel 이 `CLIENT KILL TYPE normal` 을 보내므로 그 노드에 붙어 있던 클라이언트 연결이 끊긴다(복제본 읽기 연결 포함).
- redis-py `sentinel_reset()`/`sentinel_ckquorum()` 은 응답을 `OK` 로 파싱해 `False` 를 돌려준다(RESET 은 정수, CKQUORUM 은 문장) → `execute_command` 로.
- `+odown` 은 Sentinel 마다 시점이 다르다(ASK-PERIOD 1 초로 서로 묻는다). 한 Sentinel 은 `#quorum 2/2`, 늦게 안 쪽은 `#quorum 3/2`.
- `SENTINEL FAILOVER <name>` 는 투표 없이 그 Sentinel 이 리더가 되어 epoch 를 올리고 진행한다. 진행 중 다시 보내면 `INPROG`.

## 오해 → 실제
- 오해: 옛 마스터가 돌아오면 1~2 초 안에 복제본이 된다 → 실제: 8 초(publish-period × 4) 동안 마스터로 쓰기를 받은 뒤 강등되고 그 쓰기는 사라진다.
- 오해: failover 동안 ack 받은 쓰기를 몇 건은 잃을 것이다 → 실제: 로컬 복제 지연이 거의 없어 0 건. 유실은 "가능" 이지 "항상" 이 아니다.
- 오해: 죽였던 노드를 다시 띄우면 모두 마스터로 떠서 8 초 창이 생긴다 → 실제: 복제본 설정 파일(`replicaof 16390`) 로 뜬 노드는 바로 복제본이다. 창은 마스터 설정으로 뜬 노드에만.
- 오해: `SENTINEL SET` 은 모든 Sentinel 에 퍼진다 → 실제: 그 Sentinel 하나.

## 대응 테스트
- [tests/test_11_sentinel.py](../tests/test_11_sentinel.py)

## 참고
- https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/
- https://redis.io/docs/latest/commands/sentinel/ , https://redis.io/docs/latest/commands/failover/
- https://redis.readthedocs.io/en/stable/connections.html#sentinel-client
