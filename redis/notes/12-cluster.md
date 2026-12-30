# 12. Cluster

**한 줄 요약**: 키 공간을 **16384 슬롯**(CRC16(key) mod 16384, `{…}` 해시태그가 있으면 그 안만) 으로 나눠 마스터들이 나눠 갖고, 각 노드는 자기 슬롯이 아닌 키에 **`MOVED slot host:port`** 로 "거기로 가라" 고만 답한다(프록시가 아니다). 그래서 **다중 키 명령은 같은 슬롯 안에서만**(아니면 `CROSSSLOT`) 되고 DB 는 0 번뿐이다. 클라이언트(redis-py `RedisCluster`) 가 슬롯 맵을 들고 라우팅한다. 마스터가 죽으면 과반 마스터가 FAIL 로 확정한 뒤 그 복제본이 선출로 승격되고(실측 4~5 초), 기본 `cluster-require-full-coverage yes` 에선 그 사이 **모든** 슬롯이 `CLUSTERDOWN` 이다.

## 핵심 개념

### 슬롯과 토폴로지
- `CLUSTER KEYSLOT k` = `CRC16(k) mod 16384`(redis-py `redis.crc.key_slot`). `{tag}`: 첫 `{` 와 그 다음 `}` 사이가 비어 있지 않으면 그 부분만 해시 → `user:{42}:name` 과 `order:{42}` 는 같은 슬롯, `{}x` 는 전체, `{{a}}b` 는 `{a`.
- 보기: `CLUSTER INFO`(state/slots_assigned/known_nodes/size/current_epoch), `CLUSTER NODES`(한 줄 `id ip:port@busport flags master-id ping pong epoch state slots…`, 버스 포트 = 포트 + 10000, 전통 방식 이동 중엔 `[slot->-id]`/`[slot-<-id]`), `CLUSTER SHARDS`(7.0+, 샤드별 slots/nodes/role/health), `CLUSTER SLOTS`, `CLUSTER MYID`/`MYSHARDID`, `CLUSTER COUNTKEYSINSLOT`/`GETKEYSINSLOT`, `CLUSTER SLOT-STATS SLOTSRANGE a b`(8.0+, 슬롯별 key-count). `redis-cli --cluster check host:port` 가 커버리지/합의를 점검한다.
- 노드 상태는 `nodes.conf` 에 노드가 직접 쓴다(설정 파일은 읽기 전용이어도 된다). `SELECT` 는 `not allowed in cluster mode`.

### 리다이렉션
- `MOVED slot host:port`: 슬롯 맵이 바뀌었다는 뜻. 클라이언트는 맵을 갱신하고 그쪽으로 다시 보낸다(redis-py `MovedError.slot_id/host/port`).
- `ASK slot host:port`: 전통 방식 슬롯 이동 중 "그 키는 이미 넘어갔으니 목적지에 `ASKING` 을 먼저 보내고 한 번만 물어봐". 맵은 안 바뀐다. 목적지에 `ASKING` 없이 가면 (아직 주인이 아니라) `MOVED` 로 되돌려 보낸다. `ASKING` 은 다음 한 명령에만 적용되므로 같은 연결(파이프라인)로 보낸다.
- 복제본은 기본 `MOVED`. 연결에 `READONLY` 를 보내면 자기 마스터 슬롯의 읽기를 (stale 가능) 받아 주고 쓰기는 여전히 `MOVED`. `READWRITE` 로 해제.
- `CROSSSLOT Keys in request don't hash to the same slot`: MGET/MSET/Lua(KEYS)/MULTI 안 명령 모두. MULTI 안에서 다른 노드 슬롯이면 `MOVED` 가 큐잉 오류로 들어가 `EXEC` 가 EXECABORT.

### redis-py RedisCluster
- 아무 노드 하나로 시작해 `CLUSTER SLOTS/SHARDS` 로 **슬롯 → 노드 캐시**(`nodes_manager.slots_cache`, 16384 항목) 를 만들고 키의 슬롯으로 노드를 고른다. `MOVED`/연결 오류/`CLUSTERDOWN` 을 받으면 토폴로지를 다시 읽고 재시도한다(기본 `retry` 10 회 + 지수 백오프, `CLUSTERDOWN` 마다 0.25 초 대기).
- `mget(k1,k2)` 는 슬롯이 다르면 `RedisClusterException: MGET - all keys must map to the same key slot`, `mget_nonatomic` 은 슬롯별로 나눠 보낸다. 해시태그를 쓰면 다중 키·Lua·MULTI 가 된다.
- `pipeline()` 은 명령을 노드별로 묶어 보내고 결과를 원래 순서로 합친다 — **트랜잭션이 아니다**. `target_nodes=RedisCluster.ALL_NODES|PRIMARIES|REPLICAS|RANDOM` 으로 `dbsize`/`keys`/`flushall` 같은 키 없는 명령을 보낼 곳을 고른다.
- 복제본 읽기: `load_balancing_strategy=LoadBalancingStrategy.ROUND_ROBIN_REPLICAS|RANDOM_REPLICA|ROUND_ROBIN`(`read_from_replicas=True` 는 deprecated) → 복제본 연결에 `READONLY` 를 보내고 읽기 명령을 분산한다(ROUND_ROBIN_REPLICAS 는 복제본만: 20 번 GET 이 모두 복제본으로).
- sharded pub/sub(7.0+): 채널도 슬롯에 매핑되어 `SSUBSCRIBE`/`SPUBLISH` 는 그 샤드 안에서만 전달된다(다른 노드에 `SPUBLISH` → `MOVED`, redis-py `rc.pubsub().ssubscribe` + `get_sharded_message`). 일반 `PUBLISH` 는 클러스터 버스로 모든 노드에 퍼져 어느 노드의 구독자든 받는다(반환값은 그 노드의 구독자 수).

### 슬롯 이동
- 전통 방식(`redis-cli --cluster reshard` 가 하는 일): 목적지 `CLUSTER SETSLOT s IMPORTING <src>` → 원본 `SETSLOT s MIGRATING <dst>` → 원본에서 `CLUSTER GETKEYSINSLOT` + `MIGRATE host port "" 0 timeout KEYS …`(직렬화해 보내고 원본에서 삭제, 그동안 원본은 블로킹) 반복 → 양쪽(목적지 먼저) `SETSLOT s NODE <dst>` → 가십으로 전파. 이동 중 원본의 없는 키는 `ASK`.
- **8.2+ 원자적 슬롯 이동(Atomic Slot Migration)**: 목적지에서 `CLUSTER MIGRATION IMPORT start end …` 한 번. 노드끼리 스냅샷 + 증분 스트림(`SYNCSLOTS`, RDB channel) 으로 옮기고 마지막에 원본 쓰기를 잠깐 멈춘(`write_pause_ms`) 뒤 소유권을 넘긴다. `ASK` 단계가 없고 클라이언트는 끝난 뒤 `MOVED` 만 본다. `CLUSTER MIGRATION STATUS ID <task>|ALL`(양쪽에 import/migrate 작업으로 보임: state/phase/snapshot_total_keys/incremental_lag_bytes/last_error), `CANCEL`. 슬롯 1 개 키 1 개는 수 ms.

### 장애와 failover
- 마스터가 죽으면 다른 노드가 `cluster-node-timeout`(실험 3 초) 동안 PONG 을 못 받아 **PFAIL**(`fail?`) → 과반 마스터의 가십으로 **FAIL** 확정 → 그 복제본이 `Start of election delayed`(500 ms + 랜덤 + 랭크 × 1 초) 뒤 과반 마스터의 표(`Failover auth granted`) 를 받아 승격, `configEpoch` 를 올린다(kill → 승격 실측 4.3~4.9 초). 옛 마스터가 돌아오면 더 높은 epoch 에 져서 `Reconfiguring myself as a replica of` 새 마스터.
- `cluster-require-full-coverage yes`(기본): 어떤 슬롯이든 FAIL 노드 것이면 **모든 노드가 모든 명령에 `CLUSTERDOWN The cluster is down`**(FAIL 확정 → 승격 사이 ≈ 1 초). 재시도 없는 클라이언트는 죽은 샤드 키에 `ConnectionError` 수백 건 + 다른 샤드 키에도 `ClusterDownError` 를 본다. 기본 redis-py 는 재시도로 거의 다 숨긴다(오류 0~1 건, 호출이 몇 초 막힐 뿐). 유실/중복은 이번엔 0 이었지만 비동기 복제라 ack 받은 쓰기가 사라지거나(복제 전 사망) 응답 못 받은 재시도가 두 번 적용될 수 있다.
- `cluster-require-full-coverage no`: 샤드(마스터 + 복제본) 가 통째로 죽어도 `cluster_state:ok` 로 나머지 슬롯은 서비스. 죽은 샤드의 키는 `CLUSTERDOWN Hash slot not served` 가 아니라 **죽은 주인에게 `MOVED`** → 연결 거부. 돌아오면 그대로 주인(아무도 안 가져감). 단, 마지막 스냅샷 뒤의 쓰기는 복제본이 있어도 사라진다(RDB 만, 둘 다 kill). 설정을 되돌려도 상태는 다음 토폴로지 이벤트 때 다시 계산된다.
- `cluster_slots_pfail`/`cluster_slots_fail`, `cluster_current_epoch`/`cluster_my_epoch`. `cluster-replica-validity-factor`, `cluster-allow-reads-when-down`, `CLUSTER FAILOVER [FORCE|TAKEOVER]`(수동).

## 헷갈렸던 점 / 함정
- 승격 직후 `CLUSTER SHARDS` 에는 같은 샤드 안에 죽은 옛 마스터(role master, health fail) 와 새 마스터가 **둘 다 master** 로 나온다. 주인을 고를 땐 health 도 본다.
- redis-py 는 `execute_command("CLUSTER INFO")`(한 토큰) 는 dict 로 파싱하지만 `("CLUSTER", "INFO")` 는 문자열 그대로다. `CLUSTER SHARDS`/`SLOT-STATS`/`MIGRATION STATUS` 는 dict/list 로 온다. `CLUSTER SETSLOT`/`MIGRATE` 는 `"OK"` 문자열, `ASKING` 은 `True`.
- 전통 방식 이동을 하다 실패하면 IMPORTING/MIGRATING 상태가 남는다 → `SETSLOT s STABLE`. 슬롯을 넘긴 노드는 그 슬롯의 키를 지운다.
- host 네트워크를 쓰는 이유: 노드가 가십으로 알리는 주소(컨테이너 IP) 로 호스트 클라이언트가 `MOVED` 를 따라가야 한다. 재부팅 뒤엔 노드들이 서로 다시 찾는 데 몇 초 걸리므로 cluster-init 이 바로 "not ok" 로 포기하면 안 된다.
- 8.x 는 TLS 없는 클러스터 버스를 기본 거부한다(`cluster-bus-port-protected-mode no` 로 127.0.0.1 에만).

## 오해 → 실제
- 오해: `{{a}}b` 의 태그는 `a` 다 → 실제: 첫 `{` 와 그 다음 `}` 사이 = `{a`.
- 오해: 샤드가 통째로 죽으면(`full-coverage no`) 그 슬롯은 `CLUSTERDOWN Hash slot not served` → 실제: 죽은 주인에게 `MOVED`. "not served" 는 주인이 없는 슬롯.
- 오해: `cluster-require-full-coverage` 를 바꾸면 `cluster_state` 가 바로 바뀐다 → 실제: 다음 상태 재계산(노드 플래그 변화 등) 때 반영.
- 오해: 기본 redis-py 클라이언트는 failover 동안 오류를 쏟아낸다 → 실제: 재시도/토폴로지 갱신으로 거의 다 삼킨다(1 건). 오류를 보려면 `retry=Retry(NoBackoff(), 0)`.
- 오해: 죽은 샤드가 돌아오면 복제본이 있었으니 데이터는 그대로다 → 실제: 둘 다 kill 이면 마지막 RDB 이후 쓰기는 사라진다.

## 대응 테스트
- [tests/test_12_cluster.py](../tests/test_12_cluster.py)

## 참고
- https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/
- https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/
- https://redis.io/docs/latest/commands/cluster-migration/ , https://redis.io/docs/latest/commands/cluster-setslot/ , https://redis.io/docs/latest/commands/cluster-shards/
- https://redis.readthedocs.io/en/stable/clustering.html
