# Redis

한 줄 요약: **메모리 안의 자료구조 서버**. 키마다 문자열/해시/리스트/셋/정렬셋/스트림 같은 자료구조를 두고, 단일 스레드가 명령을 하나씩 원자적으로 처리한다. 캐시·세션·락·카운터·큐·스트림(Kafka 의 가벼운 대체) 로 어디에나 있는데, 영속성(RDB/AOF)·만료/eviction·복제/Sentinel/Cluster 가 "되는 줄 알았는데 안 되는" 운영 사고의 단골이라 배운다.

- 버전: 서버 `redis:8.12.2` (Redis Open Source 8, JSON/검색/확률/시계열/벡터셋 내장, `docker-compose.yml` 로 고정), 클라이언트 `redis-py 8.2.1` (RESP3 기본 + 레거시 응답 형태, Sentinel/Cluster 포함; `pyproject.toml`/uv.lock 으로 고정), Python 3.12
- 단일 노드: `docker compose up -d --wait` (`127.0.0.1:16379`, 비밀번호 없음, `enable-debug-command yes`). 내리기: `docker compose down -v`
- 10~11장 복제/Sentinel: `docker compose -f docker-compose.ha.yml up -d --wait` (host 네트워크, 마스터 `16390`, 복제본 `16391`/`16392`, Sentinel `26390~26392`). 12장 클러스터: `docker compose -f docker-compose.cluster.yml up -d --wait` (`17100~17105`, 마스터 3 + 복제본 3, `cluster-init` 컨테이너가 묶는다). 셋 다 동시에 띄운다. 없으면 그 장만 skip
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 테스트는 `learn:` 접두어 키를 만들고 끝나면 지운다. 설정을 바꾼 테스트는 되돌린다.
- 공식 문서: https://redis.io/docs/latest/ , 명령 레퍼런스: https://redis.io/docs/latest/commands/ , redis-py: https://redis.readthedocs.io/en/stable/

## 목차

네 묶음으로 간다. **자료구조** (00~03: 환경/RESP, 키·문자열, 컬렉션 4종과 인코딩, 비트맵/HLL/Geo/확률) → **메시징** (04~06: Streams 기초, consumer group 과 Kafka 비교, Pub/Sub·keyspace notification·client-side caching) → **단일 노드 운영의 빈자리** (07~09: 만료/eviction, 트랜잭션/Lua/Functions, 영속성 RDB/AOF) → **분산과 운영** (10~15: 복제, Sentinel, Cluster, 클라이언트/성능, ACL/보안/메모리, 운영·연계·비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 RESP 프로토콜](notes/00-setup.md) | docker 단일 노드, redis-cli, RESP2/RESP3 와 `HELLO`, redis-py 8 의 "RESP3 on the wire + 레거시 응답", `INFO`/`CONFIG GET`, DB 번호, 단일 스레드(한 명령이 모두를 막음), 내장 모듈 목록 | 느린 명령 하나가 다른 클라이언트도 막나? | ✅ |
| 01 | [키 공간과 문자열](notes/01-keys-strings.md) | `SET` 옵션(NX/XX/GET/EX/KEEPTTL/IFEQ), 인코딩(int/embstr/raw), `INCR` 원자성과 `INCREX`, `SCAN` vs `KEYS`, `DEL` vs `UNLINK`, `GETEX`/`GETDEL`/`DELEX`, `MSET`/`MSETEX`, `OBJECT`/`MEMORY USAGE`, 바이너리 안전 | `SCAN` 은 왜 같은 키를 두 번 줄 수 있나? | ✅ |
| 02 | [Hash, List, Set, Sorted Set 과 인코딩](notes/02-collections.md) | listpack → hashtable/quicklist/intset/B+tree 전환 임계값, 블로킹 pop, 해시 필드 만료(`HEXPIRE`/`HSETEX`), 셋 멤버 만료(`SEXPIRE`), ZSET 범위/랭크/`ZADD` 옵션/`ZRANGESTORE`/`ZMOVE`, 집합 연산과 `*CARD`, `HSCAN`/`SSCAN`/`ZSCAN`, `LMOVE`/`LMOVEM` | 작은 해시가 왜 메모리를 덜 먹나? | ✅ |
| 03 | [Bitmap, HyperLogLog, Geo 와 확률 자료구조](notes/03-bitmap-hll-geo-probabilistic.md) | `SETBIT`/`BITCOUNT`/`BITOP`(DIFF)/`BITFIELD`, Roaring 비트맵, `PFADD`/`PFCOUNT` 오차와 병합, `GEOADD`/`GEOSEARCH`, 내장 Bloom/Cuckoo/Count-min/Top-K/t-digest | HLL 은 왜 12 KB 로 수억 개를 세나? | ✅ |
| 04 | [Streams 기초](notes/04-streams-basics.md) | `XADD` ID 구조(ms-seq, `*` vs 명시), `MAXLEN ~`/`MINID` 트리밍, `XRANGE`/`XREVRANGE`/`XLEN`/`XINFO STREAM`, `XREAD` 블로킹과 `$`, `XDEL`/`XTRIM`, radix tree + listpack 노드(`stream-node-max-*`), 멱등 `XADD IDMP`, `XSETID` | 스트림에서 지운 엔트리는 메모리에서 바로 사라지나? | ✅ |
| 05 | [Streams consumer group 과 Kafka 비교](notes/05-streams-consumer-groups.md) | `XGROUP CREATE`(`$`/`0`/MKSTREAM), `XREADGROUP` `>` vs `0`, PEL/`XPENDING`/`XACK`, 소비자 장애 → `XCLAIM`/`XAUTOCLAIM`/`XREADGROUP CLAIM`, `XNACK`, `XACKDEL`/`XDELEX`, delivery count/lag, Kafka 와 비교(파티션 없음, 오프셋 vs PEL, 보존, 리밸런스 없음) | ack 안 하고 죽은 소비자의 메시지는 누가 가져가나? | ✅ |
| 06 | [Pub/Sub, keyspace notification, client-side caching](notes/06-pubsub-notifications-tracking.md) | `PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE` 는 fire-and-forget(구독자 없으면 유실), RESP3 push, sharded pub/sub(`SSUBSCRIBE`), `notify-keyspace-events`(expired 는 삭제 시점), `CLIENT TRACKING`(기본/BCAST/OPTIN) 과 redis-py `CacheConfig` | 구독자가 잠깐 끊겼다 돌아오면 그 사이 메시지는? | ✅ |
| 07 | [만료와 eviction](notes/07-expiration-eviction.md) | `EXPIRE` 패밀리와 NX/XX/GT/LT, lazy + active expire cycle(`hz`, `active-expire-effort`), `maxmemory` + 정책(noeviction OOM, allkeys/volatile × lru/lfu/lrm/ttl/random), 근사 LRU(`maxmemory-samples`), LFU 카운터(`OBJECT FREQ`), `BLESS`, 쓰기만 OOM, 복제본의 만료, fork 자식 동안 LRU/LFU 미갱신 | 만료된 키는 TTL 이 지나면 즉시 사라지나? | ✅ |
| 08 | [트랜잭션, Lua, Functions](notes/08-transactions-lua-functions.md) | `MULTI`/`EXEC`/`DISCARD` 큐잉, 문법 오류(EXECABORT) vs 런타임 오류(나머지 실행, 롤백 없음), `WATCH` 낙관적 락, redis-py pipeline(transaction=True/False), `EVAL`/`EVALSHA`/`SCRIPT LOAD`/NOSCRIPT, 원자성과 busy script(`SCRIPT KILL`), `redis.call` vs `pcall`, `FUNCTION LOAD`/`FCALL`, 스크립트 효과 복제 | `MULTI` 안의 명령 하나가 실패하면 나머지는 롤백되나? | ✅ |
| 09 | [영속성: RDB 와 AOF](notes/09-persistence-rdb-aof.md) | `SAVE`/`BGSAVE` + fork/COW, `save` 규칙, dump.rdb 포맷(`REDIS0017` 매직, `redis-check-rdb`), multi-part AOF(base rdb + incr + manifest), `appendfsync`, `BGREWRITEAOF`, 재시작 뒤 데이터(컨테이너 restart), 유실 창, 둘 다 켜면 AOF 로드, `DEBUG RELOAD`, `BACKUP` | AOF everysec 면 최대 몇 초를 잃나? | ✅ |
| 10 | [복제](notes/10-replication.md) | `REPLICAOF`/`ROLE`/`INFO replication`, 전체 동기(diskless)/부분 재동기(replid/offset/backlog), 비동기 복제 → `WAIT`, `replica-read-only`(READONLY 오류), 복제본의 만료(마스터가 DEL 전파, 읽을 땐 논리적 만료), `min-replicas-to-write` → NOREPLICAS, 복제본 재시작과 부분 재동기 | `SET` 이 OK 를 돌려주면 복제본에도 있나? | ✅ |
| 11 | [Sentinel](notes/11-sentinel.md) | monitor/quorum/down-after/failover-timeout, `SENTINEL MASTERS`/`REPLICAS`/`GET-MASTER-ADDR-BY-NAME`, redis-py `Sentinel.master_for`/`slave_for`, 마스터 kill → s_down/o_down → 선출 → 승격 → 클라이언트 재발견, 옛 마스터 복귀 → 복제본, 설정 되쓰기와 epoch, `+switch-master` 이벤트, failover 중 쓰기 유실, 옛 마스터 복귀 8초 창, quorum vs 과반, `replica-priority 0`, `min-replicas-to-write` | 마스터가 죽고 새 마스터가 뜨기까지 쓴 데이터는? | ✅ |
| 12 | [Cluster](notes/12-cluster.md) | 16384 슬롯/CRC16/해시태그 `{}`, `CLUSTER NODES`/`SLOTS`/`SHARDS`/`KEYSLOT`, MOVED/ASK 리다이렉션(단일 클라이언트로 관찰), CROSSSLOT, redis-py `RedisCluster`(슬롯 캐시, 다중 키 제약), 슬롯 이동(전통 SETSLOT/MIGRATE/ASK 와 8.2 원자적 `CLUSTER MIGRATION`), 마스터 kill → 복제본 승격(재시도 없는 클라이언트 vs 기본), `cluster-require-full-coverage` 와 샤드 전체 사망, DB 0 만, sharded pub/sub | 다중 키 명령은 왜 클러스터에서 실패하나? | ✅ |
| 13 | [클라이언트와 성능](notes/13-clients-performance.md) | 파이프라인 RTT 절감 측정, 연결 풀(`max_connections`), 블로킹 명령과 socket_timeout, `SLOWLOG`(CPU 시간), `LATENCY`/latency-monitor, 큰 키(`--bigkeys`/`--memkeys`/`--keystats`)/`HOTKEYS`, `redis-benchmark`, `io-threads`, `CLIENT LIST`/`KILL`/`PAUSE`, `KEYS`/큰 키 `DEL` 이 모두를 막음(`SCAN`/`UNLINK`), `CLIENT UNBLOCK`/`NO-TOUCH`, `MONITOR` 비용 | 파이프라인은 트랜잭션인가? | ✅ |
| 14 | [ACL, 보안, 메모리 관리](notes/14-acl-security-memory.md) | `ACL SETUSER`(키 패턴/명령 카테고리/채널), `ACL LOG`/`WHOAMI`/`DRYRUN`, selector/`%R~`/`%W~`, 규칙 변경이 기존 연결에 미치는 영향, aclfile vs `CONFIG REWRITE`, protected-mode/bind, requirepass = default 사용자, `MEMORY STATS`/`DOCTOR`/`PURGE`, 단편화 비율/`activedefrag`, `client-output-buffer-limit`(구독자 끊김), `proto-max-bulk-len`, redis-py `acl_setuser(enabled=)` 함정 | 메모리 단편화는 어떻게 생기고 어떻게 푸나? | ✅ |
| 15 | [운영과 데이터 엔지니어링 연계](notes/15-operations-integration.md) | `INFO` 섹션/메트릭, `CONFIG SET`/`REWRITE`, 백업/복원(RDB 복사 → 새 컨테이너), `DUMP`/`RESTORE`/`MIGRATE`, `redis-cli --rdb`, 흔한 장애(fork 지연, OOM, 커넥션 폭주), JSON/검색 맛보기(`JSON.SET`/`FT.CREATE`/`FT.SEARCH`), 캐시 패턴(cache-aside, 스탬피드 방지, 레이트 리미터, redis-py `Lock`), Pub/Sub vs Streams(보존/consumer group/trim) 와 Kafka/RabbitMQ/Valkey 비교 | Redis 를 Kafka 대신 써도 되는 경우는? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 RESP 프로토콜](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [키 공간과 문자열](notes/01-keys-strings.md) | [test_01_keys_strings.py](tests/test_01_keys_strings.py) |
| 02 | [Hash, List, Set, Sorted Set 과 인코딩](notes/02-collections.md) | [test_02_collections.py](tests/test_02_collections.py) |
| 03 | [Bitmap, HyperLogLog, Geo 와 확률 자료구조](notes/03-bitmap-hll-geo-probabilistic.md) | [test_03_bitmap_hll_geo_probabilistic.py](tests/test_03_bitmap_hll_geo_probabilistic.py) |
| 04 | [Streams 기초](notes/04-streams-basics.md) | [test_04_streams_basics.py](tests/test_04_streams_basics.py) |
| 05 | [Streams 컨슈머 그룹](notes/05-streams-consumer-groups.md) | [test_05_streams_consumer_groups.py](tests/test_05_streams_consumer_groups.py) |
| 06 | [Pub/Sub, keyspace notification, client-side caching](notes/06-pubsub-notifications-tracking.md) | [test_06_pubsub_notifications_tracking.py](tests/test_06_pubsub_notifications_tracking.py) |
| 07 | [만료와 eviction](notes/07-expiration-eviction.md) | [test_07_expiration_eviction.py](tests/test_07_expiration_eviction.py) |
| 08 | [트랜잭션, Lua, Functions](notes/08-transactions-lua-functions.md) | [test_08_transactions_lua_functions.py](tests/test_08_transactions_lua_functions.py) |
| 09 | [영속성: RDB 와 AOF](notes/09-persistence-rdb-aof.md) | [test_09_persistence_rdb_aof.py](tests/test_09_persistence_rdb_aof.py) |
| 10 | [복제](notes/10-replication.md) | [test_10_replication.py](tests/test_10_replication.py) |
| 11 | [Sentinel](notes/11-sentinel.md) | [test_11_sentinel.py](tests/test_11_sentinel.py) |
| 12 | [Cluster](notes/12-cluster.md) | [test_12_cluster.py](tests/test_12_cluster.py) |
| 13 | [클라이언트와 성능](notes/13-clients-performance.md) | [test_13_clients_performance.py](tests/test_13_clients_performance.py) |
| 14 | [ACL, 보안, 메모리 관리](notes/14-acl-security-memory.md) | [test_14_acl_security_memory.py](tests/test_14_acl_security_memory.py) |
| 15 | [운영과 데이터 엔지니어링 연계](notes/15-operations-integration.md) | [test_15_operations_integration.py](tests/test_15_operations_integration.py) |
