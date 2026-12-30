# 15. 운영과 데이터 엔지니어링 연계

**한 줄 요약**: 운영은 `INFO`(섹션별 메트릭) 와 `CONFIG`(런타임 변경, 7.0+ 여러 개를 원자적으로) 로 보고 고치고, 백업은 RDB 파일 복사·`redis-cli --rdb`·`DUMP/RESTORE`·`MIGRATE` 세 층위다. 흔한 장애는 fork 지연(`latest_fork_usec`), noeviction OOM(쓰기만 거부), 연결 폭주(연결당 ~1 KB + 버퍼) 다. 캐시 패턴의 핵심은 미스 순간의 스탬피드를 `SET NX` 적재권으로 막는 것이고, **Redis 를 Kafka 대신 쓸 수 있는 경우** 는 "보존 기간이 짧고(길이/ID 로 잘라도 되고), 데이터가 메모리에 들어가고, 소비자 그룹의 at-least-once 면 충분하고, 파티션 병렬성이 필요 없을 때" 다.

## 핵심 개념

### INFO 와 CONFIG
- `INFO [section]`: `server`/`clients`/`memory`/`persistence`/`stats`/`replication`/`cpu`/`modules`/`errorstats`/`cluster`/`keyspace`/`keysizes`(8.0+, 타입별 크기 분포). `INFO` 기본은 `commandstats`/`latencystats` 를 뺀 것, `all` 은 포함, `everything` 은 모듈 섹션까지 → 항목 수 238 < 282 < 312. `keyspace` 는 `db0:keys=…,expires=…,avg_ttl=…,subexpiry=…`(redis-py 는 dict). 모니터링은 보통 `used_memory`/`mem_fragmentation_ratio`, `connected_clients`/`blocked_clients`, `instantaneous_ops_per_sec`, `keyspace_hits/misses`, `evicted_keys`/`expired_keys`, `rejected_connections`, `latest_fork_usec`, `rdb_last_bgsave_status`/`aof_last_write_status`, `master_link_status`/`master_last_io_seconds_ago` 를 긁는다(redis_exporter).
- `CONFIG GET pattern`(glob, `maxmemory*` 5 개), `CONFIG SET k v [k v …]`(7.0+, 하나라도 틀리면 **전부 안 바뀐다**), `CONFIG RESETSTAT`(stats/commandstats/errorstats/latencystats 초기화), `CONFIG REWRITE`(설정 파일에 되쓰기 — 이 실습은 `:ro` 마운트라 `Permission denied`, 즉 런타임 변경은 재시작하면 사라진다). 모듈은 `MODULE LIST`(JSON/search/bf/timeseries/vectorset 5 개 내장).

### 백업과 복원의 세 층위
1. **RDB 파일 복사**: `BGSAVE` 뒤 `dump.rdb` 를 복사해 새 서버의 `dir` 에 두면 **TTL 까지** 그대로 복원된다(이 실습은 컨테이너 안 보조 서버 6380 으로 확인). 실행 중인 서버에서 받아 오려면 `redis-cli --rdb <file>` 이 복제 프로토콜(`SYNC`, `REPLCONF rdb-only 1`) 로 RDB 를 받는다 → `redis-check-rdb` 로 검증. 운영 백업은 보통 `BGSAVE` 스케줄 + 파일을 S3 등으로 복사다.
2. **키 단위 `DUMP`/`RESTORE`**: `DUMP key` → 바이너리(타입 바이트 + 값 + RDB 버전 2 바이트 + CRC64 8 바이트, 5 자 문자열이 13 바이트), `RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME] [FREQ]`. 같은 키가 있으면 `BUSYKEY`, 다른 버전/깨진 페이로드는 `DUMP payload version or checksum are wrong`. redis-py 는 bytes 클라이언트(`decode_responses=False`) 로 받아야 한다.
3. **`MIGRATE host port key|"" db timeout [COPY] [REPLACE] [KEYS k…]`**: 원본이 DUMP → 대상에 RESTORE → 성공하면 원본 DEL 을 한 명령으로 한다(기본은 **이동**, `COPY` 는 복사, TTL 유지). 대상에 키가 있으면 `Target instance replied with error: BUSYKEY`, 없는 키는 `NOKEY`, 대상이 안 열리면 `IOERR`(원본은 남는다). 12장의 전통 슬롯 이동이 이걸 쓴다. 더 큰 이동(클러스터 간, 다운타임 없이)은 RIOT/`redis-shake` 같은 도구나 복제 연결을 쓴다.

### 흔한 장애
- **fork 지연**: BGSAVE/AOF rewrite 마다 fork 하고 `INFO stats` 의 `latest_fork_usec` 에 남는다. 데이터가 크고(페이지 테이블 복사) THP 가 켜져 있으면 수십~수백 ms 동안 모든 명령이 멈춘다(07장 LRU 함정, 09장). 대응: THP off, 메모리 여유(COW), 복제본에서 백업.
- **OOM**: `maxmemory` 를 넘기면 `noeviction` 에서는 쓰기만 `OOM command not allowed when used memory > 'maxmemory'`(redis-py `OutOfMemoryError`, `errorstat_OOM`) 이고 읽기/삭제는 된다. eviction 정책을 두면 조용히 키가 사라진다(07장). 둘 중 뭐가 "장애" 인지는 용도(캐시 vs 저장소) 가 정한다. 컨테이너 OOM-kill 은 다른 문제: `maxmemory` 는 데이터만 세고 fork COW·클라이언트 버퍼·단편화는 바깥이라 cgroup 한도보다 넉넉히 작게 둔다.
- **연결 폭주**: 연결 100 개를 더 열면 `connected_clients`/`total_connections_received` 가 그만큼 오르고 `MEMORY STATS` 의 `clients.normal`(= `INFO memory` 의 `mem_clients_normal`) 이 는다. 이 값은 clientsCron 이 연결을 조금씩 돌며 재계산하므로 몇 초 동안 수십 KB~MB 사이를 오르내린다 — 놀고 있는 연결 하나는 ~1 KB 안팎이고 질의/출력 버퍼는 쓸 때 커진다(13·14장). 한도는 `maxclients`(13장) 이고 정리는 `CLIENT KILL`(ID/ADDR/USER/TYPE/`SKIPME`/`MAXAGE`). 원인은 거의 애플리케이션의 풀 설정(풀 없이 요청마다 연결, 누수) 이라 `CLIENT LIST` 의 `name`/`addr`/`age`/`cmd` 로 범인을 찾는다.

### JSON 과 검색 (Redis 8 내장 모듈)
- `JSON.SET key $ '{…}'`(키 타입 `ReJSON-RL`), JSONPath 로 부분 읽기/갱신: `JSON.GET key $.addr.city`, `JSON.NUMINCRBY key $.age 1`, `JSON.ARRAPPEND`, `JSON.TYPE`. **JSONPath(`$…`) 결과는 항상 리스트** 다(여러 경로를 주면 경로별 dict). 해시로 평탄화하기 싫은 중첩 문서에 쓴다.
- `FT.CREATE idx ON JSON PREFIX 1 learn:15:doc: SCHEMA $.name AS name TEXT $.age AS age NUMERIC $.addr.city AS city TAG`: 접두사의 기존 문서를 비동기로 색인하고(`FT.INFO` 의 `indexing`/`num_docs`) 이후 쓰기는 바로 반영된다. `FT.SEARCH idx '@age:[30 35]' RETURN 2 name age`, `@city:{seoul|busan} SORTBY age DESC`, 접두 검색 `ali*`, `FT.AGGREGATE idx * GROUPBY 1 @city REDUCE COUNT 0 AS n REDUCE AVG 1 @age AS avg`. `FT.DROPINDEX`(`DD` 를 주면 문서까지 삭제). 색인은 메모리를 따로 먹고 메인 스레드에서 돈다 — 운영 DB 의 보조 인덱스 수준으로만 쓴다(본격 검색은 OpenSearch/Elasticsearch).

### 캐시 패턴
- **cache-aside**: `GET` 미스 → 원천 조회 → `SET … EX`. 쓰기는 원천 갱신 뒤 캐시 **삭제**(갱신 아님: 순서 경쟁으로 오래된 값이 남는다).
- **스탬피드**: 인기 키가 만료된 순간 동시 요청 10 개가 전부 원천을 때린다(측정: 원천 10 번 호출). `SET lock NX PX` 로 적재권을 하나만 주고 나머지는 잠깐 기다렸다 다시 `GET` 하면 1 번(결과는 모두 같은 값). 변형: 만료 직전 확률적 조기 재계산(XFetch), 옛 값을 잠깐 더 주는 stale-while-revalidate, 만료 시각에 jitter.
- **레이트 리미터**: 고정 윈도는 `INCR key:<window>` + `EXPIRE`(파이프라인/MULTI 로 묶는다, 경계에서 2 배 허용되는 약점), 슬라이딩 윈도는 ZSET 에 타임스탬프를 넣고 `ZREMRANGEBYSCORE` 로 윈도 밖을 지운 뒤 `ZCARD`(정확하지만 요청마다 멤버 하나). 둘 다 Lua/Function 으로 묶으면 원자적(08장).
- **분산 락(redis-py `Lock`)**: `SET key <uuid 토큰> NX PX timeout` 으로 잡고, 해제/연장은 Lua 로 "값이 내 토큰일 때만" DEL/PEXPIRE → 남의 락을 못 푼다(`LockError: Cannot release a lock that's not owned`). `blocking_timeout` 동안 재시도, `extend(n)` 은 기본 `replace_ttl=False` 라 남은 시간에 **더한다**, `owned()`/`locked()`. 단일 노드 락은 failover 때 두 주인이 생길 수 있다(Redlock 논쟁) — 정합성이 중요하면 fencing token 이나 DB 락을 쓴다.

### Pub/Sub vs Streams vs Kafka/RabbitMQ, 그리고 Valkey
| | Pub/Sub | Streams | Kafka | RabbitMQ |
|---|---|---|---|---|
| 보존 | 없음(구독자 없으면 버림, at-most-once) | 있음. `MAXLEN`/`MINID` 로 잘라 냄(ID 가 ms 라 시간 기준 가능), 메모리 | 디스크, 시간/크기 retention, 재생 자유 | 큐에 ack 될 때까지(스트림 큐는 보존) |
| 소비 모델 | fan-out, 상태 없음 | consumer group: 그룹별 독립 커서, 그룹 안 분배, pending/ack/`XAUTOCLAIM` (at-least-once) | consumer group, 파티션 단위 분배·순서, 오프셋 커밋 | 경쟁 소비자, ack/nack, 라우팅(exchange) |
| 순서/병렬 | 채널 안 순서 | 스트림 하나 = 순서 하나(파티션 없음, 샤딩은 키로 직접) | 파티션별 순서, 파티션 수만큼 병렬 | 큐 안 순서(단일 소비자일 때) |
| 내구성 | 없음 | RDB/AOF(비동기 복제, 09~10장) | 복제 ISR, acks=all | quorum 큐 Raft |
| 잘라낸 데이터 | – | pending 에 ID 만 남고 본문은 빈 dict | 오프셋 범위 밖은 `OffsetOutOfRange` | – |
- Redis Streams 가 Kafka 를 대신해도 되는 경우: 이벤트량이 메모리에 들어가고 보존이 짧아도 되며(또는 소비 즉시 잘라도 되며), 소비자 몇 개의 at-least-once 면 충분하고, 이미 Redis 가 있어 운영 부담을 안 늘리고 싶을 때(작업 큐, 알림, 최근 N 건 피드, CDC 버퍼). 반대로 장기 보존·재생, 수십 파티션 병렬, 정확히 한 번(트랜잭션), 수백 MB/s 처리량이면 Kafka(kafka 주제). 요청-응답/복잡한 라우팅/우선순위/TTL 큐는 RabbitMQ(rabbitmq 주제).
- **Valkey**: 2024 년 Redis 라이선스 변경 때 Linux Foundation 이 7.2.4 에서 포크한 BSD 호환 서버. RESP/명령/RDB 포맷이 호환돼 redis-py 그대로 붙고, 8.x 에서 멀티스레드 I/O·새 해시테이블 등 독자 기능이 추가됐다. Redis 는 8.0 에서 AGPLv3 를 추가해 다시 오픈 소스가 됐고 JSON/검색 같은 모듈을 내장했다 — 모듈을 쓰면 Valkey 로 못 옮기고, 반대로 Valkey 전용 기능도 생기는 중이다(이 장은 Valkey 를 띄우지 않았다).

## 헷갈렸던 점 / 함정
- redis-py `xtrim(minid=…)`/`xadd(maxlen=…)` 의 기본은 `approximate=True`(`~`) 라 radix 노드 단위로만 잘라 작은 스트림에선 0 개가 지워진다. 정확히 자르려면 `approximate=False`.
- `DUMP` 는 바이너리라 `decode_responses=True` 클라이언트로 부르면 `UnicodeDecodeError`. `rb`(bytes) 로.
- redis-py `migrate(host, port, keys, destination_db, timeout, copy=, replace=)` 의 세 번째 인자가 키(리스트 가능) 다.
- `FT.CREATE` 직후 검색하면 기존 문서가 아직 안 보일 수 있다(`FT.INFO` 의 `indexing` 0 까지 대기).
- `clients.normal`/`mem_clients_normal` 은 cron 이 증분 재계산하는 값이라 순간값으로 연결당 메모리를 계산하면 틀린다(첫 측정 0 → 1.7 MB → 0.7 MB 로 흔들렸다). 연결 하나의 실제 사용량은 `CLIENT LIST` 의 `tot-mem` 으로 본다. 버퍼가 커진 연결은 수십 MB 도 된다.

## 오해 → 실제
- 오해: `Lock.extend(5)` 는 TTL 을 5 초로 다시 맞춘다. → 실제: 기본 `replace_ttl=False` 라 남은 시간에 5 초를 **더한다**(5 초 남은 락이 10 초). 다시 맞추려면 `replace_ttl=True`.
- 오해: 연결 100 개면 `clients.normal` 이 바로 수백 KB 늘어 연결당 비용을 읽을 수 있다. → 실제: 직후엔 0~80 KB, 1 초 뒤 1.7 MB, 다시 0.7 MB 로 흔들린다(cron 증분 재계산). 연결당 비용은 `CLIENT LIST` 의 `tot-mem` 으로 봐야 한다.
- 오해: `XTRIM MINID` 로 방금 추가한 ID 보다 오래된 2 개가 지워진다. → 실제: redis-py 기본 `~`(approximate) 라 0 개. `approximate=False` 로 2 개.
- 오해(예측 맞음): 다중 `CONFIG SET` 은 전부 아니면 전무, `MIGRATE` 는 TTL 을 들고 이동하며 원본을 지운다, 정확한 `MAXLEN 3` 은 최신 3 개를 남긴다, 락 없는 cache-aside 는 동시 미스마다 원천을 때린다.

## 테스트
- [tests/test_15_operations_integration.py](../tests/test_15_operations_integration.py)

## 참고
- https://redis.io/docs/latest/commands/info/ , https://redis.io/docs/latest/commands/config-set/
- https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/ (백업), https://redis.io/docs/latest/develop/tools/cli/ (`--rdb`)
- https://redis.io/docs/latest/commands/dump/ , https://redis.io/docs/latest/commands/restore/ , https://redis.io/docs/latest/commands/migrate/
- https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/ (fork), https://redis.io/docs/latest/operate/oss_and_stack/management/admin/
- https://redis.io/docs/latest/develop/data-types/json/ , https://redis.io/docs/latest/develop/ai/search-and-query/ (FT.CREATE/SEARCH/AGGREGATE)
- https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/ , https://redis.readthedocs.io/en/stable/lock.html
- https://redis.io/docs/latest/develop/data-types/streams/ , https://redis.io/docs/latest/develop/pubsub/
- https://valkey.io/ , https://redis.io/blog/agplv3/ (라이선스)
