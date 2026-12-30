# 15. 성능 측정과 Redis 비교

**한 줄 요약**: 단건 요청은 어느 저장소든 왕복 지연(수십 us) 에 묶여 파이썬에서 2만 ops/s 쯤이고, 차이는 **서버가 코어를 얼마나 쓰느냐**(Aerospike 멀티스레드: 클라이언트 스레드를 늘리면 70만 TPS 까지 따라옴 / Redis 단일 이벤트 루프: 클라이언트를 늘려도 10만 rps 에서 멈춤) 와 **왕복을 줄이는 수단**(batch ↔ pipeline) 에서 난다. 자료구조·TTL 은 대부분 1:1 로 대응되지만 영속성·복제·파티셔닝은 모델 자체가 다르다.

## 측정값 (이 머신, 로컬 docker, 48 코어 — 절대값은 참고용, 테스트는 비율만 단정)
| 워크로드 | Aerospike CE 8.2 (device ns) | Redis 8.12 (단일 노드) |
|---|---|---|
| 부하 도구, 8 클라이언트, 100B, 읽기 80% | asbench `-z 8`: read 283k + write 71k TPS, read p50 29us / p99 ~40us | redis-benchmark `-c 8`: GET 98k rps p50 55us, SET 107k |
| 클라이언트 2 → 16 | 79k → 509k TPS (p99 43us 유지) | `-c 32` 에서도 104k rps (p50 175us 로 늘어남 = 큐잉) |
| memory 네임스페이스 | read 254k TPS, p50 29us (device 와 같다: 로컬 파일은 페이지 캐시) | (항상 메모리) |
| 10KB 오브젝트 | read 244k TPS, p50 33us (100B 의 1.1배) | — |
| 파이썬 단건 put/get | 23k / 21k ops/s | set/get 21k / 22k ops/s |
| 파이썬 100개 묶음 | batch_read 70k rec/s, batch_write 216k rec/s | pipeline GET 237k ops/s |
| 파이썬 8 스레드 get | 72k ops/s (연결 풀) | (단일 스레드 서버라 의미 적음) |

## 핵심 개념
- **asbench** (`test_asbench_thread_scaling_and_server_latency`): `-k 20000 -o S100 -w RU,80 -z N -t 3 --latency`. `hdr:` 줄은 누적(count, min, max, p50, p90, p99, p99.9, p99.99 us). 스레드 2→16 에서 총 TPS 가 2배 넘게 늘고 p99 는 ms 아래 — 서버가 병목이 아니라 클라이언트 동시성이 병목. 서버 쪽은 `latencies:hist={test}-read` 의 `>1ms%` 가 0 에 가깝다(슬라이스는 ticker 10초 단위라 벤치 뒤 다음 틱을 기다려야 값이 잡힌다).
- **메모리 vs device, 오브젝트 크기** (`test_memory_vs_device_namespace_and_object_size`): 로컬 파일 기반 device 네임스페이스는 페이지 캐시 덕에 memory 와 같은 지연이다. 진짜 SSD 에선 읽기 1회 = 디스크 I/O 1회(인덱스가 메모리라 그렇다) 가 되어 차이가 난다. 10KB 는 100B 의 1.1배 — 작은 오브젝트는 크기보다 요청 수가 비용.
- **파이썬 클라이언트 패턴** (`test_python_client_patterns`): 단건은 수만 ops/s 벽, `batch_read`/`batch_write`(`aerospike_helpers.batch.records.BatchRecords([Write(key, ops)])`) 는 3배 이상, 스레드 풀은 2배 이상(클라이언트 객체는 스레드 안전, 노드당 연결 풀 `max_conns_per_node 100`). batch_read 가 batch_write 보다 느린 건 결과 레코드 역직렬화 비용.
- **Redis 와 같은 워크로드** (`test_redis_same_workload`): 파이썬 단건은 둘이 같은 자릿수(비율 0.3~3). pipeline ↔ batch 모두 3배 이상. 서버 용량은 `io-threads 1` 인 Redis 가 ~10만 rps 에서 포화하고 Aerospike 는 스레드를 늘리는 만큼 는다 — "Redis 가 느리다" 가 아니라 **코어 하나 vs 모든 코어** 의 차이. Redis 쪽 수평 확장은 Cluster(샤딩, redis 주제 12장) 로 한다.
- **자료구조 대응** (`test_redis_data_structure_equivalents`): ZSET(`ZADD/ZREVRANGE/ZREVRANK`) ↔ KEY_VALUE_ORDERED 맵(`map_get_by_rank_range(-N)`, `RETURN_REVERSE_RANK`), 같은 답. `INCR`+`EXPIRE NX` 는 MULTI 로 묶어야 원자 ↔ `increment` 한 번(TTL 은 쓰기 정책/셋 default-ttl). `PFADD/PFCOUNT` ↔ `hll_add/hll_get_count`(둘 다 ~1% 오차). TTL 덮어쓰기: Redis `SET` 은 TTL 을 지우고(`KEEPTTL` 필요) Aerospike `put` 은 정책 ttl 로 다시 쓴다(`TTL_DONT_UPDATE` 로 유지). 둘 다 "레코드/키 단위 TTL" 이고 bin/필드 단위 TTL 은 없다.
- **모델 차이** (`test_redis_data_structure_equivalents`): Redis 는 키 공간 하나(`DBSIZE`)·단일 스레드·메모리 상주(`maxmemory-policy noeviction`, RDB `save`/AOF `appendonly` 선택)·복제는 비동기 replica(`role master`)·샤딩은 Cluster 16384 슬롯. Aerospike 는 namespace/set/record·멀티스레드·device 영속(`storage-engine=device`)·`replication-factor` 동기 복제·4096 파티션 자동 분산·`evict-used-pct` 로 TTL 있는 레코드를 먼저 비움.

## 선택 기준 (문서와 위 측정을 종합)
- **Redis 를 고른다**: 데이터가 메모리에 다 들어가고(수십 GB), 자료구조 연산(Streams, Pub/Sub, Lua, 모듈) 이 핵심이며, 단일 노드 10만 rps 면 충분하거나 Cluster 샤딩을 감당할 때. 운영이 단순하다.
- **Aerospike 를 고른다**: 데이터가 TB 급이라 메모리에 못 넣는데 지연은 1ms 아래여야 할 때(인덱스 메모리 + SSD), 노드 하나가 수십만 TPS 를 내야 할 때, 복제·파티셔닝·리밸런싱이 자동이어야 할 때, 레코드 TTL/eviction 이 핵심(광고 유저 프로필·피처 스토어·세션) 일 때. 대신 쿼리는 키/보조 인덱스뿐이고 CE 는 SC/트랜잭션/XDR 이 없다.
- **Cassandra/DynamoDB 와의 자리**: Cassandra 는 같은 AP 계열이지만 JVM·LSM 컴팩션·튜닝 부담이 크고 지연이 수 ms, 넓은 행/시계열 모델링에 강하다. DynamoDB 는 완전 관리형·서버리스(RCU/WCU 과금) 라 운영은 없지만 지연 수 ms·비용이 트래픽에 비례. Aerospike 는 "자체 운영 가능한 서브밀리초 KV" 자리다.

## 헷갈렸던 점 / 함정
- `-o S:100` 은 파싱 오류, `-o S100`. 오브젝트 스펙에 콜론 없음.
- asbench 의 마지막 `write(tps=…)` 줄은 종료 직전 잔여라 작다. 처리량은 `hdr:` 누적 count / 경과 초로 계산한다.
- 벤치 직후 `latencies:` 가 0.0 일 수 있다(슬라이스가 아직 이전 틱). `wait_for` 로 다음 틱.
- redis-benchmark 는 `key:__rand_int__` 키를 남긴다. 정리.
- 파이썬 batch_read 가 batch_write 의 1/3 인 건 결과 역직렬화(Python 객체 생성) 비용. 처리량을 잴 땐 "클라이언트 CPU" 도 병목 후보.
- Redis 쪽 수치는 redis 주제 설정(`redis.conf`, io-threads 1) 기준. `io-threads` 를 늘리면 I/O 만 병렬이고 명령 실행은 여전히 단일 스레드.

## 오해 → 실제 (테스트로 확인)
- **오해**: memory 네임스페이스가 device 보다 눈에 띄게 빠르다.
  **실제**: 로컬 파일(페이지 캐시) 에선 같다. (`test_memory_vs_device_namespace_and_object_size`)
- **오해**: Aerospike 단건 put/get 이 Redis 보다 파이썬에서 빠르다.
  **실제**: 둘 다 왕복 지연에 묶여 2만 ops/s 대로 같다. 차이는 동시성에서. (`test_redis_same_workload`)

## 대응 테스트
- [tests/test_15_benchmark_comparison.py](../tests/test_15_benchmark_comparison.py) — Redis 가 없으면 Redis 테스트 2개 skip (`cd ../redis && docker compose up -d`).

## 참고
- asbench: https://aerospike.com/docs/database/tools/asbench/
- Hybrid Memory Architecture / 플래시 최적화: https://aerospike.com/docs/database/learn/architecture/storage/ , 지연 히스토그램: https://aerospike.com/docs/database/observe/latency/
- Python 클라이언트 batch: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.batch.html , 클라이언트 설정(스레드 안전, max_conns_per_node): https://aerospike-python-client.readthedocs.io/en/latest/aerospike.html
- Redis 벤치마크·스레딩 모델: https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/benchmarks/ , Redis Cluster: https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/
- Aerospike 가 설명하는 Redis 비교: https://aerospike.com/compare/redis-vs-aerospike/ , Cassandra 비교: https://aerospike.com/compare/cassandra-vs-aerospike/ (벤더 자료이므로 수치는 위 측정으로 확인)
