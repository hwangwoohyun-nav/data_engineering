# Aerospike

한 줄 요약: **플래시(SSD) 에 최적화된 분산 키-값 저장소**. 레코드를 20바이트 digest 로 4096 파티션에 해시해 노드에 나누고(마스터/복제본), 인덱스는 메모리에·데이터는 SSD 에 두는 Hybrid Memory Architecture 로 서브밀리초 지연과 PB 급 용량을 동시에 노린다. 광고/핀테크의 유저 프로필·피처 스토어·세션/캐시 자리에 Redis 나 Cassandra 대신 들어가는데, "AP 모드의 쓰기가 사라지는 경우", "삭제가 되살아나는 경우(CE)", "TTL/eviction 이 언제 도는지", "CDT 연산이 어디까지 원자적인지" 가 운영 사고의 단골이라 배운다.

- 버전: 서버 `aerospike/aerospike-server:8.2.0.2` (Community Edition, `docker-compose.yml` 로 고정), 도구 `aerospike/aerospike-tools:14.0.0`(aql/asadm/asinfo/asbench/asconfig) + `aerospike/aerospike-asbackup`(asbackup/asrestore 4.6.0, tools 14 부터 분리·deprecated) + `aerospike/aerospike-prometheus-exporter`, 클라이언트 `aerospike==20.0.0` (Python, C 클라이언트 래퍼; `pyproject.toml`/uv.lock 으로 고정, 15장 비교용 `redis==8.2.1`), Python 3.12
- CE 한계 (EE 전용이라 이 주제에서 **못 보는** 것): Strong Consistency, 트랜잭션(8.0), ACL/TLS/LDAP, XDR, rack awareness, durable delete, fast restart, 압축, 네임스페이스 2개·8 노드 한도. 노트에서 "EE 전용" 으로 표시하고 동작은 공식 문서로만 설명한다.
- 단일 노드: `docker compose up -d --wait` (`127.0.0.1:13000`, 네임스페이스 `test`(파일 기반 device 엔진, `.aerospike/single/`) 와 `mem`(메모리 엔진)). 내리기: `docker compose down -v`
- 10~11장 클러스터: `docker compose --profile cluster up -d --wait` (`127.0.0.1:13010/13020/13030`, replication-factor 2, bridge 네트워크라 `alternate-access-address 127.0.0.1` 을 광고하고 클라이언트는 `use_services_alternate=True`). 없으면 그 장만 skip
- 도구: `docker compose run --rm tools aql -h aerospike`, `docker exec learn-aerospike asinfo -v "namespace/test"`, `docker exec learn-aerospike asadm -e "info"`
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 테스트는 `learn_NN_<uuid>` 셋을 만들고 끝나면 truncate 한다. 설정을 바꾼 테스트는 되돌린다.
- 공식 문서: https://aerospike.com/docs/database/ , 아키텍처: https://aerospike.com/docs/database/learn/architecture/ , Python 클라이언트: https://aerospike-python-client.readthedocs.io/ , info 명령 레퍼런스: https://aerospike.com/docs/database/reference/info/

## 목차

네 묶음으로 간다. **데이터 모델과 단일 레코드 연산** (00~03: 환경/네임스페이스·셋·digest, CRUD 와 generation/TTL/키 정책, operate 원자 연산, List/Map CDT) → **다중 레코드 접근** (04~07: 배치, Expressions, 보조 인덱스/쿼리, UDF/백그라운드 잡) → **단일 노드 수명 주기** (08~09: TTL/eviction/stop-writes, 저장 엔진·영속성·defrag) → **분산과 운영** (10~15: 클러스터/파티션, 장애와 AP 일관성, 클라이언트 정책/오류, 운영 도구/관측/백업, 모델링 패턴, 성능 측정과 Redis 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 데이터 모델](notes/00-setup.md) | docker CE 단일 노드, namespace/set/record/bin/key/digest(RIPEMD-160), 키는 기본 저장 안 됨(digest 만), info 프로토콜(`build`/`namespaces`/`sets`/`statistics`), asinfo/asadm/aql, 노드 ID 구조, 두 저장 엔진(`device` 파일 vs `memory`), CE 한계 목록, Python 클라이언트 20 연결/정책 | `get` 으로 읽은 레코드의 키가 왜 `None` 인가? | ✅ |
| 01 | [레코드 CRUD 와 메타데이터](notes/01-records-crud-metadata.md) | `put`/`get`/`select`/`exists`/`remove`/`remove_bin`/`touch`, bin 타입(int/float/str/bytes/bool/list/map/GeoJSON), `gen` 정책(EQ/GT → CAS), `exists` 정책(CREATE_ONLY/UPDATE_ONLY/REPLACE), TTL 은 정책으로(20.0 에서 `meta["ttl"]` 제거), `key` 정책 SEND 로 키 저장, bin 이름 한도, 마지막 bin 삭제 = 레코드 삭제, 직렬화(SERIALIZER_NONE 과 pickle) | generation 으로 lost update 를 막을 수 있나? | ✅ |
| 02 | [operate 와 원자 연산](notes/02-operate-atomic.md) | `operate`/`operate_ordered` 로 읽기+쓰기 한 왕복(원자성), `increment`/`append`/`prepend`, 8.2 문자열 연산(`string_operations`), 비트 연산(`bitwise_operations`), HLL 연산, 같은 bin 에 두 번 읽기, 연산 결과 형태, generation 과 결합, 동시 increment 경쟁 없음 | 두 클라이언트가 동시에 read-modify-write 하면? | ✅ |
| 03 | [List/Map CDT 와 중첩 컨텍스트](notes/03-cdt-list-map.md) | 리스트 append/insert/pop/remove_by_rank/범위, 정렬 리스트(ORDERED), 맵 put/increment/remove_by_key/by_value/by_rank/by_index, 맵 순서(UNORDERED/KEY_ORDERED/KEY_VALUE_ORDERED), 반환 타입(VALUE/KEY/RANK/COUNT/INVERTED), `ctx` 로 중첩 경로, 랭킹 Top-N 패턴, 쓰기 플래그(ADD_UNIQUE/NO_FAIL/PARTIAL), 중첩 깊이 64 한도(8.2) | 맵 연산은 레코드 전체를 다시 쓰나? | ✅ |
| 04 | [배치](notes/04-batch.md) | `batch_read`/`batch_write`/`batch_operate`/`batch_remove`/`batch_apply`, `BatchRecords` 와 레코드별 result code(없는 키는 2), 레코드별 정책/표현식, 노드별 분배(`get_node_names` 와 비교), `concurrent`/`respond_all_keys`, 개별 `get` 100번 vs 배치 1번 지연 비교, 배치 쓰기의 비원자성(일부만 실패) | 배치 쓰기는 트랜잭션인가? | ✅ |
| 05 | [Expressions](notes/05-expressions.md) | 필터 표현식(`expressions` 정책: bin/메타데이터 `TTL`/`LastUpdateTime`/`RecordSize`/`SetName` 조건, 불만족이면 `FilteredOut` 27), 연산 표현식(`expression_operations` read/write 로 계산 결과 저장), 리스트/맵 표현식, ICU regex(8.2), 맵 동등 비교(8.2), `error_detail_verbosity` 구조화 오류(8.2), 표현식 base64 | 조건부 쓰기를 클라이언트 if 문 대신 어디서 해야 하나? | ✅ |
| 06 | [보조 인덱스와 쿼리](notes/06-secondary-index-query.md) | `index_single_value_create`(integer/string/blob/geo2dsphere, 19.1 통합 API, `INDEX_NUMERIC` 제거), equals/range/`geo_within_radius` 조건, CDT 인덱스(list/map keys/values + ctx), 표현식 인덱스(8.1), 셋 인덱스(`index_set_create`), `sindex-list` 의 `type=integer`, 인덱스 없는 where 가 스캔으로 떨어지는 8.2 옵티마이저(`allowScansWithWhere`), 쿼리 + 필터 표현식 + 프로젝션(`select`/operations), 파티션 필터/페이지네이션(`paginate`), `expected_duration` | where 에 인덱스가 없으면 오류인가 스캔인가? | ✅ |
| 07 | [UDF 와 백그라운드 잡](notes/07-udf-background-jobs.md) | Lua record UDF(`udf_put`/`apply`, 레코드 생성/수정/삭제, 인자/반환), 8.2 `allow-unsafe-lua=false` 샌드박스(os/io 금지), stream UDF 집계(filter/map/reduce), `query_apply`/`scan_apply` 백그라운드 잡과 `job_info`, 백그라운드 operate(`query.add_ops` + `execute_background`), `truncate` 와 LUT, UDF 와 operate 의 원자성 비교 | UDF 안에서 다른 레코드를 읽을 수 있나? | ✅ |
| 08 | [TTL, 만료, eviction, stop-writes](notes/08-ttl-expiration-eviction.md) | `default-ttl`, 레코드 TTL(-1 never/-2 default/0 default), void-time 과 `nsup-period`(만료 스레드), 만료 레코드는 읽기 시점에도 숨김, `read_touch_ttl_percent`, `apply-ttl-reductions`(8.1 zombie 방지), `evict-used-pct`/`evict-tenths-pct` 히스토그램 eviction(TTL 짧은 것부터), `stop-writes-used-pct`/`stop-writes-sys-memory-pct` → `AS_ERR_FORBIDDEN`? (실제 코드 확인), 셋별 `stop-writes-count`/`disable-eviction`, `expired_objects`/`evicted_objects` | TTL 이 지난 레코드는 즉시 사라지나? | ✅ |
| 09 | [저장 엔진과 영속성](notes/09-storage-persistence.md) | `memory` 엔진(재시작하면 빔) vs `device` 파일 엔진(재시작 뒤 cold start 로 인덱스 재구성, CE 는 fast restart 없음), write block(`flush-size`/`post-write-cache`), `max-record-size` 1MB, `data_used_bytes`/`free_wblocks`, defrag(`defrag-lwm-pct`, 덮어쓰기가 블록을 비움), `commit-to-device`, `cold-start-empty`, 삭제 레코드가 cold start 에 되살아남(CE 비durable 삭제), `index-stage-size`/`indexes-memory-budget`, 64바이트 인덱스 엔트리 | 삭제한 레코드가 재시작 뒤 돌아올 수 있나? | ✅ |
| 10 | [클러스터와 파티션](notes/10-cluster-partitions.md) | 3 노드 mesh heartbeat, `cluster_size`/`cluster_key`/principal, 4096 파티션과 digest 의 12비트, `partition-info`/`replicas` 파티션 맵, replication-factor 2 의 마스터/복제본 분포(`master_objects`/`prole_objects`), 클라이언트 tend 와 파티션 맵(`get_nodes`), `replica` 정책(MASTER/SEQUENCE/ANY/PREFER_RACK), 노드 추가 → 마이그레이션(`migrate_*`), `alternate-access-address` 와 `use_services_alternate` | 클라이언트는 어떻게 한 홉에 올바른 노드로 가나? | ✅ |
| 11 | [장애와 AP 일관성](notes/11-failure-ap-consistency.md) | 노드 `docker kill` → 남은 노드가 마스터 승격·쓰기 계속(가용성), `commit_level`(ALL/MASTER) 과 `read_mode_ap`(ONE/ALL), 복귀 뒤 마이그레이션과 `conflict-resolution-policy`(generation/last-update-time), 네트워크 분리(`docker network disconnect`) 로 split-brain → 양쪽 쓰기 → 합칠 때 한쪽 유실, 삭제 레코드 부활(복제본에서 되돌아옴, durable delete 는 EE), 복제본 수 < RF 일 때의 `unavailable` 파티션 없음(AP), SC 모드는 EE 전용(문서로만) | 네트워크가 갈라지면 어느 쪽 쓰기가 살아남나? | ✅ |
| 12 | [클라이언트 정책과 오류](notes/12-client-policies-errors.md) | 기본 정책(`get_policies`), `total_timeout`/`socket_timeout`/`max_retries`/`sleep_between_retries`, 읽기는 재시도·쓰기는 기본 0 회, `timeout_delay`, 연결 풀(`max_conns_per_node`/`min_conns_per_node`), `tend_interval` 과 노드 사라짐 감지, 예외 계층(`AerospikeError` → `RecordError` → `RecordNotFound`, `code`/`msg`/`in_doubt`), `in_doubt` 의 의미, 클라이언트 메트릭(`enable_metrics`), `cluster_name` 불일치 거부, `validate_keys` | 타임아웃 난 쓰기는 들어갔나 안 들어갔나? | ✅ |
| 13 | [운영 도구와 관측](notes/13-operations-observability.md) | `asinfo` 명령(`statistics`/`namespace/`/`sets`/`sindex-list`/`latencies:`/`histogram:`), 동적 설정 `set-config`(`get-config`), 지연 히스토그램 켜기(`enable-benchmarks-*`), `asadm` 요약/`show statistics`/`show config`, aql 조회, `log-set` 로 로그 레벨, `asbackup`/`asrestore`(셋 단위, 복원 정책 `--unique`/`--replace`), `user-agents`(8.1), `process_rss_bytes`(8.2), `health-outliers`, 클라이언트 연결 수(`client_connections`) | 운영 중 설정을 바꾸면 무엇이 재시작 없이 되나? | ✅ |
| 14 | [데이터 모델링 패턴](notes/14-data-modeling-patterns.md) | 1MB 레코드 한도와 분할(bucket) 패턴, 카운터/레이트 리미터(operate + TTL), 캐시(`exists` 정책 + TTL + `read_touch_ttl_percent`), 시계열(키 = id:시간버킷, 맵 CDT 로 범위 조회), 리더보드(정렬 맵 rank), 유니크 카운트(HLL bin `hll_operations`), 위치 검색(GeoJSON 인덱스 `geo_within_region`), 다대다(맵 bin vs 역인덱스 레코드), bool/bytes/digest-only 키 | 레코드가 1MB 를 넘으면? | ✅ |
| 15 | [성능 측정과 Redis 비교](notes/15-benchmark-comparison.md) | `asbench`(tools 이미지) 로 읽기/쓰기 처리량·지연 히스토그램, 파이썬 단건 vs 배치 vs 스레드 풀, 메모리 vs device 네임스페이스 지연, `latencies:` 로 서버 쪽 확인, Redis(`127.0.0.1:16379` 있으면) 와 같은 워크로드 비교(단일 스레드 vs 멀티코어, 자료구조 vs CDT, 복제/파티셔닝 모델, 영속성, TTL), Cassandra/DynamoDB 와의 자리 비교와 선택 기준 | Redis 대신 Aerospike 를 고르는 기준은? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 데이터 모델](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [레코드 CRUD 와 메타데이터](notes/01-records-crud-metadata.md) | [test_01_records_crud_metadata.py](tests/test_01_records_crud_metadata.py) |
| 02 | [operate 와 원자 연산](notes/02-operate-atomic.md) | [test_02_operate_atomic.py](tests/test_02_operate_atomic.py) |
| 03 | [List/Map CDT 와 중첩 컨텍스트](notes/03-cdt-list-map.md) | [test_03_cdt_list_map.py](tests/test_03_cdt_list_map.py) |
| 04 | [배치](notes/04-batch.md) | [test_04_batch.py](tests/test_04_batch.py) |
| 05 | [Expressions](notes/05-expressions.md) | [test_05_expressions.py](tests/test_05_expressions.py) |
| 06 | [보조 인덱스와 쿼리](notes/06-secondary-index-query.md) | [test_06_secondary_index_query.py](tests/test_06_secondary_index_query.py) |
| 07 | [UDF 와 백그라운드 잡](notes/07-udf-background-jobs.md) | [test_07_udf_background_jobs.py](tests/test_07_udf_background_jobs.py) |
| 08 | [TTL, 만료, eviction, stop-writes](notes/08-ttl-expiration-eviction.md) | [test_08_ttl_expiration_eviction.py](tests/test_08_ttl_expiration_eviction.py) |
| 09 | [저장 엔진과 영속성](notes/09-storage-persistence.md) | [test_09_storage_persistence.py](tests/test_09_storage_persistence.py) |
| 10 | [클러스터와 파티션](notes/10-cluster-partitions.md) | [test_10_cluster_partitions.py](tests/test_10_cluster_partitions.py) |
| 11 | [장애와 AP 일관성](notes/11-failure-ap-consistency.md) | [test_11_failure_ap_consistency.py](tests/test_11_failure_ap_consistency.py) |
| 12 | [클라이언트 정책과 오류](notes/12-client-policies-errors.md) | [test_12_client_policies_errors.py](tests/test_12_client_policies_errors.py) |
| 13 | [운영 도구와 관측](notes/13-operations-observability.md) | [test_13_operations_observability.py](tests/test_13_operations_observability.py) |
| 14 | [데이터 모델링 패턴](notes/14-data-modeling-patterns.md) | [test_14_data_modeling_patterns.py](tests/test_14_data_modeling_patterns.py) |
| 15 | [성능 측정과 Redis 비교](notes/15-benchmark-comparison.md) | [test_15_benchmark_comparison.py](tests/test_15_benchmark_comparison.py) |
