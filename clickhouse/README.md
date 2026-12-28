# ClickHouse

한 줄 요약: ClickHouse 는 **컬럼 저장 + 벡터화 실행 + MergeTree 스토리지 엔진** 으로 "쓴 데이터는 안 고치고(append) 빨리 읽는다" 에 올인한 분석 DB 다. INSERT 마다 디스크에 **불변 파트(part)** 가 생기고 백그라운드 **머지(merge)** 가 파트를 합치면서 중복 제거·집계·TTL 같은 일을 "나중에" 한다는 점이 다른 DB 와 가장 다르다. 정렬 키 기반 **희소 기본 인덱스**, 테이블 엔진 패밀리, Materialized View, Kafka/S3/Iceberg 연결, Keeper 기반 복제까지 배운다. StarRocks 주제와 같은 자리(실시간 OLAP) 의 정반대 설계라 비교하며 간다.

- 버전: 서버 `clickhouse/clickhouse-server:26.12.9.19-ubuntu` (`docker-compose.yml` 로 고정; 기본 태그는 셸이 없는 최소 이미지라 ubuntu 변형), Keeper `clickhouse/clickhouse-keeper:26.12.9.19`, S3 호환 저장소 `rustfs/rustfs:1.1.0`, Iceberg REST `apache/iceberg-rest-fixture:1.10.1`, 클라이언트 `clickhouse-connect 1.14.0`(HTTP) / `clickhouse-driver 0.2.11`(네이티브) / `pyarrow 27` / `boto3` / `pyiceberg 0.12` / `confluent-kafka 2.16` / `pymysql 1.2`(17장 StarRocks 비교) (`pyproject.toml`/uv.lock 으로 고정), Python 3.12
- 서버 띄우기: `cp .env.example .env && docker compose up -d --wait` (HTTP `http://127.0.0.1:18123`, 네이티브 `127.0.0.1:19009`, 사용자 `default`/`.env` 의 `LEARN_CH_PASSWORD`, RustFS S3 `http://127.0.0.1:19020`, Iceberg REST `http://127.0.0.1:18184`, Prometheus `http://127.0.0.1:19363/metrics`). 서버 설정 덮어쓰기는 `config/main/learn.xml`(config.d). 내리기: `docker compose --profile cluster down -v`
  - 비밀번호가 없으면 26.x 이미지의 docker-init 가 서버를 컨테이너 안 localhost 에만 열어 호스트에서 붙을 수 없다. 그래서 비밀번호를 `.env` 에 둔다.
  - 15장(Kafka 엔진)은 kafka 주제의 브로커(`kafka/docker-compose.yml`)가 떠 있어야 한다. 테스트가 컨테이너를 `kafka_default` 네트워크에 붙인다. 없으면 그 장만 skip.
  - 16장(복제/분산)은 `docker compose --profile cluster up -d --wait` 로 Keeper 1 + 노드 2(`ch1` `127.0.0.1:18124`, `ch2` `127.0.0.1:18125`) 를 더 띄운다. 없으면 skip. 노드 간 인증은 `.env` 의 비밀번호를 cluster secret(`config/cluster/cluster.xml`, `from_env`) 으로 쓴다.
  - 17장의 StarRocks 비교는 starrocks 주제의 컨테이너(`127.0.0.1:19030`) 가 없으면 그 테스트만 skip.
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 모듈마다 `learn_<장>_<uuid>` 데이터베이스를 만들고 끝나면 DROP 한다. 다른 서버는 `LEARN_CH_HOST`/`LEARN_CH_HTTP_PORT` (실제 운영 클러스터에 절대 돌리지 않는다).
- 공식 문서: https://clickhouse.com/docs , SQL 레퍼런스: https://clickhouse.com/docs/sql-reference , clickhouse-connect: https://clickhouse.com/docs/integrations/python

## 목차

여섯 묶음으로 간다. **저장 모델** (00~03: 환경/프로토콜, 파트와 머지, 희소 인덱스, 파티션) → **타입과 적재** (04~05: 타입 체계, 포맷/배치/async insert/중복 제거) → **MergeTree 의 "나중에 한다"** (06~09: 엔진 패밀리와 FINAL, mutation/경량 DELETE·UPDATE, MV/Projection, 스킵 인덱스) → **쿼리** (10~12: 실행/관찰/메모리, 조인/딕셔너리, 반정형) → **바깥과 연결** (13~15: 코덱/TTL, S3/Parquet/Iceberg, Kafka 엔진) → **클러스터와 운영** (16~17: Keeper 복제/분산, RBAC/quota/백업 + StarRocks 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: 서버, 프로토콜, system 테이블](notes/00-setup.md) | 단일 노드 컨테이너와 설정 파일 구조(config.d/users.d, `system.server_settings`), HTTP(8123) vs 네이티브 TCP(9000) 프로토콜과 두 Python 클라이언트, `FORMAT` 으로 결과 모양 바꾸기, 쿼리 파라미터, `system.databases/tables/columns`, 첫 테이블 | HTTP 와 네이티브 프로토콜은 결과가 어떻게 다르게 오나? | ✅ |
| 01 | [MergeTree: 파트와 머지](notes/01-parts-merges.md) | INSERT 한 번 = 파트 하나(`system.parts`, 파트 이름 `partition_min_max_level`), 파트 디렉터리 안의 컬럼 파일/primary.idx/marks, 백그라운드 머지와 `OPTIMIZE ... FINAL`, inactive 파트가 사라지는 시점, `system.part_log`, too many parts 오류 | INSERT 를 100번 하면 파트가 몇 개 남나? | ✅ |
| 02 | [정렬 키와 희소 기본 인덱스](notes/02-primary-index.md) | `ORDER BY` 가 곧 기본 키, granule(8192행) 과 mark, `EXPLAIN indexes = 1` 로 읽은 granule 수, 키 접두사 필터 vs 두 번째 열만 필터, `PRIMARY KEY` ≠ `ORDER BY`, 카디널리티 낮은 열을 앞에 두는 이유, `summary.read_rows` | ORDER BY 의 두 번째 열만으로 필터하면 인덱스를 타나? | ✅ |
| 03 | [파티션](notes/03-partitions.md) | `PARTITION BY` 와 파티션 프루닝(`EXPLAIN` 의 selected parts), 파티션 단위 `DROP/DETACH/ATTACH/MOVE PARTITION`, 파티션은 머지 경계(다른 파티션의 파트는 안 합쳐짐), 너무 잘게 나눈 파티션의 함정(`max_partitions_per_insert_block`), `system.parts.partition` | 파티션 키와 정렬 키는 역할이 어떻게 다른가? | ✅ |
| 04 | [타입 체계: Nullable, LowCardinality, 날짜와 숫자](notes/04-types.md) | 정수/부동소수/Decimal 과 오버플로 동작, String/FixedString, Date/DateTime/DateTime64 와 타임존, Enum, UUID, `Nullable` 의 비용(.null 파일, 기본값 `0`/`''` 와 NULL 의 차이), `LowCardinality` 사전 인코딩과 압축 크기, 타입 캐스트/`toTypeName`, `system.columns` 로 열별 크기 | Nullable 열은 왜 피하라고 하나? | ✅ |
| 05 | [적재: 포맷, 배치, async insert, 중복 제거](notes/05-inserts.md) | 입력 포맷(CSV/TSV/JSONEachRow/Parquet/Native) 과 `INSERT ... FORMAT`, 배치 크기와 파트 수, `async_insert`(서버가 모아서 쓴다, `wait_for_async_insert`), 삽입 블록 중복 제거(`insert_deduplicate`, 비복제 테이블은 `non_replicated_deduplication_window`), `insert_deduplication_token`, `input()` 으로 변환하며 적재, `clickhouse-connect.insert`/`insert_arrow`, `system.asynchronous_inserts` | 같은 배치를 두 번 보내면 중복 행이 생기나? | ✅ |
| 06 | [MergeTree 패밀리와 FINAL](notes/06-mergetree-family.md) | `ReplacingMergeTree`(ver, is_deleted) / `SummingMergeTree` / `AggregatingMergeTree`(-State/-Merge) / `CollapsingMergeTree`(sign) / `VersionedCollapsing`, 중복 제거는 머지 때 비로소(머지 전 SELECT 는 중복 보임), `SELECT ... FINAL` 과 비용, 같은 파티션 안에서만, `OPTIMIZE FINAL` 뒤 상태 | Replacing 테이블에 같은 키를 두 번 넣고 바로 SELECT 하면 몇 행인가? | ✅ |
| 07 | [변경: mutation 과 경량 DELETE/UPDATE](notes/07-mutations.md) | `ALTER TABLE ... UPDATE/DELETE` 는 비동기 mutation(`system.mutations`, 파트 재작성, `mutations_sync`), 경량 `DELETE FROM`(`_row_exists` 마스크, 머지 때 실제 삭제), 경량 `UPDATE`(패치 파트), 실패한 mutation 과 `KILL MUTATION`, 왜 ClickHouse 에서 UPDATE 가 비싼가 | DELETE 직후 count(*) 는 바로 줄어드나? 디스크도? | ✅ |
| 08 | [Materialized View, Refreshable MV, Projection](notes/08-materialized-views.md) | MV 는 INSERT 트리거(기존 데이터는 안 들어감, `POPULATE`), `TO` 대상 테이블, `AggregatingMergeTree` + `-State` 로 증분 집계, MV 체인과 `system.query_views_log`, Refreshable MV(`REFRESH EVERY`), Projection(파트 안에 같이 저장, `EXPLAIN` 으로 자동 선택 확인), MV vs Projection 선택 | MV 를 만들기 전에 넣은 데이터도 MV 에 보이나? | ✅ |
| 09 | [데이터 스키핑 인덱스](notes/09-skip-indexes.md) | `minmax`/`set`/`bloom_filter`/`ngrambf_v1`/`tokenbf_v1` 와 `GRANULARITY`, `EXPLAIN indexes = 1` 로 dropped granule, 기존 파트에 `MATERIALIZE INDEX`, 효과 없는 경우(정렬 키와 무관하게 흩어진 열의 minmax), 전문(text) 인덱스, `system.data_skipping_indices` | 스킵 인덱스는 어떤 데이터에서 아무 효과가 없나? | ✅ |
| 10 | [쿼리 실행과 관찰: EXPLAIN, query_log, 메모리, 설정](notes/10-query-execution.md) | `EXPLAIN AST/SYNTAX/PLAN/PIPELINE`, `system.query_log`(read_rows/memory_usage/ProfileEvents), 설정 계층(사용자 프로필/세션/쿼리 `SETTINGS`/`system.settings` changed), `max_memory_usage` 초과 오류와 `max_bytes_before_external_group_by`, `max_threads` 와 병렬도, 집계 함수 조합자(-If/-Array/-Merge) 와 `uniq` vs `uniqExact`, `PREWHERE` 자동 최적화 | 쿼리 하나가 읽은 행/메모리를 어디서 보나? | ✅ |
| 11 | [조인과 딕셔너리](notes/11-joins-dictionaries.md) | 조인은 오른쪽 테이블을 메모리에 올린다(hash/parallel_hash/full_sorting_merge/direct, `join_algorithm`), 조인 순서가 결과·메모리에 미치는 영향, `ANY`/`ASOF` 조인, `IN` 서브쿼리, 딕셔너리(소스 ClickHouse 테이블, `flat/hashed/range_hashed`, `LIFETIME`, `dictGet`) 와 `system.dictionaries`, 딕셔너리로 조인을 대체 | 큰 테이블을 오른쪽에 두면 무슨 일이 생기나? | ✅ |
| 12 | [반정형: JSON, Array, Map, Variant/Dynamic](notes/12-semi-structured.md) | 새 `JSON` 타입(동적 서브컬럼, 타입 힌트 경로, `max_dynamic_paths`), `JSONExtract*` 함수 vs String 저장, Array 고차 함수(`arrayMap/arrayFilter/arrayJoin`), `ARRAY JOIN`, `Map`, `Nested`, `Variant`/`Dynamic`, 서브컬럼 조회가 왜 빠른가(`.`) | JSON 열에서 한 필드만 읽으면 전체를 읽나? | ✅ |
| 13 | [저장 효율: 압축 코덱, TTL](notes/13-codecs-ttl.md) | 기본 LZ4 와 ZSTD, 특수 코덱(`Delta/DoubleDelta/Gorilla/T64`) 조합과 열별 압축비(`system.columns`), 정렬 순서가 압축에 미치는 영향, 행 TTL(`TTL ... DELETE`)/열 TTL/그룹 TTL(`GROUP BY` 집계), TTL 은 머지 때 적용(`merge_with_ttl_timeout`, `OPTIMIZE`), `TTL ... TO DISK/VOLUME` 개념 | TTL 이 지난 행은 언제 사라지나? | ✅ |
| 14 | [외부 데이터: S3, Parquet, Iceberg](notes/14-s3-iceberg.md) | `s3()` 테이블 함수로 RustFS 의 CSV/Parquet 읽기(스키마 추론, glob, `_file`/`_path` 가상 열), `INSERT INTO FUNCTION s3(...)` 로 내보내기, `S3` 엔진 테이블, `file()`/`url()`, 스키마 캐시, Parquet 필터 푸시다운(`input_format_parquet_filter_push_down`), pyiceberg 로 쓴 Iceberg 테이블을 `iceberg()`/REST 카탈로그 DB 로 읽기 | S3 의 Parquet 을 테이블로 만들지 않고 바로 조회할 수 있나? | ✅ |
| 15 | [Kafka 엔진: 스트리밍 적재](notes/15-kafka-engine.md) | `Kafka` 엔진 테이블은 큐에서 한 번만 읽히는 스트림(직접 SELECT 하면 소비됨), MV 로 MergeTree 에 쌓는 표준 패턴, consumer group/오프셋 커밋 시점, `kafka_max_block_size`/`kafka_flush_interval_ms` 와 파트 수, 깨진 메시지 처리(`kafka_handle_error_mode = 'stream'`, `_error` 가상 열), `system.kafka_consumers`, `DETACH` 로 멈추기 | Kafka 테이블을 두 번 SELECT 하면 같은 행이 또 나오나? | ✅ |
| 16 | [복제와 분산: Keeper, ReplicatedMergeTree, Distributed](notes/16-replication-distributed.md) | Keeper 1 + 노드 2 클러스터(`system.clusters`, `system.zookeeper`), `ReplicatedMergeTree` 와 `{shard}/{replica}` 매크로, 한쪽에 INSERT → 다른 쪽 복제(`system.replicas`, `SYSTEM SYNC REPLICA`), 복제 테이블의 삽입 블록 중복 제거, `ON CLUSTER` DDL, `Distributed` 테이블과 샤딩 키, `remote()`/`clusterAllReplicas()`, 노드 하나를 죽였다 살리면 | 복제본이 죽어 있는 동안 넣은 데이터는 살아나면 따라오나? | ✅ |
| 17 | [운영: RBAC, quota, 백업, 그리고 StarRocks 비교](notes/17-operations.md) | SQL 기반 사용자/역할/`GRANT`/행 정책(`ROW POLICY`), settings profile 과 제약(`readonly`), quota(`QUOTA ... MAX queries`), `BACKUP/RESTORE`(Disk/S3, 증분), `system.metrics/events/asynchronous_metrics`, `SYSTEM` 명령(머지 중단/재개), StarRocks 와 같은 워크로드 비교(키 모델 vs 엔진 패밀리, 갱신 방식, 적재 지연) | 역할을 주면 바로 권한이 생기나? 백업은 무엇을 담나? | ✅ |

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경: 서버, 프로토콜, system 테이블](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [MergeTree: 파트와 머지](notes/01-parts-merges.md) | [test_01_parts_merges.py](tests/test_01_parts_merges.py) |
| 02 | [정렬 키와 희소 기본 인덱스](notes/02-primary-index.md) | [test_02_primary_index.py](tests/test_02_primary_index.py) |
| 03 | [파티션](notes/03-partitions.md) | [test_03_partitions.py](tests/test_03_partitions.py) |
| 04 | [타입 체계: Nullable, LowCardinality, 날짜와 숫자](notes/04-types.md) | [test_04_types.py](tests/test_04_types.py) |
| 05 | [적재: 포맷, 배치, async insert, 중복 제거](notes/05-inserts.md) | [test_05_inserts.py](tests/test_05_inserts.py) |
| 06 | [MergeTree 패밀리와 FINAL](notes/06-mergetree-family.md) | [test_06_mergetree_family.py](tests/test_06_mergetree_family.py) |
| 07 | [변경: mutation 과 경량 DELETE/UPDATE](notes/07-mutations.md) | [test_07_mutations.py](tests/test_07_mutations.py) |
| 08 | [Materialized View, Refreshable MV, Projection](notes/08-materialized-views.md) | [test_08_materialized_views.py](tests/test_08_materialized_views.py) |
| 09 | [데이터 스키핑 인덱스](notes/09-skip-indexes.md) | [test_09_skip_indexes.py](tests/test_09_skip_indexes.py) |
| 10 | [쿼리 실행: EXPLAIN, PREWHERE, query_log, 설정과 제한](notes/10-query-execution.md) | [test_10_query_execution.py](tests/test_10_query_execution.py) |
| 11 | [조인과 딕셔너리](notes/11-joins-dictionaries.md) | [test_11_joins_dictionaries.py](tests/test_11_joins_dictionaries.py) |
| 12 | [반정형: JSON, Array, Map, Nested, Variant/Dynamic](notes/12-semi-structured.md) | [test_12_semi_structured.py](tests/test_12_semi_structured.py) |
| 13 | [저장 효율: 압축 코덱과 TTL](notes/13-codecs-ttl.md) | [test_13_codecs_ttl.py](tests/test_13_codecs_ttl.py) |
| 14 | [외부 데이터: S3, Parquet, Iceberg](notes/14-s3-iceberg.md) | [test_14_s3_iceberg.py](tests/test_14_s3_iceberg.py) |
| 15 | [Kafka 엔진: 스트리밍 적재](notes/15-kafka-engine.md) | [test_15_kafka_engine.py](tests/test_15_kafka_engine.py) |
| 16 | [복제와 분산: Keeper, ReplicatedMergeTree, Distributed](notes/16-replication-distributed.md) | [test_16_replication_distributed.py](tests/test_16_replication_distributed.py) |
| 17 | [운영: 접근 제어, 쿼터, 백업/복원, 모니터링, SYSTEM 명령 (+ StarRocks 비교)](notes/17-operations.md) | [test_17_operations.py](tests/test_17_operations.py) |
