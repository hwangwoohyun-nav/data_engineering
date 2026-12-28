# 16. 복제와 분산: Keeper, ReplicatedMergeTree, Distributed

한 줄 요약: ClickHouse 의 복제는 **테이블 단위** 이고 조정자는 Keeper 다. `ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/t', '{replica}')` 로 같은 Keeper 경로를 쓰는 복제본들은 어느 쪽에 써도 서로 파트를 내려받아 같아지고(비동기, `SYSTEM SYNC REPLICA` 로 대기), 같은 INSERT 블록은 Keeper 의 해시로 중복 제거된다. 샤딩은 **`Distributed` 테이블** 이 샤딩 키로 로컬 테이블에 나눠 쓰고 읽을 때 부분 집계를 합친다. 복제본 하나가 죽으면 남은 쪽에 계속 쓸 수 있고 살아나면 따라오지만, 죽은 샤드는 분산 조회를 실패시킨다(`skip_unavailable_shards`).

## 핵심 개념

### 클러스터 정의
- `remote_servers` 에 `learn_repl`(1 샤드 × 2 복제본, `internal_replication = true`) 과 `learn_shard`(2 샤드 × 1) → `system.clusters`. 노드마다 `macros`(`{shard}`, `{replica}`) → `system.macros`. Keeper 는 `<zookeeper>` 로 붙고 `system.zookeeper`(경로 탐색)/`system.zookeeper_connection`.
- 노드 간 쿼리(Distributed/`cluster()`) 는 원격 노드에 **로그인** 해야 한다. 클러스터에 `<secret>` 을 두면 초기 노드의 사용자를 그대로 전달한다(이 환경은 `from_env` 로 `.env` 값을 읽는다). `remote('ch1,ch2', db.t)` 는 secret 을 안 쓰므로 자격 증명을 주지 않으면 `Code: 516`.

### ReplicatedMergeTree
- `ON CLUSTER learn_repl` 로 양쪽에 같은 DDL(Keeper 의 `distributed_ddl_queue` 를 거친다, 결과 행에 호스트별 상태). 매크로는 정의에 남고 Keeper 경로 `/clickhouse/tables/01/<db>/r/replicas/{ch1,ch2}` 에서 치환된다.
- INSERT 는 한 복제본에 파트를 쓰고 Keeper 로그에 올린다. 다른 복제본은 로그를 보고 파트를 **내려받는다**(`system.part_log.DownloadPart`). 머지/mutation 도 로그로 전파되어 파트 이름이 양쪽에서 같다. 즉시 조회하면 아직 없을 수 있다 → `SYSTEM SYNC REPLICA t`. `ALTER ADD COLUMN` 도 복제, mutation 은 `mutations_sync = 2` 로 모든 복제본 완료까지 대기.
- `system.replicas`: `is_readonly`, `total_replicas/active_replicas`, `queue_size`, `absolute_delay`.
- **중복 제거**: 같은 `INSERT VALUES` 블록을 두 번 넣으면 두 번째는 버려진다(`part_log` 에 `error 389`, Keeper `deduplication_hashes` 에 해시, 창 `replicated_deduplication_window = 10000`). `INSERT … SELECT` 는 중복 제거되지 않았다(스레드 1개여도). 재시도를 멱등하게 하려면 `insert_deduplication_token`.

### Distributed
- `ENGINE = Distributed(learn_shard, db, loc, k % 2)`: 샤딩 키로 행을 샤드에 나눠 로컬 `loc` 에 쓴다. 읽기는 각 샤드가 부분 집계하고 초기 노드가 합친다(`EXPLAIN`: `MergingAggregated ← Union(ReadFromMergeTree 로컬, ReadFromRemote)`).
- 쓰기 기본은 **비동기**(`distributed_foreground_insert = 0`): 원격 샤드 몫은 로컬 디스크 큐(`system.distribution_queue`) 에 쌓였다가 백그라운드로 보내진다. `SYSTEM STOP/START DISTRIBUTED SENDS`, `SYSTEM FLUSH DISTRIBUTED`. 동기(`= 1`) 는 샤드가 죽어 있으면 `Code: 209`(이미 쓴 샤드는 남는다 → 부분 쓰기).
- 분산 테이블끼리의 JOIN/IN 서브쿼리는 기본 금지(`distributed_product_mode = deny`, `Code: 288`). `GLOBAL JOIN/IN` 은 오른쪽을 초기 노드에서 한 번 계산해 각 샤드로 보낸다. 로컬 테이블과의 JOIN 은 샤드별로 수행(데이터가 같은 키로 코로케이션돼 있어야 맞다).
- `cluster('learn_shard', db.t)`/`clusterAllReplicas`(모든 복제본)/`remote()` 테이블 함수. 복제 클러스터를 `cluster()` 로 읽으면 복제본 하나만 고른다.

### 노드가 죽으면
- `docker kill ch2`: Keeper 세션(약 30초) 이 끝나야 `active_replicas` 가 1 이 된다. 남은 복제본엔 계속 INSERT 된다. `insert_quorum = 2` 는 `Code: 285 TOO_FEW_LIVE_REPLICAS` 로 거부된다(살아 있는 복제본 수가 부족하다고 이미 아는 상태).
- 분산 조회는 `Code: 279`(모든 연결 실패), `skip_unavailable_shards = 1` 이면 살아 있는 샤드만의 부분 결과. 비동기 분산 INSERT 는 큐에 쌓인다.
- 살아나면 Keeper 로그를 따라가 빠진 파트를 내려받고(`SYSTEM SYNC REPLICA` 로 대기) 큐에 쌓였던 분산 INSERT 도 전달된다.

### Replicated 데이터베이스 엔진
- `CREATE DATABASE d ENGINE = Replicated('/clickhouse/databases/d', '{shard}', '{replica}')` 를 각 노드에서 만들면 이후 DDL 을 `ON CLUSTER` 없이 한쪽에서만 실행해도 전파된다. 테이블의 Keeper 경로는 `{uuid}` 기반.

## 헷갈렸던 점 / 함정
- 복제는 "쓰면 즉시 양쪽" 이 아니다. 읽기 일관성이 필요하면 `SYSTEM SYNC REPLICA` 또는 `insert_quorum`/`select_sequential_consistency`.
- `INSERT SELECT` 재실행은 중복을 만든다. 배치 재시도 설계엔 토큰이나 ReplacingMergeTree.
- 분산 INSERT 가 비동기라 "성공" 이 곧 "원격 샤드에 도착" 이 아니다. 큐가 막히면 `system.distribution_queue.last_exception` 을 본다.

## 오해 → 실제
- 오해: 노드를 죽이면 `system.replicas.active_replicas` 가 바로 줄어든다. → 실제: Keeper 세션 만료(30초) 뒤에 줄어든다. 그 전에 쿼럼 INSERT 를 하면 `319 UNKNOWN_STATUS_OF_INSERT`(로컬엔 들어가고 쿼럼 미확인), 뒤에는 `285`.
- 오해: 복제 테이블은 같은 INSERT 를 어떤 형태로든 중복 제거한다. → 실제: `VALUES` 블록은 제거되지만 `INSERT SELECT` 는 제거되지 않았다.
- 오해: `remote()` 도 클러스터 설정의 인증을 쓴다. → 실제: 자격 증명을 직접 줘야 한다(516).

## 대응 테스트
- [tests/test_16_replication_distributed.py](../tests/test_16_replication_distributed.py) (`docker compose --profile cluster up -d --wait` 가 없으면 skip; 테스트 중 ch2 를 `docker kill` 했다 되살린다)

## 참고
- 복제: https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication , Keeper: https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper
- Distributed: https://clickhouse.com/docs/engines/table-engines/special/distributed , 클러스터 설정/secret: https://clickhouse.com/docs/operations/server-configuration-parameters/settings#remote_servers
- ON CLUSTER / distributed_ddl: https://clickhouse.com/docs/sql-reference/distributed-ddl
- GLOBAL IN/JOIN, distributed_product_mode: https://clickhouse.com/docs/sql-reference/operators/in#distributed-subqueries
- insert_quorum / select_sequential_consistency: https://clickhouse.com/docs/operations/settings/settings#insert_quorum
- Replicated 데이터베이스: https://clickhouse.com/docs/engines/database-engines/replicated
- system.replicas / distribution_queue: https://clickhouse.com/docs/operations/system-tables/replicas , https://clickhouse.com/docs/operations/system-tables/distribution_queue
