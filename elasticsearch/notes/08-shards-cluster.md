# 08. 샤드, 복제, 클러스터

**한 줄 요약**: 인덱스는 **primary 샤드 N개**(생성 뒤 불변, `_routing` 해시의 분모) 와 그 **복제본 R벌**(언제든 변경) 로 노드들에 흩어진다. 노드가 죽으면 그 노드의 primary 는 복제본이 **승격**되어(`_primary_term` +1) 읽기/쓰기가 계속되고, 상태는 yellow 였다가 노드가 돌아오거나 재배치되면 green 이 된다.

## 환경

- 3 노드 클러스터 `learn-cluster` (`docker-compose.cluster.yml` 또는 `scripts/es-local.sh cluster-up`, `http://127.0.0.1:19201~19203`). 클라이언트는 세 URL 을 모두 받아 죽은 노드를 건너뛴다. 노드 하나를 죽였다 살리는 건 `conftest.node(name, "stop"|"start")` (docker 컨테이너가 있으면 docker, 아니면 스크립트).

## 핵심 개념

- **배치 규칙**: 같은 샤드의 primary 와 replica 는 절대 같은 노드에 두지 않는다(`same_shard` decider). 3 샤드 × (1+1) = 6 개가 3 노드에 퍼진다. 마스터(`_cat/nodes` 의 `*`)는 하나.
- **샤드 수 불변**: `number_of_shards` 는 `Can't update non dynamic setting(s)`. 문서가 어느 샤드에 있는지가 `hash(_routing) % number_of_shards` 로 정해지기 때문. 바꾸려면 reindex (또는 `_split`/`_shrink`). `number_of_replicas` 는 동적이며 노드 수 - 1 을 넘기면 둘 곳이 없어 yellow(`allocation_explain` 이 어느 decider 가 막는지 알려 준다).
- **routing**: 기본 `_routing = _id`. `routing=` 을 주면 같은 값의 문서가 한 샤드에 모인다(테넌트별 모으기). 단 `get`/`update`/`delete` 도 같은 routing 을 줘야 찾는다 (없으면 `_id` 해시 샤드로 가서 404). 검색은 모든 샤드를 보므로 찾고, `routing=` 을 주면 그 샤드만 본다. **id 유일성은 샤드 안에서만** 보장되므로 같은 id 를 다른 routing 으로 넣으면 문서가 둘이 된다.
- **노드 장애**: 노드가 빠지면 마스터가 그 노드의 primary 자리에 복제본을 승격한다. 상태 yellow, `allocation_explain` 은 `NODE_LEFT` 와 "recently left the cluster ... waiting for it to return" (`index.unassigned.node_left.delayed_timeout` 기본 1분, 그 뒤 다른 노드에 새 복제본을 만든다). 읽기/쓰기는 계속되고 쓰기 응답의 `_shards` 는 `total: 2, successful: 1`, `_primary_term` 은 2 가 된다 (01장의 낙관적 동시성 키가 바뀌는 순간).
- **`wait_for_active_shards`**: 쓰기가 몇 벌에 기록돼야 성공으로 볼지. 기본 1(primary 만). 2 를 요구하면 복제본이 없을 때 `timeout` 까지 기다리다 503 `unavailable_shards_exception`. Kafka 의 `acks=all` + `min.insync.replicas` 와 같은 자리의 설정.
- **복구**: 노드가 돌아오면 옛 복제본이 새 primary 와의 차이(seq_no 기반 operation 기반 복구)만 받아 따라잡고 green. 돌아온 노드가 "자기 데이터가 최신" 이라고 우기지 않는 것은 `_primary_term` 때문이다.

## 실습 순서

1. `cluster.health`, `_cat/nodes`, `_cat/shards` 로 3 노드 6 샤드 배치 확인.
2. `number_of_shards` 변경 실패, `number_of_replicas` 2 → green / 3 → yellow + `allocation_explain`.
3. `search_shards(routing=)` 로 샤드 찾기, routing 으로 넣은 문서를 routing 없이 get → 404, 같은 id 두 번.
4. 마스터가 아닌 노드에 primary 가 있는 샤드의 문서를 넣고 그 노드를 멈춤 → 2 노드, yellow, 승격, `_primary_term` 2, `successful: 1`, `wait_for_active_shards=2` 503 → 노드 재시작 → green, 문서 최신.

## 헷갈렸던 점 / 함정

- **클라이언트의 503 재시도**: `elasticsearch-py` 는 기본 `retry_on_status=(429, 502, 503, 504)`, `max_retries=3` 이라 `unavailable_shards_exception`(503) 을 다른 노드에 다시 보낸다. 그 재시도가 죽은 노드를 만나면 마지막 예외가 `ConnectionError` 가 되어 원인이 가려진다. 관찰할 땐 `es.options(max_retries=0)`. (운영에서도 "503 이 왜 ConnectionError 로 보이지?" 의 답.)
- tar 로 띄운 로컬 노드의 pid 파일은 `-p` 에 **절대 경로** 를 줘야 한다. 상대 경로는 ES_HOME 기준으로 풀려 스크립트가 "실행 중 아님" 으로 오판했고, 재시작이 포트 충돌로 죽었다 (`scripts/es-local.sh` 수정).
- 마스터 노드를 죽이면 재선출까지 겹쳐 관찰이 복잡하다. 테스트는 마스터가 아닌 노드에 primary 가 있는 샤드의 문서를 골라 그 노드를 죽인다.
- `delayed_timeout` 1분 안에 노드를 되살리면 복제본 재생성 없이 복구되지만, 넘기면 다른 노드에 복제본을 새로 만들고 돌아온 노드의 데이터는 버린다 (대량 I/O). 롤링 재시작 때는 allocation 을 잠시 끄는 이유.

## 오해 → 실제

- **오해**: 복제본이 없는 상태에서 `wait_for_active_shards=2` 로 쓰면 클라이언트가 503 `ApiError` 를 받는다.
  **실제**: 서버는 503 을 주지만 클라이언트가 503 을 재시도하다 죽은 노드에 닿아 `ConnectionError` 로 끝났다. `max_retries=0` 으로 끄자 503 이 그대로 보였다. `test_node_failure_promotes_replica_and_recovers`.
- **오해**: 미할당 복제본의 `allocation_explain` 은 "allowed to allocate 가 아님" 류의 거부 설명이다. **실제**: "최근 떠난 노드를 [59.4s] 동안 기다리는 중" 이라는 지연 설명이다. 거부가 아니라 대기.

## 스스로 답해볼 질문

- 노드 하나가 죽으면 인덱스는 읽고 쓸 수 있나? → 복제본이 1벌 이상 있으면 승격되어 둘 다 된다. yellow 는 "중복본이 모자람" 이지 "불능" 이 아니다 (`test_node_failure_promotes_replica_and_recovers`).
- 샤드 수를 왜 못 바꾸나? → routing 해시의 분모라서. 바꾸면 모든 문서의 위치가 틀어진다 (`test_shards_fixed_replicas_dynamic`).
- 같은 `_id` 인데 문서가 둘인 경우는? → routing 이 달라 다른 샤드에 들어간 경우 (`test_routing_decides_shard`).

## 대응 테스트

- [tests/test_08_shards_cluster.py](../tests/test_08_shards_cluster.py) (3 노드 클러스터 필요, 없으면 skip)

## 참고

- 노드/클러스터/샤드 개념: https://www.elastic.co/docs/deploy-manage/distributed-architecture/clusters-nodes-shards
- 읽기/쓰기 모델 (primary term, in-sync copies): https://www.elastic.co/docs/deploy-manage/distributed-architecture/reading-and-writing-documents
- `_routing`: https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/mapping-routing-field
- Cluster allocation explain API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cluster-allocation-explain
- 노드 이탈 시 지연 할당 (`index.unassigned.node_left.delayed_timeout`): https://www.elastic.co/docs/deploy-manage/distributed-architecture/shard-allocation-relocation-recovery/delaying-allocation-when-node-leaves
- `wait_for_active_shards`: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-index#operation-index-wait_for_active_shards
- 클라이언트 재시도 옵션 (retry_on_status, max_retries): https://www.elastic.co/docs/reference/elasticsearch/clients/python/config#retries
