# 08. 샤드, 복제, 클러스터, segment replication

**한 줄 요약**: 인덱스는 `number_of_shards`(생성 뒤 불변) 개의 primary 와 각 `number_of_replicas`(동적) 개의 replica 로 노드에 흩어지고, 문서는 `hash(_routing=_id) % 샤드수` 로 간다. 노드가 죽으면 replica 가 primary 로 승격돼 읽기/쓰기가 계속되고(yellow), 돌아오면 green. OpenSearch 는 `master` 를 `cluster_manager` 로 바꿨고, replica 가 연산을 재실행하는 대신 세그먼트 파일을 복사하는 **segment replication** 을 선택할 수 있다.

## 환경

- `docker compose -f docker-compose.cluster.yml up -d --wait --build`: `learn-os1~3`(`https://127.0.0.1:19251~19253`), `cluster.initial_cluster_manager_nodes`, production 모드라 `node.store.allow_mmap=false` 로 `vm.max_map_count` 검사를 피했다. 같은 데모 인증서를 쓰므로 노드 간 TLS 가 그대로 된다. 테스트의 `node(name, "stop"|"start")` 는 `docker stop/start`.

## 핵심 개념

- **역할/선출**: `_cat/nodes` 의 `node.role` `dimr` = data, ingest, cluster_manager(m), remote_cluster_client. `cluster_manager` 열의 `*` 가 선출된 노드. API 는 `master_node` 와 `cluster_manager_node` 를 둘 다 준다(하위 호환). manager 가 죽으면 남은 노드가 새로 뽑는다(3 노드면 과반 2).
- **샤드 배치**: 같은 샤드의 primary 와 replica 는 다른 노드에 둔다(`same_shard` decider). 노드 3개에 replica 3(=4 카피) 은 하나를 둘 곳이 없어 yellow, `_cluster/allocation/explain` 이 `can_allocate: no` 와 decider 별 이유를 준다. `number_of_shards` 변경은 `Can't update non dynamic settings` → reindex/split/shrink. replica 는 `put_settings` 로 즉시.
- **라우팅**: 기본 `_routing = _id`. `routing="user-1"` 을 주면 같은 값은 같은 샤드(`_search_shards` 로 어느 샤드인지 미리 봄). 이후 `get`/`update`/`delete` 도 같은 routing 이 필요하다(없으면 다른 샤드를 봐서 404). 검색에 routing 을 주면 그 샤드만 검색해(`_shards.total 1`) 테넌트별 검색 비용을 줄인다.
- **노드 정지**: 2 노드가 되면 그 노드의 primary 는 다른 노드의 replica 가 승격되어 `active_primary_shards` 는 그대로, 복제본이 모자라 yellow. 읽기/쓰기 모두 계속된다. `index.unassigned.node_left.delayed_timeout`(1분) 동안은 재복제를 미루고 복귀를 기다린다(`delayed_unassigned_shards`). 복귀하면 그동안의 쓰기가 복제되어 green 이 되고, `docs.count` 는 primary + replica 카피를 합친 수다.
- **segment replication** (OpenSearch 2.x+): `index.replication.type: SEGMENT`(생성 때만, 기본 `DOCUMENT`). 문서 복제는 replica 가 같은 색인 연산을 다시 수행하지만, 세그먼트 복제는 primary 가 refresh 로 만든 세그먼트 파일을 replica 로 복사한다 → replica CPU 절약, 대량 적재 처리량 ↑, 대신 replica 에서 보이는 시점이 조금 늦다(`_cat/segment_replication` 의 `checkpoints_behind`/`bytes_behind`/`current_lag`). 문서 복제 인덱스는 이 API 에 행이 없다. 2.17+ 에서는 remote-backed storage 와 함께 쓰는 것이 권장 구성.

## 헷갈렸던 점 / 함정

- `cluster.state(metric="master_node")` 응답엔 `master_node` 만, `metric="cluster_manager_node"` 면 `cluster_manager_node` 만 들어 있다. 같은 값이지만 metric 이름을 따로 줘야 한다.
- 세그먼트 복제 통계 API 는 `_cat/segment_replication/<index>` 다. `_plugins/_segment_replication` 은 없다.
- 노드를 docker stop 하면 TCP 가 바로 끊겨 수 초 안에 감지되지만, 네트워크 단절(kill -STOP) 은 `cluster.fault_detection` 타임아웃(30초+) 이 걸린다.

## 오해 → 실제

- **오해**: `cluster.state()` 에 `master_node` 와 `cluster_manager_node` 가 항상 같이 들어 있을 것이다.
  **실제**: 요청한 metric 이름에 따라 하나만 온다. `test_three_nodes_and_cluster_manager`.

## 스스로 답해볼 질문

- 노드 하나가 죽으면 인덱스는 읽고 쓸 수 있나? → replica 1 이상이면 된다. yellow 는 가용성 문제가 아니라 복제본 부족 (`test_node_down_yellow_then_green`).
- segment replication 이면 replica 검색 결과가 늦게 보이나? → 세그먼트 복사가 끝날 때까지(`checkpoints_behind > 0`) 늦다. 대량 적재엔 유리 (`test_segment_replication`).

## 대응 테스트

- [tests/test_08_shards_cluster.py](../tests/test_08_shards_cluster.py) (3 노드 클러스터 필요)

## 참고

- 클러스터 구성(cluster_manager, discovery): https://docs.opensearch.org/latest/tuning-your-cluster/
- 샤드 할당 explain: https://docs.opensearch.org/latest/api-reference/cluster-api/cluster-allocation/
- 인덱스 설정(number_of_shards/replicas, replication.type): https://docs.opensearch.org/latest/install-and-configure/configuring-opensearch/index-settings/
- Segment replication: https://docs.opensearch.org/latest/tuning-your-cluster/availability-and-recovery/segment-replication/index/ , CAT API: https://docs.opensearch.org/latest/api-reference/cat/cat-segment-replication/
- 라우팅: https://docs.opensearch.org/latest/mappings/metadata-fields/routing/
