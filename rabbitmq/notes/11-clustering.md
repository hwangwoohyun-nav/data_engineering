# 11. 클러스터와 고가용성

**한 줄 요약**: 클러스터는 같은 erlang cookie 를 가진 노드들이 메타데이터(Khepri/Raft) 를 공유하는 것이고, **데이터의 고가용성은 큐 종류가 정한다**: quorum 큐/stream 은 여러 노드에 복제돼 리더 노드가 죽어도 남은 과반이 새 리더를 뽑아 계속 동작하지만, classic 큐는 홈 노드 하나에만 있어 그 노드가 죽으면 돌아올 때까지 쓸 수 없다. 과반을 잃으면 메타데이터 변경과 quorum 큐 모두 멈춘다.

## 핵심 개념
- **클러스터 형성**: `cluster_formation.peer_discovery_backend = classic_config` + 노드 목록, 같은 `RABBITMQ_ERLANG_COOKIE`. `rabbitmqctl cluster_status` 의 `running_nodes`, Khepri 는 3 노드 중 하나가 leader (`test_cluster_status_and_khepri`). `cluster_name` 은 노드마다 자기 이름(`rabbit@rmqN`) 으로 시작하고 `set_cluster_name` 으로 맞추면 전파된다.
- **복제는 큐 종류의 일**: quorum 큐는 기본 멤버 3개(`quorum_cluster_size`, `x-quorum-initial-group-size` 로 조정) 와 `leader`/`members`/`online` 이 관리 API 에 보이고, classic 큐는 `node` 하나뿐. 어느 노드에 붙어 publish/consume 해도 브로커가 리더(홈) 노드로 넘겨 준다 (`test_quorum_queue_is_replicated_and_classic_is_not`).
- **리더 failover**: 리더 노드를 `docker kill` 하면 남은 멤버 중 새 리더가 뽑히고, 다른 노드에 붙어 있던 consumer/publisher 연결은 **끊기지 않고** 계속 받고 confirm 도 온다. `members` 는 죽은 노드를 포함한 채 유지되고 `online` 만 준다. 노드가 돌아오면 `online` 에 재합류(따라잡기) 하고 리더는 그대로 (`test_leader_failover_keeps_consumers_going`).
- **classic 큐와 노드 장애**: 홈 노드가 kill 되면 다른 노드에서의 큐 작업은 Erlang 분산 tick(`net_ticktime`, 기본 60초 → 이 클러스터는 10초) 으로 사망이 확정될 때까지 멈췄다가 `404 NOT_FOUND … due to timeout`. 관리 API 의 `state` 는 `running` 으로 낡아 있고 통계만 None. publish 는 fire-and-forget 이라 오류 없이 사라진다. 노드가 돌아오면 큐와 (confirm 받은 영속) 메시지가 복구된다 (`test_classic_queue_dies_with_its_node`). 4.x 는 classic 큐 미러링이 없으므로 HA 가 필요하면 quorum 큐.
- **클라이언트 failover**: pika `BlockingConnection` 에 `Parameters` 목록을 주면 순서대로 시도한다. 스레드 안전 `Connection` 은 목록을 받지 않으므로(`ValueError`) 재시도는 직접 짠다 (`test_client_failover_with_parameter_list`). 운영에선 로드밸런서/DNS 뒤에 두는 게 보통.
- **멤버 변경**: `rabbitmq-queues add_member/delete_member <q> <node>`, `grow <node> all`/`shrink <node>`. 멤버 2개는 하나만 죽어도 과반이 깨지므로 `check_if_node_is_quorum_critical` 이 exit 69 + stderr 에 큐 목록으로 경고한다 (`test_quorum_membership_changes`). 홀수 멤버(3, 5) 로 둔다.
- **과반 상실**: 3 중 2 노드를 죽이면 남은 노드에서 큐 선언이 완료되지 않고(Khepri 과반 없음, pika RPC 타임아웃), quorum 큐 publish 는 confirm 이 오지 않는다. 노드가 돌아와 과반이 되면 밀린 publish 가 confirm 되고 메시지도 들어가 있다 (`test_losing_majority_blocks_metadata_and_quorum_queues`). `cluster_partition_handling = pause_minority` 는 네트워크 분할 때 소수 쪽을 멈추는 설정.

## 실습 순서
```bash
cd rabbitmq
docker compose -f docker-compose.cluster.yml up -d --wait       # rmq1~3 (AMQP 29672~29674, 관리 29680~29682)
docker exec learn-rmq1 rabbitmqctl cluster_status
docker exec learn-rmq1 rabbitmq-diagnostics metadata_store_status
uv run pytest tests/test_11_clustering.py -v                     # 노드를 kill/start 한다 (약 3~4분)
docker compose -f docker-compose.cluster.yml down -v
```

## 헷갈렸던 점 / 함정
- `docker kill` 직후 `cluster_status` 는 바로 노드 이탈을 보여 주지만 큐 작업은 net tick 이 지나야 풀린다. 테스트가 실패하며 노드를 죽인 채 끝나면 뒤 테스트가 전부 깨지므로 테스트마다 노드를 되살리는 autouse 픽스처를 둔다.
- 컨테이너를 `--force-recreate` 해도 볼륨이 남아 cluster_name 등 메타데이터가 이어진다. 초기화는 `down -v`.
- `rabbitmq-queues check_if_node_is_quorum_critical` 의 결과는 stdout 이 아니라 **exit code 69 + stderr** 다.
- kill 전에 confirm 을 받지 않은 영속 메시지는 classic 큐에서도 유실된다 (05장 과 같은 이유).

## 오해 → 실제 (테스트로 확인)
- **오해**: 죽은 노드의 classic 큐는 바로 `404 … home node is down or inaccessible` 가 난다.
  **실제**: net_ticktime 동안 멈췄다가 `404 … due to timeout`. 관리 API state 는 `running` 으로 남는다. (`test_classic_queue_dies_with_its_node`)
- **오해**: `pika.Connection` 에 Parameters 목록을 주면 failover 된다.
  **실제**: `ValueError: Expected instance of Parameters`. 목록은 `BlockingConnection` 만. (`test_client_failover_with_parameter_list`)
- **오해**: peer discovery 로 붙은 노드들은 같은 `cluster_name` 을 공유한다.
  **실제**: 각자 `rabbit@rmqN` 이었고 `set_cluster_name` 으로 맞춰야 한다. (`test_cluster_status_and_khepri`)
- 나머지(멤버 3·리더 선출·consumer 유지·재합류, 과반 상실 시 정지) 는 맞았다.

## 대응 테스트
- [tests/test_11_clustering.py](../tests/test_11_clustering.py) (3 노드 클러스터 필요, 노드 kill/start)

## 참고
- Clustering: https://www.rabbitmq.com/docs/clustering (net_ticktime, 과반)
- Peer discovery (classic_config): https://www.rabbitmq.com/docs/cluster-formation
- Quorum queues 복제/멤버십: https://www.rabbitmq.com/docs/quorum-queues#replication
- `rabbitmq-queues`: https://www.rabbitmq.com/docs/man/rabbitmq-queues.8
- Partitions (pause_minority): https://www.rabbitmq.com/docs/partitions
