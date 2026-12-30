# 11. 장애와 AP 일관성

**한 줄 요약**: CE 네임스페이스는 **AP 모드**뿐이다. 노드가 죽으면 heartbeat(1.5초) 뒤 남은 노드들이 새 클러스터를 만들고 파티션을 다시 나눠 RF2 를 복구하며, 그동안 읽기는 replica 로 이어지고 쓰기만 잠깐 실패한다. 대신 **네트워크가 갈라지면 양쪽 모두 쓰기를 받고**, 합칠 때 `conflict-resolution-policy`(generation 기본 / last-update-time) 로 한쪽을 버린다(lost update). RF 보다 많은 노드를 동시에 잃으면 그 레코드는 사라지고 파티션은 빈 채로 "available" 이다.

## 핵심 개념
- **노드 하나 손실** (`test_single_node_loss_and_rejoin`): master 를 `docker kill` 해도 `get` 은 한 번도 안 깨진다(읽기 정책 `max_retries 2` + `SEQUENCE` 라 죽은 master 다음 replica 로). 쓰기는 `max_retries 0`(비멱등) 이라 `ConnectionError(-10)`/timeout 으로 실패하다가 heartbeat 150ms×10 + 클라이언트 tend(1초) 안에 새 master 로 간다(5초 미만). 남은 2 노드는 `cluster_size 2`, 옛 replica 가 승격되고 남은 노드가 새 replica 가 되어 `effective_replication_factor 2` 를 다시 맞춘다(migration). `unavailable_partitions`/`dead_partitions` 0, 300개 전부 읽힌다. 노드가 돌아오면(memory 엔진이라 빈 채) `migrate_rx_partitions_initial` ≈ 2/3×4096 파티션을 받아 수 초 만에 채워진다.
- **split brain + generation** (`test_split_brain_generation_policy`): `docker network disconnect` 로 A3 를 떼면 A3 는 혼자 `cluster_size 1`, `effective_replication_factor 1` 로 **모든 파티션의 master** 가 되어 쓰기를 받는다. 다수(A1/A2) 쪽도 쓴다. 합칠 때 기본 정책 `generation` 은 **세대 수가 큰 복사본**이 이긴다: 다수 쪽 1번·소수 쪽 2번 쓰면 소수 값(gen 3) 이 남고 다수 쪽 쓰기는 사라진다. 반대면 다수 값. 세대가 같으면 LUT 로 가른다.
- **split brain + last-update-time** (`test_split_brain_last_update_time_policy`): `set-config … conflict-resolution-policy=last-update-time`(동적, 노드마다) 이면 세대와 무관하게 **나중에 쓴 쪽**이 이긴다(소수 쪽 gen 3 이 먼저, 다수 쪽 gen 2 가 나중 → 다수 값, gen 도 2). 갱신 빈도가 다른 양쪽을 합칠 땐 이쪽이 직관적이다. cold start 의 충돌 해소는 항상 LUT.
- **RF 보다 많은 손실** (`test_losing_more_nodes_than_replication_factor`): RF2 에서 2 노드 kill → 두 복제본이 모두 죽은 노드에 있던 ~1/3 레코드가 안 보인다(150~255/300). AP 는 그 파티션을 `unavailable` 로 세지 않고 빈 master 를 만들어 **쓰기까지 받는다**. 노드가 돌아와도 memory 엔진이라 영구 손실(device 였다면 cold start 로 돌아온다). 그래서 "같은 시점에 RF-1 개까지만 잃어도 된다".

## 헷갈렸던 점 / 함정
- 격리된 노드는 호스트 포트(DNAT) 가 끊겨 클라이언트로 못 붙는다. 그 노드의 네트워크 네임스페이스를 공유하는 tools 컨테이너(`docker run --network container:<node> aerospike-tools aql`) 로 쓴다. 다시 붙일 때 IP 가 바뀌면 포트 매핑이 옛 IP 를 보므로 재시작이 필요하다(테스트는 IP 를 비교한다).
- split brain 비교는 **격리 노드가 그 키의 복제본을 갖고 있어야** 세대가 이어진다. 없으면 소수 쪽은 gen 1 부터 새로 세어 결과가 달라진다(그래서 테스트가 키를 고른다).
- 클라이언트는 사라진 노드를 tend 몇 번 뒤에 떨구고(`get_nodes()` 2개), 돌아오면 peers 로 다시 넣는다. 통계를 비교하려면 `len(get_nodes())` 를 먼저 기다린다.
- 실습 클러스터는 memory 엔진이라 kill 한 노드의 데이터가 사라진다. 운영 device 노드라면 복귀 때 cold start 로 옛 데이터(삭제된 것 포함, 09장) 를 들고 와 LUT 로 합쳐진다.
- `cluster_sizes()` 같은 관찰은 클라이언트가 아니라 `docker exec asinfo` 로 한다(클라이언트가 못 보는 노드도 봐야 하므로).

## 오해 → 실제 (테스트로 확인)
- **오해**: master 가 죽으면 읽기도 쓰기와 같이 실패했다가 복구된다.
  **실제**: 읽기는 재시도 정책으로 replica 에서 바로 답하고, 쓰기만 1.5~2초 실패한다. (`test_single_node_loss_and_rejoin`)
- **오해**: 격리된 소수 노드는 쿼럼이 없어 쓰기를 거부한다.
  **실제**: AP 라 혼자서도 모든 파티션의 master 가 되어 받는다(RF 1). (`test_split_brain_generation_policy`)
- **오해**: 합칠 때 다수 쪽 데이터가 이긴다.
  **실제**: 다수/소수 개념이 없다. 세대 수(기본) 또는 LUT 만 본다. (같은 테스트)
- **오해**: RF 를 넘는 손실이면 그 파티션은 `unavailable_partitions` 로 집계되고 쓰기가 막힌다.
  **실제**: AP 에선 0 으로 남고 빈 파티션에 쓰기도 된다(그건 SC 의 동작). (`test_losing_more_nodes_than_replication_factor`)

## 대응 테스트
- [tests/test_11_failure_ap_consistency.py](../tests/test_11_failure_ap_consistency.py)

## 참고
- Consistency modes(AP: 모든 서브클러스터가 읽기/쓰기 허용, 쓰기 손실 가능; SC 는 EE): https://aerospike.com/docs/database/learn/architecture/clustering/consistency-modes/
- Data distribution(노드 변화 때 재분배, RF, 마이그레이션): https://aerospike.com/docs/database/learn/architecture/clustering/data-distribution/
- 설정 레퍼런스 conflict-resolution-policy(generation/last-update-time, 동점은 LUT→generation, cold start 는 LUT): https://aerospike.com/docs/database/reference/config/
- 클라이언트 정책(max_retries, replica SEQUENCE, read_mode_ap, commit_level): https://aerospike.com/docs/database/learn/policies/
- 메트릭(effective_replication_factor, migrate_*, unavailable_partitions, dead_partitions): https://aerospike.com/docs/database/reference/metrics/
