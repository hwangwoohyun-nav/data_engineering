# 10. 클러스터와 파티션

**한 줄 요약**: 네임스페이스는 **4096 파티션**으로 나뉘고(digest 앞 12비트), 파티션마다 노드 순서(succession list) 가 정해져 첫 노드가 master, 다음이 replica 다. 클러스터 멤버십은 heartbeat(mesh) 로, 파티션 맵은 principal 이 계산해 `cluster_key` 로 버전을 매긴다. 클라이언트는 그 맵을 받아(tend) **master 노드로 단일 홉** 요청을 보낸다.

## 핵심 개념
- **멤버십** (`test_cluster_membership`): 설정 `node-id a1` → 노드 이름 `A1`(없으면 fabric 포트+MAC). `cluster_size`/`cluster_key`/`cluster_integrity`/`cluster_principal`(가장 큰 node id, 여기선 A3) 이 모든 노드에서 같다. `cluster-stable:size=3;namespace=test` 는 안정되면 cluster_key 를, 크기가 다르면 오류 `cluster not specified size` 를 준다(배포 스크립트의 대기 조건). heartbeat `mode mesh`, `interval 150`ms × `timeout 10` = 1.5초 놓치면 이탈. 호스트 클라이언트는 `service-clear-alt`/`peers-clear-alt`(`alternate-access-address 127.0.0.1` + 포트) 로 노드를 찾는다. `use_services_alternate: True` 가 그 스위치.
- **파티션 맵** (`test_partition_map`): info `replicas` = `ns:regime,n_replicas,<master 비트맵>,<replica 비트맵>`(base64 512B, `byte[pid>>3] & 0x80>>(pid&7)`). master 비트맵 합 = 4096, replica 합 = 4096, 한 노드에서 둘은 겹치지 않는다. 노드당 master 수는 해시라 ±10% (1316/1402/1378). `partition-info` 는 파티션별 `state`(S sync/A absent)·`replica`(0 master/1 replica/-1)·`working_master`·`records`. `client.get_key_partition_id(ns, set, key)` = digest 앞 12비트(00장 계산과 같다).
- **스마트 클라이언트** (`test_smart_client_routes_to_master`): 200개 쓰기의 `client_write_success` 가 노드별로 정확히 "그 키의 master 노드" 개수와 같고 `client_proxy_complete` 는 0 — 클라이언트가 맵을 알고 바로 보낸다. 쓰기는 master 가 받아 replica 로 동기 복제(`commit_level ALL` 기본) 하므로 `objects` 는 2배(400), `master_objects` 는 200. 읽기 정책 `replica`: 기본 `SEQUENCE`(master 먼저, 실패 시 replica), `MASTER`, `ANY`(master/replica 번갈아 → 읽기 분산, 다만 AP 라 아직 복제 안 된 값을 읽을 수 있다), `RANDOM`, `PREFER_RACK`(EE rack-id). 배치도 키별 master 노드로 쪼개진다(`batch_sub_read_success`).
- **CE 의 균형 알고리즘**: `prefer-uniform-balance` 는 EE 기본이고 CE 는 원래 알고리즘(노드 변화 때 데이터 이동 최소화, 파티션 수는 ±) 만 쓴다. `asadm -e "show pmap"` 으로 노드별 Primary/Secondary 파티션 수를 본다.

## 헷갈렸던 점 / 함정
- `partition-info` 는 **요청한 노드 시점**이다. 그 노드가 안 가진 파티션은 `A`(absent) 로 나온다. 전체 맵은 `replicas` 비트맵이 간단하다.
- `info_all(cmd)` 의 값은 `(error, "value\n")` 튜플이고 `info_single_node` 는 `"cmd\tvalue\n"` 문자열이다. 둘 다 strip 이 필요하다.
- `cluster_principal` 은 "리더"가 아니다. 파티션 맵 계산을 조율할 뿐 데이터 경로엔 없다.
- `peers-clear-std` 는 컨테이너 IP(172.28.x) 라 호스트에서 쓰면 두 번째 노드부터 못 붙는다. alternate 를 안 켜면 "노드 1개만 보이는" 증상이 된다.
- `replica=ANY` 로 분산 읽기를 하면 AP 모드에선 복제 지연 중인 옛 값을 읽을 수 있다(11장).

## 오해 → 실제 (테스트로 확인)
- **오해**: 파티션은 노드 수로 나눠 정확히 1365/1365/1366 으로 배분된다.
  **실제**: CE 알고리즘은 해시 기반이라 1316/1402/1378 처럼 치우친다. 균등 배분(`prefer-uniform-balance`) 은 EE. (`test_partition_map`)
- **오해**: `partition-info` 의 state 는 전부 S 다.
  **실제**: 그 노드가 복제본을 안 가진 파티션은 A(absent). (`test_partition_map`)
- **오해**: `POLICY_REPLICA_SEQUENCE` 는 master/replica 를 순서대로 돌아가며 읽는다.
  **실제**: 정상일 땐 항상 master. 순서는 실패 시 폴백 순서다. 분산은 `ANY`. (`test_smart_client_routes_to_master`)

## 대응 테스트
- [tests/test_10_cluster_partitions.py](../tests/test_10_cluster_partitions.py)

## 참고
- Data distribution(4096 파티션, succession list, master/replica, RF 1~8 CE, uniform balance EE): https://aerospike.com/docs/database/learn/architecture/clustering/data-distribution/
- Rack awareness: https://aerospike.com/docs/database/learn/architecture/clustering/rack-aware/
- info 명령(replicas, partition-info, cluster-stable, peers-clear-alt, service-clear-alt): https://aerospike.com/docs/database/reference/info/
- 네트워크 설정(heartbeat mesh/interval/timeout, alternate-access-address, node-id): https://aerospike.com/docs/database/reference/config/
- Python read policy replica / get_key_partition_id: https://aerospike-python-client.readthedocs.io/en/latest/client.html
- 클러스터 통계(cluster_size, cluster_key, cluster_principal, cluster_integrity): https://aerospike.com/docs/database/reference/metrics/
