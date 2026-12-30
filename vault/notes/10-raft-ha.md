# 10 Raft 통합 저장소와 HA

한 줄 요약: **raft 3 노드 중 리더(active) 하나만 요청을 처리하고 standby 는 리더로 forwarding 한다.** 리더가 죽으면 과반(2) 이 남아 있는 한 몇 초 안에 새 리더가 뽑히고, 죽어 있던 사이의 쓰기는 "사라지는" 게 아니라 클라이언트에게 실패로 돌아오거나 새 리더에 커밋된다. 재시작한 노드는 항상 봉인(sealed) 상태로 뜨고, 스냅샷 복원은 그 이후의 모든 쓰기(토큰·lease 포함) 를 되돌리며, remove-peer 된 노드는 데이터 디렉터리를 비워야 다시 들어온다.

대응 테스트: [tests/test_10_raft_ha.py](../tests/test_10_raft_ha.py) (6개; `scripts/up.sh --profile cluster`, `learn-vault-1~3` = `127.0.0.1:18201~18203`, 키는 `.vault/cluster-init.json`)

## 핵심 개념

### 토폴로지
- 설정: `storage "raft" { node_id, retry_join { leader_api_addr } ×3 }`, `api_addr`(클라이언트/forwarding 용 8200), `cluster_addr`(raft·노드 간 8201, 항상 TLS: `https://vault-1:8201`). 첫 노드만 `operator init`, 나머지는 retry_join 이 리더에서 **challenge** 를 받아 unseal 키로 답하고 합류한다 → 합류 전 노드는 키를 넣어도 sealed 로 남으므로 `up.sh` 는 unseal 뒤 상태를 확인하고 재시도한다.
- `sys/storage/raft/configuration`(= `operator raft list-peers`): node_id/address/leader/voter. 합류 직후 non-voter 였다가 autopilot 의 `server_stabilization_time`(10s) 뒤 voter 로 승격.
- `sys/leader`(무인증): `is_self`(리더만 true), `leader_address`, `raft_committed_index`/`raft_applied_index`(세 노드가 같이 오른다). `sys/ha-status`: 노드 목록·active·`last_echo`(standby 가 리더에 보내는 echo). `operator members` 도 같은 정보.
- autopilot(`sys/storage/raft/autopilot/state`): `healthy`, `failure_tolerance`(3 노드 = 1), 서버별 `healthy`/`last_contact`. 기본 설정 `cleanup_dead_servers=false`, `last_contact_threshold=10s`, `dead_server_last_contact_threshold=24h`, `min_quorum=0`. 상태는 10초 임계가 지나야 unhealthy 로 바뀐다(즉시 아님).

### health 코드와 로드밸런서
`sys/health`: 리더 200, **standby 429**, sealed 503, uninitialized 501, **제거된 노드 530**. `?standbyok=true` 면 standby 도 200. LB 뒤에 세 노드를 두고 기본 health 를 쓰면 리더만 트래픽을 받고, standbyok 를 쓰면 전부 받되 standby 는 forwarding 한다.

### forwarding vs redirect
standby 에 온 요청(쓰기·토큰 생성 포함) 은 리더로 **forwarding** 되어 클라이언트는 아무 노드나 써도 된다. 단 standby 가 리더와의 클러스터 연결을 아직 못 맺었을 때(복귀 직후, 스냅샷 복원 직후) 는 **307 redirect** 를 `Location: http://vault-N:8200`(= `api_addr`, 컨테이너 이름) 으로 준다 → 호스트에서 따라가면 DNS 실패. `allow_redirects=False` 로 받고 200 이 될 때까지 기다린다.

### 리더 장애
`docker kill` 리더 → 남은 2 노드가 수 초 안에 새 리더 선출(테스트 30초 안, 실제 수 초). 그 사이 요청은 연결 오류/503. 죽기 전 커밋은 남아 있고 새 리더에 쓴 것도 커밋된다. 2 노드는 과반이지만 `failure_tolerance 0`, autopilot `healthy false`. 죽은 노드를 다시 띄우면 **sealed** 로 뜬다(503) → unseal 하면 follower 로 복귀해 밀린 로그를 따라잡는다.

### step-down
`sys/step-down`(PUT, sudo) → 리더가 자리를 내놓고 standby 가 된다(봉인되지 않는다). standby 에 보내면 forwarding 되어 현재 리더가 내려간다. 롤링 업그레이드 때 리더를 마지막에 내리는 용도.

### 스냅샷
`GET sys/storage/raft/snapshot` → gzip tar(raft 상태 + barrier 로 암호화된 데이터, unseal 키 없이는 못 읽는다). `POST …/snapshot`(같은 클러스터) / `snapshot-force`(다른 클러스터, unseal 키도 그 클러스터 것으로 바뀐다) 로 복원. 복원하면 **그 이후의 모든 쓰기가 되돌아간다**(비밀·토큰·lease·마운트). 복원 직후 standby 들이 리더에 다시 붙을 때까지 307/503. CLI `operator raft snapshot save/restore`.

### remove-peer
`sys/storage/raft/remove-peer {server_id}` → 즉시 peer 에서 빠지고 autopilot voters 2, failure_tolerance 0. 빠진 노드는 자기가 제거된 걸 알고 **봉인 + `removed_from_cluster: true`(health 530)** 가 되며 같은 데이터 디렉터리로는 unseal 해도 돌아오지 못한다. 복귀는 데이터를 지우고(`rm -rf /vault/file/*`) 재시작 → retry_join → unseal 키로 challenge 응답 → 리더에서 데이터 복제.

## 헷갈렸던 점 / 함정
- `docker kill` 뒤 autopilot 상태는 바로 바뀌지 않는다(10s). 리더 선출(`sys/leader`) 과 autopilot 판단은 별개의 시계다.
- 테스트는 모듈 안에서 리더가 계속 바뀌므로 노드 번호를 하드코딩하지 않고 매번 `leader_of()` 로 찾는다. 모듈 autouse 픽스처가 시작·끝마다 "3 노드 떠 있음 + unsealed + voter 3" 을 복구한다(removed 노드는 볼륨을 비우고 재합류).
- requests 는 기본으로 307 을 따라가 컨테이너 이름을 해석하려 한다 → `allow_redirects=False`.

## 오해 → 실제
- 오해: 리더가 죽으면 그 노드의 health 는 연결 거부뿐이고, 재시작하면 그대로 standby 로 돌아온다. → 실제: 재시작 = **sealed**. unseal 을 해 줘야 follower 가 된다 (auto-unseal 이 없는 한, 11장).
- 오해: standby 는 항상 forwarding 한다. → 실제: 리더와의 클러스터 연결이 없으면 **307 redirect**. 복귀/복원 직후 잠깐 이 상태.
- 오해: remove-peer 한 노드는 unseal 하면 다시 합류한다. → 실제: `removed_from_cluster` 로 봉인된 채 남는다. 데이터를 비우고 새로 join.
- 오해: autopilot `failure_tolerance`/`healthy` 는 kill 직후 바뀐다. → 실제: `last_contact_threshold` 10초 뒤.

(리더 1/standby 429/forwarding/선출/스냅샷 롤백/step-down 은 예측대로.)

## 참고
- Integrated storage(raft): https://developer.hashicorp.com/vault/docs/configuration/storage/raft , 개념: https://developer.hashicorp.com/vault/docs/internals/integrated-storage
- HA 와 forwarding/redirect: https://developer.hashicorp.com/vault/docs/concepts/ha , `sys/health` 코드: https://developer.hashicorp.com/vault/api-docs/system/health
- raft API(configuration/remove-peer/snapshot/autopilot): https://developer.hashicorp.com/vault/api-docs/system/storage/raft , autopilot: https://developer.hashicorp.com/vault/api-docs/system/storage/raftautopilot
- `sys/leader`, `sys/ha-status`, `sys/step-down`: https://developer.hashicorp.com/vault/api-docs/system/leader , https://developer.hashicorp.com/vault/api-docs/system/ha-status , https://developer.hashicorp.com/vault/api-docs/system/step-down
- 스냅샷 운영: https://developer.hashicorp.com/vault/tutorials/raft/raft-storage#data-snapshots-for-recovery
