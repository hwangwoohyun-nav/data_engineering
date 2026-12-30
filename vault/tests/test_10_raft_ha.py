"""10 Raft 통합 저장소와 HA: 3 노드 토폴로지, 리더/standby 와 forwarding, 리더 kill → 선출, 재시작 = 봉인, step-down, 스냅샷, remove-peer."""
import json
import subprocess
import time
import uuid

import pytest
import requests

from conftest import CLI, ROOT, docker, wait_for

NODES = {1: "http://127.0.0.1:18201", 2: "http://127.0.0.1:18202", 3: "http://127.0.0.1:18203"}
CONTAINERS = {i: f"learn-vault-{i}" for i in NODES}
INIT = ROOT / ".vault" / "cluster-init.json"


def health(i, **params):
    return requests.get(f"{NODES[i]}/v1/sys/health", params=params, timeout=5)


def up(i):
    try:
        return health(i).status_code < 600                       # sealed 503, standby 429, removed 530 … 응답만 오면 "떠 있다"
    except requests.exceptions.RequestException:
        return False


@pytest.fixture(scope="module")
def cluster():
    if not INIT.exists() or not all(up(i) for i in NODES):
        pytest.skip("raft 클러스터(scripts/up.sh --profile cluster) 가 없다")
    init = json.loads(INIT.read_text())
    return {"token": init["root_token"], "keys": init["unseal_keys_b64"]}


def api(cluster, i, method, path, headers=None, **kw):
    # standby 가 리더와 아직 연결되지 않았으면 forwarding 대신 307 redirect(Location: http://vault-N:8200, 컨테이너 이름) 를 준다 → 따라가지 않는다
    return requests.request(method, f"{NODES[i]}/v1/{path}", headers={"X-Vault-Token": cluster["token"], **(headers or {})}, timeout=10, allow_redirects=False, **kw)


def cli(cluster, i, *args):
    r = subprocess.run([CLI, *args], capture_output=True, text=True, env={"VAULT_ADDR": NODES[i], "VAULT_TOKEN": cluster["token"], "PATH": "/usr/bin:/bin"}, timeout=60)
    assert r.returncode == 0, r.stderr
    return r.stdout


def unseal(cluster, i):
    for k in cluster["keys"][:2]:
        requests.put(f"{NODES[i]}/v1/sys/unseal", json={"key": k}, timeout=10)
    return health(i).json()["sealed"] is False


def leader_of(cluster):
    for i in NODES:
        try:
            d = requests.get(f"{NODES[i]}/v1/sys/leader", timeout=3).json()
            if d.get("is_self"):
                return i
        except (requests.exceptions.RequestException, ValueError):
            pass
    return None


def peers(cluster, i=None):
    i = i or leader_of(cluster)
    return {s["node_id"]: s for s in api(cluster, i, "GET", "sys/storage/raft/configuration").json()["data"]["config"]["servers"]}


def wipe_and_restart(i):
    """remove-peer 된 노드는 같은 데이터 디렉터리로는 돌아올 수 없다. 볼륨을 비우고 다시 띄워 retry_join 으로 새로 합류시킨다."""
    docker("stop", CONTAINERS[i])
    docker("run", "--rm", "-v", f"vault_vault{i}-data:/vault/file", "busybox:1.36", "sh", "-c", "rm -rf /vault/file/* /vault/file/.??*")
    docker("start", CONTAINERS[i])
    wait_for(lambda: up(i), timeout=60, what="재시작")


def ensure_running_and_unsealed(cluster):
    for i, c in CONTAINERS.items():
        if docker("inspect", "-f", "{{.State.Running}}", c).stdout.strip() != "true":
            docker("start", c)
        wait_for(lambda: up(i), timeout=60, what=f"{c} 응답")
        if health(i).json().get("removed_from_cluster"):
            wipe_and_restart(i)
        if health(i).json()["sealed"]:
            wait_for(lambda: unseal(cluster, i), timeout=90, interval=2, what=f"{c} unseal")
    wait_for(lambda: leader_of(cluster) is not None, timeout=60, what="리더")
    wait_for(lambda: len(peers(cluster)) == 3 and all(s["voter"] for s in peers(cluster).values()), timeout=90, interval=2, what="voter 3")


@pytest.fixture(autouse=True)
def _healthy_cluster(cluster):
    ensure_running_and_unsealed(cluster)         # 앞 테스트(또는 이전 실행) 가 남긴 상태를 정리하고 시작한다
    yield
    ensure_running_and_unsealed(cluster)


@pytest.fixture(scope="module")
def kv(cluster):
    ensure_running_and_unsealed(cluster)
    name = f"learn-10-{uuid.uuid4().hex[:8]}"
    api(cluster, leader_of(cluster), "POST", f"sys/mounts/{name}", json={"type": "kv", "options": {"version": "2"}}).raise_for_status()
    yield name
    api(cluster, leader_of(cluster), "DELETE", f"sys/mounts/{name}")


# ---------------------------------------------------------------- 토폴로지

def test_three_voters_one_leader(cluster):
    p = peers(cluster)
    assert set(p) == {"vault-1", "vault-2", "vault-3"} and sum(s["leader"] for s in p.values()) == 1
    assert all(s["voter"] for s in p.values()) and p["vault-2"]["address"] == "vault-2:8201"       # cluster_addr(8201) 로 raft 통신
    leader = leader_of(cluster)
    # sys/leader 는 무인증. 리더만 is_self, 셋 다 같은 leader_address 와 raft 인덱스
    infos = {i: requests.get(f"{NODES[i]}/v1/sys/leader", timeout=5).json() for i in NODES}
    assert [i for i, d in infos.items() if d["is_self"]] == [leader]
    assert len({d["leader_address"] for d in infos.values()}) == 1 and infos[leader]["leader_address"] == f"http://vault-{leader}:8200"
    assert all(d["ha_enabled"] and d["raft_committed_index"] >= d["raft_applied_index"] for d in infos.values())
    # health: 리더 200, standby 429 (standbyok=true 면 200). 로드밸런서 헬스체크가 이걸 쓴다
    for i in NODES:
        assert health(i).status_code == (200 if i == leader else 429)
        assert health(i, standbyok="true").status_code == 200
        assert health(i).json()["standby"] is (i != leader)
    # ha-status: 노드 3개, active 1, standby 의 last_echo 가 있다
    ha = api(cluster, leader, "GET", "sys/ha-status").json()["data"]["nodes"]
    assert len(ha) == 3 and sum(n["active_node"] for n in ha) == 1 and all(n["last_echo"] for n in ha if not n["active_node"])
    # autopilot: 건강, 장애 허용 1 (3 노드 중 1 죽어도 과반)
    st = api(cluster, leader, "GET", "sys/storage/raft/autopilot/state").json()["data"]
    assert st["healthy"] is True and st["failure_tolerance"] == 1 and set(st["voters"]) == set(p) and st["leader"] == f"vault-{leader}"
    cfg = api(cluster, leader, "GET", "sys/storage/raft/autopilot/configuration").json()["data"]
    assert cfg["cleanup_dead_servers"] is False and cfg["server_stabilization_time"] == "10s" and cfg["last_contact_threshold"] == "10s"
    # CLI
    out = cli(cluster, leader, "operator", "raft", "list-peers")
    assert out.count("follower") == 2 and out.count("leader") == 1
    assert cli(cluster, leader, "operator", "members").count("http://vault-") == 3


# ---------------------------------------------------------------- forwarding

def test_standby_forwards_writes_to_leader(cluster, kv):
    leader = leader_of(cluster)
    standby = [i for i in NODES if i != leader][0]
    other = [i for i in NODES if i not in (leader, standby)][0]
    r = api(cluster, standby, "POST", f"{kv}/data/fwd", json={"data": {"via": f"vault-{standby}"}})
    assert r.status_code == 200                                     # standby 가 리더로 forwarding 해 준다 (클라이언트는 아무 노드나 써도 된다)
    assert api(cluster, other, "GET", f"{kv}/data/fwd").json()["data"]["data"]["via"] == f"vault-{standby}"
    # 토큰 생성 같은 "쓰기" 도 standby 로 보낼 수 있다
    tok = api(cluster, standby, "POST", "auth/token/create", json={"policies": ["default"], "ttl": "1m"}).json()["auth"]["client_token"]
    assert requests.get(f"{NODES[other]}/v1/auth/token/lookup-self", headers={"X-Vault-Token": tok}, timeout=5).status_code == 200
    # raft 인덱스는 세 노드가 같이 올라간다
    idx = {i: requests.get(f"{NODES[i]}/v1/sys/leader", timeout=5).json()["raft_committed_index"] for i in NODES}
    assert max(idx.values()) - min(idx.values()) <= 2


# ---------------------------------------------------------------- 리더 kill

def test_leader_kill_elects_new_leader_and_restart_is_sealed(cluster, kv):
    old = leader_of(cluster)
    before = api(cluster, old, "POST", f"{kv}/data/before", json={"data": {"n": "1"}}).json()["data"]["version"]
    docker("kill", CONTAINERS[old])
    t0 = time.monotonic()
    new = wait_for(lambda: (lambda l: l if l and l != old else None)(leader_of(cluster)), timeout=60, what="새 리더")
    elected_in = time.monotonic() - t0
    assert new != old and elected_in < 30, elected_in
    # 리더가 없던 사이의 쓰기는 실패하거나(연결/503) 새 리더로 간다 → "사라지는" 게 아니라 클라이언트가 결과를 안다
    assert api(cluster, new, "POST", f"{kv}/data/during", json={"data": {"n": "2"}}).status_code == 200
    assert api(cluster, new, "GET", f"{kv}/data/before").json()["data"]["data"]["n"] == "1"       # 죽기 전 커밋은 남아 있다
    # 2 노드로도 과반이라 동작하지만 장애 허용은 0 (autopilot 상태는 last_contact_threshold 10s 뒤에 unhealthy 로 바뀐다)
    def autopilot():
        r = api(cluster, new, "GET", "sys/storage/raft/autopilot/state")
        return r.json()["data"] if r.status_code == 200 else None
    st = wait_for(lambda: (lambda d: d if d and d["servers"][f"vault-{old}"]["healthy"] is False else None)(autopilot()), timeout=60, interval=2, what="autopilot unhealthy")
    assert st["failure_tolerance"] == 0 and st["healthy"] is False     # 서버 하나가 unhealthy 면 클러스터도 unhealthy
    # 죽은 노드를 다시 띄우면 봉인 상태로 뜬다 (unseal 키 없이는 raft 데이터를 못 읽는다)
    docker("start", CONTAINERS[old])
    wait_for(lambda: up(old), timeout=60, what="재시작")
    h = health(old).json()
    assert h["sealed"] is True and h["initialized"] is True
    assert api(cluster, old, "GET", f"{kv}/data/before").status_code == 503                         # sealed
    assert unseal(cluster, old)
    # follower 로 돌아오고, 죽어 있는 동안 쓴 데이터를 따라잡는다
    wait_for(lambda: peers(cluster, new).get(f"vault-{old}", {}).get("voter") is True, timeout=60, interval=2, what="복귀 voter")
    assert leader_of(cluster) == new and health(old).json()["standby"] is True
    # 복귀 직후엔 리더와의 forwarding 연결이 아직 없어 307 redirect 를 줄 수 있다
    r = wait_for(lambda: (lambda x: [x] if x.status_code == 200 else None)(api(cluster, old, "GET", f"{kv}/data/during")), timeout=30, what="복귀 노드 forwarding")[0]
    assert r.json()["data"]["data"]["n"] == "2"


# ---------------------------------------------------------------- step-down

def test_step_down_hands_leadership_over(cluster, kv):
    old = leader_of(cluster)
    r = api(cluster, old, "PUT", "sys/step-down")
    assert r.status_code == 204
    new = wait_for(lambda: (lambda l: l if l and l != old else None)(leader_of(cluster)), timeout=30, what="step-down 뒤 리더")
    assert new != old and health(old).json()["standby"] is True and health(old).json()["sealed"] is False   # 옛 리더는 봉인되지 않고 standby 로
    assert api(cluster, old, "GET", f"{kv}/data/before").status_code == 200                          # forwarding 으로 계속 동작
    # standby 에 step-down 을 보내면 (리더로 forwarding 되어) 지금 리더가 내려간다
    standby = [i for i in NODES if i != new][0]
    assert api(cluster, standby, "PUT", "sys/step-down").status_code == 204
    wait_for(lambda: (lambda l: l if l and l != new else None)(leader_of(cluster)), timeout=30, what="두 번째 step-down")


# ---------------------------------------------------------------- 스냅샷

def test_snapshot_restore_rolls_back_later_writes(cluster, kv, tmp_path):
    leader = leader_of(cluster)
    api(cluster, leader, "POST", f"{kv}/data/snap", json={"data": {"state": "in-snapshot"}}).raise_for_status()
    snap = api(cluster, leader, "GET", "sys/storage/raft/snapshot").content
    assert snap[:2] == b"\x1f\x8b" and len(snap) > 1000                      # gzip tar (raft 상태 + barrier 로 암호화된 데이터)
    api(cluster, leader, "POST", f"{kv}/data/snap", json={"data": {"state": "after-snapshot"}}).raise_for_status()
    api(cluster, leader, "POST", f"{kv}/data/only-after", json={"data": {"x": "1"}}).raise_for_status()
    r = api(cluster, leader, "POST", "sys/storage/raft/snapshot", data=snap, headers={"Content-Type": "application/octet-stream"})
    assert r.status_code == 204
    wait_for(lambda: leader_of(cluster) is not None and up(1) and up(2) and up(3), timeout=60, what="restore 뒤 안정")
    def snap_state(i):
        r = api(cluster, i, "GET", f"{kv}/data/snap")
        return r.json()["data"] if r.status_code == 200 else None
    # 스냅샷 이후의 쓰기는 되돌아갔다 (세 노드 모두, 복원 직후엔 standby 가 리더에 다시 붙을 때까지 307/503). 운영에선 "복원 = 그 사이 발급한 토큰/lease/비밀 전부 소실"
    for i in NODES:
        d = wait_for(lambda: (lambda x: x if x and x["data"]["state"] == "in-snapshot" else None)(snap_state(i)), timeout=60, interval=2, what=f"vault-{i} 롤백")
        assert d["metadata"]["version"] == 1
    leader = leader_of(cluster)
    assert api(cluster, leader, "GET", f"{kv}/data/only-after").status_code == 404
    # 다른 클러스터의 스냅샷은 force 가 필요하다. 스냅샷은 바이너리라 CLI 가 편하다
    out = tmp_path / "s.snap"
    cli(cluster, leader, "operator", "raft", "snapshot", "save", str(out))
    assert out.stat().st_size > 1000


# ---------------------------------------------------------------- remove-peer

def test_remove_peer_and_rejoin_needs_clean_data_dir(cluster, kv):
    leader = leader_of(cluster)
    victim = [i for i in NODES if i != leader][-1]
    r = api(cluster, leader, "POST", "sys/storage/raft/remove-peer", json={"server_id": f"vault-{victim}"})
    assert r.status_code == 204
    wait_for(lambda: f"vault-{victim}" not in peers(cluster, leader), timeout=30, what="peer 제거")
    st = wait_for(lambda: (lambda d: d if len(d["voters"]) == 2 else None)(api(cluster, leader, "GET", "sys/storage/raft/autopilot/state").json()["data"]), timeout=60, interval=2, what="autopilot voters 2")
    assert st["failure_tolerance"] == 0
    # 빠진 노드는 자기가 제거됐음을 알고(removed_from_cluster) 봉인된다. 요청은 안 받는다
    wait_for(lambda: health(victim).json().get("removed_from_cluster") is True, timeout=60, what="removed_from_cluster")
    h = health(victim).json()
    assert h["sealed"] is True
    # 같은 데이터 디렉터리로는 다시 못 들어온다 (unseal 해도 removed 상태). 데이터를 지우고 새로 합류해야 한다
    for k in cluster["keys"][:2]:
        requests.put(f"{NODES[victim]}/v1/sys/unseal", json={"key": k}, timeout=10)
    time.sleep(2)
    assert health(victim).json()["removed_from_cluster"] is True and f"vault-{victim}" not in peers(cluster, leader)
    wipe_and_restart(victim)
    # retry_join 이 리더에 challenge 를 받으면 unseal 키로 답하고 합류한다 (키를 넣기 전엔 sealed/uninitialized 로 보인다)
    wait_for(lambda: unseal(cluster, victim), timeout=90, interval=3, what="재합류 unseal")
    wait_for(lambda: peers(cluster, leader).get(f"vault-{victim}", {}).get("voter") is True, timeout=90, interval=2, what="voter 복귀")
    assert health(victim).json()["removed_from_cluster"] is False
    assert api(cluster, victim, "GET", f"{kv}/data/snap").json()["data"]["data"]["state"] == "in-snapshot"   # 데이터는 리더에서 복제
