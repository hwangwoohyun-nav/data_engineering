"""notes/04-replication-and-failure.md 의 증거: 데이터노드를 죽여도 읽기, dead 판정과 재복제, 복귀 뒤 초과 복제본 정리, 2 대 죽으면 missing."""
import json
import re
import subprocess

import pytest

from conftest import DATANODES, NN_CONTAINER, docker_exec, hadoop, hdfs_dfs, nn_jmx, wait_for

MB = 1024 * 1024
BLOCK_RE = re.compile(r"blk_(\d+)_\d+ len=(\d+) Live_repl=(\d+)\s+\[(.*?)\]\s*$", re.M)
IP_RE = re.compile(r"(\d+\.\d+\.\d+\.\d+):9866")
IP_TO_NAME = {ip: name for name, ip in DATANODES.items()}


def fsck(path):
    return hadoop("hdfs", "fsck", path, "-files", "-blocks", "-locations", check=False).stdout


def blocks(path):
    """[(block_id, live_repl, {dn_ip,...}), ...]"""
    return [(int(b), int(r), set(IP_RE.findall(locs))) for b, _, r, locs in BLOCK_RE.findall(fsck(path))]


def live_datanodes():
    return {k.split(":")[0] for k in json.loads(nn_jmx("NameNodeInfo")["LiveNodes"]).keys()}, \
           {k.split(":")[0] for k in json.loads(nn_jmx("NameNodeInfo")["DeadNodes"]).keys()}


def dn_container(ip):
    return f"learn-hadoop-{IP_TO_NAME[ip]}"


def live_ips():
    live, _ = live_datanodes()
    return {json.loads(nn_jmx("NameNodeInfo")["LiveNodes"])[k]["xferaddr"].split(":")[0] for k in json.loads(nn_jmx("NameNodeInfo")["LiveNodes"])}


@pytest.fixture(scope="module", autouse=True)
def all_datanodes_back():
    """어떤 테스트가 실패해도 모듈이 끝나면 데이터노드 3 대를 다시 살리고 NN 에 등록될 때까지 기다린다."""
    yield
    for name in DATANODES:
        subprocess.run(["docker", "start", f"learn-hadoop-{name}"], capture_output=True)
    wait_for(lambda: len(live_ips()) == 3, timeout=120, what="데이터노드 3 대 복귀")
    wait_for(lambda: nn_jmx("NameNodeInfo")["NumberOfMissingBlocks"] == 0, timeout=120, what="missing block 0")


def test_one_dead_datanode_file_still_readable_then_rereplicated(webhdfs, workdir):
    path = f"{workdir}/survivor.bin"
    docker_exec(NN_CONTAINER, "bash", "-c", f"head -c {3 * MB} /dev/zero | hdfs dfs -D dfs.blocksize={MB} -put - {path}")
    before = blocks(path)
    assert len(before) == 3 and all(r == 2 for _, r, _ in before)
    victim = sorted(before[0][2])[0]                    # 첫 블록을 가진 데이터노드 하나를 죽인다
    victim_blocks = [b for b, _, dns in before if victim in dns]

    subprocess.run(["docker", "kill", dn_container(victim)], check=True, capture_output=True)
    # 죽자마자: NN 은 아직 모른다(Live 3). RPC 클라이언트(-cat) 는 죽은 노드에 실패하면 다른 복제본으로 넘어가 성공한다
    assert victim in live_ips()
    assert hdfs_dfs("-cat", path, check=True).count("\0") == 3 * MB
    # 오해 → 실제: WebHDFS 는 NN 이 고른 데이터노드 하나로 리다이렉트할 뿐 failover 가 없다. 죽은 노드로 보내지면 연결 오류
    import requests
    try:
        assert webhdfs.read(path) == b"\0" * (3 * MB)
    except requests.ConnectionError as e:
        assert victim in str(e)
    # 약 20 초(2×recheck 5s + 10×heartbeat 1s) 뒤 dead 판정. 그 뒤로는 NN 이 죽은 노드를 고르지 않아 WebHDFS 도 성공한다
    wait_for(lambda: victim not in live_ips(), timeout=60, interval=1, what="dead 판정")
    assert webhdfs.read(path) == b"\0" * (3 * MB)
    _, dead = live_datanodes()
    assert any(d.startswith(IP_TO_NAME[victim]) or d.startswith(victim) for d in dead) or len(live_ips()) == 2
    # NN 이 under-replicated 블록을 남은 데이터노드로 재복제한다 → 모든 블록이 다시 Live_repl=2, 죽은 노드는 위치에 없다
    def rereplicated():
        now = blocks(path)
        return now if all(r == 2 and victim not in dns for _, r, dns in now) else None
    after = wait_for(rereplicated, timeout=180, interval=2, what="재복제")
    assert {b for b, _, dns in after if victim in dns} == set()
    assert len(after) == 3 and victim_blocks
    for b, _, dns in after:
        if b in victim_blocks:
            assert dns == set(DATANODES.values()) - {victim}   # 남은 두 노드에 복제본이 있다

    # 데이터노드가 돌아오면 그 블록들은 복제본 3 개(초과) 가 됐다가 NN 이 하나를 지워 2 로 돌아온다
    subprocess.run(["docker", "start", dn_container(victim)], check=True, capture_output=True)
    wait_for(lambda: victim in live_ips(), timeout=120, interval=1, what="데이터노드 복귀")
    def trimmed():
        now = blocks(path)
        return now if all(r == 2 for _, r, now_dns in now) else None
    final = wait_for(trimmed, timeout=180, interval=2, what="초과 복제본 정리")
    assert sorted(b for b, _, _ in final) == sorted(b for b, _, _ in before)   # 블록 ID 는 그대로


def test_two_dead_datanodes_make_blocks_missing_and_reads_fail(webhdfs, workdir):
    path = f"{workdir}/doomed.bin"
    docker_exec(NN_CONTAINER, "bash", "-c", f"head -c {MB} /dev/zero | hdfs dfs -D dfs.blocksize={MB} -put - {path}")
    (block_id, _, dns), = blocks(path)
    for ip in dns:
        subprocess.run(["docker", "kill", dn_container(ip)], check=True, capture_output=True)
    wait_for(lambda: len(live_ips()) == 1, timeout=60, interval=1, what="2 대 dead 판정")

    p = hadoop("hdfs", "dfs", "-cat", path, check=False)
    # BlockMissingException 의 메시지. 클라이언트는 dfs.client.retry.window.base(3s) 간격으로 몇 번 더 물어본 뒤(약 30 초) 포기한다
    assert p.returncode != 0 and "Could not obtain block" in p.stderr and f"blk_{block_id}" in p.stderr
    assert "No live nodes contain current block" in p.stderr
    r = webhdfs.get(path, "OPEN")
    assert r.status_code != 200                             # NN 이 살아 있는 복제본을 못 찾는다
    report = fsck(path)
    assert "MISSING" in report and "CORRUPT" in report       # fsck 상태는 CORRUPT
    # 클러스터 전체 missing 수는 다른 파일(두 복제본이 모두 죽은 노드에 있던 블록) 도 포함한다. 이 파일만 세려면 fsck
    assert nn_jmx("NameNodeInfo")["NumberOfMissingBlocks"] >= 1
    assert re.search(r"Missing blocks:\s+1\b", report)
    # 그래도 네임스페이스는 멀쩡하다: 메타데이터는 NN 에 있으니 ls 는 된다
    assert webhdfs.status(path)["length"] == MB

    # 살아 있는 데이터노드가 1 대뿐이어도 쓰기는 된다: dfs.replication.min=1 만 만족하면 되고 나머지는 나중에 채운다
    docker_exec(NN_CONTAINER, "bash", "-c", f"head -c {MB} /dev/zero | hdfs dfs -D dfs.blocksize={MB} -put - {workdir}/degraded.bin")
    (_, live, where), = blocks(f"{workdir}/degraded.bin")
    assert live == 1 and where == set(DATANODES.values()) - dns
    assert hdfs_dfs("-stat", "%r", f"{workdir}/degraded.bin").strip() == "2"   # 목표는 여전히 2

    # 두 노드가 돌아오면 missing 이 사라지고(블록은 디스크에 그대로 있었다) degraded 도 2 로 채워진다
    for ip in dns:
        subprocess.run(["docker", "start", dn_container(ip)], check=True, capture_output=True)
    wait_for(lambda: len(live_ips()) == 3, timeout=120, interval=1, what="복귀")
    wait_for(lambda: nn_jmx("NameNodeInfo")["NumberOfMissingBlocks"] == 0, timeout=120, what="missing 0")
    assert webhdfs.read(path) == b"\0" * MB
    wait_for(lambda: blocks(f"{workdir}/degraded.bin")[0][1] == 2, timeout=180, interval=2, what="degraded 재복제")
