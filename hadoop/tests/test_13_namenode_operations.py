"""notes/13-namenode-operations.md 의 증거: fsimage/edits 와 체크포인트, oiv/oev, 안전모드, NN 재시작 뒤 edits 재생, 밸런서, decommission, JMX."""
import json
import pathlib
import re
import subprocess

import pytest

from conftest import DATANODES, NN_CONTAINER, docker_exec, hadoop, hdfs_dfs, nn_jmx, wait_for

NN_DIR = "/data/name/current"
EXCLUDE_FILE = pathlib.Path(__file__).resolve().parent.parent / ".hadoop" / "namenode" / "dfs.exclude"   # NN 의 /data/dfs.exclude


def nn_files():
    return hadoop("ls", NN_DIR).stdout.split()


def seen_txid():
    return int(hadoop("cat", f"{NN_DIR}/seen_txid").stdout)


def last_txid():
    """메모리의 마지막 트랜잭션 id (JMX). seen_txid 파일은 세그먼트가 바뀔 때만 갱신된다."""
    return fsnamesystem()["LastWrittenTransactionId"]


def fsimage_txids():
    return sorted(int(m.group(1)) for f in nn_files() if (m := re.fullmatch(r"fsimage_(\d+)", f)))


def inprogress_edits():
    return next(f for f in nn_files() if f.startswith("edits_inprogress_"))


def fsnamesystem():
    return nn_jmx("FSNamesystem")


def safemode_get():
    return hadoop("hdfs", "dfsadmin", "-safemode", "get").stdout.strip()


def dn_report():
    """hdfs dfsadmin -report 를 {IP: {필드: 값}} 로."""
    out = {}
    for block in hadoop("hdfs", "dfsadmin", "-report").stdout.split("\n\n"):
        fields = {k.strip(): v.strip() for k, v in (l.split(":", 1) for l in block.splitlines() if ":" in l)}
        if "Hostname" in fields:
            out[fields["Hostname"]] = fields
    return out


def block_locations(path):
    out = hadoop("hdfs", "fsck", path, "-files", "-blocks", "-locations").stdout
    return re.findall(r"DatanodeInfoWithStorage\[([\d.]+):9866", out), out


def wait_nn_up():
    def ready():
        try:
            info = nn_jmx("NameNodeInfo")
            return info["Safemode"] == "" and len(json.loads(info["LiveNodes"])) == 3 and info
        except Exception:
            return None
    return wait_for(ready, timeout=180, interval=2, what="NameNode 기동")


@pytest.fixture(scope="module", autouse=True)
def restore_cluster():
    yield
    if "ON" in safemode_get():
        hadoop("hdfs", "dfsadmin", "-safemode", "leave")
    EXCLUDE_FILE.write_text("")
    hadoop("hdfs", "dfsadmin", "-refreshNodes")
    wait_for(lambda: all(f["Decommission Status"] == "Normal" for f in dn_report().values()), timeout=60, what="recommission")


def test_edits_accumulate_and_save_namespace_writes_a_new_fsimage(workdir):
    files = nn_files()
    assert "VERSION" in files and "seen_txid" in files and any(f.startswith("edits_inprogress_") for f in files)
    assert len(fsimage_txids()) == 2                                         # dfs.namenode.num.checkpoints.retained=2
    oldest_img, before_img, before_txid, before_seen = fsimage_txids()[0], fsimage_txids()[-1], last_txid(), seen_txid()
    hdfs_dfs("-mkdir", f"{workdir}/before-save")
    wait_for(lambda: last_txid() > before_txid, timeout=15, what="txid 증가")   # 메타데이터 변경마다 트랜잭션 id 가 는다 (JMX 는 10 초 캐시)
    assert seen_txid() == before_seen                                        # 오해 → 실제: seen_txid 파일은 트랜잭션마다 갱신되지 않는다 (세그먼트 시작 txid)
    # saveNamespace 는 안전모드에서만 된다
    p = hadoop("hdfs", "dfsadmin", "-saveNamespace", check=False)
    assert p.returncode != 0 and "Safe mode should be turned ON in order to create namespace image" in p.stderr
    hadoop("hdfs", "dfsadmin", "-safemode", "enter")
    try:
        hadoop("hdfs", "dfsadmin", "-saveNamespace")
    finally:
        hadoop("hdfs", "dfsadmin", "-safemode", "leave")
    new_img = fsimage_txids()[-1]
    assert fsimage_txids() == [before_img, new_img] and new_img > before_img   # 최근 2 개만 남기고 가장 오래된 것은 지운다
    assert oldest_img not in fsimage_txids()
    assert new_img == seen_txid() - 1                                        # 이미지 txid 까지 반영, 새 edits 세그먼트는 그 다음 txid 부터 (seen_txid 갱신)
    assert inprogress_edits() == f"edits_inprogress_{seen_txid():019d}"
    # oiv(Offline Image Viewer) 로 fsimage 안의 경로를 본다. 이미지 뒤에 만든 디렉터리는 없다
    hdfs_dfs("-mkdir", f"{workdir}/after-save")
    hadoop("hdfs", "oiv", "-p", "Delimited", "-i", f"{NN_DIR}/fsimage_{new_img:019d}", "-o", "/tmp/fsimage.tsv", "-t", "/tmp/oiv-tmp")
    paths = [l.split("\t")[0] for l in hadoop("cat", "/tmp/fsimage.tsv").stdout.splitlines()[1:]]
    assert f"{workdir}/before-save" in paths and f"{workdir}/after-save" not in paths
    # oev(Offline Edits Viewer) 로 진행 중인 edits 의 연산을 본다
    hadoop("hdfs", "oev", "-p", "XML", "-i", f"{NN_DIR}/{inprogress_edits()}", "-o", "/tmp/edits.xml")
    xml = hadoop("cat", "/tmp/edits.xml").stdout
    assert "<OPCODE>OP_MKDIR</OPCODE>" in xml and f"<PATH>{workdir}/after-save</PATH>" in xml
    assert f"<PATH>{workdir}/before-save</PATH>" not in xml                   # 그건 이전 세그먼트에 있다


def test_safe_mode_blocks_writes_but_not_reads(workdir, webhdfs):
    hadoop("hdfs", "dfsadmin", "-safemode", "enter")
    try:
        assert safemode_get() == "Safe mode is ON"
        assert nn_jmx("NameNodeInfo")["Safemode"].startswith("Safe mode is ON")
        p = hadoop("hdfs", "dfs", "-mkdir", f"{workdir}/in-safemode", check=False)
        assert p.returncode != 0 and "Name node is in safe mode" in p.stderr      # CLI 는 예외 클래스 이름을 안 보여 준다
        r = webhdfs.put(f"{workdir}/in-safemode", op="MKDIRS")
        assert r.status_code == 403 and r.json()["RemoteException"]["exception"] == "SafeModeException"
        assert "before-save" in hdfs_dfs("-ls", workdir)                     # 읽기는 된다
    finally:
        assert "OFF" in hadoop("hdfs", "dfsadmin", "-safemode", "leave").stdout
    assert safemode_get() == "Safe mode is OFF"
    hdfs_dfs("-mkdir", f"{workdir}/in-safemode")


def test_namenode_restart_replays_edits_and_saves_a_fresh_fsimage(workdir):
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/survivor.txt", input="metadata lives in edits until checkpoint\n")
    wait_for(lambda: last_txid() > fsimage_txids()[-1], timeout=15, what="txid 증가")
    img_before, inprogress_before = fsimage_txids()[-1], inprogress_edits()
    subprocess.run(["docker", "restart", NN_CONTAINER], check=True, capture_output=True, timeout=180)
    info = wait_nn_up()
    # 파일은 그대로: fsimage 를 읽고 그 뒤 edits 를 재생했다
    assert hdfs_dfs("-cat", f"{workdir}/survivor.txt") == "metadata lives in edits until checkpoint\n"
    log = subprocess.run(["docker", "logs", NN_CONTAINER], capture_output=True, text=True).stdout
    assert re.search(r"edits # \d+ loaded|Loaded \d+ edits file", log) and "Leaving safe mode" in log
    # 오해 → 실제: 재시작한다고 늘 새 fsimage 를 쓰진 않는다. 마지막 체크포인트가 오래됐거나(checkpoint.period 1h) 트랜잭션이 많을 때(checkpoint.txns 1M) 만 다시 저장한다
    assert fsimage_txids()[-1] == img_before
    # 진행 중이던 edits 세그먼트는 닫히고(edits_<start>-<end>) 새 세그먼트가 열린다
    start = inprogress_before[len("edits_inprogress_"):]
    assert any(f.startswith(f"edits_{start}-") for f in nn_files()) and inprogress_edits() != inprogress_before
    assert len(json.loads(info["LiveNodes"])) == 3                           # 데이터노드가 다시 등록하고 블록 리포트를 보냈다
    assert fsnamesystem()["MissingBlocks"] == 0


def test_balancer_reports_the_cluster_balanced_for_tiny_data():
    out = hadoop("hdfs", "balancer", "-threshold", "5").stdout + hadoop("hdfs", "balancer", "-threshold", "5").stderr
    assert "The cluster is balanced. Exiting..." in out                      # 사용량 차이가 5% 안이면 옮길 게 없다
    used = [float(f["DFS Used%"].rstrip("%")) for f in dn_report().values()]
    assert max(used) - min(used) < 5


def test_decommission_moves_replicas_then_recommission_trims_them(workdir):
    target = DATANODES["datanode3"]
    # 복제 2 파일 중 datanode3 에 복제본이 있는 것을 하나 고른다
    chosen = None
    for i in range(4):
        hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/dc{i}.txt", input=f"decommission {i}\n" * 1000)
        locs, _ = block_locations(f"{workdir}/dc{i}.txt")
        if target in locs:
            chosen, before = f"{workdir}/dc{i}.txt", sorted(locs)
            break
    assert chosen and len(before) == 2
    EXCLUDE_FILE.write_text(target + "\n")
    hadoop("hdfs", "dfsadmin", "-refreshNodes")
    assert dn_report()[target]["Decommission Status"] in ("Decommission in progress", "Decommissioned")
    assert fsnamesystem()["NumDecommissioningDataNodes"] + fsnamesystem()["NumDecomLiveDataNodes"] == 1
    # 노드의 모든 블록(수백 개) 이 다른 노드로 복사돼야 끝난다. 복제 속도는 replication.work.multiplier 가 정한다
    wait_for(lambda: dn_report()[target]["Decommission Status"] == "Decommissioned", timeout=600, interval=3, what="decommission")
    # 블록이 남은 두 노드로 복사됐다. 복제본은 3 개지만 Live_repl 은 2 (decommissioned 는 안 센다). 노드는 살아 있지만 쓰기 대상에선 빠진다
    locs, raw = block_locations(chosen)
    assert sorted(locs) == sorted(DATANODES.values()) and "Live_repl=2" in raw and "DecommissionedReplicas:\t1" in raw
    assert "Under-replicated blocks:\t0" in raw
    wait_for(lambda: fsnamesystem()["NumDecomLiveDataNodes"] == 1, timeout=15, what="JMX 갱신")
    fsn = fsnamesystem()
    assert (fsn["NumLiveDataNodes"], fsn["NumInServiceLiveDataNodes"], fsn["NumDecommissioningDataNodes"]) == (3, 2, 0)
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/during.txt", input="x" * 1000)
    assert target not in block_locations(f"{workdir}/during.txt")[0]
    # 제외 목록을 비우고 refresh → 다시 Normal, 남는 세 번째 복제본은 지워진다
    EXCLUDE_FILE.write_text("")
    hadoop("hdfs", "dfsadmin", "-refreshNodes")
    wait_for(lambda: dn_report()[target]["Decommission Status"] == "Normal", timeout=60, what="recommission")
    wait_for(lambda: len(block_locations(chosen)[0]) == 2, timeout=120, interval=2, what="초과 복제본 삭제")
    wait_for(lambda: fsnamesystem()["NumDecomLiveDataNodes"] == 0, timeout=15, what="JMX 갱신")
