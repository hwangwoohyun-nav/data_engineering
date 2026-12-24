"""notes/01-blocks-and-replication.md 의 증거: 블록 크기(클라이언트 설정), 마지막 블록, 블록 위치와 디스크의 blk_*, setrep."""
import re

import pytest

from conftest import DATANODES, docker_exec, hadoop, hdfs_dfs, wait_for

MB = 1024 * 1024
BLOCK_RE = re.compile(r"blk_(\d+)_\d+ len=(\d+) Live_repl=(\d+)\s+\[(.*?)\]\s*$", re.M)
IP_RE = re.compile(r"(\d+\.\d+\.\d+\.\d+):9866")


def fsck(path, *opts):
    return hadoop("hdfs", "fsck", path, "-files", "-blocks", "-locations", *opts).stdout


def blocks(path):
    """[(block_id, len, live_repl, {dn_ip,...}), ...] 를 fsck 출력에서 뽑는다 (블록 순서대로)."""
    return [(int(b), int(n), int(r), set(IP_RE.findall(locs))) for b, n, r, locs in BLOCK_RE.findall(fsck(path))]


def put_zeros(path, nbytes, *dopts):
    """컨테이너 안에서 0 으로 채운 nbytes 를 HDFS 에 쓴다. dopts 는 `-D key=value` 들."""
    docker_exec("learn-hadoop-namenode", "bash", "-c", f"head -c {nbytes} /dev/zero | hdfs dfs {' '.join(dopts)} -put - {path}")


def dn_block_files(block_id):
    """데이터노드 디스크에서 blk_<id> 와 .meta 의 크기를 {ip: (blk_size, meta_size)} 로 돌려준다."""
    out = {}
    for name, ip in DATANODES.items():
        p = docker_exec(f"learn-hadoop-{name}", "bash", "-c",
                        f"f=$(find /data/dn/current -name blk_{block_id} | head -1); [ -n \"$f\" ] && stat -c %s \"$f\" \"$f\"_*.meta || true")
        sizes = p.stdout.split()
        if sizes:
            out[ip] = (int(sizes[0]), int(sizes[1]))
    return out


def test_blocksize_is_a_client_setting_per_file(workdir):
    """같은 5MB 를 기본(128MB 블록) 과 -D dfs.blocksize=1MB 로 쓰면 블록 수가 1 과 5 로 다르다."""
    put_zeros(f"{workdir}/default.bin", 5 * MB)
    put_zeros(f"{workdir}/small-blocks.bin", 5 * MB, "-D", f"dfs.blocksize={MB}")
    assert [n for _, n, _, _ in blocks(f"{workdir}/default.bin")] == [5 * MB]
    assert [n for _, n, _, _ in blocks(f"{workdir}/small-blocks.bin")] == [MB] * 5
    # 파일마다 블록 크기가 기록된다 (stat %o)
    assert hdfs_dfs("-stat", "%o", f"{workdir}/default.bin").strip() == str(128 * MB)
    assert hdfs_dfs("-stat", "%o", f"{workdir}/small-blocks.bin").strip() == str(MB)


def test_namenode_rejects_blocksize_below_minimum(workdir):
    """dfs.namenode.fs-limits.min-block-size(1MB) 보다 작은 블록 크기는 NN 이 거부한다."""
    p = hadoop("hdfs", "dfs", "-D", "dfs.blocksize=524288", "-put", "-", f"{workdir}/tiny-blocks.bin", input="x", check=False)
    assert p.returncode != 0
    assert "is less than configured minimum value dfs.namenode.fs-limits.min-block-size=1048576" in p.stderr
    # 블록 크기는 체크섬 단위(dfs.bytes-per-checksum=512) 의 배수여야 한다. 이 검사는 NN 이 아니라 클라이언트가 한다.
    p = hadoop("hdfs", "dfs", "-D", f"dfs.blocksize={MB + 1}", "-put", "-", f"{workdir}/odd-blocks.bin", input="x", check=False)
    assert p.returncode != 0 and "dfs.bytes-per-checksum (=512) must divide block size" in p.stderr


def test_last_block_is_short_and_300mb_file_is_three_blocks(workdir):
    """2.5MB 를 1MB 블록으로 쓰면 1MB, 1MB, 0.5MB. 300MB 를 기본 블록으로 쓰면 128MB, 128MB, 44MB."""
    put_zeros(f"{workdir}/two-and-half.bin", 2 * MB + MB // 2, "-D", f"dfs.blocksize={MB}")
    assert [n for _, n, _, _ in blocks(f"{workdir}/two-and-half.bin")] == [MB, MB, MB // 2]
    put_zeros(f"{workdir}/big.bin", 300 * MB)
    assert [n for _, n, _, _ in blocks(f"{workdir}/big.bin")] == [128 * MB, 128 * MB, 44 * MB]
    # 복제 2 이므로 디스크에는 600MB 가 쓰인다: `du` 의 두 번째 열
    size, consumed = hdfs_dfs("-du", f"{workdir}/big.bin").split()[:2]
    assert (int(size), int(consumed)) == (300 * MB, 600 * MB)
    hdfs_dfs("-rm", "-skipTrash", f"{workdir}/big.bin")


def test_each_block_lives_on_replication_many_datanodes_as_blk_files(workdir):
    """블록 하나 = 서로 다른 데이터노드 2 대의 blk_<id> 파일 + 체크섬 .meta (7 바이트 헤더 + 512 바이트당 4 바이트)."""
    put_zeros(f"{workdir}/located.bin", 3 * MB, "-D", f"dfs.blocksize={MB}")
    blks = blocks(f"{workdir}/located.bin")
    assert len(blks) == 3
    for block_id, length, live, dns in blks:
        assert live == 2 and len(dns) == 2 and dns <= set(DATANODES.values())
        on_disk = dn_block_files(block_id)
        assert set(on_disk) == dns  # fsck 가 말한 데이터노드에만 파일이 있다
        for blk_size, meta_size in on_disk.values():
            assert blk_size == length
            assert meta_size == 7 + (length // 512) * 4
    # 블록 ID 로도 파일을 찾을 수 있다 (NN 은 블록→파일 매핑도 안다)
    out = hadoop("hdfs", "fsck", "-blockId", f"blk_{blks[0][0]}").stdout
    assert f"{workdir}/located.bin" in out


def test_small_file_still_costs_one_block_entry(workdir):
    """10 바이트 파일도 블록 1 개(길이 10) 다. NN 메모리는 파일/블록 '개수' 로 늘어난다 (작은 파일 문제)."""
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/tiny.txt", input="0123456789")
    assert [n for _, n, _, _ in blocks(f"{workdir}/tiny.txt")] == [10]
    before = int(re.search(r"Total blocks \(validated\):\s+(\d+)", fsck(workdir)).group(1))
    for i in range(5):
        hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/tiny-{i}.txt", input="x")
    after = int(re.search(r"Total blocks \(validated\):\s+(\d+)", fsck(workdir)).group(1))
    assert after - before == 5
    # 디스크 사용량은 실제 바이트 × 복제 (블록 크기 128MB 를 미리 차지하지 않는다)
    size, consumed = hdfs_dfs("-du", f"{workdir}/tiny.txt").split()[:2]
    assert (int(size), int(consumed)) == (10, 20)


def test_replication_is_per_file_and_changeable_with_setrep(workdir):
    """dfs.replication 도 클라이언트 설정이고, setrep 으로 나중에 바꾼다. 데이터노드 수보다 크면 under-replicated 로 남는다."""
    put_zeros(f"{workdir}/rep3.bin", MB, "-D", "dfs.replication=3")
    assert [(live, len(dns)) for _, _, live, dns in blocks(f"{workdir}/rep3.bin")] == [(3, 3)]
    assert hdfs_dfs("-stat", "%r", f"{workdir}/rep3.bin").strip() == "3"

    hadoop("hdfs", "dfs", "-setrep", "-w", "1", f"{workdir}/rep3.bin")  # -w: 복제본이 정리될 때까지 기다린다
    wait_for(lambda: blocks(f"{workdir}/rep3.bin")[0][2] == 1, timeout=60, what="복제본 1 개로 정리")
    assert hdfs_dfs("-stat", "%r", f"{workdir}/rep3.bin").strip() == "1"

    # 데이터노드가 3 대인데 4 를 요구하면: 명령은 성공, 목표 복제 수는 4 로 기록, 복제본은 3 에서 멈춘다
    hadoop("hdfs", "dfs", "-setrep", "4", f"{workdir}/rep3.bin")
    assert hdfs_dfs("-stat", "%r", f"{workdir}/rep3.bin").strip() == "4"
    wait_for(lambda: blocks(f"{workdir}/rep3.bin")[0][2] == 3, timeout=60, what="복제본 3 개")
    report = fsck(f"{workdir}/rep3.bin")
    assert "Under replicated" in report or "Under-replicated" in report
    assert "HEALTHY" in report  # 읽을 수는 있으므로 HEALTHY 다 (missing/corrupt 가 있어야 CORRUPT)
    hadoop("hdfs", "dfs", "-setrep", "2", f"{workdir}/rep3.bin")
