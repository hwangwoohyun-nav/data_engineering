"""notes/03-write-semantics.md 의 증거: append-only/truncate, lease(단일 writer), 쓰는 중 가시성, append 와 블록, rename, 휴지통."""
import re
import subprocess
import time

import pytest
import requests

from conftest import NN_CONTAINER, USER, docker_exec, hadoop, hdfs_dfs, wait_for

MB = 1024 * 1024
KB = 1024
BLOCK_RE = re.compile(r"blk_(\d+)_(\d+) len=(\d+)")


def blocks(path):
    """[(block_id, generation_stamp, len), ...]"""
    return [(int(b), int(g), int(n)) for b, g, n in BLOCK_RE.findall(hadoop("hdfs", "fsck", path, "-files", "-blocks").stdout)]


class OpenWriter:
    """`hdfs dfs -appendToFile - <path>` 를 stdin 을 열어 둔 채로 띄운다. close() 전까지 파일은 '쓰는 중' 이고 lease 를 쥔다.
    (`-put -` 은 `<path>._COPYING_` 에 쓰고 끝에 rename 하므로 그 경로엔 파일이 안 보인다. -appendToFile 은 그 자리에 만든다.)"""

    def __init__(self, path, *dopts):
        self.p = subprocess.Popen(["docker", "exec", "-i", NN_CONTAINER, "hdfs", "dfs", *dopts, "-appendToFile", "-", path],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def write(self, data: bytes):
        self.p.stdin.write(data)
        self.p.stdin.flush()

    def close(self):
        out, err = self.p.communicate(timeout=120)   # stdin 을 닫고(EOF) 끝나길 기다린다
        assert self.p.returncode == 0, err.decode()


def test_no_random_writes_only_append_and_truncate(webhdfs, workdir):
    path = f"{workdir}/log.txt"
    webhdfs.write(path, b"0123456789ab")
    # 덮어쓰기 없이 끝에만 붙는다
    hadoop("hdfs", "dfs", "-appendToFile", "-", path, input="CD")
    assert webhdfs.read(path) == b"0123456789abCD"
    # 줄이기는 된다. 블록 경계가 아니면 블록 복구가 필요해 false 를 주고 잠시 뒤 끝난다
    r = webhdfs.post(path, "TRUNCATE", newlength=5)
    assert r.status_code == 200
    assert r.json() == {"boolean": False}
    wait_for(lambda: webhdfs.status(path)["length"] == 5, timeout=60, what="truncate 완료")
    assert webhdfs.read(path) == b"01234"
    # 0 으로 자르는 건 블록 경계라 바로 true
    assert webhdfs.post(path, "TRUNCATE", newlength=0).json() == {"boolean": True}
    assert webhdfs.status(path)["length"] == 0


def test_put_writes_to_a_copying_temp_file_then_renames(webhdfs, workdir):
    """`-put` 은 `<dst>._COPYING_` 에 쓰고 끝나면 rename 한다. 쓰는 동안 목적지 경로엔 아무것도 없다."""
    path = f"{workdir}/put-target.txt"
    p = subprocess.Popen(["docker", "exec", "-i", NN_CONTAINER, "hdfs", "dfs", "-put", "-", path],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    p.stdin.write(b"x" * KB)
    p.stdin.flush()
    wait_for(lambda: hadoop("hdfs", "dfs", "-test", "-e", f"{path}._COPYING_", check=False).returncode == 0, what="_COPYING_ 생성")
    assert hadoop("hdfs", "dfs", "-test", "-e", path, check=False).returncode == 1
    p.communicate(timeout=120)
    assert p.returncode == 0
    assert hadoop("hdfs", "dfs", "-test", "-e", f"{path}._COPYING_", check=False).returncode == 1
    assert webhdfs.status(path)["length"] == KB


def test_single_writer_lease_blocks_append_but_not_overwrite_create(webhdfs, workdir):
    """쓰는 중인 파일은 lease 가 걸려 다른 클라이언트의 append 가 실패한다. 그러나 overwrite=true create 는 그 파일을 통째로 갈아치운다."""
    path = f"{workdir}/leased.txt"
    w = OpenWriter(path)
    w.write(b"first writer\n")
    wait_for(lambda: hadoop("hdfs", "dfs", "-test", "-e", path, check=False).returncode == 0, what="파일 생성")
    p = hadoop("hdfs", "dfs", "-appendToFile", "-", path, input="second", check=False)
    assert p.returncode != 0 and "this file lease is currently owned by" in p.stderr   # AlreadyBeingCreatedException 의 메시지
    # overwrite=false create 도 lease 에 걸린다 (완료된 파일이면 FileAlreadyExistsException, 쓰는 중이면 AlreadyBeingCreatedException)
    r1 = webhdfs.put(path, "CREATE", overwrite="false")
    r2 = requests.put(r1.headers["Location"], data=b"x", timeout=60)
    assert r2.status_code == 403 and r2.json()["RemoteException"]["exception"] == "AlreadyBeingCreatedException"
    assert "this file lease is currently owned by" in r2.json()["RemoteException"]["message"]
    # 오해 → 실제: overwrite=true create 는 lease 에 막히지 않는다. 쓰는 중인 inode 를 지우고 새 파일을 만든다
    r1 = webhdfs.put(path, "CREATE", overwrite="true")
    r2 = requests.put(r1.headers["Location"], data=b"overwritten\n", timeout=60)
    assert r2.status_code == 201
    assert webhdfs.read(path) == b"overwritten\n"
    # 첫 writer 는 다음 쓰기/닫기에서 "File does not exist … does not have any open files" 로 죽는다
    w.write(b"more\n")
    out, err = w.p.communicate(timeout=120)
    assert w.p.returncode != 0 and "does not have any open files" in err.decode()
    assert webhdfs.read(path) == b"overwritten\n"
    # lease 가 반납된(닫힌) 파일엔 바로 append 된다
    hadoop("hdfs", "dfs", "-appendToFile", "-", path, input="second\n")
    assert webhdfs.read(path) == b"overwritten\nsecond\n"


def test_readers_see_acked_packets_but_namenode_size_lags_until_close(webhdfs, workdir):
    """쓰는 중: NN 이 아는 크기(ls) 는 0 이지만 리더는 데이터노드가 ack 한 패킷(64KB 단위) 까지 읽는다."""
    path = f"{workdir}/streaming.bin"
    w = OpenWriter(path)
    w.write(b"a" * (100 * KB))
    wait_for(lambda: hadoop("hdfs", "dfs", "-test", "-e", path, check=False).returncode == 0, what="파일 생성")
    time.sleep(3)
    nn_len = webhdfs.status(path)["length"]
    visible = int(hdfs_dfs("-cat", path).count("a"))
    assert nn_len == 0
    # 오해 → 실제: 패킷(dfs.client-write-packet-size=64KB) 하나에 실리는 데이터는 64KB 가 아니라 126 청크 × 512 = 64512 바이트
    # (헤더 33 바이트 + 청크마다 CRC 4 바이트가 64KB 안에 같이 들어간다). 나머지는 아직 클라이언트 버퍼에 있다
    assert visible == 126 * 512
    w.close()
    assert webhdfs.status(path)["length"] == 100 * KB
    assert hdfs_dfs("-cat", path).count("a") == 100 * KB


def test_append_grows_the_last_block_and_bumps_generation_stamp(workdir):
    path = f"{workdir}/grow.bin"
    docker_exec(NN_CONTAINER, "bash", "-c", f"head -c {MB + MB // 2} /dev/zero | hdfs dfs -D dfs.blocksize={MB} -put - {path}")
    before = blocks(path)
    assert [n for _, _, n in before] == [MB, MB // 2]
    docker_exec(NN_CONTAINER, "bash", "-c", f"head -c {MB // 4} /dev/zero | hdfs dfs -appendToFile - {path}")
    after = blocks(path)
    assert [n for _, _, n in after] == [MB, 3 * MB // 4]          # 새 블록이 아니라 마지막 블록이 자랐다
    assert after[1][0] == before[1][0] and after[1][1] > before[1][1]   # 같은 블록 ID, generation stamp 증가
    assert after[0] == before[0]                                   # 꽉 찬 첫 블록은 그대로
    # 마지막 블록이 꽉 차면 그 다음 append 는 새 블록을 만든다
    docker_exec(NN_CONTAINER, "bash", "-c", f"head -c {MB // 2} /dev/zero | hdfs dfs -appendToFile - {path}")
    assert [n for _, _, n in blocks(path)] == [MB, MB, MB // 4]


def test_rename_is_atomic_and_refuses_existing_file_destination(webhdfs, workdir):
    """"임시 경로에 쓰고 rename" 이 안전한 이유: rename 은 NN 의 한 edits 기록이고, 대상 파일이 있으면 실패(false) 한다."""
    hdfs_dfs("-mkdir", "-p", f"{workdir}/_tmp", f"{workdir}/final")
    webhdfs.write(f"{workdir}/_tmp/part-0", b"partial then complete")
    assert webhdfs.put(f"{workdir}/_tmp/part-0", "RENAME", destination=f"{workdir}/final/part-0").json() == {"boolean": True}
    webhdfs.write(f"{workdir}/_tmp/part-0", b"second run")
    # 대상 파일이 이미 있으면 덮어쓰지 않고 false
    assert webhdfs.put(f"{workdir}/_tmp/part-0", "RENAME", destination=f"{workdir}/final/part-0").json() == {"boolean": False}
    assert webhdfs.read(f"{workdir}/final/part-0") == b"partial then complete"
    # 대상이 디렉터리면 그 안으로 들어간다 (mv 와 같다)
    hdfs_dfs("-mkdir", f"{workdir}/inbox")
    assert webhdfs.put(f"{workdir}/_tmp/part-0", "RENAME", destination=f"{workdir}/inbox").json() == {"boolean": True}
    assert webhdfs.status(f"{workdir}/inbox/part-0")["length"] == 10
    p = hadoop("hdfs", "dfs", "-mv", f"{workdir}/inbox/part-0", f"{workdir}/final/part-0", check=False)
    assert p.returncode != 0 and "File exists" in p.stderr


def test_shell_rm_goes_to_trash_but_webhdfs_delete_does_not(webhdfs, workdir):
    assert hadoop("hdfs", "getconf", "-confKey", "fs.trash.interval").stdout.strip() == "60"   # 분. 0 이면 휴지통 없음
    trash = f"/user/{USER}/.Trash/Current"
    webhdfs.write(f"{workdir}/doomed.txt", b"bye")
    out = hdfs_dfs("-rm", f"{workdir}/doomed.txt")
    assert "Moved:" in out and ".Trash/Current" in out
    assert webhdfs.read(f"{trash}{workdir}/doomed.txt") == b"bye"      # 원래 경로 그대로 휴지통 아래로 rename 된 것
    hdfs_dfs("-mv", f"{trash}{workdir}/doomed.txt", f"{workdir}/restored.txt")  # 복구도 그냥 mv
    assert webhdfs.read(f"{workdir}/restored.txt") == b"bye"

    hdfs_dfs("-rm", "-skipTrash", f"{workdir}/restored.txt")
    assert hadoop("hdfs", "dfs", "-test", "-e", f"{trash}{workdir}/restored.txt", check=False).returncode == 1
    # WebHDFS DELETE 는 NN 의 delete 를 바로 부른다: 휴지통은 셸(클라이언트) 기능이다
    webhdfs.write(f"{workdir}/api.txt", b"x")
    assert webhdfs.delete(f"{workdir}/api.txt", recursive=False).json() == {"boolean": True}
    assert hadoop("hdfs", "dfs", "-test", "-e", f"{trash}{workdir}/api.txt", check=False).returncode == 1
    # 휴지통 비우기: -expunge -immediate (체크포인트 안 만들고 즉시)
    hadoop("hdfs", "dfs", "-expunge", "-immediate")
    assert hadoop("hdfs", "dfs", "-test", "-e", f"{trash}{workdir}", check=False).returncode == 1
