"""notes/02-cli-and-webhdfs.md 의 증거: hdfs dfs 명령, rename 은 메타데이터만, WebHDFS op 매핑, dr.who, 체크섬과 블록 크기."""
import re

import pytest
import requests

from conftest import NN_HTTP, USER, docker_exec, hadoop, hdfs_dfs

MB = 1024 * 1024
BLOCK_ID_RE = re.compile(r"blk_(\d+)_\d+ len=")


def block_ids(path):
    return BLOCK_ID_RE.findall(hadoop("hdfs", "fsck", path, "-files", "-blocks").stdout)


def test_everyday_cli_commands(workdir):
    d = f"{workdir}/cli"
    hdfs_dfs("-mkdir", "-p", f"{d}/a/b")                      # -p: 중간 디렉터리도
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/x.txt", input="line1\nline2\n")
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/a/y.txt", input="y")
    hdfs_dfs("-touchz", f"{d}/empty.txt")                    # 0 바이트 파일
    hadoop("hdfs", "dfs", "-appendToFile", "-", f"{d}/x.txt", input="line3\n")
    assert hdfs_dfs("-cat", f"{d}/x.txt") == "line1\nline2\nline3\n"
    assert hdfs_dfs("-tail", f"{d}/x.txt").endswith("line3\n")

    ls = hdfs_dfs("-ls", d).splitlines()
    assert ls[0].startswith("Found 3 items")                 # a, empty.txt, x.txt (a 안은 안 센다)
    cols = next(l for l in ls if l.endswith("/x.txt")).split()
    # 권한, 복제 수, 소유자, 그룹, 크기, 날짜, 시간, 경로
    assert cols[0] == "-rw-r--r--" and cols[1] == "2" and cols[2] == USER and cols[4] == "18"
    dcols = next(l for l in ls if l.endswith("/a")).split()
    assert dcols[0] == "drwxr-xr-x" and dcols[1] == "-"       # 디렉터리는 복제 수가 없다
    assert hdfs_dfs("-ls", "-R", d).count("\n") == 5          # 재귀: a, a/b, a/y.txt, empty.txt, x.txt (Found 줄 없음)

    # -stat 포맷: %n 이름 %b 크기 %o 블록 크기 %r 복제 %u 소유자 %F 타입
    assert hdfs_dfs("-stat", "%n %b %r %u %F", f"{d}/x.txt").strip() == f"x.txt 18 2 {USER} regular file"
    assert hdfs_dfs("-stat", "%F", d).strip() == "directory"
    # -test: -e 존재 -d 디렉터리 -f 파일 -z 0 바이트 -s 0 보다 큼 (종료 코드로 답한다)
    assert hadoop("hdfs", "dfs", "-test", "-d", d, check=False).returncode == 0
    assert hadoop("hdfs", "dfs", "-test", "-f", d, check=False).returncode == 1
    assert hadoop("hdfs", "dfs", "-test", "-z", f"{d}/empty.txt", check=False).returncode == 0
    assert hadoop("hdfs", "dfs", "-test", "-e", f"{d}/nope", check=False).returncode == 1
    # -du: 파일별 (크기, 복제 포함 사용량); -du -s: 합계; -count: 디렉터리 수, 파일 수, 바이트
    du = {l.split()[2]: (int(l.split()[0]), int(l.split()[1])) for l in hdfs_dfs("-du", d).splitlines()}
    assert du[f"{d}/x.txt"] == (18, 36) and du[f"{d}/a"] == (1, 2)
    assert hdfs_dfs("-du", "-s", d).split()[:2] == ["19", "38"]
    assert hdfs_dfs("-count", d).split()[:3] == ["3", "3", "19"]
    # 와일드카드는 클라이언트가 LISTSTATUS 로 푼다
    assert sorted(l.split()[-1] for l in hdfs_dfs("-ls", f"{d}/*.txt").splitlines()) == [f"{d}/empty.txt", f"{d}/x.txt"]


def test_put_refuses_to_overwrite_unless_forced(workdir):
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/once.txt", input="v1")
    p = hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/once.txt", input="v2", check=False)
    assert p.returncode != 0 and "File exists" in p.stderr
    assert hdfs_dfs("-cat", f"{workdir}/once.txt") == "v1"
    hadoop("hdfs", "dfs", "-put", "-f", "-", f"{workdir}/once.txt", input="v2")
    assert hdfs_dfs("-cat", f"{workdir}/once.txt") == "v2"


def test_get_and_put_between_hdfs_and_local_disk(workdir):
    """-get/-put 은 컨테이너(클라이언트) 의 로컬 디스크와 HDFS 사이를 복사한다. 체크섬 .crc 파일은 기본으로 안 만든다."""
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/dl.txt", input="download me")
    docker_exec("learn-hadoop-namenode", "bash", "-c", f"rm -rf /tmp/learn02 && mkdir /tmp/learn02 && hdfs dfs -get {workdir}/dl.txt /tmp/learn02/")
    assert docker_exec("learn-hadoop-namenode", "bash", "-c", "cat /tmp/learn02/dl.txt; echo; ls /tmp/learn02").stdout == "download me\ndl.txt\n"
    docker_exec("learn-hadoop-namenode", "bash", "-c", f"echo local > /tmp/learn02/up.txt && hdfs dfs -moveFromLocal /tmp/learn02/up.txt {workdir}/up.txt && ls /tmp/learn02")
    assert hdfs_dfs("-cat", f"{workdir}/up.txt") == "local\n"
    assert "up.txt" not in docker_exec("learn-hadoop-namenode", "ls", "/tmp/learn02").stdout  # moveFromLocal 은 원본을 지운다


def test_mv_is_metadata_only_but_cp_writes_new_blocks(workdir):
    """rename 은 블록 ID 가 그대로(데이터 이동 없음), cp 는 새 블록을 쓴다. 디렉터리째 옮겨도 마찬가지."""
    src = f"{workdir}/tree"
    hdfs_dfs("-mkdir", "-p", f"{src}/sub")
    docker_exec("learn-hadoop-namenode", "bash", "-c", f"head -c {3 * MB} /dev/zero | hdfs dfs -D dfs.blocksize={MB} -put - {src}/sub/data.bin")
    for i in range(20):
        hadoop("hdfs", "dfs", "-put", "-", f"{src}/f{i}.txt", input=str(i))
    before = block_ids(f"{src}/sub/data.bin")
    assert len(before) == 3

    hdfs_dfs("-mv", src, f"{workdir}/moved")
    assert hadoop("hdfs", "dfs", "-test", "-e", src, check=False).returncode == 1
    assert block_ids(f"{workdir}/moved/sub/data.bin") == before   # 같은 블록
    assert hdfs_dfs("-count", f"{workdir}/moved").split()[:3] == ["2", "21", str(3 * MB + 30)]  # "0".."9" 1 바이트, "10".."19" 2 바이트

    hdfs_dfs("-cp", f"{workdir}/moved/sub/data.bin", f"{workdir}/copy.bin")
    after = block_ids(f"{workdir}/copy.bin")
    assert len(after) == 1 and not set(after) & set(before)      # 새 블록 (1MB 블록 3 개가 아니라 128MB 블록 1 개)
    # 복사본은 복사하는 클라이언트의 설정으로 쓰인다: 블록 크기가 1MB 가 아니라 기본 128MB (블록 1 개)
    assert hdfs_dfs("-stat", "%o", f"{workdir}/copy.bin").strip() == str(128 * MB)
    # 오해 → 실제: -p 는 시간/소유자/권한만 보존하고 블록 크기는 보존하지 않는다 (블록 크기 보존은 distcp -pb 의 몫)
    hdfs_dfs("-cp", "-p", f"{workdir}/moved/sub/data.bin", f"{workdir}/copy-p.bin")
    assert hdfs_dfs("-stat", "%o", f"{workdir}/copy-p.bin").strip() == str(128 * MB)
    assert hdfs_dfs("-stat", "%y", f"{workdir}/copy-p.bin") == hdfs_dfs("-stat", "%y", f"{workdir}/moved/sub/data.bin")


def test_webhdfs_ops_map_to_filesystem_calls(webhdfs, workdir):
    d = f"{workdir}/web"
    assert webhdfs.mkdirs(f"{d}/dir") is True
    webhdfs.write(f"{d}/f.txt", b"0123456789")
    # LISTSTATUS / GETFILESTATUS
    entries = {e["pathSuffix"]: e for e in webhdfs.liststatus(d)}
    assert entries["f.txt"]["type"] == "FILE" and entries["f.txt"]["length"] == 10 and entries["dir"]["type"] == "DIRECTORY"
    assert entries["f.txt"]["blockSize"] == 128 * MB and entries["f.txt"]["replication"] == 2
    # OPEN 의 offset/length 로 일부만 읽는다 (리다이렉트 URL 에도 그대로 실린다)
    assert webhdfs.read(f"{d}/f.txt", offset=3, length=4) == b"3456"
    # APPEND 도 2 단계 (POST → 307 → POST 데이터)
    r = webhdfs.post(f"{d}/f.txt", "APPEND")
    assert r.status_code == 307
    assert requests.post(r.headers["Location"], data=b"ab", timeout=60).status_code == 200
    assert webhdfs.read(f"{d}/f.txt") == b"0123456789ab"
    # RENAME: destination 파라미터. 결과는 boolean
    r = webhdfs.put(f"{d}/f.txt", "RENAME", destination=f"{d}/dir/g.txt")
    assert r.status_code == 200 and r.json() == {"boolean": True}
    # GETCONTENTSUMMARY: du -s / count 에 해당
    cs = webhdfs.get(d, "GETCONTENTSUMMARY").json()["ContentSummary"]
    assert (cs["directoryCount"], cs["fileCount"], cs["length"], cs["spaceConsumed"]) == (2, 1, 12, 24)
    # DELETE: 비어 있지 않은 디렉터리는 recursive=true 가 아니면 403 + RemoteException JSON
    r = webhdfs.delete(f"{d}/dir", recursive=False)
    assert r.status_code == 403
    assert r.json()["RemoteException"]["exception"] == "PathIsNotEmptyDirectoryException"
    assert webhdfs.delete(f"{d}/dir", recursive=True).json() == {"boolean": True}
    # 없는 경로: 404 FileNotFoundException
    r = webhdfs.get(f"{d}/nope", "GETFILESTATUS")
    assert r.status_code == 404 and r.json()["RemoteException"]["exception"] == "FileNotFoundException"


def test_create_without_overwrite_fails_at_the_datanode_step(webhdfs, workdir):
    """존재하는 파일에 overwrite=false 로 CREATE: NN 은 일단 307 로 보내고, 데이터노드 단계에서 403 이 난다."""
    webhdfs.write(f"{workdir}/exists.txt", b"v1")
    r1 = webhdfs.put(f"{workdir}/exists.txt", "CREATE", overwrite="false")
    assert r1.status_code == 307
    r2 = requests.put(r1.headers["Location"], data=b"v2", timeout=60)
    assert r2.status_code == 403 and r2.json()["RemoteException"]["exception"] == "FileAlreadyExistsException"
    assert webhdfs.read(f"{workdir}/exists.txt") == b"v1"


def test_without_user_name_you_are_dr_who(workdir):
    """simple 인증에서 user.name 을 안 주면 hadoop.http.staticuser.user 기본값 dr.who 가 된다 (읽기는 되고 쓰기는 권한에 걸린다)."""
    assert hadoop("hdfs", "getconf", "-confKey", "hadoop.http.staticuser.user").stdout.strip() == "dr.who"
    r = requests.get(f"{NN_HTTP}/webhdfs/v1{workdir}?op=GETFILESTATUS", timeout=10)
    assert r.status_code == 200                                   # 755 디렉터리라 아무나 읽는다
    r = requests.put(f"{NN_HTTP}/webhdfs/v1{workdir}/by-nobody?op=MKDIRS", timeout=10)
    assert r.status_code == 403
    assert r.json()["RemoteException"]["exception"] == "AccessControlException"
    assert "dr.who" in r.json()["RemoteException"]["message"]
    # user.name 을 주면 그 이름을 그대로 믿는다. 755 디렉터리엔 못 쓰지만 777 로 열면 그 유저 소유로 만들어진다
    r = requests.put(f"{NN_HTTP}/webhdfs/v1{workdir}/by-alice?op=MKDIRS&user.name=alice", timeout=10)
    assert r.status_code == 403
    hdfs_dfs("-mkdir", f"{workdir}/open")
    hdfs_dfs("-chmod", "777", f"{workdir}/open")
    r = requests.put(f"{NN_HTTP}/webhdfs/v1{workdir}/open/by-alice?op=MKDIRS&user.name=alice", timeout=10)
    assert r.status_code == 200
    assert hdfs_dfs("-stat", "%u", f"{workdir}/open/by-alice").strip() == "alice"


def test_fsspec_webhdfs_is_the_same_api_pandas_and_pyarrow_use(fs, workdir):
    d = f"{workdir}/fsspec"
    fs.mkdir(d)
    with fs.open(f"{d}/data.txt", "wb") as f:
        f.write(b"hello\nworld\n")
    assert fs.cat_file(f"{d}/data.txt", start=6, end=11) == b"world"
    info = fs.info(f"{d}/data.txt")
    assert (info["type"], info["size"]) == ("file", 12)
    assert fs.ls(d, detail=False) == [f"{d}/data.txt"]
    fs.mv(f"{d}/data.txt", f"{d}/renamed.txt")
    assert fs.glob(f"{d}/*.txt") == [f"{d}/renamed.txt"]
    assert fs.du(d) == 12                                         # fsspec 의 du 는 복제를 세지 않는다
    assert hdfs_dfs("-cat", f"{d}/renamed.txt") == "hello\nworld\n"


def test_checksum_depends_on_block_size_unless_composite_crc(webhdfs, workdir):
    """기본 체크섬 MD5-of-MD5-of-CRC32C 는 블록 경계에 따라 달라진다. COMPOSITE_CRC 모드는 바이트만 같으면 같다."""
    docker_exec("learn-hadoop-namenode", "bash", "-c", f"head -c {2 * MB} /dev/zero | hdfs dfs -put - {workdir}/c-default.bin")
    docker_exec("learn-hadoop-namenode", "bash", "-c", f"head -c {2 * MB} /dev/zero | hdfs dfs -D dfs.blocksize={MB} -put - {workdir}/c-1mb.bin")
    cli = lambda p, *o: hdfs_dfs(*o, "-checksum", p).split()[-1]
    assert cli(f"{workdir}/c-default.bin") != cli(f"{workdir}/c-1mb.bin")
    assert "MD5-of" in hdfs_dfs("-checksum", f"{workdir}/c-default.bin") and "CRC32C" in hdfs_dfs("-checksum", f"{workdir}/c-default.bin")
    composite = ("-D", "dfs.checksum.combine.mode=COMPOSITE_CRC")
    assert cli(f"{workdir}/c-default.bin", *composite) == cli(f"{workdir}/c-1mb.bin", *composite)
    # WebHDFS GETFILECHECKSUM 은 데이터노드로 리다이렉트되고 같은 값을 준다
    r = webhdfs.get(f"{workdir}/c-default.bin", "GETFILECHECKSUM")
    assert r.history and r.history[0].status_code == 307
    fc = r.json()["FileChecksum"]
    assert fc["algorithm"] == "MD5-of-0MD5-of-512CRC32C" and fc["length"] == 28
    # 오해 → 실제: JSON 의 bytes 는 length(28 바이트) 뒤에 0 이 4 바이트 더 붙어 64 hex 다. 앞 56 hex 가 CLI 값과 같다
    assert len(fc["bytes"]) == 64 and fc["bytes"][:56] == cli(f"{workdir}/c-default.bin") and fc["bytes"][56:] == "0" * 8
