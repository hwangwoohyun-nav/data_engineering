"""notes/14-distcp-and-s3a.md 의 증거: distcp 는 맵 전용 MR 잡, 대상 존재 시 하위로 복사, -update/-overwrite/-delete, 블록 크기와 CRC, S3A 로 RustFS 읽고 쓰기, HDFS→S3 distcp."""
import os
import pathlib
import re

import pytest
import requests

from conftest import app_id_from_output, hadoop, hdfs_dfs, hs_get

ROOT = pathlib.Path(__file__).resolve().parent.parent
S3_HOST = "http://127.0.0.1:19004"


def s3_creds():
    """하도록 .env 가 있으면 거기서, 없으면 compose 기본값."""
    env = {}
    if (ROOT / ".env").exists():
        for line in (ROOT / ".env").read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env.get("LEARN_S3_ACCESS_KEY", "learnadmin"), env.get("LEARN_S3_SECRET_KEY", "change-me-12345")


def as_list(x):
    return x if isinstance(x, list) else [x]


def distcp_counters(job_id):
    out = {}
    for g in as_list(hs_get(f"/mapreduce/jobs/{job_id}/counters")["jobCounters"]["counterGroup"]):
        out[g["counterGroupName"].rsplit(".", 1)[-1]] = {c["name"]: c["totalCounterValue"] for c in as_list(g["counter"])}
    return out


def distcp(*args, check=True):
    p = hadoop("hadoop", "distcp", *args, check=check)
    return p, app_id_from_output(p.stdout + p.stderr).replace("application_", "job_")


def listing(path):
    """{상대 경로: 크기} (재귀, 파일만)"""
    out = {}
    for line in hdfs_dfs("-ls", "-R", path).splitlines():
        if line.startswith("-"):
            parts = line.split()
            out[parts[-1][len(path):].lstrip("/")] = int(parts[4])
    return out


@pytest.fixture(scope="module")
def src(workdir):
    hdfs_dfs("-mkdir", "-p", f"{workdir}/src/sub")
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/src/a.txt", input="a" * 1000)
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/src/b.txt", input="b" * 2000)
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/src/sub/c.txt", input="c" * 3000)
    return f"{workdir}/src"


@pytest.fixture(scope="module")
def s3_ready():
    """RustFS 와 AWS SDK 번들이 없으면 skip. 버킷은 pyarrow 로 만든다 (S3A 는 버킷을 만들지 않는다)."""
    try:
        requests.get(S3_HOST, timeout=3)
    except requests.RequestException:
        pytest.skip("RustFS(127.0.0.1:19004) 가 없다")
    if not list((ROOT / "jars").glob("bundle-*.jar")):
        pytest.skip("jars/bundle-*.jar 가 없다 (scripts/fetch-aws-bundle.sh)")
    import pyarrow.fs as pafs
    ak, sk = s3_creds()
    s3 = pafs.S3FileSystem(access_key=ak, secret_key=sk, endpoint_override="127.0.0.1:19004", scheme="http", region="us-east-1",
                           allow_bucket_creation=True, allow_bucket_deletion=True)
    s3.create_dir("learn-hadoop")
    yield s3, ["-D", f"fs.s3a.access.key={ak}", "-D", f"fs.s3a.secret.key={sk}"]
    s3.delete_dir_contents("learn-hadoop", missing_dir_ok=True)


def test_distcp_is_a_map_only_mapreduce_job(src, workdir):
    dst = f"{workdir}/dst"
    p, job_id = distcp(src, dst)
    job = hs_get(f"/mapreduce/jobs/{job_id}")["job"]
    assert job["name"] == "distcp" and job["reducesTotal"] == 0 and job["state"] == "SUCCEEDED"
    # 오해 → 실제: 맵 수는 "파일 수 이하" 가 아니다. 복사 목록(디렉터리 항목 포함) 을 -m(기본 20) 기준 바이트로 균등 분할하므로 5 개가 됐다
    assert 3 < job["mapsTotal"] <= 20
    assert listing(dst) == {"a.txt": 1000, "b.txt": 2000, "sub/c.txt": 3000}
    c = distcp_counters(job_id)["CopyMapper$Counter"]
    assert (c["COPY"], c["BYTESCOPIED"], c.get("SKIP", 0)) == (3, 6000, 0)
    # -m 1 이면 맵 하나가 다 한다
    _, job_id = distcp("-m", "1", src, f"{workdir}/dst-m1")
    assert hs_get(f"/mapreduce/jobs/{job_id}")["job"]["mapsTotal"] == 1


def test_existing_target_dir_receives_source_as_a_subdirectory(src, workdir):
    """오해하기 쉬운 부분: dst 가 이미 있으면 dst/src 가 생긴다 (cp -r 와 같다). -update/-overwrite 는 내용을 dst 에 바로 넣는다."""
    dst = f"{workdir}/dst"
    distcp(src, dst)                                                         # dst 는 앞 테스트가 만들었다
    assert listing(dst) == {"a.txt": 1000, "b.txt": 2000, "sub/c.txt": 3000,
                            "src/a.txt": 1000, "src/b.txt": 2000, "src/sub/c.txt": 3000}
    hdfs_dfs("-rm", "-r", "-skipTrash", f"{dst}/src")
    distcp("-update", src, dst)
    assert listing(dst) == {"a.txt": 1000, "b.txt": 2000, "sub/c.txt": 3000}


def test_update_copies_only_changed_files_and_delete_removes_extras(src, workdir):
    dst = f"{workdir}/dst"
    hadoop("hdfs", "dfs", "-put", "-f", "-", f"{src}/b.txt", input="B" * 2500)            # 소스 변경
    hadoop("hdfs", "dfs", "-put", "-", f"{dst}/stale.txt", input="stale")                   # 대상에만 있는 파일
    _, job_id = distcp("-update", src, dst)
    c = distcp_counters(job_id)["CopyMapper$Counter"]
    assert (c["COPY"], c["SKIP"], c["BYTESCOPIED"]) == (1, 2, 2500)                         # 길이/체크섬이 같은 파일은 건너뛴다
    assert listing(dst)["b.txt"] == 2500 and "stale.txt" in listing(dst)
    # 같은 크기로 내용만 바꾸면? -update 는 길이 + 블록 크기 + 체크섬(CRC) 으로 판단하므로 잡아낸다
    hadoop("hdfs", "dfs", "-put", "-f", "-", f"{src}/a.txt", input="A" * 1000)
    _, job_id = distcp("-update", src, dst)
    assert distcp_counters(job_id)["CopyMapper$Counter"]["COPY"] == 1 and hdfs_dfs("-cat", f"{dst}/a.txt") == "A" * 1000
    # -delete 는 -update/-overwrite 와 함께: 소스에 없는 대상 파일을 지운다
    _, job_id = distcp("-update", "-delete", src, dst)
    assert "stale.txt" not in listing(dst)
    # -overwrite 는 전부 다시 복사
    _, job_id = distcp("-overwrite", src, dst)
    assert distcp_counters(job_id)["CopyMapper$Counter"]["COPY"] == 3


def test_block_size_is_preserved_automatically_so_crc_matches(workdir):
    hdfs_dfs("-mkdir", f"{workdir}/blk")
    hadoop("bash", "-c", f"head -c 2500000 /dev/zero | tr '\\0' 'z' | hdfs dfs -D dfs.blocksize=1m -put - {workdir}/blk/z.txt")
    assert int(hdfs_dfs("-stat", "%o", f"{workdir}/blk/z.txt")) == 1024 * 1024
    # 오해 → 실제: 블록 크기를 자동으로 보존하지 않는다. 대상은 기본 128MB 블록으로 써지고 CRC 체크섬(블록 크기 의존) 이 달라 복사가 실패한다
    p = hadoop("hadoop", "distcp", f"{workdir}/blk", f"{workdir}/blk-copy", check=False)
    assert p.returncode != 0 and "Source and target differ in block-size" in p.stderr
    assert "Use -pb to preserve block-sizes during copy" in p.stderr and "-Ddfs.checksum.combine.mode=COMPOSITE_CRC" in p.stderr
    # 해결 1: -pb 로 블록 크기 보존 → 같은 CRC
    distcp("-pb", f"{workdir}/blk", f"{workdir}/blk-pb")
    assert int(hdfs_dfs("-stat", "%o", f"{workdir}/blk-pb/z.txt")) == 1024 * 1024
    assert hdfs_dfs("-checksum", f"{workdir}/blk/z.txt").split()[-1] == hdfs_dfs("-checksum", f"{workdir}/blk-pb/z.txt").split()[-1]
    # 해결 2: 블록 크기와 무관한 COMPOSITE_CRC 로 비교 → 128MB 블록으로 복사돼도 통과
    distcp("-Ddfs.checksum.combine.mode=COMPOSITE_CRC", f"{workdir}/blk", f"{workdir}/blk-ccrc")
    assert int(hdfs_dfs("-stat", "%o", f"{workdir}/blk-ccrc/z.txt")) == 128 * 1024 * 1024
    assert hdfs_dfs("-checksum", f"{workdir}/blk/z.txt").split()[-1] != hdfs_dfs("-checksum", f"{workdir}/blk-ccrc/z.txt").split()[-1]   # 기본(MD5-of-MD5) 체크섬은 다르다
    assert hdfs_dfs("-D", "dfs.checksum.combine.mode=COMPOSITE_CRC", "-checksum", f"{workdir}/blk/z.txt").split()[-1] == \
        hdfs_dfs("-D", "dfs.checksum.combine.mode=COMPOSITE_CRC", "-checksum", f"{workdir}/blk-ccrc/z.txt").split()[-1]
    # 해결 3: -skipcrccheck 는 길이만 본다
    distcp("-skipcrccheck", f"{workdir}/blk", f"{workdir}/blk-skip")
    assert int(hdfs_dfs("-stat", "%o", f"{workdir}/blk-skip/z.txt")) == 128 * 1024 * 1024
    # -update 도 같은 규칙: 블록 크기가 다른 대상은 기본 비교로는 "다르다" 라 다시 복사하려다 같은 이유로 실패, COMPOSITE_CRC 면 건너뛴다
    _, job_id = distcp("-Ddfs.checksum.combine.mode=COMPOSITE_CRC", "-update", f"{workdir}/blk", f"{workdir}/blk-skip")
    assert distcp_counters(job_id)["CopyMapper$Counter"]["SKIP"] == 1


def test_s3a_reads_and_writes_objects(s3_ready, workdir):
    s3, creds = s3_ready
    with s3.open_output_stream("learn-hadoop/in/hello.txt") as f:
        f.write(b"hello from pyarrow\n")
    out = hadoop("hadoop", "fs", *creds, "-ls", "s3a://learn-hadoop/in/").stdout
    assert re.search(r"-rw-rw-rw-\s+1\s+hadoop\s+hadoop\s+19 .* s3a://learn-hadoop/in/hello.txt", out)   # 권한/복제/블록은 흉내다
    assert hadoop("hadoop", "fs", *creds, "-cat", "s3a://learn-hadoop/in/hello.txt").stdout == "hello from pyarrow\n"
    assert int(hadoop("hadoop", "fs", *creds, "-stat", "%o", "s3a://learn-hadoop/in/hello.txt").stdout) == 32 * 1024 * 1024   # fs.s3a.block.size
    # 쓰기: put 은 객체 하나. 디렉터리는 객체가 아니라 접두사다 (mkdir 는 빈 마커 객체 "dir/")
    hadoop("hadoop", "fs", *creds, "-put", "-", "s3a://learn-hadoop/out/from-cli.txt", input="via s3a\n")
    hadoop("hadoop", "fs", *creds, "-mkdir", "s3a://learn-hadoop/empty-dir")
    infos = {i.path: (i.type.name, i.size) for i in s3.get_file_info(__import__("pyarrow.fs", fromlist=["FileSelector"]).FileSelector("learn-hadoop", recursive=True))}
    assert infos["learn-hadoop/out/from-cli.txt"] == ("File", 8)
    assert infos["learn-hadoop/empty-dir"][0] == "Directory"                   # S3A 가 "empty-dir/" 마커 객체를 만들었다
    assert "learn-hadoop/out" in infos and infos["learn-hadoop/out"][0] == "Directory"
    # 자격 증명 없이는 안 된다
    p = hadoop("hadoop", "fs", "-ls", "s3a://learn-hadoop/", check=False)
    assert p.returncode != 0 and ("NoAuthWithAWSException" in p.stderr or "No AWS Credentials provided" in p.stderr or "Unable to load credentials" in p.stderr)
    # 체크섬은 없다 (S3A 는 CRC 를 안 준다)
    assert hadoop("hadoop", "fs", *creds, "-checksum", "s3a://learn-hadoop/in/hello.txt").stdout.split()[-1] == "NONE"


def test_distcp_hdfs_to_s3_compares_length_and_mtime_without_checksums(s3_ready, src, workdir):
    s3, creds = s3_ready
    _, job_id = distcp(*creds, src, "s3a://learn-hadoop/copy")
    assert distcp_counters(job_id)["CopyMapper$Counter"]["COPY"] == 3
    import pyarrow.fs as pafs
    files = {i.path: i.size for i in s3.get_file_info(pafs.FileSelector("learn-hadoop/copy", recursive=True)) if i.type == pafs.FileType.File}
    assert files == {"learn-hadoop/copy/a.txt": 1000, "learn-hadoop/copy/b.txt": 2500, "learn-hadoop/copy/sub/c.txt": 3000}
    # 오해 → 실제: S3 쪽에 체크섬이 없으면 "길이만" 보는 게 아니라 "길이 + 수정 시각" 을 본다.
    # 같은 길이로 내용을 바꾸면 수정 시각이 새로워져 복사된다
    hadoop("hdfs", "dfs", "-put", "-f", "-", f"{src}/a.txt", input="Q" * 1000)
    _, job_id = distcp(*creds, "-update", src, "s3a://learn-hadoop/copy")
    assert distcp_counters(job_id)["CopyMapper$Counter"]["COPY"] == 1
    assert hadoop("hadoop", "fs", *creds, "-cat", "s3a://learn-hadoop/copy/a.txt").stdout == "Q" * 1000
    # 함정: 내용을 바꿔도 수정 시각이 대상보다 옛날이면(같은 길이) 건너뛴다 → S3 엔 옛 내용이 남는다
    hadoop("hdfs", "dfs", "-put", "-f", "-", f"{src}/a.txt", input="R" * 1000)
    hadoop("hdfs", "dfs", "-touch", "-m", "-t", "20200101:000000", f"{src}/a.txt")
    _, job_id = distcp(*creds, "-update", src, "s3a://learn-hadoop/copy")
    assert distcp_counters(job_id)["CopyMapper$Counter"]["SKIP"] == 3
    assert hadoop("hadoop", "fs", *creds, "-cat", "s3a://learn-hadoop/copy/a.txt").stdout == "Q" * 1000
    # 내용은 그대로여도 touch 로 시각만 올리면 복사한다
    hadoop("hdfs", "dfs", "-touch", "-m", f"{src}/a.txt")
    _, job_id = distcp(*creds, "-update", src, "s3a://learn-hadoop/copy")
    assert distcp_counters(job_id)["CopyMapper$Counter"]["COPY"] == 1
    assert hadoop("hadoop", "fs", *creds, "-cat", "s3a://learn-hadoop/copy/a.txt").stdout == "R" * 1000
    # S3 → HDFS 도 같은 명령
    _, job_id = distcp(*creds, "s3a://learn-hadoop/copy", f"{workdir}/from-s3")
    assert listing(f"{workdir}/from-s3") == {"a.txt": 1000, "b.txt": 2500, "sub/c.txt": 3000}
