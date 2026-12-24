"""notes/05-permissions-quota-snapshot.md 의 증거: POSIX 권한/umask/superuser, simple 인증의 의미, ACL 과 mask, 쿼터, 스냅샷."""
import re

import pytest

from conftest import NN_CONTAINER, USER, docker_exec, hadoop, hdfs_dfs, hdfs_env, wait_for

MB = 1024 * 1024


def as_user(user, *args, **kw):
    """`env HADOOP_USER_NAME=<user> hdfs dfs <args>` (simple 인증: 이름을 그대로 믿는다)."""
    return hdfs_env("hdfs", "dfs", *args, env_user=user, check=False, **kw)


def perm(path):
    return hdfs_dfs("-stat", "%a %u %g", path).strip()


def test_posix_permissions_umask_and_superuser(webhdfs, workdir):
    d = f"{workdir}/perm"
    hdfs_dfs("-mkdir", d)
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/f.txt", input="x")
    assert hadoop("hdfs", "getconf", "-confKey", "fs.permissions.umask-mode").stdout.strip() == "022"
    assert perm(d) == f"755 {USER} supergroup" and perm(f"{d}/f.txt") == f"644 {USER} supergroup"
    # alice: 읽기는 되고 쓰기는 AccessControlException
    assert as_user("alice", "-cat", f"{d}/f.txt").stdout == "x"
    p = as_user("alice", "-put", "-", f"{d}/by-alice.txt", input="y")
    assert p.returncode != 0 and "Permission denied: user=alice, access=WRITE" in p.stderr
    # 000 으로 닫아도 superuser(데몬 유저 hadoop) 는 읽고 쓴다. 권한 검사 자체를 건너뛴다
    hdfs_dfs("-chmod", "000", f"{d}/f.txt")
    assert hdfs_dfs("-cat", f"{d}/f.txt") == "x"
    assert as_user("alice", "-cat", f"{d}/f.txt").returncode != 0
    # 소유자 변경은 superuser 만. 소유자라도 chown 은 못 한다
    hdfs_dfs("-chmod", "644", f"{d}/f.txt")
    hdfs_dfs("-chown", "alice", f"{d}/f.txt")
    assert perm(f"{d}/f.txt") == "644 alice supergroup"
    p = as_user("alice", "-chown", "bob", f"{d}/f.txt")
    assert p.returncode != 0 and "non-super user cannot change owner" in p.stderr
    # alice 는 소유자이니 chmod 는 된다
    assert as_user("alice", "-chmod", "600", f"{d}/f.txt").returncode == 0
    assert perm(f"{d}/f.txt").startswith("600")
    # umask 는 클라이언트 설정: -D 로 바꾸면 그 클라이언트가 만드는 파일만 달라진다
    hadoop("hdfs", "dfs", "-D", "fs.permissions.umask-mode=077", "-put", "-", f"{d}/private.txt", input="z")
    assert perm(f"{d}/private.txt").startswith("600")


def test_simple_auth_means_any_name_you_claim(webhdfs, workdir):
    """HADOOP_USER_NAME=hadoop 이라고 말하면 superuser 다. 인증이 아니라 '식별' 일 뿐이라 Kerberos 없는 HDFS 는 신뢰망 안에서만 쓴다."""
    d = f"{workdir}/claim"
    hdfs_dfs("-mkdir", d)
    hdfs_dfs("-chmod", "700", d)
    assert as_user("mallory", "-ls", d).returncode != 0
    assert as_user(USER, "-ls", d).returncode == 0                     # 이름만 hadoop 이면 통과
    # 그룹은 NN 이 자기 OS 에서 찾는다(ShellBasedUnixGroupsMapping). 모르는 유저는 그룹이 없다
    assert hadoop("hdfs", "groups", "alice").stdout.strip() == "alice :"
    assert "supergroup" not in hadoop("hdfs", "groups", "alice").stdout
    assert hadoop("hdfs", "getconf", "-confKey", "dfs.permissions.superusergroup").stdout.strip() == "supergroup"


def test_acl_grants_beyond_owner_group_other_and_chmod_moves_the_mask(workdir):
    d = f"{workdir}/acl"
    hdfs_dfs("-mkdir", d)
    assert as_user("alice", "-put", "-", f"{d}/a.txt", input="a").returncode != 0
    hdfs_dfs("-setfacl", "-m", "user:alice:rwx", d)
    assert as_user("alice", "-put", "-", f"{d}/a.txt", input="a").returncode == 0
    ls_perm = hdfs_dfs("-ls", workdir).splitlines()
    assert any(l.endswith("/acl") and l.split()[0] == "drwxrwxr-x+" for l in ls_perm)   # + 는 ACL 있음, 그룹 자리는 mask
    facl = hdfs_dfs("-getfacl", d)
    assert "user:alice:rwx" in facl and "mask::rwx" in facl
    # chmod 의 그룹 비트는 ACL 이 있으면 mask 를 바꾼다 → alice 의 effective 가 줄어든다
    hdfs_dfs("-chmod", "750", d)
    facl = hdfs_dfs("-getfacl", d)
    assert re.search(r"user:alice:rwx\s+#effective:r-x", facl) and "mask::r-x" in facl
    assert as_user("alice", "-put", "-", f"{d}/b.txt", input="b").returncode != 0
    assert as_user("alice", "-cat", f"{d}/a.txt").stdout == "a"
    # default ACL 은 그 아래 새로 만드는 항목에 상속된다
    hdfs_dfs("-setfacl", "-m", "default:user:bob:r-x", d)
    hdfs_dfs("-mkdir", f"{d}/sub")
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/sub/c.txt", input="c")
    assert "user:bob:r-x" in hdfs_dfs("-getfacl", f"{d}/sub")
    # 오해 → 실제: 파일에도 항목은 r-x 그대로 복사되고, 파일 생성 모드(644) 의 그룹 비트가 mask(r--) 가 되어 effective 만 r-- 로 준다
    assert re.search(r"user:bob:r-x\s+#effective:r--", hdfs_dfs("-getfacl", f"{d}/sub/c.txt"))
    assert "mask::r--" in hdfs_dfs("-getfacl", f"{d}/sub/c.txt")
    assert "user:bob" not in hdfs_dfs("-getfacl", f"{d}/a.txt")        # 이전에 만든 항목엔 소급 안 됨
    hdfs_dfs("-setfacl", "-b", d)                                       # -b: 모든 ACL 제거
    assert "alice" not in hdfs_dfs("-getfacl", d)


def test_namespace_quota_counts_items_and_space_quota_counts_replicas_of_whole_blocks(webhdfs, workdir):
    d = f"{workdir}/quota"
    hdfs_dfs("-mkdir", d)
    # 네임스페이스 쿼터 3 = 디렉터리 자신 + 항목 2 개
    hadoop("hdfs", "dfsadmin", "-setQuota", "3", d)
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/f1", input="1")
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/f2", input="2")
    p = hadoop("hdfs", "dfs", "-put", "-", f"{d}/f3", input="3", check=False)
    assert p.returncode != 0 and "The NameSpace quota (directories and files) of directory" in p.stderr   # NSQuotaExceededException
    assert "quota=3 file count=4" in p.stderr                       # 디렉터리 자신 + f1 + f2 + f3 = 4
    q = hdfs_dfs("-count", "-q", d).split()    # QUOTA REM_QUOTA SPACE_QUOTA REM_SPACE_QUOTA DIR_COUNT FILE_COUNT CONTENT_SIZE
    assert q[:2] == ["3", "0"] and q[2] == "none"
    hadoop("hdfs", "dfsadmin", "-clrQuota", d)

    # 공간 쿼터 3MB: 1 바이트 파일도 실패한다. 블록을 할당할 때 '블록 크기 × 복제 수'(128MB × 2) 를 미리 센다
    hadoop("hdfs", "dfsadmin", "-setSpaceQuota", "3m", d)
    p = hadoop("hdfs", "dfs", "-put", "-", f"{d}/tiny", input="t", check=False)
    assert p.returncode != 0 and "The DiskSpace quota of" in p.stderr      # DSQuotaExceededException
    assert "quota = 3145728 B = 3 MB but diskspace consumed = 268435460 B = 256.00 MB" in p.stderr   # 128MB × 2 + 기존 4 바이트
    # 블록 크기를 1MB 로 주면 1MB × 2 = 2MB ≤ 3MB 라서 1 바이트 파일이 들어간다
    hadoop("hdfs", "dfs", "-D", f"dfs.blocksize={MB}", "-put", "-", f"{d}/tiny", input="t")
    cs = webhdfs.get(d, "GETCONTENTSUMMARY").json()["ContentSummary"]
    assert (cs["spaceQuota"], cs["spaceConsumed"], cs["length"]) == (3 * MB, 3 * 2, 1 + 1 + 1)   # 닫힌 뒤엔 실제 바이트(f1, f2, tiny) × 복제 2
    # 오해 → 실제: 예약은 '쓰는 동안만' 이다. 첫 파일이 닫혀 2 바이트로 줄었으니 두 번째 1MB 블록 쓰기(2MB 예약 + 6 바이트 ≤ 3MB) 도 된다
    hadoop("hdfs", "dfs", "-D", f"dfs.blocksize={MB}", "-put", "-", f"{d}/tiny2", input="t")
    cs = webhdfs.get(d, "GETCONTENTSUMMARY").json()["ContentSummary"]
    assert cs["spaceConsumed"] == 4 * 2
    hadoop("hdfs", "dfsadmin", "-clrSpaceQuota", d)
    assert webhdfs.get(d, "GETCONTENTSUMMARY").json()["ContentSummary"]["spaceQuota"] == -1


def test_snapshot_keeps_deleted_data_and_its_space_until_snapshot_is_deleted(webhdfs, workdir):
    d = f"{workdir}/snap"
    hdfs_dfs("-mkdir", d)
    docker_exec(NN_CONTAINER, "bash", "-c", f"head -c {MB} /dev/zero | hdfs dfs -D dfs.blocksize={MB} -put - {d}/data.bin")
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/note.txt", input="v1")
    hadoop("hdfs", "dfs", "-put", "-", f"{d}/log.txt", input="l1\n")
    p = hadoop("hdfs", "dfs", "-createSnapshot", d, "s1", check=False)
    assert p.returncode != 0 and "Directory is not a snapshottable directory" in p.stderr
    hadoop("hdfs", "dfsadmin", "-allowSnapshot", d)
    out = hdfs_dfs("-createSnapshot", d, "s1")
    assert out.strip() == f"Created snapshot {d}/.snapshot/s1"
    # .snapshot 은 ls 에 안 보이지만 경로로는 들어간다
    assert ".snapshot" not in hdfs_dfs("-ls", d)
    assert sorted(l.split()[-1].rsplit("/", 1)[1] for l in hdfs_dfs("-ls", f"{d}/.snapshot/s1").splitlines()[1:]) == ["data.bin", "log.txt", "note.txt"]

    hdfs_dfs("-rm", "-skipTrash", f"{d}/data.bin")
    hadoop("hdfs", "dfs", "-put", "-f", "-", f"{d}/note.txt", input="v2")
    hadoop("hdfs", "dfs", "-appendToFile", "-", f"{d}/log.txt", input="l2\n")
    assert webhdfs.read(f"{d}/.snapshot/s1/note.txt") == b"v1" and webhdfs.read(f"{d}/note.txt") == b"v2"
    assert webhdfs.read(f"{d}/.snapshot/s1/log.txt") == b"l1\n" and webhdfs.read(f"{d}/log.txt") == b"l1\nl2\n"
    assert webhdfs.read(f"{d}/.snapshot/s1/data.bin") == b"\0" * MB
    diff = hadoop("hdfs", "snapshotDiff", d, "s1", ".").stdout
    assert re.search(r"^-\s+\./data\.bin", diff, re.M)
    # 오해 → 실제: -put -f(overwrite) 는 inode 를 새로 만들므로 M 이 아니라 '-' 와 '+' 로 나온다. 같은 inode 에 append 한 것만 M
    assert re.search(r"^-\s+\./note\.txt", diff, re.M) and re.search(r"^\+\s+\./note\.txt", diff, re.M)
    assert re.search(r"^M\s+\./log\.txt", diff, re.M)
    # 삭제한 1MB 의 공간(복제 2 → 2MB) 은 스냅샷이 잡고 있다.
    # 오해 → 실제: ContentSummary 의 length 도 '현재 뷰' 가 아니라 스냅샷이 잡은 파일까지 센다 (du 도 같다). 현재 뷰는 ls 다
    cs = webhdfs.get(d, "GETCONTENTSUMMARY").json()["ContentSummary"]
    assert cs["length"] >= MB and cs["spaceConsumed"] >= 2 * MB
    assert "data.bin" not in hdfs_dfs("-ls", d)
    # 스냅샷이 있으면 디렉터리를 지울 수 없고 disallow 도 안 된다
    p = hadoop("hdfs", "dfs", "-rm", "-r", "-skipTrash", d, check=False)
    assert p.returncode != 0 and "snapshottable and already has snapshots" in p.stderr
    p = hadoop("hdfs", "dfsadmin", "-disallowSnapshot", d, check=False)
    assert p.returncode != 0
    hdfs_dfs("-deleteSnapshot", d, "s1")
    def freed():
        cs = webhdfs.get(d, "GETCONTENTSUMMARY").json()["ContentSummary"]
        return cs["spaceConsumed"] < MB
    wait_for(freed, timeout=60, what="스냅샷 삭제 뒤 공간 반환")
    hadoop("hdfs", "dfsadmin", "-disallowSnapshot", d)
    hdfs_dfs("-rm", "-r", "-skipTrash", d)
