"""notes/10-erasure-coding.md 의 증거: 4 드라이브 단일 노드(profile ec) 의 샤드 배치(xl.meta EcM/EcN/EcDist), 패리티와 저장 공간, 드라이브 장애 시 읽기/쓰기 쿼럼,
빠진 샤드·비트롯 복구(mc admin heal), storage_class 동적 변경."""
import hashlib
import os
import shutil

import pytest
from botocore.exceptions import ClientError

from conftest import EC_CONTAINER, EC_PORT, TOPIC_DIR, boto_client, config_get, docker, mc, wait_for, xl_meta

ROOT = TOPIC_DIR / ".minio" / "ec"
DRIVES = ["d1", "d2", "d3", "d4"]
BIG = os.urandom(2 * 1024 * 1024)
BIG_MD5 = hashlib.md5(BIG).hexdigest()


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


def meta(bucket, key, drive="/data1"):
    return xl_meta(bucket, key, container=EC_CONTAINER, data_root=drive)["Versions"][0]["Metadata"]["V2Obj"]


def shard_files(bucket, key):
    """드라이브별 {상대 경로: 크기}. 없으면 None."""
    out = {}
    for d in DRIVES:
        p = ROOT / d / bucket / key
        out[d] = {str(f.relative_to(p)): f.stat().st_size for f in p.rglob("*") if f.is_file()} if p.exists() else None
    return out


def drive_states():
    return {d["endpoint"]: d["state"] for s in mc("admin", "info", "local", container=EC_CONTAINER)["info"]["servers"] for d in s["drives"]}


def heal_objects(target, *flags):
    """mc admin heal 결과 중 object 항목만 {이름: (before.missing, after.missing, before.corrupted, after.corrupted)}."""
    out = mc("admin", "heal", target, *flags, container=EC_CONTAINER)
    return {e["name"]: (e["before"]["missing"], e["after"]["missing"], e["before"]["corrupted"], e["after"]["corrupted"])
            for e in (out if isinstance(out, list) else [out]) if e.get("type") == "object"}


@pytest.fixture(scope="module")
def ec(ec_server):
    return boto_client(port=EC_PORT)


@pytest.fixture(scope="module")
def bucket(ec_server, make_bucket):
    return make_bucket("ec", port=EC_PORT, client=boto_client(port=EC_PORT))


@pytest.fixture(autouse=True)
def restore_drives(ec_server):
    yield
    docker("exec", "-u", "0", EC_CONTAINER, "chmod", "755", "/data1", "/data2", "/data3", "/data4")
    wait_for(lambda: all(s == "ok" for s in drive_states().values()), timeout=90, interval=2, what="드라이브 복귀")


def test_shard_layout_and_parity(ec, bucket):
    backend = mc("admin", "info", "local", container=EC_CONTAINER)["info"]["backend"]
    assert (backend["backendType"], backend["totalDrivesPerSet"], backend["standardSCParity"], backend["rrSCParity"]) == ("Erasure", [4], 2, 1)
    assert config_get("storage_class", container=EC_CONTAINER) == {"standard": "", "rrs": "EC:1", "optimize": "availability"}   # 4 드라이브 기본 = EC:2
    ec.put_object(Bucket=bucket, Key="big.bin", Body=BIG)
    ec.put_object(Bucket=bucket, Key="rrs.bin", Body=BIG, StorageClass="REDUCED_REDUNDANCY")
    ec.put_object(Bucket=bucket, Key="small.txt", Body=b"small " * 10)
    # 2 MiB 객체: 드라이브마다 xl.meta + 1 MiB 샤드(part.1). 데이터 2 + 패리티 2 → 원본의 2배를 쓴다 (샤드마다 비트롯 체크섬 64B)
    files = shard_files(bucket, "big.bin")
    assert all(set(f) == {"xl.meta", next(k for k in f if k.endswith("part.1"))} for f in files.values())
    sizes = [next(v for k, v in f.items() if k.endswith("part.1")) for f in files.values()]
    assert sizes == [1024 * 1024 + 64] * 4
    m = meta(bucket, "big.bin")
    assert (m["EcM"], m["EcN"], m["EcBSize"], m["PartSizes"]) == (2, 2, 1024 * 1024, [len(BIG)])
    assert sorted(m["EcDist"]) == [1, 2, 3, 4]                                                      # 샤드 배치는 객체마다 순열이 돈다
    assert [meta(bucket, "big.bin", f"/data{i}")["EcIndex"] for i in (1, 2, 3, 4)] == m["EcDist"]   # 드라이브 i 의 샤드 번호 = EcDist[i-1]
    # REDUCED_REDUNDANCY = EC:1: 데이터 3 + 패리티 1, 샤드는 원본/3 → 1.33배
    r = meta(bucket, "rrs.bin")
    assert (r["EcM"], r["EcN"]) == (3, 1) and r["MetaUsr"]["x-amz-storage-class"] == "REDUCED_REDUNDANCY"
    assert ec.head_object(Bucket=bucket, Key="rrs.bin")["StorageClass"] == "REDUCED_REDUNDANCY" and "StorageClass" not in ec.head_object(Bucket=bucket, Key="big.bin")
    rrs_sizes = [next(v for k, v in f.items() if k.endswith("part.1")) for f in shard_files(bucket, "rrs.bin").values()]
    assert all(abs(s - len(BIG) / 3) < 2000 for s in rrs_sizes)
    # 작은 객체는 xl.meta 에 인라인되지만 역시 4 드라이브 모두에(EC 적용) 기록된다
    assert all(set(f) == {"xl.meta"} for f in shard_files(bucket, "small.txt").values())
    assert (meta(bucket, "small.txt")["EcM"], meta(bucket, "small.txt")["EcN"]) == (2, 2)


def test_read_write_quorum_with_drives_down(ec, bucket):
    """4 드라이브 EC:2: 읽기는 샤드 2개(데이터 수), 쓰기는 3개(N/2+1) 가 있어야 한다. EC:1 객체는 3개가 있어야 읽힌다."""
    docker("exec", "-u", "0", EC_CONTAINER, "chmod", "000", "/data2")          # 서버 프로세스(uid 1000) 가 못 읽는 드라이브 = 장애
    wait_for(lambda: drive_states()["/data2"] == "permission-denied", timeout=60, interval=2, what="/data2 offline")
    assert hashlib.md5(ec.get_object(Bucket=bucket, Key="big.bin")["Body"].read()).hexdigest() == BIG_MD5
    assert hashlib.md5(ec.get_object(Bucket=bucket, Key="rrs.bin")["Body"].read()).hexdigest() == BIG_MD5
    assert code(ec.put_object, Bucket=bucket, Key="w1.bin", Body=b"x" * 1000) == "OK"           # 3 드라이브로 쓰기 쿼럼 충족
    docker("exec", "-u", "0", EC_CONTAINER, "chmod", "000", "/data3")
    wait_for(lambda: drive_states()["/data3"] == "permission-denied", timeout=60, interval=2, what="/data3 offline")
    assert hashlib.md5(ec.get_object(Bucket=bucket, Key="big.bin")["Body"].read()).hexdigest() == BIG_MD5   # EC:2 는 2개로 읽는다
    assert code(ec.get_object, Bucket=bucket, Key="rrs.bin") == "SlowDownRead"                  # EC:1 은 읽기 쿼럼 미달
    assert code(ec.put_object, Bucket=bucket, Key="w2.bin", Body=b"x") == "SlowDownWrite"       # 쓰기 쿼럼 미달 (503)
    assert code(ec.create_bucket, Bucket=bucket + "-q") == "SlowDownWrite"
    assert code(ec.list_objects_v2, Bucket=bucket) == "OK"
    docker("exec", "-u", "0", EC_CONTAINER, "chmod", "755", "/data2", "/data3")
    wait_for(lambda: all(s == "ok" for s in drive_states().values()), timeout=90, interval=2, what="드라이브 복귀")
    # 장애 중 쓴 w1.bin 은 /data2 에 없다 → heal 이 채운다
    assert shard_files(bucket, "w1.bin")["d2"] is None
    healed = heal_objects(f"local/{bucket}", "--recursive")
    assert healed[f"{bucket}/w1.bin"][:2] == (1, 0)
    assert set(shard_files(bucket, "w1.bin")["d2"]) == {"xl.meta"}


def test_heal_missing_shard_and_bitrot(ec, bucket):
    # 샤드 하나가 통째로 사라져도 읽히고, heal 이 다시 만든다
    shutil.rmtree(ROOT / "d1" / bucket / "big.bin")
    assert hashlib.md5(ec.get_object(Bucket=bucket, Key="big.bin")["Body"].read()).hexdigest() == BIG_MD5
    assert heal_objects(f"local/{bucket}/big.bin")[f"{bucket}/big.bin"][:2] == (1, 0)
    assert (ROOT / "d1" / bucket / "big.bin" / "xl.meta").is_file()
    # 비트롯: 샤드 안의 바이트가 바뀌면 체크섬으로 잡아내고 다른 샤드로 복원해 준다. 일반 heal 은 못 보고 --scan deep 이 고친다
    part = next((ROOT / "d4" / bucket / "big.bin").glob("*/part.1"))
    raw = bytearray(part.read_bytes())
    raw[1000:1010] = b"corrupted!"
    part.write_bytes(bytes(raw))
    assert hashlib.md5(ec.get_object(Bucket=bucket, Key="big.bin")["Body"].read()).hexdigest() == BIG_MD5
    assert heal_objects(f"local/{bucket}/big.bin")[f"{bucket}/big.bin"] == (0, 0, 0, 0)
    assert part.read_bytes()[1000:1010] == b"corrupted!"
    deep = heal_objects(f"local/{bucket}/big.bin", "--scan", "deep")[f"{bucket}/big.bin"]
    assert deep[2:] == (1, 0)
    assert part.read_bytes()[1000:1010] != b"corrupted!"


def test_storage_class_parity_is_dynamic(ec, bucket):
    """storage_class 는 재시작 없이 바뀌고 새 객체부터 적용된다. 패리티는 드라이브 수/2 를 넘을 수 없다."""
    try:
        mc("admin", "config", "set", "local", "storage_class", "standard=EC:1", container=EC_CONTAINER)
        ec.put_object(Bucket=bucket, Key="ec1.bin", Body=BIG)
        assert (meta(bucket, "ec1.bin")["EcM"], meta(bucket, "ec1.bin")["EcN"]) == (3, 1)
        assert mc("admin", "info", "local", container=EC_CONTAINER)["info"]["backend"]["standardSCParity"] == 1
        bad = mc("admin", "config", "set", "local", "storage_class", "standard=EC:3", container=EC_CONTAINER, check=False)
        assert "parity 3 should be less than or equal to 2" in bad["error"]["cause"]["message"]
    finally:
        mc("admin", "config", "reset", "local", "storage_class", container=EC_CONTAINER)
    ec.put_object(Bucket=bucket, Key="ec2.bin", Body=BIG)
    assert (meta(bucket, "ec2.bin")["EcM"], meta(bucket, "ec2.bin")["EcN"]) == (2, 2)           # 기존 ec1.bin 은 EC:1 그대로
    assert meta(bucket, "ec1.bin")["EcN"] == 1
