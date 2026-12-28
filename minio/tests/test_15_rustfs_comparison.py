"""notes/15-rustfs-comparison.md 의 증거: 같은 S3 검사를 MinIO 와 RustFS 1.1.0 에 돌려 같은 점(S3 API·xl.meta 포맷·mc admin 호환) 과
다른 점(SSE-C 의 TLS 요구, SSE-KMS, config 서브시스템, 메트릭/알림 설정) 을 확인하고 단일 노드 지연을 같은 자릿수로 비교한다."""
import hashlib
import json
import os
import time
from datetime import datetime, timedelta, timezone

import pytest
import requests
from botocore.exceptions import ClientError

from conftest import (CONTAINER, DATA_DIR, PORT, ROOT_PASSWORD, ROOT_USER, RUSTFS_CONTAINER, RUSTFS_PASSWORD, RUSTFS_PORT, RUSTFS_USER,
                      boto_client, docker, endpoint, minio_client, purge_bucket, unique)


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


class Target:
    def __init__(self, name, port, user, password, container):
        self.name, self.port, self.user, self.password, self.container = name, port, user, password, container
        self.s3 = boto_client(port=port, access=user, secret=password)

    def bucket(self, prefix="cmp", **kw):
        b = unique(prefix)
        self.s3.create_bucket(Bucket=b, **kw)
        return b

    def mc(self, *args):
        """main 컨테이너의 mc 로 두 서버를 같은 방식으로 다룬다 (alias: local / rfs)."""
        alias = "local" if self.name == "minio" else "rfs"
        if alias == "rfs":
            docker("exec", CONTAINER, "mc", "alias", "set", "rfs", f"http://{RUSTFS_CONTAINER}:9000", RUSTFS_USER, RUSTFS_PASSWORD)
        out = docker("exec", CONTAINER, "mc", "--json", *args[:1], *(a.replace("ALIAS", alias) for a in args[1:]), check=False)
        lines = [json.loads(l) for l in out.splitlines() if l.strip().startswith("{")]
        return lines[0] if len(lines) == 1 else lines


@pytest.fixture(scope="module", params=["minio", "rustfs"])
def target(request, server, rustfs):
    if request.param == "minio":
        return Target("minio", PORT, ROOT_USER, ROOT_PASSWORD, CONTAINER)
    return Target("rustfs", RUSTFS_PORT, RUSTFS_USER, RUSTFS_PASSWORD, RUSTFS_CONTAINER)


@pytest.fixture(scope="module")
def buckets(target):
    made = []
    yield made
    for b in made:
        purge_bucket(b, client=target.s3)


def test_same_s3_surface(target, buckets):
    s3, b = target.s3, target.bucket()
    buckets.append(b)
    r = s3.put_object(Bucket=b, Key="a.txt", Body=b"hello", Metadata={"k": "v"}, ContentType="text/plain")
    assert r["ETag"].strip('"') == hashlib.md5(b"hello").hexdigest()
    h = s3.head_object(Bucket=b, Key="a.txt")
    assert (h["Metadata"], h["ContentType"]) == ({"k": "v"}, "text/plain")
    assert s3.get_object(Bucket=b, Key="a.txt", Range="bytes=1-2")["Body"].read() == b"el"
    # 멀티파트: ETag 는 md5(part md5 들)-N, 5 MiB 최소 파트, 합쳐 읽으면 원본
    big = os.urandom(12 * 1024 * 1024)
    mp = s3.create_multipart_upload(Bucket=b, Key="mp.bin")
    parts = [{"PartNumber": i, "ETag": s3.upload_part(Bucket=b, Key="mp.bin", UploadId=mp["UploadId"], PartNumber=i, Body=big[(i - 1) * 6 << 20:i * 6 << 20])["ETag"]} for i in (1, 2)]
    assert s3.complete_multipart_upload(Bucket=b, Key="mp.bin", UploadId=mp["UploadId"], MultipartUpload={"Parts": parts})["ETag"].endswith('-2"')
    assert hashlib.md5(s3.get_object(Bucket=b, Key="mp.bin")["Body"].read()).hexdigest() == hashlib.md5(big).hexdigest()
    s3.copy_object(Bucket=b, Key="dir/copy.txt", CopySource={"Bucket": b, "Key": "a.txt"}, MetadataDirective="REPLACE", Metadata={"n": "1"})
    assert s3.head_object(Bucket=b, Key="dir/copy.txt")["Metadata"] == {"n": "1"}
    lst = s3.list_objects_v2(Bucket=b, Delimiter="/")
    assert ([o["Key"] for o in lst["Contents"]], lst["CommonPrefixes"]) == (["a.txt", "mp.bin"], [{"Prefix": "dir/"}])
    s3.put_object_tagging(Bucket=b, Key="a.txt", Tagging={"TagSet": [{"Key": "t", "Value": "1"}]})
    assert s3.get_object_tagging(Bucket=b, Key="a.txt")["TagSet"] == [{"Key": "t", "Value": "1"}]
    # 조건부 쓰기, 체크섬, presigned, 익명 버킷 정책
    assert code(s3.put_object, Bucket=b, Key="a.txt", Body=b"z", IfNoneMatch="*") == "PreconditionFailed"
    s3.put_object(Bucket=b, Key="ck", Body=b"x", ChecksumAlgorithm="SHA256")
    assert s3.head_object(Bucket=b, Key="ck", ChecksumMode="ENABLED")["ChecksumSHA256"] == "LXEWQrcmsEQBYnyp+6wy9chTD7GQPMTbAiWHF5IaSIE="
    assert requests.get(minio_client(port=target.port, access=target.user, secret=target.password).presigned_get_object(b, "a.txt"), timeout=5).status_code == 200
    s3.put_bucket_policy(Bucket=b, Policy=json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"AWS": ["*"]}, "Action": ["s3:GetObject"], "Resource": [f"arn:aws:s3:::{b}/pub/*"]}]}))
    s3.put_object(Bucket=b, Key="pub/x", Body=b"p")
    assert (requests.get(f"{endpoint(target.port)}/{b}/pub/x", timeout=5).status_code, requests.get(f"{endpoint(target.port)}/{b}/a.txt", timeout=5).status_code) == (200, 403)
    # 버저닝 + 마커, 수명 주기 규칙, Object Lock COMPLIANCE
    s3.put_bucket_versioning(Bucket=b, VersioningConfiguration={"Status": "Enabled"})
    v1, v2 = (s3.put_object(Bucket=b, Key="v.txt", Body=x)["VersionId"] for x in (b"1", b"2"))
    s3.delete_object(Bucket=b, Key="v.txt")
    lv = s3.list_object_versions(Bucket=b, Prefix="v.txt")
    assert v1 != v2 and len(lv["Versions"]) == 2 and len(lv["DeleteMarkers"]) == 1
    s3.put_bucket_lifecycle_configuration(Bucket=b, LifecycleConfiguration={"Rules": [{"ID": "x", "Status": "Enabled", "Filter": {"Prefix": "tmp/"}, "Expiration": {"Days": 1}}]})
    assert s3.get_bucket_lifecycle_configuration(Bucket=b)["Rules"][0]["Expiration"] == {"Days": 1}
    lb = target.bucket("cmp-lock", ObjectLockEnabledForBucket=True)
    buckets.append(lb)
    vid = s3.put_object(Bucket=lb, Key="l.txt", Body=b"l")["VersionId"]
    s3.put_object_retention(Bucket=lb, Key="l.txt", Retention={"Mode": "COMPLIANCE", "RetainUntilDate": datetime.now(timezone.utc) + timedelta(seconds=20)})
    # 같은 거부인데 코드가 다르다: MinIO InvalidRequest("WORM protected"), RustFS AccessDenied
    assert code(s3.delete_object, Bucket=lb, Key="l.txt", VersionId=vid) == ("InvalidRequest" if target.name == "minio" else "AccessDenied")
    assert code(boto_client("sts", port=target.port, access=target.user, secret=target.password).assume_role, RoleArn="arn:xxx:xxx:xxx:xxxx", RoleSessionName="learn-session") == "OK"
    time.sleep(21)                                                                           # 보존 만료 뒤 정리할 수 있게


def test_same_on_disk_format(target, buckets):
    """RustFS 는 MinIO 의 xl.meta(XL2) 포맷과 디렉터리 배치를 그대로 쓴다 (시스템 디렉터리 이름만 .rustfs.sys)."""
    b = target.bucket()
    buckets.append(b)
    target.s3.put_object(Bucket=b, Key="d/x.txt", Body=b"x" * 100)
    if target.name == "minio":
        head = (DATA_DIR / b / "d" / "x.txt" / "xl.meta").read_bytes()[:8]
        sysdir = sorted(p.name for p in DATA_DIR.iterdir() if p.name.startswith("."))
    else:
        head = bytes.fromhex(docker("exec", RUSTFS_CONTAINER, "sh", "-c", f"head -c 8 /data/{b}/d/x.txt/xl.meta | od -An -tx1 | tr -d ' \\n'"))
        sysdir = sorted(docker("exec", RUSTFS_CONTAINER, "sh", "-c", "ls -a /data | grep '^\\.' | grep -v '^\\.\\.*$'").split())
    assert head == b"XL2 \x01\x00\x03\x00"
    assert sysdir == ([".minio.sys"] if target.name == "minio" else [".rustfs", ".rustfs.sys"])


def test_mc_admin_api_compatibility(target):
    info = target.mc("admin", "info", "ALIAS")["info"]
    assert info["mode"] == "online" and info["backend"]["backendType"] == "Erasure" and info["backend"]["totalDrivesPerSet"] == [1]
    user = unique("u")
    try:
        assert target.mc("admin", "user", "add", "ALIAS", user, "learn-user-pw-123")["status"] == "success"
        assert target.mc("admin", "policy", "attach", "ALIAS", "readwrite", "--user", user)["policiesAttached"] == ["readwrite"]
        assert code(boto_client(port=target.port, access=user, secret="learn-user-pw-123").list_buckets) == "OK"
        sa = target.mc("admin", "user", "svcacct", "add", "ALIAS", user, "--access-key", f"{user}-svc", "--secret-key", "learn-svc-pw-123")
        assert sa["status"] == "success"
    finally:
        target.mc("admin", "user", "svcacct", "rm", "ALIAS", f"{user}-svc")
        target.mc("admin", "user", "rm", "ALIAS", user)
    # 단일 드라이브 MinIO 는 heal API 를 거부(XMinioAdminVersionMismatch, mode-server-xl-single) 하고 RustFS 는 빈 성공을 돌려준다
    heal = target.mc("admin", "heal", "ALIAS")
    assert (heal["status"] == "success") == (target.name == "rustfs")
    # 설정 서브시스템은 다르다: MinIO 의 api 서브시스템이 RustFS 엔 없다
    api = target.mc("admin", "config", "get", "ALIAS", "api")
    assert (api["status"] == "success") == (target.name == "minio")


def test_differences_in_encryption_and_integrations(target, buckets):
    s3, b = target.s3, target.bucket()
    buckets.append(b)
    # SSE-S3 는 둘 다 (MinIO: MINIO_KMS_SECRET_KEY, RustFS: RUSTFS_SSE_S3_MASTER_KEY), SSE-KMS 는 RustFS 가 외부 KMS 를 요구, SSE-C 는 MinIO 만 TLS 를 강제
    s3.put_object(Bucket=b, Key="s.bin", Body=b"x", ServerSideEncryption="AES256")
    assert s3.head_object(Bucket=b, Key="s.bin")["ServerSideEncryption"] == "AES256"
    kms = code(s3.put_object, Bucket=b, Key="k.bin", Body=b"x", ServerSideEncryption="aws:kms")
    ssec = code(s3.put_object, Bucket=b, Key="c.bin", Body=b"x", SSECustomerAlgorithm="AES256", SSECustomerKey=os.urandom(32))
    assert (kms, ssec) == (("OK", "InvalidRequest") if target.name == "minio" else ("InvalidRequest", "OK"))
    # 알림은 둘 다 서버 쪽 타깃 설정이 먼저다. 없는 타깃은 MinIO InvalidArgument, RustFS 는 ARN 형식에 따라 InvalidArgument/InternalError. 메트릭은 둘 다 인증 없이는 403
    arn = "arn:minio:sqs::nope:webhook" if target.name == "minio" else "arn:rustfs:sqs::nope:webhook"
    assert code(s3.put_bucket_notification_configuration, Bucket=b, NotificationConfiguration={"QueueConfigurations": [{"Id": "q", "QueueArn": arn, "Events": ["s3:ObjectCreated:*"]}]}) in ("InvalidArgument", "InternalError")
    assert requests.get(f"{endpoint(target.port)}/minio/v2/metrics/cluster", timeout=5).status_code == 403


def test_single_node_latency_same_order(server, rustfs):
    """같은 호스트의 단일 노드끼리 1 KiB 200개 순차 PUT/GET. 성능 측정이 아니라 '같은 자릿수' 확인 (수치는 노트에)."""
    def bench(client, bucket, n=200):
        t0 = time.perf_counter()
        for i in range(n):
            client.put_object(Bucket=bucket, Key=f"bench/{i}", Body=b"x" * 1024)
        t1 = time.perf_counter()
        for i in range(n):
            client.get_object(Bucket=bucket, Key=f"bench/{i}")["Body"].read()
        return t1 - t0, time.perf_counter() - t1
    results = {}
    for name, client in (("minio", boto_client()), ("rustfs", boto_client(port=RUSTFS_PORT, access=RUSTFS_USER, secret=RUSTFS_PASSWORD))):
        b = unique("bench")
        client.create_bucket(Bucket=b)
        try:
            results[name] = bench(client, b)
        finally:
            purge_bucket(b, client=client)
    for i in (0, 1):
        ratio = results["minio"][i] / results["rustfs"][i]
        assert 0.2 < ratio < 5, results


def test_mc_mirror_migrates_objects_with_metadata(server, rustfs):
    """이전 경로: mc mirror --preserve 로 MinIO 버킷을 RustFS 버킷으로 복사하면 객체·사용자 메타데이터·태그가 따라간다 (버전 이력은 아니다)."""
    src, dst = boto_client(), boto_client(port=RUSTFS_PORT, access=RUSTFS_USER, secret=RUSTFS_PASSWORD)
    sb, db = unique("mig-src"), unique("mig-dst")
    src.create_bucket(Bucket=sb)
    dst.create_bucket(Bucket=db)
    try:
        for i in range(5):
            src.put_object(Bucket=sb, Key=f"d/{i}.txt", Body=f"v{i}".encode(), Metadata={"origin": "minio"}, ContentType="text/plain")
        src.put_object_tagging(Bucket=sb, Key="d/0.txt", Tagging={"TagSet": [{"Key": "t", "Value": "1"}]})
        docker("exec", CONTAINER, "mc", "alias", "set", "rfs", f"http://{RUSTFS_CONTAINER}:9000", RUSTFS_USER, RUSTFS_PASSWORD)
        out = docker("exec", CONTAINER, "mc", "--json", "mirror", "--preserve", f"local/{sb}", f"rfs/{db}")
        copied = [json.loads(l) for l in out.splitlines() if l.strip().startswith("{")]
        assert sum(1 for e in copied if e.get("status") == "success" and e.get("source")) == 5
        assert [o["Key"] for o in dst.list_objects_v2(Bucket=db)["Contents"]] == [f"d/{i}.txt" for i in range(5)]
        h = dst.head_object(Bucket=db, Key="d/0.txt")
        assert (h["Metadata"], h["ContentType"], h["ETag"]) == ({"origin": "minio"}, "text/plain", src.head_object(Bucket=sb, Key="d/0.txt")["ETag"])
        assert dst.get_object_tagging(Bucket=db, Key="d/0.txt")["TagSet"] == [{"Key": "t", "Value": "1"}]
        # 다시 돌리면 변경 없는 객체는 건너뛴다 (멱등)
        again = docker("exec", CONTAINER, "mc", "--json", "mirror", "--preserve", f"local/{sb}", f"rfs/{db}")
        assert not [l for l in again.splitlines() if '"source"' in l]
    finally:
        purge_bucket(sb, client=src)
        purge_bucket(db, client=dst)
