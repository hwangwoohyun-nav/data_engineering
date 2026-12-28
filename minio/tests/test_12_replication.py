"""notes/12-replication.md 의 증거: 버킷 복제(main → site2) 의 전제(양쪽 버저닝), 규칙과 S3 API, ReplicationStatus(PENDING/COMPLETED/REPLICA),
메타데이터·태그·delete marker·버전 삭제 전파, 대상 장애 시 재시도, existing-objects, 양방향(active-active) 과 되돌이 방지."""
import time

import pytest
from botocore.exceptions import ClientError

from conftest import CONTAINER, SITE2_CONTAINER, SITE2_PORT, _ready, boto_client, docker, mc, purge_bucket, unique, wait_for

CRED = "learn:learn-minio-pw0"


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


@pytest.fixture(scope="module")
def pair(site2, b3):
    """(src 버킷@main, dst 버킷@site2) 둘 다 버저닝. 끝나면 규칙을 지우고 버킷을 비운다."""
    r3 = boto_client(port=SITE2_PORT)
    src, dst = unique("repl"), unique("repl-dst")
    b3.create_bucket(Bucket=src)
    b3.put_bucket_versioning(Bucket=src, VersioningConfiguration={"Status": "Enabled"})
    r3.create_bucket(Bucket=dst)
    yield src, dst, r3
    mc("replicate", "rm", f"local/{src}", "--all", "--force", check=False)
    mc("replicate", "rm", f"local/{dst}", "--all", "--force", container=SITE2_CONTAINER, check=False)
    purge_bucket(src)
    purge_bucket(dst, client=r3)


def status(b3, bucket, key):
    return b3.head_object(Bucket=bucket, Key=key).get("ReplicationStatus")


def test_rule_requires_versioning_on_both_sides(b3, pair):
    src, dst, r3 = pair
    err = mc("replicate", "add", f"local/{src}", "--remote-bucket", f"http://{CRED}@minio-site2:9000/{dst}", check=False)
    assert "remote target does not have versioning enabled" in err["error"]["cause"]["message"]
    r3.put_bucket_versioning(Bucket=dst, VersioningConfiguration={"Status": "Enabled"})
    mc("replicate", "add", f"local/{src}", "--remote-bucket", f"http://{CRED}@minio-site2:9000/{dst}",
       "--replicate", "delete,delete-marker,replica-metadata-sync", "--priority", "1")
    rule = mc("replicate", "ls", f"local/{src}")["rule"]
    assert rule["Destination"]["Bucket"].startswith("arn:minio:replication::") and rule["Destination"]["Bucket"].endswith(f":{dst}")
    assert (rule["DeleteReplication"]["Status"], rule["DeleteMarkerReplication"]["Status"], rule["SourceSelectionCriteria"]["ReplicaModifications"]["Status"]) == ("Enabled",) * 3
    assert rule["ExistingObjectReplication"]["Status"] == "Disabled"          # 기존 객체는 기본 제외
    # 같은 규칙이 S3 GetBucketReplication 으로 보인다 (Role 은 빈 값, 대상은 MinIO ARN)
    s3rule = b3.get_bucket_replication(Bucket=src)["ReplicationConfiguration"]["Rules"][0]
    assert s3rule["ID"] == rule["ID"] and s3rule["Destination"]["Bucket"] == rule["Destination"]["Bucket"]


def test_object_metadata_tags_and_deletes_replicate(b3, pair):
    src, dst, r3 = pair
    b3.put_object(Bucket=src, Key="a.txt", Body=b"hello", Metadata={"k": "v"}, ContentType="text/plain")
    wait_for(lambda: status(b3, src, "a.txt") == "COMPLETED", timeout=60, what="복제 완료")
    h = r3.head_object(Bucket=dst, Key="a.txt")
    # 대상 쪽 복사본은 REPLICA, 메타데이터/Content-Type/VersionId 까지 같다
    assert (h["ReplicationStatus"], h["Metadata"], h["ContentType"]) == ("REPLICA", {"k": "v"}, "text/plain")
    assert h["VersionId"] == b3.head_object(Bucket=src, Key="a.txt")["VersionId"]
    # 태그 변경도 전파된다 (replica-metadata-sync 는 반대 방향 메타데이터 변경용, 태그/메타 전파 자체는 기본)
    b3.put_object_tagging(Bucket=src, Key="a.txt", Tagging={"TagSet": [{"Key": "env", "Value": "dev"}]})
    assert wait_for(lambda: r3.get_object_tagging(Bucket=dst, Key="a.txt")["TagSet"] or None, timeout=60, what="태그 복제") == [{"Key": "env", "Value": "dev"}]
    # delete-marker 복제: 삭제도 마커로 전파. 버전 지정 삭제(delete 복제) 는 대상의 그 버전을 지운다
    vid = b3.head_object(Bucket=src, Key="a.txt")["VersionId"]
    b3.delete_object(Bucket=src, Key="a.txt")
    wait_for(lambda: any(m["Key"] == "a.txt" for m in r3.list_object_versions(Bucket=dst).get("DeleteMarkers", [])), timeout=60, what="마커 복제")
    b3.delete_object(Bucket=src, Key="a.txt", VersionId=vid)
    wait_for(lambda: not [v for v in r3.list_object_versions(Bucket=dst).get("Versions", []) if v["Key"] == "a.txt"], timeout=60, what="버전 삭제 복제")
    # 대상 버킷은 읽기 전용이 아니다: 직접 쓰면 그냥 써진다 (복제 대상 전용으로 쓰려면 정책으로 막아야 한다)
    assert code(r3.put_object, Bucket=dst, Key="direct.txt", Body=b"x") == "OK" and status(r3, dst, "direct.txt") is None


def test_target_outage_pending_then_retry(b3, pair):
    src, dst, r3 = pair
    docker("kill", SITE2_CONTAINER)
    try:
        b3.put_object(Bucket=src, Key="offline.txt", Body=b"o")
        time.sleep(3)
        assert status(b3, src, "offline.txt") == "PENDING"                 # 원본 쓰기는 성공, 복제만 밀린다
        stats = mc("replicate", "status", f"local/{src}")["replicationstats"]
        assert "downtimeInfo" in stats
    finally:
        docker("start", SITE2_CONTAINER)
        wait_for(lambda: _ready(SITE2_PORT), timeout=60, what="site2 복귀")
    wait_for(lambda: status(b3, src, "offline.txt") == "COMPLETED", timeout=180, interval=3, what="복귀 뒤 재시도")
    assert code(r3.head_object, Bucket=dst, Key="offline.txt") == "OK"


def test_existing_objects_and_two_way_replication(b3, site2):
    r3 = boto_client(port=SITE2_PORT)
    src, dst = unique("repl2"), unique("repl2-dst")
    for client, name in ((b3, src), (r3, dst)):
        client.create_bucket(Bucket=name)
        client.put_bucket_versioning(Bucket=name, VersioningConfiguration={"Status": "Enabled"})
    try:
        b3.put_object(Bucket=src, Key="old.txt", Body=b"old")
        mc("replicate", "add", f"local/{src}", "--remote-bucket", f"http://{CRED}@minio-site2:9000/{dst}", "--replicate", "delete,delete-marker", "--priority", "1")
        time.sleep(5)
        assert status(b3, src, "old.txt") is None and code(r3.head_object, Bucket=dst, Key="old.txt") == "404"   # 규칙 이전 객체는 기본으로 안 간다
        rule_id = mc("replicate", "ls", f"local/{src}")["rule"]["ID"]
        mc("replicate", "update", f"local/{src}", "--id", rule_id, "--replicate", "delete,delete-marker,existing-objects")
        wait_for(lambda: code(r3.head_object, Bucket=dst, Key="old.txt") == "OK", timeout=120, interval=3, what="기존 객체 복제")   # 스캐너가 집어 간다
        # 반대 방향 규칙을 더하면 active-active. 복제된 객체(REPLICA) 는 다시 돌려보내지 않는다
        mc("replicate", "add", f"local/{dst}", "--remote-bucket", f"http://{CRED}@minio:9000/{src}", "--replicate", "delete,delete-marker", container=SITE2_CONTAINER)
        r3.put_object(Bucket=dst, Key="from-site2.txt", Body=b"s2")
        wait_for(lambda: code(b3.head_object, Bucket=src, Key="from-site2.txt") == "OK", timeout=60, what="역방향 복제")
        assert (status(r3, dst, "from-site2.txt"), status(b3, src, "from-site2.txt")) == ("COMPLETED", "REPLICA")
        time.sleep(3)
        assert len([v for v in b3.list_object_versions(Bucket=src)["Versions"] if v["Key"] == "old.txt"]) == 1          # 되돌이 없음
        assert len([v for v in r3.list_object_versions(Bucket=dst)["Versions"] if v["Key"] == "from-site2.txt"]) == 1
    finally:
        mc("replicate", "rm", f"local/{src}", "--all", "--force", check=False)
        mc("replicate", "rm", f"local/{dst}", "--all", "--force", container=SITE2_CONTAINER, check=False)
        purge_bucket(src)
        purge_bucket(dst, client=r3)
