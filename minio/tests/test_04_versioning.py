"""notes/04-versioning.md 의 증거: 버저닝 Enabled/Suspended, VersionId, delete marker, 특정 버전 GET/DELETE, null 버전, ExcludedPrefixes, xl.meta 의 Versions."""
import os

import pytest
from botocore.exceptions import ClientError

from conftest import DATA_DIR, boto_client, mc, put, xl_meta

MIB = 1024 * 1024


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("ver")


def versions(b3, bucket, key):
    r = b3.list_object_versions(Bucket=bucket, Prefix=key)
    return ([(v["VersionId"], v["IsLatest"]) for v in r.get("Versions", []) if v["Key"] == key],
            [(m["VersionId"], m["IsLatest"]) for m in r.get("DeleteMarkers", []) if m["Key"] == key])


def test_enable_versioning_keeps_null_version(b3, bucket):
    assert b3.get_bucket_versioning(Bucket=bucket).get("Status") is None            # 처음엔 꺼져 있고 Status 키 자체가 없다
    r = b3.put_object(Bucket=bucket, Key="pre.txt", Body=b"before")
    assert "VersionId" not in r
    b3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    assert b3.get_bucket_versioning(Bucket=bucket)["Status"] == "Enabled"
    # 켜기 전 객체는 VersionId "null" 로 남고, 새로 쓰면 uuid 버전이 그 위에 쌓인다
    assert versions(b3, bucket, "pre.txt") == ([("null", True)], [])
    r2 = b3.put_object(Bucket=bucket, Key="pre.txt", Body=b"after")
    assert versions(b3, bucket, "pre.txt") == ([(r2["VersionId"], True), ("null", False)], [])
    assert b3.get_object(Bucket=bucket, Key="pre.txt", VersionId="null")["Body"].read() == b"before"
    # 디스크: 버전이 늘어도 xl.meta 하나에 Versions 배열로 쌓인다 (작은 객체는 데이터까지 인라인)
    m = xl_meta(bucket, "pre.txt")
    assert [v["Header"]["VersionID"] for v in m["Versions"]] == [r2["VersionId"].replace("-", ""), "0" * 32]   # 최신이 앞, null = 0


def test_delete_creates_marker_and_versions_survive(b3, bucket):
    r1 = b3.put_object(Bucket=bucket, Key="k", Body=b"v1")
    r2 = b3.put_object(Bucket=bucket, Key="k", Body=b"v2")
    assert r1["VersionId"] != r2["VersionId"]
    d = b3.delete_object(Bucket=bucket, Key="k")
    # 버전 없는 DELETE 는 데이터를 지우지 않고 delete marker 를 최신 버전으로 올린다
    assert d["DeleteMarker"] is True and d["VersionId"] not in (r1["VersionId"], r2["VersionId"])
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=bucket, Key="k")
    assert e.value.response["Error"]["Code"] == "NoSuchKey" and e.value.response["ResponseMetadata"]["HTTPHeaders"]["x-amz-delete-marker"] == "true"
    assert "k" not in [o["Key"] for o in b3.list_objects_v2(Bucket=bucket).get("Contents", [])]     # 일반 목록에선 사라진다
    assert versions(b3, bucket, "k") == ([(r2["VersionId"], False), (r1["VersionId"], False)], [(d["VersionId"], True)])
    assert b3.get_object(Bucket=bucket, Key="k", VersionId=r1["VersionId"])["Body"].read() == b"v1"   # 옛 버전은 id 로 읽는다
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=bucket, Key="k", VersionId=d["VersionId"])                              # 마커 자체는 GET 불가
    assert e.value.response["Error"]["Code"] == "MethodNotAllowed"
    # "복구" = delete marker 를 버전 id 로 지우기
    b3.delete_object(Bucket=bucket, Key="k", VersionId=d["VersionId"])
    assert b3.get_object(Bucket=bucket, Key="k")["Body"].read() == b"v2"
    # 특정 버전 DELETE 는 영구 삭제. 최신(v2) 을 지우면 v1 이 최신이 된다
    r = b3.delete_object(Bucket=bucket, Key="k", VersionId=r2["VersionId"])
    assert "DeleteMarker" not in r
    assert b3.get_object(Bucket=bucket, Key="k")["Body"].read() == b"v1" and versions(b3, bucket, "k") == ([(r1["VersionId"], True)], [])
    # 마커 위에 또 DELETE: AWS 는 마커를 하나 더 쌓지만 MinIO 는 기존 마커를 그대로 돌려준다 (멱등, 마커 1개)
    d1 = b3.delete_object(Bucket=bucket, Key="k"); d2 = b3.delete_object(Bucket=bucket, Key="k")
    assert d1["VersionId"] == d2["VersionId"] and d2["DeleteMarker"] is True and len(versions(b3, bucket, "k")[1]) == 1


def test_large_versions_have_separate_data_dirs(s3, bucket):
    a = put(s3, bucket, "big.bin", os.urandom(300 * 1024))
    b = put(s3, bucket, "big.bin", os.urandom(300 * 1024))
    assert a.version_id and b.version_id and a.version_id != b.version_id
    # 인라인되지 않는 크기는 버전마다 자기 DDir(part.1) 을 갖는다. 둘 다 디스크 용량을 차지한다
    dirs = sorted(p.name for p in (DATA_DIR / bucket / "big.bin").iterdir() if p.is_dir())
    assert len(dirs) == 2
    ls = mc("ls", "--versions", f"local/{bucket}/big.bin")
    assert sorted(o["size"] for o in ls) == [300 * 1024, 300 * 1024] and {o["versionId"] for o in ls} == {a.version_id, b.version_id}
    s3.remove_object(bucket, "big.bin", version_id=a.version_id)                     # 버전 영구 삭제 → DDir 도 사라진다
    assert len([p for p in (DATA_DIR / bucket / "big.bin").iterdir() if p.is_dir()]) == 1


def test_copy_and_sdk_version_listing(s3, b3, bucket):
    r1 = b3.put_object(Bucket=bucket, Key="src", Body=b"one")
    b3.put_object(Bucket=bucket, Key="src", Body=b"two")
    # 특정 버전을 원본으로 복사해 옛 내용을 새 최신 버전으로 "되살리기"
    b3.copy_object(Bucket=bucket, Key="src", CopySource={"Bucket": bucket, "Key": "src", "VersionId": r1["VersionId"]})
    assert b3.get_object(Bucket=bucket, Key="src")["Body"].read() == b"one"
    assert len(versions(b3, bucket, "src")[0]) == 3
    # minio-py: include_version=True 면 버전/마커가 모두 나오고 is_latest/is_delete_marker 로 구분
    objs = list(s3.list_objects(bucket, prefix="src", include_version=True))
    assert [o.is_latest for o in objs] == ["true", "false", "false"] and all(o.version_id for o in objs)   # minio-py 는 문자열로 준다
    s3.remove_object(bucket, "src")
    objs = list(s3.list_objects(bucket, prefix="src", include_version=True))
    # 응답 XML 이 Version 들 다음에 DeleteMarker 를 두므로 마커는 목록 끝에 온다 (최신인데도 첫 번째가 아니다)
    assert [o.is_delete_marker for o in objs] == [False, False, False, True] and objs[-1].is_latest == "true"


def test_suspend_writes_null_version_only(b3, bucket):
    r_before = b3.put_object(Bucket=bucket, Key="s.txt", Body=b"enabled")
    b3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Suspended"})
    assert b3.get_bucket_versioning(Bucket=bucket)["Status"] == "Suspended"
    r = b3.put_object(Bucket=bucket, Key="s.txt", Body=b"suspended-1")
    assert "VersionId" not in r                                                      # Suspended: 새 쓰기는 null 버전
    b3.put_object(Bucket=bucket, Key="s.txt", Body=b"suspended-2")                 # null 버전은 하나뿐이라 덮어쓴다
    assert versions(b3, bucket, "s.txt") == ([("null", True), (r_before["VersionId"], False)], [])   # 기존 버전은 남는다
    assert b3.get_object(Bucket=bucket, Key="s.txt")["Body"].read() == b"suspended-2"
    # Suspended 에서 DELETE 는 null 버전을 지우고 null delete marker 를 놓는다. 응답엔 x-amz-delete-marker 헤더가 없다 (목록으로만 보인다)
    d = b3.delete_object(Bucket=bucket, Key="s.txt")
    assert "DeleteMarker" not in d and "VersionId" not in d
    assert versions(b3, bucket, "s.txt") == ([(r_before["VersionId"], False)], [("null", True)])
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=bucket, Key="s.txt")
    assert e.value.response["Error"]["Code"] == "NoSuchKey"
    b3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    # 완전히 끄는 API 는 없다 (Suspended 까지만). Object Lock 버킷은 Suspended 도 안 된다 (05장)


def test_excluded_prefixes_minio_extension(b3, bucket):
    """MinIO 확장: 특정 prefix(임시/로그) 는 버저닝에서 뺀다. Spark 의 _temporary 같은 경로에 버전이 쌓이지 않게."""
    mc("version", "enable", "--excluded-prefixes", "tmp/,logs/", "--exclude-folders", f"local/{bucket}")
    info = mc("version", "info", f"local/{bucket}")["versioning"]
    assert info["status"] == "Enabled" and info["ExcludedPrefixes"] == ["tmp/", "logs/"] and info["ExcludeFolders"] is True
    r = b3.put_object(Bucket=bucket, Key="tmp/x", Body=b"1"); b3.put_object(Bucket=bucket, Key="tmp/x", Body=b"2")
    assert "VersionId" not in r and versions(b3, bucket, "tmp/x") == ([("null", True)], [])      # 덮어쓰기, 버전 없음
    r2 = b3.put_object(Bucket=bucket, Key="data/x", Body=b"1")
    assert "VersionId" in r2                                                                   # 다른 prefix 는 버저닝
    # 제외 prefix 의 DELETE 는 마커 없이 진짜 지운다
    assert "DeleteMarker" not in b3.delete_object(Bucket=bucket, Key="tmp/x")
    assert versions(b3, bucket, "tmp/x") == ([], [])
    # boto3 의 표준 GetBucketVersioning 응답엔 확장 필드가 안 보인다 (mc/XML 로만)
    assert "ExcludedPrefixes" not in b3.get_bucket_versioning(Bucket=bucket)
    mc("version", "enable", f"local/{bucket}")                                                 # 제외 목록 해제
    assert "ExcludedPrefixes" not in mc("version", "info", f"local/{bucket}")["versioning"]


def test_unversioned_bucket_has_null_version_id_everywhere(make_bucket):
    b3 = boto_client()
    plain = make_bucket("plain")
    b3.put_object(Bucket=plain, Key="a", Body=b"1")
    assert versions(b3, plain, "a") == ([("null", True)], [])
    assert b3.get_object(Bucket=plain, Key="a", VersionId="null")["Body"].read() == b"1"
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=plain, Key="a", VersionId="00000000-0000-0000-0000-000000000001")
    assert e.value.response["Error"]["Code"] in ("NoSuchVersion", "InvalidArgument")
