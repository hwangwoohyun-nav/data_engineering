"""notes/03-copy-delete-mc.md 의 증거: CopyObject 와 MetadataDirective, 자기 복사, compose, DeleteObjects 의미론, 목록 페이지네이션, mc cp/mirror/find/du/rm."""
import hashlib
import os

import minio
import pytest
from botocore.exceptions import ClientError
from minio.commonconfig import REPLACE, ComposeSource, CopySource, Tags

from conftest import CONTAINER, docker, get, keys, mc, put

MIB = 1024 * 1024


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("cp")


def test_copy_object_and_metadata_directive(s3, b3, bucket):
    put(s3, bucket, "src.txt", "hello", content_type="text/plain", metadata={"a": "1"})
    tags = Tags.new_object_tags(); tags["t"] = "1"
    s3.set_object_tags(bucket, "src.txt", tags)
    # 기본(COPY): 메타데이터/Content-Type/태그가 그대로 따라온다. 서버 안에서 복사하므로 클라이언트로 데이터가 오가지 않는다
    r = s3.copy_object(bucket, "copy.txt", CopySource(bucket, "src.txt"))
    st = s3.stat_object(bucket, "copy.txt")
    assert r.etag == st.etag == hashlib.md5(b"hello").hexdigest()
    assert st.content_type == "text/plain" and st.metadata["x-amz-meta-a"] == "1" and dict(s3.get_object_tags(bucket, "copy.txt")) == {"t": "1"}
    # REPLACE: 준 메타데이터로 통째로 바뀐다. Content-Type 도 다시 줘야 한다 (minio-py 는 안 주면 서버 기본 binary/octet-stream)
    s3.copy_object(bucket, "replaced.txt", CopySource(bucket, "src.txt"), metadata={"b": "2"}, metadata_directive=REPLACE)
    st = s3.stat_object(bucket, "replaced.txt")
    assert "x-amz-meta-a" not in st.metadata and st.metadata["x-amz-meta-b"] == "2" and st.content_type == "binary/octet-stream"
    # 자기 자신으로 복사: 바꾸는 게 없으면 InvalidRequest, REPLACE 로 메타데이터/Content-Type 을 바꾸는 것이 "메타데이터 수정" 의 유일한 방법
    with pytest.raises(minio.error.S3Error) as e:
        s3.copy_object(bucket, "src.txt", CopySource(bucket, "src.txt"))
    assert e.value.code == "InvalidRequest"
    before = b3.head_object(Bucket=bucket, Key="src.txt")
    b3.copy_object(Bucket=bucket, Key="src.txt", CopySource={"Bucket": bucket, "Key": "src.txt"}, MetadataDirective="REPLACE",
                   Metadata={"z": "9"}, ContentType="text/csv")
    after = b3.head_object(Bucket=bucket, Key="src.txt")
    assert after["Metadata"] == {"z": "9"} and after["ContentType"] == "text/csv" and after["ETag"] == before["ETag"]   # 데이터는 그대로
    # 조건부 복사: 원본 ETag 가 다르면 412
    with pytest.raises(ClientError) as e2:
        b3.copy_object(Bucket=bucket, Key="x", CopySource={"Bucket": bucket, "Key": "src.txt"}, CopySourceIfMatch='"nope"')
    assert e2.value.response["Error"]["Code"] == "PreconditionFailed"


def test_copy_of_multipart_object_becomes_single_part(s3, b3, bucket):
    body = os.urandom(6 * MIB)
    assert put(s3, bucket, "big.bin", body).etag.endswith("-2")               # minio-py 는 6 MiB 를 multipart 로 올린다 (02장)
    r = b3.copy_object(Bucket=bucket, Key="big-copy.bin", CopySource={"Bucket": bucket, "Key": "big.bin"})
    # 서버 측 복사는 데이터를 다시 쓰면서 단일 객체로 만든다 → ETag 가 본문 MD5 로 바뀐다 (같은 바이트인데 ETag 가 다르다)
    assert r["CopyObjectResult"]["ETag"].strip('"') == hashlib.md5(body).hexdigest()
    assert get(s3, bucket, "big-copy.bin") == body
    # 5 GiB 를 넘는 복사는 UploadPartCopy 로 조각내야 한다. minio-py compose_object 가 그 경로(원본은 마지막 빼고 5 MiB 이상)
    r2 = s3.compose_object(bucket, "composed.bin", [ComposeSource(bucket, "big.bin"), ComposeSource(bucket, "big-copy.bin"), ComposeSource(bucket, "src.txt")])
    assert r2.etag.endswith("-3") and get(s3, bucket, "composed.bin") == body + body + b"hello"
    with pytest.raises(ValueError) as e:
        s3.compose_object(bucket, "bad.bin", [ComposeSource(bucket, "src.txt"), ComposeSource(bucket, "big.bin")])
    assert "must be greater than 5242880" in str(e.value)


def test_delete_semantics(s3, b3, bucket):
    for i in range(3):
        put(s3, bucket, f"del/{i}", b"x")
    # 없는 키 삭제도 성공(204). 멱등이라 재시도해도 안전하다
    assert b3.delete_object(Bucket=bucket, Key="del/none")["ResponseMetadata"]["HTTPStatusCode"] == 204
    # 일괄 삭제는 한 요청에 1000개까지. 없는 키도 Deleted 로 보고된다 (Errors 는 권한 등 실패만)
    r = b3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": "del/0"}, {"Key": "del/none"}]})
    assert sorted(d["Key"] for d in r["Deleted"]) == ["del/0", "del/none"] and "Errors" not in r
    r = b3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": "del/1"}], "Quiet": True})
    assert "Deleted" not in r                                                  # Quiet: 실패만 돌려준다
    with pytest.raises(ClientError) as e:
        b3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": f"k{i}"} for i in range(1001)]})
    assert e.value.response["Error"]["Code"] == "MalformedXML"
    # minio-py remove_objects 는 1000개씩 끊어 보내고 오류만 돌려주는 지연 이터레이터다 (소비해야 실행된다)
    from minio.deleteobjects import DeleteObject
    errors = list(s3.remove_objects(bucket, [DeleteObject("del/2"), DeleteObject("del/none")]))
    assert errors == [] and keys(s3, bucket, prefix="del/") == []
    # 버킷 삭제는 비어 있어야 한다
    with pytest.raises(minio.error.S3Error) as e2:
        s3.remove_bucket(bucket)
    assert e2.value.code == "BucketNotEmpty"


def test_list_pagination(s3, b3, bucket):
    for i in range(5):
        put(s3, bucket, f"p/{i:02d}", b"x")
    r = b3.list_objects_v2(Bucket=bucket, Prefix="p/", MaxKeys=2)
    assert [o["Key"] for o in r["Contents"]] == ["p/00", "p/01"] and r["IsTruncated"] and r["KeyCount"] == 2
    r2 = b3.list_objects_v2(Bucket=bucket, Prefix="p/", MaxKeys=2, ContinuationToken=r["NextContinuationToken"])
    assert [o["Key"] for o in r2["Contents"]] == ["p/02", "p/03"]
    # StartAfter 는 그 키 "뒤" 부터 (사전순 커서). 이어 읽기나 분산 스캔에 쓴다
    assert [o["Key"] for o in b3.list_objects_v2(Bucket=bucket, Prefix="p/", StartAfter="p/02")["Contents"]] == ["p/03", "p/04"]
    # paginator 가 토큰을 따라가 준다. 기본 페이지(MaxKeys) 는 1000
    total = sum(len(p.get("Contents", [])) for p in b3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="p/", PaginationConfig={"PageSize": 2}))
    assert total == 5
    assert keys(s3, bucket, prefix="p/", start_after="p/03") == ["p/04"]


def test_mc_cp_mirror_find_du_rm(s3, bucket):
    """mc 는 로컬 디렉터리처럼 다룬다: cp/mirror(재귀, 멱등)/ls/find/du/stat/rm. 컨테이너 안 mc 라 소스 파일도 컨테이너 안에 만든다."""
    docker("exec", CONTAINER, "sh", "-c", "rm -rf /tmp/src && mkdir -p /tmp/src/sub && printf a > /tmp/src/a.txt && printf bb > /tmp/src/sub/b.csv")
    out = mc("mirror", "/tmp/src", f"local/{bucket}/mirror")
    # 파일마다 한 줄(복사 순서는 병렬이라 고정이 아님) + 마지막 요약 한 줄(total 바이트)
    assert sorted(o["source"] for o in out if "source" in o) == ["/tmp/src/a.txt", "/tmp/src/sub/b.csv"] and out[-1]["transferred"] == 3
    assert keys(s3, bucket, prefix="mirror/") == ["mirror/a.txt", "mirror/sub/b.csv"]
    # 다시 돌리면 바뀐 것이 없어 아무것도 복사하지 않는다 (크기/시각 비교)
    out = mc("mirror", "/tmp/src", f"local/{bucket}/mirror")
    assert out == {"status": "success", "total": 0, "transferred": 0, "duration": 0, "speed": 0}
    # --remove: 소스에서 사라진 것을 대상에서도 지운다
    docker("exec", CONTAINER, "rm", "/tmp/src/a.txt")
    mc("mirror", "--remove", "/tmp/src", f"local/{bucket}/mirror")
    assert keys(s3, bucket, prefix="mirror/") == ["mirror/sub/b.csv"]
    # cp 는 서버 안 복사(같은 alias) 라 데이터가 mc 를 거치지 않는다. stat 은 메타데이터/체크섬까지
    mc("cp", f"local/{bucket}/mirror/sub/b.csv", f"local/{bucket}/mirror/b2.csv")
    st = mc("stat", f"local/{bucket}/mirror/b2.csv")
    assert st["size"] == 2 and st["metadata"]["Content-Type"] == "text/csv"     # mc 는 확장자로 Content-Type 을 정한다
    # find/du/ls --recursive
    found = mc("find", f"local/{bucket}/mirror", "--name", "*.csv")
    assert sorted(f["key"] for f in (found if isinstance(found, list) else [found])) == [f"local/{bucket}/mirror/b2.csv", f"local/{bucket}/mirror/sub/b.csv"]
    du = mc("du", f"local/{bucket}/mirror")
    assert (du["objects"], du["size"]) == (2, 4)
    ls = mc("ls", "--recursive", f"local/{bucket}/mirror")
    assert sorted(o["key"] for o in ls) == ["b2.csv", "sub/b.csv"]
    # rm --recursive --force: prefix 아래 전부. 확인 프롬프트 없이
    mc("rm", "--recursive", "--force", f"local/{bucket}/mirror/")
    assert keys(s3, bucket, prefix="mirror/") == []
    docker("exec", CONTAINER, "rm", "-rf", "/tmp/src")
