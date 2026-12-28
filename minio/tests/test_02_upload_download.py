"""notes/02-upload-download.md 의 증거: 단일 PUT vs multipart(ETag -N, 5MiB, abort), SDK 스트리밍, 범위 GET, 조건부 GET/PUT, 체크섬, presigned URL/POST."""
import hashlib
import io
import os
import time
from datetime import timedelta

import minio
import pytest
import requests
from botocore.exceptions import ClientError
from minio.datatypes import PostPolicy

from conftest import DATA_DIR, boto_client, get, put, xl_meta

MIB = 1024 * 1024


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("io")


def md5(b):
    return hashlib.md5(b).hexdigest()


def test_multipart_etag_and_minimum_part_size(b3, bucket):
    body = os.urandom(11 * MIB)
    parts = [body[0:5 * MIB], body[5 * MIB:10 * MIB], body[10 * MIB:]]      # 5, 5, 1 MiB (마지막만 5MiB 미만 허용)
    up = b3.create_multipart_upload(Bucket=bucket, Key="mp.bin")["UploadId"]
    # 진행 중 업로드는 ListMultipartUploads 에 보이고, 파트는 .minio.sys/multipart 아래에 쌓인다. 객체는 아직 없다
    assert up in {u["UploadId"] for u in b3.list_multipart_uploads(Bucket=bucket)["Uploads"]}
    etags = []
    for i, p in enumerate(parts, start=1):
        r = b3.upload_part(Bucket=bucket, Key="mp.bin", UploadId=up, PartNumber=i, Body=p)
        etags.append(r["ETag"].strip('"'))
        assert etags[-1] == md5(p)                                        # 파트 ETag 는 파트의 MD5
    assert [p["PartNumber"] for p in b3.list_parts(Bucket=bucket, Key="mp.bin", UploadId=up)["Parts"]] == [1, 2, 3]
    with pytest.raises(ClientError) as e:
        b3.head_object(Bucket=bucket, Key="mp.bin")
    assert e.value.response["Error"]["Code"] == "404"
    r = b3.complete_multipart_upload(Bucket=bucket, Key="mp.bin", UploadId=up,
                                     MultipartUpload={"Parts": [{"PartNumber": i + 1, "ETag": t} for i, t in enumerate(etags)]})
    # 완성된 객체의 ETag = md5(각 파트 MD5 의 바이트 연결) + "-<파트 수>". 본문 MD5 가 아니다
    expected = md5(b"".join(bytes.fromhex(t) for t in etags)) + "-3"
    assert r["ETag"].strip('"') == expected and expected != md5(body)
    assert b3.head_object(Bucket=bucket, Key="mp.bin")["ContentLength"] == 11 * MIB
    assert b3.get_object(Bucket=bucket, Key="mp.bin")["Body"].read() == body
    # 디스크: 파트별 데이터 파일 part.1~3. xl.meta 는 파트 크기/번호와 합성 ETag 만 남기고 파트별 ETag 는 버린다(PartETags null)
    meta = xl_meta(bucket, "mp.bin")["Versions"][0]["Metadata"]["V2Obj"]
    assert meta["PartNums"] == [1, 2, 3] and meta["PartSizes"] == [5 * MIB, 5 * MIB, MIB] and meta["PartETags"] is None
    assert meta["MetaUsr"]["etag"] == expected
    ddir = [p for p in (DATA_DIR / bucket / "mp.bin").iterdir() if p.is_dir()][0]
    assert sorted(p.name for p in ddir.iterdir()) == ["part.1", "part.2", "part.3"]

    # 마지막이 아닌 파트가 5 MiB 미만이면 complete 에서 EntityTooSmall
    up2 = b3.create_multipart_upload(Bucket=bucket, Key="small-parts.bin")["UploadId"]
    t1 = b3.upload_part(Bucket=bucket, Key="small-parts.bin", UploadId=up2, PartNumber=1, Body=b"a" * MIB)["ETag"]
    t2 = b3.upload_part(Bucket=bucket, Key="small-parts.bin", UploadId=up2, PartNumber=2, Body=b"b" * MIB)["ETag"]
    with pytest.raises(ClientError) as e:
        b3.complete_multipart_upload(Bucket=bucket, Key="small-parts.bin", UploadId=up2,
                                     MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": t1}, {"PartNumber": 2, "ETag": t2}]})
    assert e.value.response["Error"]["Code"] == "EntityTooSmall"
    # abort 하면 업로드 목록에서 사라진다. abort 하지 않은 업로드는 stale_uploads_expiry(24h) 뒤에야 정리된다
    b3.abort_multipart_upload(Bucket=bucket, Key="small-parts.bin", UploadId=up2)
    assert up2 not in {u["UploadId"] for u in b3.list_multipart_uploads(Bucket=bucket).get("Uploads", [])}
    with pytest.raises(ClientError) as e:
        b3.list_parts(Bucket=bucket, Key="small-parts.bin", UploadId=up2)
    assert e.value.response["Error"]["Code"] == "NoSuchUpload"


def test_sdk_streams_unknown_length_as_multipart(s3, bucket):
    body = os.urandom(6 * MIB)
    # 길이 -1 + part_size: 스트림을 part_size 씩 잘라 multipart 로 보낸다 (5 MiB 가 하한)
    r = s3.put_object(bucket, "stream.bin", io.BytesIO(body), length=-1, part_size=5 * MIB)
    assert r.etag.endswith("-2")                                         # 5 MiB + 1 MiB
    # 길이를 알아도 5 MiB(최소 파트 크기) 를 넘으면 minio-py 는 multipart 로 보낸다 (boto3 put_object 는 크기와 무관하게 단일 PUT)
    r2 = put(s3, bucket, "sdk-6mib.bin", body)
    assert r2.etag.endswith("-2")
    assert put(s3, bucket, "sdk-5mib.bin", body[:5 * MIB]).etag == md5(body[:5 * MIB])        # 5 MiB 이하만 단일 PUT
    r3 = boto_client().put_object(Bucket=bucket, Key="boto-6mib.bin", Body=body)
    assert r3["ETag"].strip('"') == md5(body)
    with pytest.raises(ValueError):
        s3.put_object(bucket, "x", io.BytesIO(b"x"), length=-1, part_size=1 * MIB)   # SDK 가 5 MiB 미만을 거른다
    assert get(s3, bucket, "stream.bin") == body


def test_range_get(s3, b3, bucket):
    body = bytes(range(256)) * 4                                        # 1024 바이트
    put(s3, bucket, "range.bin", body)
    r = b3.get_object(Bucket=bucket, Key="range.bin", Range="bytes=10-19")
    assert r["ResponseMetadata"]["HTTPStatusCode"] == 206 and r["ContentRange"] == "bytes 10-19/1024" and r["Body"].read() == body[10:20]
    assert b3.get_object(Bucket=bucket, Key="range.bin", Range="bytes=-16")["Body"].read() == body[-16:]        # 마지막 16 바이트
    assert b3.get_object(Bucket=bucket, Key="range.bin", Range="bytes=1000-")["Body"].read() == body[1000:]     # 끝까지
    assert get(s3, bucket, "range.bin", offset=100, length=4) == body[100:104]                                   # minio-py 는 offset/length
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=bucket, Key="range.bin", Range="bytes=2000-3000")                                   # 시작이 크기를 넘으면 416
    assert e.value.response["Error"]["Code"] == "InvalidRange" and e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 416
    # 끝만 넘으면 잘라서 준다
    assert b3.get_object(Bucket=bucket, Key="range.bin", Range="bytes=1020-3000")["Body"].read() == body[1020:]


def test_conditional_get(b3, bucket):
    r = b3.put_object(Bucket=bucket, Key="cond.txt", Body=b"v1")
    etag = r["ETag"]
    assert b3.get_object(Bucket=bucket, Key="cond.txt", IfMatch=etag)["Body"].read() == b"v1"
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=bucket, Key="cond.txt", IfNoneMatch=etag)           # 캐시 검증: 같으면 304
    assert e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304 and e.value.response["Error"]["Code"] == "304"
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=bucket, Key="cond.txt", IfMatch='"deadbeef"')      # 다르면 412
    assert e.value.response["Error"]["Code"] == "PreconditionFailed"
    mtime = b3.head_object(Bucket=bucket, Key="cond.txt")["LastModified"]
    with pytest.raises(ClientError) as e:
        b3.get_object(Bucket=bucket, Key="cond.txt", IfModifiedSince=mtime)    # 그 시각 이후 변경 없음 → 304
    assert e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304


def test_conditional_put_prevents_overwrite(b3, bucket):
    """If-None-Match: * 로 "없을 때만 생성", If-Match 로 "내가 읽은 그 버전일 때만 덮어쓰기" (Iceberg/Delta 커밋이 쓰는 원자적 생성)."""
    r1 = b3.put_object(Bucket=bucket, Key="lock.json", Body=b"first", IfNoneMatch="*")
    with pytest.raises(ClientError) as e:
        b3.put_object(Bucket=bucket, Key="lock.json", Body=b"second", IfNoneMatch="*")
    assert e.value.response["Error"]["Code"] == "PreconditionFailed" and e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert b3.get_object(Bucket=bucket, Key="lock.json")["Body"].read() == b"first"
    # If-Match: ETag 가 맞을 때만 (compare-and-swap)
    r2 = b3.put_object(Bucket=bucket, Key="lock.json", Body=b"second", IfMatch=r1["ETag"])
    with pytest.raises(ClientError) as e:
        b3.put_object(Bucket=bucket, Key="lock.json", Body=b"third", IfMatch=r1["ETag"])   # 이미 바뀜
    assert e.value.response["Error"]["Code"] == "PreconditionFailed"
    assert b3.head_object(Bucket=bucket, Key="lock.json")["ETag"] == r2["ETag"]
    # 없는 키에 If-Match 를 주면 412 가 아니라 404 NoSuchKey (AWS 도 404)
    with pytest.raises(ClientError) as e:
        b3.put_object(Bucket=bucket, Key="nope.json", Body=b"x", IfMatch='"abc"')
    assert e.value.response["Error"]["Code"] == "NoSuchKey"


def test_checksums(b3, bucket):
    body = b"checksum me " * 1000
    # boto3 1.36+ 는 기본으로 체크섬을 붙여 보낸다 (CRC32 또는 CRC64NVME). 서버가 저장하고 HEAD(ChecksumMode=ENABLED) 로 돌려준다
    r = b3.put_object(Bucket=bucket, Key="ck.bin", Body=body, ChecksumAlgorithm="SHA256")
    expected = hashlib.sha256(body).digest()
    import base64
    assert r["ChecksumSHA256"] == base64.b64encode(expected).decode()
    h = b3.head_object(Bucket=bucket, Key="ck.bin", ChecksumMode="ENABLED")
    assert h["ChecksumSHA256"] == r["ChecksumSHA256"] and h.get("ChecksumType") == "FULL_OBJECT"
    # 잘못된 체크섬을 보내면 거부 (전송 중 손상 감지)
    with pytest.raises(ClientError) as e:
        b3.put_object(Bucket=bucket, Key="bad.bin", Body=body, ChecksumSHA256=base64.b64encode(b"\0" * 32).decode())
    assert e.value.response["Error"]["Code"] in ("XAmzContentChecksumMismatch", "BadDigest")
    # 체크섬을 지정하지 않아도 기본(CRC64NVME 또는 CRC32) 이 붙는다
    r2 = b3.put_object(Bucket=bucket, Key="ck-default.bin", Body=body)
    assert "ChecksumCRC64NVME" in r2 or "ChecksumCRC32" in r2


def test_presigned_urls(s3, b3, bucket):
    put(s3, bucket, "pre.txt", "presigned")
    url = s3.presigned_get_object(bucket, "pre.txt", expires=timedelta(seconds=60))
    assert "X-Amz-Signature=" in url and "X-Amz-Expires=60" in url
    r = requests.get(url, timeout=10)                                     # 자격 증명 없이 서명 URL 만으로 읽는다
    assert r.status_code == 200 and r.text == "presigned"
    # 서명에 포함된 것(메서드/경로/만료) 을 바꾸면 거부
    assert requests.put(url, data=b"x", timeout=10).status_code == 403
    assert requests.get(url.replace("pre.txt", "other.txt"), timeout=10).status_code == 403
    assert requests.get(url.replace("X-Amz-Expires=60", "X-Amz-Expires=600"), timeout=10).status_code == 403
    # 만료: 1초짜리를 만들고 기다리면 AccessDenied "Request has expired"
    short = s3.presigned_get_object(bucket, "pre.txt", expires=timedelta(seconds=1))
    time.sleep(2.5)
    r = requests.get(short, timeout=10)
    assert r.status_code == 403 and "Request has expired" in r.text
    # presigned PUT: 업로더에게 자격 증명 없이 쓰기 권한을 한 키에만 준다
    up = b3.generate_presigned_url("put_object", Params={"Bucket": bucket, "Key": "uploaded.txt", "ContentType": "text/plain"}, ExpiresIn=60)
    assert requests.put(up, data=b"from browser", headers={"Content-Type": "text/plain"}, timeout=10).status_code == 200
    assert requests.put(up, data=b"x", headers={"Content-Type": "image/png"}, timeout=10).status_code == 403   # 서명된 헤더가 다르면 거부
    assert get(s3, bucket, "uploaded.txt") == b"from browser"
    # 응답 헤더 덮어쓰기 (다운로드 파일명 등)
    url2 = s3.presigned_get_object(bucket, "pre.txt", response_headers={"response-content-disposition": "attachment; filename=hello.txt"})
    assert requests.get(url2, timeout=10).headers["Content-Disposition"] == "attachment; filename=hello.txt"


def test_post_policy_upload(s3, bucket):
    """브라우저 폼 업로드: 정책(만료/키 접두어/크기 한도) 에 서명해 주면 클라이언트가 multipart/form-data 로 올린다."""
    from datetime import datetime, timezone
    policy = PostPolicy(bucket, datetime.now(timezone.utc) + timedelta(minutes=5))
    policy.add_starts_with_condition("key", "uploads/")
    policy.add_content_length_range_condition(1, 1024)
    form = s3.presigned_post_policy(policy)
    url = f"http://{s3._base_url.host}/{bucket}"
    r = requests.post(url, data={**form, "key": "uploads/form.txt"}, files={"file": ("form.txt", b"posted")}, timeout=10)
    assert r.status_code == 204, r.text
    assert get(s3, bucket, "uploads/form.txt") == b"posted"
    # 정책 위반(접두어 다름 / 크기 초과) 은 403
    r = requests.post(url, data={**form, "key": "elsewhere/form.txt"}, files={"file": ("f", b"x")}, timeout=10)
    assert r.status_code == 403 and "AccessDenied" in r.text
    r = requests.post(url, data={**form, "key": "uploads/big.txt"}, files={"file": ("f", b"x" * 2000)}, timeout=10)
    assert r.status_code in (400, 403), r.text
