"""notes/01-object-model.md 의 증거: 플랫 키 공간과 prefix/delimiter, 디렉터리 마커, 메타데이터/태그/ETag, xl.meta 와 인라인/part.1 레이아웃."""
import hashlib
import os

import minio
import pytest
from botocore.exceptions import ClientError
from minio.commonconfig import Tags

from conftest import DATA_DIR, get, keys, object_dir, put, xl_meta


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("model")


def test_keys_are_flat_and_folders_are_prefixes(s3, b3, bucket):
    for k in ["2026/01/a.csv", "2026/01/b.csv", "2026/02/c.csv", "readme.md"]:
        put(s3, bucket, k, k)
    # 키 공간은 평평하다. "2026/" 이라는 객체는 없고, delimiter 로 자를 때만 CommonPrefixes 로 "폴더처럼" 보인다
    assert keys(s3, bucket) == ["2026/01/a.csv", "2026/01/b.csv", "2026/02/c.csv", "readme.md"]   # 사전순(UTF-8 바이트)
    r = b3.list_objects_v2(Bucket=bucket, Delimiter="/")
    assert [c["Prefix"] for c in r["CommonPrefixes"]] == ["2026/"] and [o["Key"] for o in r["Contents"]] == ["readme.md"]
    r = b3.list_objects_v2(Bucket=bucket, Prefix="2026/", Delimiter="/")
    assert [c["Prefix"] for c in r["CommonPrefixes"]] == ["2026/01/", "2026/02/"] and "Contents" not in r
    # minio-py 는 recursive=False 가 delimiter="/" 이고 prefix 를 is_dir 객체로 섞어 준다. 순서는 응답 XML 대로 Contents 먼저, CommonPrefixes 뒤
    top = list(s3.list_objects(bucket, recursive=False))
    assert [(o.object_name, o.is_dir) for o in top] == [("readme.md", False), ("2026/", True)]
    # prefix 는 문자열 접두어일 뿐이라 "/" 경계를 모른다
    assert keys(s3, bucket, prefix="2026/0") == ["2026/01/a.csv", "2026/01/b.csv", "2026/02/c.csv"]
    # 디스크: 키의 "/" 가 그대로 디렉터리가 되고 객체는 <키>/xl.meta 디렉터리다
    assert (DATA_DIR / bucket / "2026" / "01" / "a.csv" / "xl.meta").is_file()
    with pytest.raises(minio.error.S3Error) as e:
        s3.stat_object(bucket, "2026/")                         # "폴더" 객체는 없다
    assert e.value.code == "NoSuchKey"


def test_object_named_like_a_prefix_shadows_its_children(s3, b3, bucket):
    """객체 "data" 와 "data/part-0" 은 둘 다 저장되고 GET 도 되지만, 목록에서는 "data" 가 자식들을 가린다 (MinIO 의 문서화된 제약)."""
    put(s3, bucket, "data/part-0", "child")
    assert keys(s3, bucket, prefix="data") == ["data/part-0"]
    put(s3, bucket, "data", "file")
    assert get(s3, bucket, "data") == b"file" and get(s3, bucket, "data/part-0") == b"child"
    # 디스크에선 data/xl.meta 와 data/part-0/xl.meta 가 한 디렉터리 트리에 공존한다
    assert (DATA_DIR / bucket / "data" / "xl.meta").is_file() and (DATA_DIR / bucket / "data" / "part-0" / "xl.meta").is_file()
    # 하지만 목록은 data/ 디렉터리에 xl.meta 가 있으면 객체(잎) 로 보고 내려가지 않는다 → 자식이 사라진다 (prefix 를 data/ 로 줘도)
    assert keys(s3, bucket, prefix="data") == ["data"]
    assert keys(s3, bucket, prefix="data/") == []
    assert [o["Key"] for o in b3.list_objects_v2(Bucket=bucket, Prefix="data")["Contents"]] == ["data"]
    # 부모 객체를 지우면 자식이 다시 보인다. 정리 코드가 "목록이 빌 때까지" 반복해야 하는 이유 (conftest.purge_bucket)
    s3.remove_object(bucket, "data")
    assert keys(s3, bucket, prefix="data") == ["data/part-0"]
    s3.remove_object(bucket, "data/part-0")


def test_directory_marker_object(s3, b3, bucket):
    """키가 "/" 로 끝나는 0 바이트 객체 = 디렉터리 마커. 콘솔의 '폴더 만들기' 가 이것이다."""
    put(s3, bucket, "empty-dir/", b"")
    st = s3.stat_object(bucket, "empty-dir/")
    assert st.size == 0
    assert keys(s3, bucket, prefix="empty-dir") == ["empty-dir/"]
    r = b3.list_objects_v2(Bucket=bucket, Delimiter="/", Prefix="empty-")
    assert [c["Prefix"] for c in r["CommonPrefixes"]] == ["empty-dir/"] and "Contents" not in r   # 마커 자체는 prefix 로 접힌다
    # 디스크: "empty-dir/" 디렉터리 안에 xl.meta 를 두면 위 테스트처럼 자식을 가리므로, 형제 디렉터리 "empty-dir__XLDIR__/xl.meta" 에 둔다
    assert (DATA_DIR / bucket / "empty-dir__XLDIR__" / "xl.meta").is_file()
    put(s3, bucket, "empty-dir/child.txt", b"c")
    assert keys(s3, bucket, prefix="empty-dir") == ["empty-dir/", "empty-dir/child.txt"]      # 마커와 자식이 함께 보인다
    # "/" 로 끝나는 키에 내용이 있어도 거부하지 않는다 (AWS 와 같다). 역시 __XLDIR__ 형제 디렉터리에 저장된다
    put(s3, bucket, "not-empty-dir/", b"x")
    assert get(s3, bucket, "not-empty-dir/") == b"x" and (DATA_DIR / bucket / "not-empty-dir__XLDIR__" / "xl.meta").is_file()


def test_etag_is_md5_for_single_put_and_overwrite_is_atomic(s3, bucket):
    body = os.urandom(1000)
    r = put(s3, bucket, "etag.bin", body)
    assert r.etag == hashlib.md5(body).hexdigest()
    assert s3.stat_object(bucket, "etag.bin").etag == r.etag
    meta1 = xl_meta(bucket, "etag.bin")
    assert meta1["Versions"][0]["Metadata"]["V2Obj"]["MetaUsr"]["etag"] == r.etag
    # 덮어쓰기: 버저닝이 없으면 Versions 는 하나뿐이고 내용/ETag/ModTime 이 바뀐다. 읽는 쪽은 옛 것 아니면 새 것(중간 상태 없음)
    body2 = os.urandom(1000)
    r2 = put(s3, bucket, "etag.bin", body2)
    assert r2.etag != r.etag and get(s3, bucket, "etag.bin") == body2
    meta2 = xl_meta(bucket, "etag.bin")
    assert len(meta2["Versions"]) == 1 and meta2["Versions"][0]["Header"]["ModTime"] > meta1["Versions"][0]["Header"]["ModTime"]


def test_small_objects_are_inlined_and_large_get_part_files(s3, bucket):
    put(s3, bucket, "small.bin", os.urandom(100 * 1024))        # 100 KiB
    put(s3, bucket, "large.bin", os.urandom(200 * 1024))        # 200 KiB
    small = xl_meta(bucket, "small.bin")["Versions"][0]["Metadata"]["V2Obj"]
    large = xl_meta(bucket, "large.bin")["Versions"][0]["Metadata"]["V2Obj"]
    # 128 KiB 미만은 데이터가 xl.meta 안에 인라인된다 (파일 하나). 그보다 크면 <DDir uuid>/part.1 파일에 둔다
    assert small["MetaSys"]["x-minio-internal-inline-data"] == "dHJ1ZQ=="      # base64("true")
    assert sorted(p.name for p in object_dir(bucket, "small.bin").iterdir()) == ["xl.meta"]
    assert "x-minio-internal-inline-data" not in large.get("MetaSys", {})
    entries = sorted(p.name for p in object_dir(bucket, "large.bin").iterdir())
    assert len(entries) == 2 and "xl.meta" in entries
    ddir = [e for e in entries if e != "xl.meta"][0]
    assert (object_dir(bucket, "large.bin") / ddir / "part.1").stat().st_size >= 200 * 1024    # 단일 드라이브: 데이터 + bitrot 체크섬
    assert large["PartNums"] == [1] and large["PartSizes"] == [200 * 1024]
    # xl.meta 가 기록하는 erasure 파라미터: 단일 드라이브라 데이터 1, 패리티 0, 블록 1MiB
    assert (large["EcM"], large["EcN"], large["EcBSize"]) == (1, 0, 1048576)


def test_metadata_content_type_and_tags(s3, b3, bucket):
    put(s3, bucket, "meta.txt", "x", content_type="text/plain; charset=utf-8", metadata={"Owner": "learn", "x-amz-meta-source": "test"})
    st = s3.stat_object(bucket, "meta.txt")
    assert st.content_type == "text/plain; charset=utf-8"
    # 사용자 메타데이터는 x-amz-meta-* 헤더. 키는 대소문자를 잃고 소문자로 돌아온다. 접두어를 붙여 줘도 중복되지 않는다
    assert st.metadata["x-amz-meta-owner"] == "learn" and st.metadata["x-amz-meta-source"] == "test"
    assert b3.head_object(Bucket=bucket, Key="meta.txt")["Metadata"] == {"owner": "learn", "source": "test"}
    # 기본 Content-Type: minio-py 는 application/octet-stream, boto3 는 binary/octet-stream (둘 다 클라이언트가 정한다)
    put(s3, bucket, "default-sdk.bin", b"x")
    b3.put_object(Bucket=bucket, Key="default-boto.bin", Body=b"x")
    assert s3.stat_object(bucket, "default-sdk.bin").content_type == "application/octet-stream"
    assert s3.stat_object(bucket, "default-boto.bin").content_type == "binary/octet-stream"
    # 메타데이터는 객체와 함께 불변이다: 바꾸려면 자기 자신으로 복사(REPLACE, 03장) 해야 한다. 태그는 별도 API 로 바꿀 수 있다
    tags = Tags.new_object_tags(); tags["team"] = "data"; tags["tier"] = "bronze"
    s3.set_object_tags(bucket, "meta.txt", tags)
    assert dict(s3.get_object_tags(bucket, "meta.txt")) == {"team": "data", "tier": "bronze"}
    assert xl_meta(bucket, "meta.txt")["Versions"][0]["Metadata"]["V2Obj"]["MetaUsr"]["X-Amz-Tagging"] in ("team=data&tier=bronze", "tier=bronze&team=data")
    # 태그는 최대 10개
    with pytest.raises(ClientError) as e:
        b3.put_object_tagging(Bucket=bucket, Key="meta.txt", Tagging={"TagSet": [{"Key": f"k{i}", "Value": "v"} for i in range(11)]})
    assert e.value.response["Error"]["Code"] == "BadRequest"
    # 사용자 메타데이터 합계는 2 KiB 까지
    with pytest.raises(minio.error.S3Error) as e2:
        put(s3, bucket, "too-much-meta", b"x", metadata={"big": "a" * 2100})
    assert e2.value.code == "MetadataTooLarge"


def test_key_names_and_bucket_names(s3, b3, bucket):
    # 키는 UTF-8 문자열이면 된다(공백, 한글, 특수문자). 디스크 경로도 그 문자열 그대로
    k = "한글 폴더/파일 이름 (1)+@.txt"
    put(s3, bucket, k, "u")
    assert get(s3, bucket, k) == b"u" and (DATA_DIR / bucket / "한글 폴더" / "파일 이름 (1)+@.txt" / "xl.meta").is_file()
    # 키 최대 1024 바이트
    with pytest.raises(minio.error.S3Error) as e:
        put(s3, bucket, "k" * 1025, b"x")
    assert e.value.code == "KeyTooLongError"
    # 버킷 이름: 3~63자, 소문자/숫자/하이픈/점, IP 형식 금지. 서버도 검사한다 (SDK 가 먼저 거르는 경우도 있다)
    for bad in ["ab", "192.168.0.1", "a" * 64]:
        with pytest.raises(ClientError) as e2:
            b3.create_bucket(Bucket=bad)
        assert e2.value.response["Error"]["Code"] == "InvalidBucketName", bad
    with pytest.raises(minio.error.S3Error) as e3:
        s3.stat_object(bucket, "no-such-key")
    assert e3.value.code == "NoSuchKey"
    # HEAD 는 본문이 없어 boto3 는 코드 대신 상태 코드 "404" 를 준다
    with pytest.raises(ClientError) as e4:
        b3.head_object(Bucket=bucket, Key="no-such-key")
    assert e4.value.response["Error"]["Code"] == "404"
