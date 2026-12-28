"""notes/00-setup.md 의 증거: 소스 빌드 버전, 단일 노드(xl-single) 백엔드, 헬스 엔드포인트, 루트 계정/서명 오류, SDK/boto3/mc 연결."""
import json

import boto3
import minio
import pytest
import requests
from botocore.exceptions import ClientError

from conftest import (CONSOLE_PORT, DATA_DIR, MC_RELEASE, MINIO_RELEASE, ROOT_PASSWORD, ROOT_USER, admin, boto_client, config_get,
                      endpoint, health, mc, minio_client, unique)


def test_versions_are_pinned(server):
    info = admin("info", "local")["info"]
    # 서버 버전 문자열은 릴리스 태그의 시각(RELEASE.2025-10-15T17-29-55Z → 2025-10-15T17:29:55Z)
    assert info["servers"][0]["version"] == "2025-10-15T17:29:55Z"
    assert MINIO_RELEASE == "RELEASE.2025-10-15T17-29-55Z"
    assert info["servers"][0]["commitID"] == "9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a"   # GitHub 태그의 커밋
    assert MC_RELEASE in mc("--version", json_out=False)
    assert minio.__version__ == "7.2.20"
    assert boto3.__version__ == "1.45.8"


def test_single_drive_is_still_erasure_backend(server):
    """단일 드라이브도 2022 년부터는 FS 모드가 아니라 erasure 백엔드(xl-single, 패리티 0) 다."""
    info = admin("info", "local")["info"]
    assert info["mode"] == "online"
    assert info["backend"]["backendType"] == "Erasure"
    assert (info["backend"]["onlineDisks"], info["backend"]["offlineDisks"]) == (1, 0)
    assert info["backend"]["standardSCParity"] == 0            # 1 드라이브라 패리티를 둘 곳이 없다 (EC:0)
    assert info["backend"]["totalSets"] == [1] and info["backend"]["totalDrivesPerSet"] == [1]
    fmt = json.loads((DATA_DIR / ".minio.sys" / "format.json").read_text())
    assert fmt["format"] == "xl-single"
    assert fmt["id"] == info["deploymentID"]                     # format.json 의 id 가 배포 ID
    assert fmt["xl"]["distributionAlgo"] == "SIPMOD+PARITY"
    # 시스템 메타데이터는 .minio.sys 아래 (버킷 메타데이터, IAM, 설정, multipart 임시 영역)
    assert {"buckets", "config", "multipart", "tmp"} <= {p.name for p in (DATA_DIR / ".minio.sys").iterdir()}
    # KMS 는 정적 키(MINIO_KMS_SECRET_KEY) 라도 "online" 으로 보고된다 (08장 SSE 에서 쓴다)
    assert info["services"]["kmsStatus"][0]["status"] == "online"


def test_health_endpoints(server):
    # live: 프로세스가 떠 있음. ready: 요청 받을 수 있음. cluster: 쓰기 quorum 충족 (헤더로 quorum 값을 알려준다)
    assert health(path="live").status_code == 200
    assert health(path="ready").status_code == 200
    r = health(path="cluster")
    assert r.status_code == 200 and r.headers["X-Minio-Write-Quorum"] == "1"
    r = health(path="cluster/read")
    assert r.status_code == 200 and r.headers["X-Minio-Read-Quorum"] == "1"
    # 헬스는 인증이 없고 본문도 없다. 모든 응답에 S3 식 요청 ID 가 붙는다
    assert r.headers["Server"] == "MinIO" and r.headers["Content-Length"] == "0" and "X-Amz-Request-Id" in r.headers


def test_console_is_separate_port(server):
    # 콘솔(객체 브라우저) 은 --console-address 의 별도 포트. S3 포트의 루트는 익명 ListBuckets 라 403 AccessDenied XML
    assert requests.get(f"http://127.0.0.1:{CONSOLE_PORT}/", timeout=5).text.startswith("<!doctype html>")
    r = requests.get(endpoint() + "/", timeout=5)
    assert r.status_code == 403 and "<Code>AccessDenied</Code>" in r.text and r.headers["Content-Type"] == "application/xml"


def test_root_credentials_and_signature_errors(server):
    # 루트 계정(MINIO_ROOT_USER) 은 IAM 사용자 목록에 없다
    assert mc("admin", "user", "list", "local") == [] or mc("admin", "user", "list", "local") == {}
    with pytest.raises(ClientError) as e:
        boto_client(secret="wrong-secret").list_buckets()
    assert e.value.response["Error"]["Code"] == "SignatureDoesNotMatch" and e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403
    with pytest.raises(ClientError) as e:
        boto_client(access="nobody", secret="whatever1").list_buckets()
    assert e.value.response["Error"]["Code"] == "InvalidAccessKeyId"
    # minio-py 도 같은 오류 코드를 S3Error 로 준다
    with pytest.raises(minio.error.S3Error) as e2:
        minio_client(secret="wrong-secret").list_buckets()
    assert e2.value.code == "SignatureDoesNotMatch"


def test_region_is_lenient_without_config(server):
    """region 설정이 비어 있으면 어떤 region 으로 서명해도 받아 주고, GetBucketLocation 은 빈 값(us-east-1) 이다."""
    assert config_get("region") == {"name": ""}
    b = boto_client()
    name = unique("region")
    b.create_bucket(Bucket=name)
    try:
        assert b.get_bucket_location(Bucket=name)["LocationConstraint"] is None   # 빈 LocationConstraint = us-east-1
        # minio-py 는 region 을 주지 않으면 GetBucketLocation 으로 알아낸다
        sdk = minio.Minio(f"127.0.0.1:{endpoint().rsplit(':', 1)[1]}", access_key=ROOT_USER, secret_key=ROOT_PASSWORD, secure=False)
        assert sdk._get_region(name) == "us-east-1"
        # 다른 region(eu-west-1) 으로 서명한 요청도 거부하지 않는다 (AWS 라면 AuthorizationHeaderMalformed)
        other = boto3.client("s3", endpoint_url=endpoint(), aws_access_key_id=ROOT_USER, aws_secret_access_key=ROOT_PASSWORD,
                             region_name="eu-west-1", config=boto_client().meta.config)
        assert name in {x["Name"] for x in other.list_buckets()["Buckets"]}
        # SigV2 도 아직 받는다
        v2 = boto3.client("s3", endpoint_url=endpoint(), aws_access_key_id=ROOT_USER, aws_secret_access_key=ROOT_PASSWORD,
                          region_name="us-east-1", config=boto_client().meta.config.merge(boto3.session.Config(signature_version="s3")))
        assert name in {x["Name"] for x in v2.list_buckets()["Buckets"]}
    finally:
        b.delete_bucket(Bucket=name)


def test_sdk_boto3_mc_see_the_same_bucket(s3, b3, make_bucket):
    name = make_bucket("setup")
    assert s3.bucket_exists(name)
    assert name in {x["Name"] for x in b3.list_buckets()["Buckets"]}
    assert name in {x["key"].rstrip("/") for x in (lambda r: r if isinstance(r, list) else [r])(mc("ls", "local"))}
    # 버킷은 데이터 디렉터리의 최상위 디렉터리이고, 버킷 메타데이터는 .minio.sys/buckets/<bucket>/.metadata.bin
    assert (DATA_DIR / name).is_dir()
    assert (DATA_DIR / ".minio.sys" / "buckets" / name / ".metadata.bin" / "xl.meta").is_file()
    # 버킷 이름 규칙: 소문자/숫자/하이픈, 3~63자. 대문자는 SDK 가 먼저 거른다
    with pytest.raises(ValueError):
        s3.make_bucket("Learn-Upper")
    with pytest.raises(minio.error.S3Error) as e:
        s3.make_bucket(name)                                       # 이미 있는 내 버킷
    assert e.value.code == "BucketAlreadyOwnedByYou"


def test_api_config_defaults(server):
    kv = config_get("api")
    assert kv["root_access"] == "on"                 # 루트 계정 API 접근 (끄면 IAM 사용자만)
    assert kv["list_quorum"] == "strict"
    assert kv["requests_max"] == "0"                 # 0 = 자동(메모리 기준)
    assert kv["stale_uploads_expiry"] == "24h"       # 미완료 multipart 는 24시간 뒤 정리 (02장)
