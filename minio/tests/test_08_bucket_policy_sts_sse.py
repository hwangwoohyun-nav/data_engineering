"""notes/08-bucket-policy-sts-sse.md 의 증거: 버킷 정책(익명/IAM 사용자/Deny 와 IAM 의 관계), mc anonymous, STS AssumeRole(임시 자격 증명·세션 정책·부모 추적),
SSE-S3/SSE-KMS(정적 키 KMS)/버킷 기본 암호화, SSE-C 는 TLS 전용(profile tls)."""
import base64
import hashlib
import json
import os
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from conftest import DATA_DIR, TLS_CA, TLS_CONTAINER, TLS_DATA_DIR, admin, boto_client, endpoint, mc, minio_client, xl_meta

SUFFIX = uuid.uuid4().hex[:6]
USER, PW = f"carol-{SUFFIX}", "learn-user-pw-123"
BIG = b"secret payload " * 20000          # 300 KB: 인라인(128 KiB) 보다 커서 part.1 로 디스크에 남는다


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


def anon(bucket, path="", **params):
    return requests.get(f"{endpoint()}/{bucket}/{path}", params=params, timeout=5).status_code


def statement(effect, actions, resources, principal="*", **extra):
    return {"Effect": effect, "Principal": {"AWS": [principal]}, "Action": actions, "Resource": resources, **extra}


def set_policy(b3, bucket, *statements):
    b3.put_bucket_policy(Bucket=bucket, Policy=json.dumps({"Version": "2012-10-17", "Statement": list(statements)}))


@pytest.fixture(scope="module", autouse=True)
def user(server):
    admin("user", "add", "local", USER, PW)
    yield USER
    admin("user", "rm", "local", USER, check=False)


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("pol")


def test_bucket_policy_for_anonymous_access(b3, bucket):
    b3.put_object(Bucket=bucket, Key="public/a.txt", Body=b"pub")
    b3.put_object(Bucket=bucket, Key="private/a.txt", Body=b"prv")
    assert anon(bucket, "public/a.txt") == 403 and code(b3.get_bucket_policy, Bucket=bucket) == "NoSuchBucketPolicy"
    # Principal "*" 가 익명. 객체 수준 동작은 arn:aws:s3:::bucket/prefix*
    set_policy(b3, bucket, statement("Allow", ["s3:GetObject"], [f"arn:aws:s3:::{bucket}/public/*"]))
    assert (anon(bucket, "public/a.txt"), anon(bucket, "private/a.txt"), anon(bucket)) == (200, 403, 403)
    assert mc("anonymous", "get", f"local/{bucket}")["permission"] == "custom"
    # mc anonymous set download <prefix> 는 기존 정책에 "그 prefix 의 GetObject + GetBucketLocation + s3:prefix 조건이 붙은 ListBucket" 을 합친다
    mc("anonymous", "set", "download", f"local/{bucket}/dl")
    stmts = json.loads(b3.get_bucket_policy(Bucket=bucket)["Policy"])["Statement"]
    by_action = {tuple(s["Action"]): s for s in stmts}
    assert set(by_action[("s3:GetObject",)]["Resource"]) == {f"arn:aws:s3:::{bucket}/dl*", f"arn:aws:s3:::{bucket}/public/*"}
    assert by_action[("s3:ListBucket",)]["Condition"] == {"StringEquals": {"s3:prefix": ["dl"]}}
    # 조건은 요청의 prefix 파라미터와 정확히 비교된다: prefix=dl 만 200, dl/ 나 없음은 403
    assert (anon(bucket, prefix="dl"), anon(bucket, prefix="dl/"), anon(bucket)) == (200, 403, 403)
    # GetBucketPolicyStatus 는 MinIO 에선 항상 IsPublic=false (버킷 전체 공개여도) → 공개 여부는 정책을 직접 읽어 판단
    set_policy(b3, bucket, statement("Allow", ["s3:GetObject"], [f"arn:aws:s3:::{bucket}/*"]))
    assert b3.get_bucket_policy_status(Bucket=bucket)["PolicyStatus"] == {"IsPublic": False} and anon(bucket, "private/a.txt") == 200
    b3.delete_bucket_policy(Bucket=bucket)
    assert anon(bucket, "public/a.txt") == 403


def test_bucket_policy_applies_only_to_anonymous_requests(b3, bucket, user):
    """MinIO 의 버킷 정책은 익명 요청에만 평가된다 (authorizeRequest: AccessKey 가 비어 있을 때만 PolicySys). 인증된 요청은 IAM 정책만 본다."""
    carol = boto_client(access=user, secret=PW)
    b3.put_object(Bucket=bucket, Key="public/a.txt", Body=b"pub")
    b3.put_object(Bucket=bucket, Key="private/a.txt", Body=b"prv")
    # AWS 식으로 Principal 에 IAM 사용자를 지목해도 받아들이기만 하고 효과가 없다
    set_policy(b3, bucket, statement("Allow", ["s3:GetObject", "s3:ListBucket"], [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"], principal=f"arn:aws:iam::*:user/{user}"))
    assert code(carol.list_objects_v2, Bucket=bucket) == "AccessDenied" and code(carol.get_object, Bucket=bucket, Key="public/a.txt") == "AccessDenied"
    # 익명 정책 안에서는 Deny 가 Allow 를 이긴다
    set_policy(b3, bucket, statement("Allow", ["s3:GetObject"], [f"arn:aws:s3:::{bucket}/*"]),
               statement("Deny", ["s3:GetObject"], [f"arn:aws:s3:::{bucket}/private/*"]),
               statement("Deny", ["s3:DeleteObject"], [f"arn:aws:s3:::{bucket}/*"]))
    assert (anon(bucket, "public/a.txt"), anon(bucket, "private/a.txt")) == (200, 403)
    # 하지만 IAM 정책으로 허용된 사용자에겐 버킷 정책의 Deny 가 닿지 않는다 (AWS 는 명시 Deny 가 어디 있든 이긴다). 루트도 마찬가지
    admin("policy", "attach", "local", "readwrite", "--user", user)
    assert code(carol.get_object, Bucket=bucket, Key="private/a.txt") == "OK"
    carol.put_object(Bucket=bucket, Key="d.txt", Body=b"x")
    assert code(carol.delete_object, Bucket=bucket, Key="d.txt") == "OK"
    assert code(b3.delete_object, Bucket=bucket, Key="public/a.txt") == "OK"
    admin("policy", "detach", "local", "readwrite", "--user", user)
    b3.delete_bucket_policy(Bucket=bucket)


def test_sts_assume_role_issues_temporary_credentials(b3, bucket, user):
    admin("policy", "attach", "local", "readwrite", "--user", user)
    sts = boto_client("sts", access=user, secret=PW)
    # MinIO 의 AssumeRole 은 "내 자격 증명으로 임시 자격 증명 발급" 이다. RoleArn 은 무시된다(형식만 맞으면 됨), AssumedRoleUser.Arn 은 빈 값
    r = sts.assume_role(RoleArn="arn:xxx:xxx:xxx:xxxx", RoleSessionName="learn-session", DurationSeconds=900)
    cr = r["Credentials"]
    assert r["AssumedRoleUser"]["Arn"] == "" and cr["AccessKeyId"] != user
    claims = json.loads(base64.urlsafe_b64decode(cr["SessionToken"].split(".")[1] + "==="))
    assert claims["parent"] == user and claims["accessKey"] == cr["AccessKeyId"]          # 세션 토큰은 JWT, 부모 사용자를 담는다
    tmp = boto_client(access=cr["AccessKeyId"], secret=cr["SecretAccessKey"], session_token=cr["SessionToken"])
    assert code(tmp.put_object, Bucket=bucket, Key="sts.txt", Body=b"x") == "OK"
    assert code(boto_client(access=cr["AccessKeyId"], secret=cr["SecretAccessKey"]).list_buckets) == "InvalidTokenId"   # 토큰 없이는 못 쓴다
    # 세션 정책(Policy) 은 부모 권한과의 교집합: GetObject 만 주면 PUT 거부
    sp = json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::*"]}]})
    c2 = sts.assume_role(RoleArn="arn:xxx:xxx:xxx:xxxx", RoleSessionName="learn-session", Policy=sp)["Credentials"]
    tmp2 = boto_client(access=c2["AccessKeyId"], secret=c2["SecretAccessKey"], session_token=c2["SessionToken"])
    assert code(tmp2.get_object, Bucket=bucket, Key="sts.txt") == "OK" and code(tmp2.put_object, Bucket=bucket, Key="sts2.txt", Body=b"x") == "AccessDenied"
    # 임시 자격 증명은 IAM 사용자 목록에 없고(user info 실패), 부모의 상태/정책을 그대로 따라간다
    assert admin("user", "info", "local", cr["AccessKeyId"], check=False)["status"] == "error"
    admin("user", "disable", "local", user)
    assert code(tmp.list_objects_v2, Bucket=bucket) == "AccessDenied"
    admin("user", "enable", "local", user)
    admin("policy", "detach", "local", "readwrite", "--user", user)
    admin("policy", "attach", "local", "readonly", "--user", user)
    assert code(tmp.put_object, Bucket=bucket, Key="sts3.txt", Body=b"x") == "AccessDenied"           # 부모가 readonly 가 되면 임시 키도 readonly
    # 루트도 AssumeRole 이 되고(AWS 는 불가), GetCallerIdentity 는 미지원
    assert "Credentials" in boto_client("sts").assume_role(RoleArn="arn:xxx:xxx:xxx:xxxx", RoleSessionName="learn-session")
    assert code(sts.get_caller_identity) == "InvalidParameterValue"
    admin("policy", "detach", "local", "readonly", "--user", user)


def test_sse_s3_and_sse_kms_with_static_kms_key(b3, make_bucket):
    """서버 측 암호화. 이 서버는 MINIO_KMS_SECRET_KEY(정적 단일 키 learn-key) 로 KMS 를 대신한다."""
    b = make_bucket("sse")
    md5 = hashlib.md5(BIG).hexdigest()
    # SSE-S3: 헤더 하나로 서버가 데이터 키를 만들어 암호화. ETag 는 평문 md5 그대로, 읽기는 투명, presigned 도 그대로
    r = b3.put_object(Bucket=b, Key="sses3.bin", Body=BIG, ServerSideEncryption="AES256")
    assert r["ServerSideEncryption"] == "AES256" and r["ETag"].strip('"') == md5
    assert b3.get_object(Bucket=b, Key="sses3.bin")["Body"].read() == BIG
    assert requests.get(minio_client().presigned_get_object(b, "sses3.bin"), timeout=5).status_code == 200
    part = next(p for p in (DATA_DIR / b / "sses3.bin").iterdir() if p.is_dir()) / "part.1"
    assert b"secret payload" not in part.read_bytes() and part.stat().st_size > len(BIG)          # 디스크엔 암호문(+인증 태그)
    sysmeta = xl_meta(b, "sses3.bin")["Versions"][0]["Metadata"]["V2Obj"]["MetaSys"]
    assert {"X-Minio-Internal-Server-Side-Encryption-S3-Sealed-Key", "X-Minio-Internal-Server-Side-Encryption-S3-Kms-Key-Id",
            "X-Minio-Internal-Server-Side-Encryption-Iv"} <= set(sysmeta)                         # 객체 키(DEK) 를 KMS 키로 봉인해 메타데이터에 둔다
    # SSE-KMS: 키 id 를 지정. 없는 키는 kms:KeyNotFound, 생략하면 기본 키. 정적 키 KMS 라 키 생성은 안 된다
    r = b3.put_object(Bucket=b, Key="ssekms.bin", Body=BIG, ServerSideEncryption="aws:kms", SSEKMSKeyId="learn-key")
    assert (r["ServerSideEncryption"], r["SSEKMSKeyId"]) == ("aws:kms", "arn:aws:kms:learn-key")
    assert code(b3.put_object, Bucket=b, Key="x", Body=b"x", ServerSideEncryption="aws:kms", SSEKMSKeyId="no-such-key") == "kms:KeyNotFound"
    b3.put_object(Bucket=b, Key="ssekms-default.bin", Body=b"x", ServerSideEncryption="aws:kms")
    assert b3.head_object(Bucket=b, Key="ssekms-default.bin")["SSEKMSKeyId"] == "arn:aws:kms:learn-key"
    assert admin("kms", "key", "status", "local")["keyId"] == "learn-key"
    assert admin("kms", "key", "create", "local", "learn-key2", check=False)["status"] == "error"
    # 버킷 기본 암호화: 설정 전엔 ...NotFoundError, 설정 뒤엔 헤더 없이 올려도 암호화된다. 멀티파트도 된다
    assert code(b3.get_bucket_encryption, Bucket=b) == "ServerSideEncryptionConfigurationNotFoundError"
    b3.put_bucket_encryption(Bucket=b, ServerSideEncryptionConfiguration={"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]})
    b3.put_object(Bucket=b, Key="auto.bin", Body=b"x")
    assert b3.head_object(Bucket=b, Key="auto.bin")["ServerSideEncryption"] == "AES256"
    assert mc("encrypt", "info", f"local/{b}")["encryption"] == {"algorithm": "AES256"}
    mp = b3.create_multipart_upload(Bucket=b, Key="mp.bin")
    parts = [{"PartNumber": i, "ETag": b3.upload_part(Bucket=b, Key="mp.bin", UploadId=mp["UploadId"], PartNumber=i, Body=b"m" * (5 << 20))["ETag"]} for i in (1, 2)]
    b3.complete_multipart_upload(Bucket=b, Key="mp.bin", UploadId=mp["UploadId"], MultipartUpload={"Parts": parts})
    assert b3.head_object(Bucket=b, Key="mp.bin")["ServerSideEncryption"] == "AES256"
    # SSE-C 는 평문 HTTP 로는 거부된다 (키가 헤더로 가므로)
    assert code(b3.put_object, Bucket=b, Key="c", Body=b"x", SSECustomerAlgorithm="AES256", SSECustomerKey=os.urandom(32)) == "InvalidRequest"


def test_sse_c_over_tls(tls):
    """SSE-C: 클라이언트가 요청마다 키를 헤더로 보낸다. 서버는 키를 저장하지 않으므로 읽을 때도 같은 키가 필요하다."""
    b3 = boto_client(port=tls, tls=True)
    b = f"learn-ssec-{SUFFIX}"
    b3.create_bucket(Bucket=b)
    try:
        key = os.urandom(32)
        r = b3.put_object(Bucket=b, Key="ssec.bin", Body=BIG, SSECustomerAlgorithm="AES256", SSECustomerKey=key)
        assert r["SSECustomerKeyMD5"] == base64.b64encode(hashlib.md5(key).digest()).decode()
        assert r["ETag"].strip('"') != hashlib.md5(BIG).hexdigest()                               # SSE-C 의 ETag 는 평문 md5 가 아니다
        assert code(b3.get_object, Bucket=b, Key="ssec.bin") == "InvalidRequest"                 # 키 없이: 400 InvalidRequest
        assert code(b3.head_object, Bucket=b, Key="ssec.bin") == "400"
        assert code(b3.get_object, Bucket=b, Key="ssec.bin", SSECustomerAlgorithm="AES256", SSECustomerKey=os.urandom(32)) == "AccessDenied"   # 틀린 키
        assert b3.get_object(Bucket=b, Key="ssec.bin", SSECustomerAlgorithm="AES256", SSECustomerKey=key)["Body"].read() == BIG
        assert [o["Key"] for o in b3.list_objects_v2(Bucket=b)["Contents"]] == ["ssec.bin"]       # 목록엔 키 없이 보인다
        part = next(p for p in (TLS_DATA_DIR / b / "ssec.bin").iterdir() if p.is_dir()) / "part.1"
        assert b"secret payload" not in part.read_bytes()
        sysmeta = xl_meta(b, "ssec.bin", container=TLS_CONTAINER)["Versions"][0]["Metadata"]["V2Obj"]["MetaSys"]
        assert "X-Minio-Internal-Server-Side-Encryption-Sealed-Key" in sysmeta and not any("Kms" in k for k in sysmeta)   # KMS 와 무관
        # 복사도 원본 키가 있어야 한다. 복사하면서 SSE-S3 로 바꿀 수 있다
        assert code(b3.copy_object, Bucket=b, Key="copy.bin", CopySource={"Bucket": b, "Key": "ssec.bin"}) == "InvalidRequest"
        b3.copy_object(Bucket=b, Key="copy.bin", CopySource={"Bucket": b, "Key": "ssec.bin"}, CopySourceSSECustomerAlgorithm="AES256",
                       CopySourceSSECustomerKey=key, ServerSideEncryption="AES256")
        assert b3.head_object(Bucket=b, Key="copy.bin")["ServerSideEncryption"] == "AES256"
        # 자체 서명 인증서: 클라이언트가 CA 를 모르면 검증 실패. mc 는 --insecure 또는 ~/.mc/certs/CAs
        with pytest.raises(requests.exceptions.SSLError):
            requests.get(f"https://127.0.0.1:{tls}/minio/health/live", timeout=3)
        assert requests.get(f"https://127.0.0.1:{tls}/minio/health/live", verify=str(TLS_CA), timeout=3).status_code == 200
        from conftest import docker
        noca = ["exec", "-e", "MC_CONFIG_DIR=/tmp/.mc-noca", TLS_CONTAINER, "mc", "alias", "set", "x", "https://127.0.0.1:9000", "learn", "learn-minio-pw0"]
        with pytest.raises(Exception, match="x509"):
            docker(*noca)
        docker(*noca, "--insecure")
        assert mc("admin", "info", "local", container=TLS_CONTAINER)["info"]["mode"] == "online"        # conftest 는 CA 를 certs/CAs 에 넣어 둔다
    finally:
        from conftest import purge_bucket
        purge_bucket(b, client=b3)
