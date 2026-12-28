"""notes/07-iam.md 의 증거: 루트 vs IAM 사용자, 정책 JSON/내장 정책, 그룹, deny 우선, 정책 변수, 서비스 계정(교집합), 비활성화, IAM 디스크 저장."""
import json
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import DATA_DIR, admin, boto_client, mc, policy_create, unique

SUFFIX = uuid.uuid4().hex[:6]
ALICE, BOB, GROUP, POLICY = f"alice-{SUFFIX}", f"bob-{SUFFIX}", f"analysts-{SUFFIX}", f"learn-home-{SUFFIX}"
PW = "learn-user-pw-123"


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


@pytest.fixture(scope="module", autouse=True)
def iam_cleanup(server):
    yield
    for k in [f"{ALICE}-svc1", f"{ALICE}-svc2", f"{ALICE}-svc3", f"root-svc-{SUFFIX}"]:
        admin("user", "svcacct", "rm", "local", k, check=False)
    for u in [ALICE, BOB]:
        admin("user", "rm", "local", u, check=False)
    admin("group", "rm", "local", GROUP, check=False)
    admin("policy", "rm", "local", POLICY, check=False)


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("iam")


def test_builtin_policies_and_user_without_policy(server, bucket):
    names = {p["policy"] for p in admin("policy", "ls", "local")}
    assert {"readonly", "readwrite", "writeonly", "diagnostics", "consoleAdmin"} <= names
    ro = admin("policy", "info", "local", "readonly")["policyInfo"]["Policy"]
    assert ro["Statement"][0]["Action"] == ["s3:GetBucketLocation", "s3:GetObject"] and ro["Statement"][0]["Resource"] == ["arn:aws:s3:::*"]
    # readonly 엔 s3:ListBucket 이 없다 → 키를 알아야 읽을 수 있다. admin:* 동작은 별도 네임스페이스(diagnostics/consoleAdmin)
    assert "s3:ListBucket" not in ro["Statement"][0]["Action"]
    assert any(a.startswith("admin:") for a in admin("policy", "info", "local", "diagnostics")["policyInfo"]["Policy"]["Statement"][0]["Action"])
    # 사용자는 만들어도 정책이 없으면 아무것도 못 한다 (기본 deny)
    admin("user", "add", "local", ALICE, PW)
    assert admin("user", "info", "local", ALICE)["userStatus"] == "enabled"
    a = boto_client(access=ALICE, secret=PW)
    assert code(a.list_buckets) == "AccessDenied" and code(a.list_objects_v2, Bucket=bucket) == "AccessDenied"
    assert (DATA_DIR / ".minio.sys" / "config" / "iam" / "users" / ALICE / "identity.json" / "xl.meta").is_file()   # IAM 은 .minio.sys 에 객체로 저장


def test_policy_document_variables_and_deny(server, bucket):
    doc = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::learn-iam-*"]},
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": ["arn:aws:s3:::learn-iam-*/home/${aws:username}/*"]},
        {"Effect": "Deny", "Action": ["s3:DeleteObject"], "Resource": ["arn:aws:s3:::learn-iam-*/*"]}]}
    policy_create(POLICY, doc)
    admin("policy", "attach", "local", POLICY, "--user", ALICE)
    assert admin("policy", "entities", "local", "--policy", POLICY)["result"]["policyMappings"][0]["users"] == [ALICE]
    a = boto_client(access=ALICE, secret=PW)
    # ListBuckets 는 s3:ListAllMyBuckets 가 없어도 "접근 가능한 버킷만" 걸러서 준다 (MinIO 동작, AWS 는 전부 거부)
    assert [x["Name"] for x in a.list_buckets()["Buckets"]] == [bucket]
    assert code(a.list_objects_v2, Bucket=bucket) == "OK"
    # 정책 변수 ${aws:username}: 자기 홈 prefix 만 쓰기 가능
    assert code(a.put_object, Bucket=bucket, Key=f"home/{ALICE}/a.txt", Body=b"x") == "OK"
    assert code(a.put_object, Bucket=bucket, Key="home/someone-else/a.txt", Body=b"x") == "AccessDenied"
    # 명시 Deny 는 어떤 Allow 보다 세다 (그룹으로 readwrite 를 줘도 삭제는 막힌다)
    admin("group", "add", "local", GROUP, ALICE)
    admin("policy", "attach", "local", "readwrite", "--group", GROUP)
    info = admin("user", "info", "local", ALICE)
    assert info["policyName"] == POLICY and info["memberOf"] == [{"name": GROUP, "policies": ["readwrite"]}]
    assert code(a.put_object, Bucket=bucket, Key="home/someone-else/a.txt", Body=b"x") == "OK"      # 그룹 readwrite 로 허용
    assert code(a.delete_object, Bucket=bucket, Key="home/someone-else/a.txt") == "AccessDenied"     # 사용자 정책의 Deny
    # 그룹에서 빼면 바로 반영 (캐시 없음)
    admin("group", "rm", "local", GROUP, ALICE)
    assert code(a.put_object, Bucket=bucket, Key="home/someone-else/b.txt", Body=b"x") == "AccessDenied"
    assert admin("group", "info", "local", GROUP).get("members") in (None, [])
    # 정책 수정은 같은 이름으로 다시 create (버전 없음), 사용 중인 정책 삭제는 매핑이 남는다 → 먼저 detach
    assert admin("policy", "detach", "local", POLICY, "--user", ALICE)["status"] == "success"
    assert code(a.list_objects_v2, Bucket=bucket) == "AccessDenied"
    admin("policy", "attach", "local", POLICY, "--user", ALICE)


def test_service_accounts_are_bounded_by_parent(server, bucket):
    a_home = f"home/{ALICE}/"
    # 서비스 계정 = 사용자에 딸린 장기 access/secret key. 기본은 부모 권한을 그대로 상속하고 ${aws:username} 도 부모 이름으로 풀린다
    sa = admin("user", "svcacct", "add", "local", ALICE, "--access-key", f"{ALICE}-svc1", "--secret-key", "svc-secret-12345")
    assert sa["accountStatus"] == "enabled" and sa["expiration"].startswith("1970")       # 만료 없음
    s1 = boto_client(access=f"{ALICE}-svc1", secret="svc-secret-12345")
    assert code(s1.put_object, Bucket=bucket, Key=a_home + "svc.txt", Body=b"x") == "OK"
    assert code(s1.put_object, Bucket=bucket, Key="home/other/svc.txt", Body=b"x") == "AccessDenied"
    # 인라인 정책은 부모 권한과 "교집합" 이다: s3:* 를 줘도 부모가 못 하는 것은 못 한다
    wide = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["s3:*"], "Resource": ["arn:aws:s3:::*"]}]}
    from conftest import container_file
    admin("user", "svcacct", "add", "local", ALICE, "--access-key", f"{ALICE}-svc2", "--secret-key", "svc-secret-12345", "--policy", container_file("/tmp/wide.json", wide))
    s2 = boto_client(access=f"{ALICE}-svc2", secret="svc-secret-12345")
    assert code(s2.put_object, Bucket=bucket, Key=a_home + "svc2.txt", Body=b"x") == "OK"
    assert code(s2.put_object, Bucket=bucket, Key="home/other/svc2.txt", Body=b"x") == "AccessDenied"
    assert code(s2.create_bucket, Bucket=unique("svc")) == "AccessDenied"
    # 좁히는 것은 된다: GetObject 만 주면 PutObject 는 거부
    narrow = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::*"]}]}
    admin("user", "svcacct", "add", "local", ALICE, "--access-key", f"{ALICE}-svc3", "--secret-key", "svc-secret-12345", "--policy", container_file("/tmp/narrow.json", narrow))
    s3c = boto_client(access=f"{ALICE}-svc3", secret="svc-secret-12345")
    assert code(s3c.get_object, Bucket=bucket, Key=a_home + "svc.txt") == "OK"
    assert code(s3c.put_object, Bucket=bucket, Key=a_home + "n.txt", Body=b"x") == "AccessDenied"
    info = admin("user", "svcacct", "info", "local", f"{ALICE}-svc3")
    assert info["parentUser"] == ALICE and info["policy"]["Statement"][0]["Action"] == ["s3:GetObject"]
    assert {x["accessKey"] for x in admin("user", "svcacct", "ls", "local", ALICE)} == {f"{ALICE}-svc{i}" for i in (1, 2, 3)}
    # 서비스 계정은 IAM 사용자 목록에 나오지 않고 자기 정책/사용자를 바꿀 수 없다
    assert f"{ALICE}-svc1" not in {u["accessKey"] for u in (lambda r: r if isinstance(r, list) else [r])(admin("user", "list", "local"))}


def test_disable_user_disables_service_accounts(server, bucket):
    a = boto_client(access=ALICE, secret=PW)
    s1 = boto_client(access=f"{ALICE}-svc1", secret="svc-secret-12345")
    admin("user", "disable", "local", ALICE)
    # 비활성 사용자의 키는 "없는 키" 처럼 InvalidAccessKeyId, 그 서비스 계정은 AccessDenied
    assert code(a.list_objects_v2, Bucket=bucket) == "InvalidAccessKeyId"
    assert code(s1.list_objects_v2, Bucket=bucket) == "AccessDenied"
    admin("user", "enable", "local", ALICE)
    assert code(a.list_objects_v2, Bucket=bucket) == "OK" and code(s1.get_object, Bucket=bucket, Key=f"home/{ALICE}/svc.txt") == "OK"
    # 사용자를 지우면 서비스 계정도 함께 사라진다
    admin("user", "add", "local", BOB, PW)
    admin("user", "svcacct", "add", "local", BOB, "--access-key", f"{BOB}-svc", "--secret-key", "svc-secret-12345")
    admin("user", "rm", "local", BOB)
    assert code(boto_client(access=f"{BOB}-svc", secret="svc-secret-12345").list_buckets) == "InvalidAccessKeyId"


def test_root_service_account_is_admin(server):
    """루트의 서비스 계정은 루트 권한(admin 포함) 을 그대로 갖는다 — 루트 키 대신 돌려쓰기/회수가 가능한 키로 쓴다."""
    admin("user", "svcacct", "add", "local", "learn", "--access-key", f"root-svc-{SUFFIX}", "--secret-key", "svc-secret-12345")
    out = mc("alias", "set", "rootsvc", "http://127.0.0.1:9000", f"root-svc-{SUFFIX}", "svc-secret-12345")
    assert out["status"] == "success"
    users = mc("admin", "user", "list", "rootsvc")                                      # admin API 가 된다
    assert ALICE in {u["accessKey"] for u in (users if isinstance(users, list) else [users])}
    assert len(boto_client(access=f"root-svc-{SUFFIX}", secret="svc-secret-12345").list_buckets()["Buckets"]) >= 1
