"""notes/05-object-lock.md 의 증거: Object Lock 은 생성 시에만, GOVERNANCE/COMPLIANCE/legal hold, bypass, 기본 보존, 보존 연장만 가능, 만료 뒤 삭제."""
import time
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from conftest import mc, wait_for, xl_meta


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("lock", object_lock=True)


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


def soon(seconds):
    return datetime.now(timezone.utc) + timedelta(seconds=seconds)


def test_object_lock_is_decided_at_bucket_creation(b3, bucket, make_bucket):
    # Object Lock 버킷은 버저닝이 자동으로 켜지고 Suspended 로 바꿀 수 없다
    assert b3.get_bucket_versioning(Bucket=bucket)["Status"] == "Enabled"
    assert b3.get_object_lock_configuration(Bucket=bucket)["ObjectLockConfiguration"] == {"ObjectLockEnabled": "Enabled"}
    assert code(b3.put_bucket_versioning, Bucket=bucket, VersioningConfiguration={"Status": "Suspended"}) == "InvalidBucketState"
    # 이미 있는 버킷엔 (버저닝이 켜져 있어도) Lock 을 나중에 켤 수 없다
    plain = make_bucket("nolock", versioning=True)
    assert code(b3.put_object_lock_configuration, Bucket=plain, ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"}) == "InvalidBucketState"
    assert code(b3.get_object_lock_configuration, Bucket=plain) == "ObjectLockConfigurationNotFoundError"
    # Lock 버킷에 보존 없이 올린 객체는 그냥 객체다 (retention 조회는 NoSuchObjectLockConfiguration)
    b3.put_object(Bucket=bucket, Key="free", Body=b"f")
    assert code(b3.get_object_retention, Bucket=bucket, Key="free") == "NoSuchObjectLockConfiguration"
    assert code(b3.delete_object, Bucket=bucket, Key="free", VersionId=b3.head_object(Bucket=bucket, Key="free")["VersionId"]) == "OK"


def test_governance_blocks_until_bypassed(b3, bucket):
    r = b3.put_object(Bucket=bucket, Key="gov", Body=b"g", ObjectLockMode="GOVERNANCE", ObjectLockRetainUntilDate=soon(3600))
    vid = r["VersionId"]
    ret = b3.get_object_retention(Bucket=bucket, Key="gov")["Retention"]
    assert ret["Mode"] == "GOVERNANCE" and ret["RetainUntilDate"] > datetime.now(timezone.utc)
    head = b3.head_object(Bucket=bucket, Key="gov")
    assert head["ObjectLockMode"] == "GOVERNANCE" and "ObjectLockRetainUntilDate" in head
    meta = xl_meta(bucket, "gov")["Versions"][0]["Metadata"]["V2Obj"]["MetaUsr"]
    assert meta["x-amz-object-lock-mode"] == "GOVERNANCE"                    # 보존 정보는 객체 메타데이터로 디스크에 있다
    # 보존 중: 버전 삭제/보존 단축은 루트라도 InvalidRequest "WORM protected". 버전 없는 DELETE(마커) 와 덮어쓰기(새 버전) 는 된다
    assert code(b3.delete_object, Bucket=bucket, Key="gov", VersionId=vid) == "InvalidRequest"
    assert code(b3.put_object_retention, Bucket=bucket, Key="gov", VersionId=vid,
                Retention={"Mode": "GOVERNANCE", "RetainUntilDate": soon(1)}) == "InvalidRequest"
    d = b3.delete_object(Bucket=bucket, Key="gov")
    assert d["DeleteMarker"] is True                                          # 사라진 것처럼 보이지만 버전은 남아 있다
    b3.delete_object(Bucket=bucket, Key="gov", VersionId=d["VersionId"])
    r2 = b3.put_object(Bucket=bucket, Key="gov", Body=b"g2")
    assert r2["VersionId"] != vid and code(b3.get_object_retention, Bucket=bucket, Key="gov", VersionId=r2["VersionId"]) == "NoSuchObjectLockConfiguration"
    # GOVERNANCE 는 x-amz-bypass-governance-retention 헤더(+ s3:BypassGovernanceRetention 권한) 로 단축/삭제할 수 있다 (루트도 헤더는 필요)
    assert code(b3.put_object_retention, Bucket=bucket, Key="gov", VersionId=vid, BypassGovernanceRetention=True,
                Retention={"Mode": "GOVERNANCE", "RetainUntilDate": soon(1)}) == "OK"
    assert code(b3.delete_object, Bucket=bucket, Key="gov", VersionId=vid, BypassGovernanceRetention=True) == "OK"
    b3.delete_object(Bucket=bucket, Key="gov", VersionId=r2["VersionId"])


def test_compliance_cannot_be_bypassed_only_extended(b3, bucket):
    until = soon(12)
    r = b3.put_object(Bucket=bucket, Key="comp", Body=b"c", ObjectLockMode="COMPLIANCE", ObjectLockRetainUntilDate=until)
    vid = r["VersionId"]
    assert code(b3.delete_object, Bucket=bucket, Key="comp", VersionId=vid) == "InvalidRequest"
    assert code(b3.delete_object, Bucket=bucket, Key="comp", VersionId=vid, BypassGovernanceRetention=True) == "InvalidRequest"   # 루트 + bypass 도 안 된다
    # 단축/모드 변경 불가, 연장만 가능
    assert code(b3.put_object_retention, Bucket=bucket, Key="comp", VersionId=vid, BypassGovernanceRetention=True,
                Retention={"Mode": "COMPLIANCE", "RetainUntilDate": soon(1)}) == "InvalidRequest"
    assert code(b3.put_object_retention, Bucket=bucket, Key="comp", VersionId=vid,
                Retention={"Mode": "GOVERNANCE", "RetainUntilDate": soon(3600)}) == "InvalidRequest"
    extended = until + timedelta(seconds=3)
    assert code(b3.put_object_retention, Bucket=bucket, Key="comp", VersionId=vid,
                Retention={"Mode": "COMPLIANCE", "RetainUntilDate": extended}) == "OK"
    assert mc("retention", "info", f"local/{bucket}/comp")["mode"] == "COMPLIANCE"
    # 보존 기간이 지나면 보통 객체처럼 지워진다
    time.sleep(max(0.0, (extended - datetime.now(timezone.utc)).total_seconds()) + 1.5)
    assert code(b3.delete_object, Bucket=bucket, Key="comp", VersionId=vid) == "OK"


def test_legal_hold_is_independent_of_retention(b3, bucket):
    r = b3.put_object(Bucket=bucket, Key="hold", Body=b"h", ObjectLockLegalHoldStatus="ON")
    vid = r["VersionId"]
    assert b3.get_object_legal_hold(Bucket=bucket, Key="hold")["LegalHold"]["Status"] == "ON"
    assert code(b3.get_object_retention, Bucket=bucket, Key="hold") == "NoSuchObjectLockConfiguration"   # 보존 기간은 없다
    # 기한 없이 막는다. bypass 로도 안 되고, OFF 로 풀어야 지울 수 있다
    assert code(b3.delete_object, Bucket=bucket, Key="hold", VersionId=vid, BypassGovernanceRetention=True) == "InvalidRequest"
    mc("legalhold", "clear", f"local/{bucket}/hold")
    assert b3.get_object_legal_hold(Bucket=bucket, Key="hold")["LegalHold"]["Status"] == "OFF"
    assert code(b3.delete_object, Bucket=bucket, Key="hold", VersionId=vid) == "OK"


def test_default_retention_applies_to_new_objects(b3, bucket):
    b3.put_object_lock_configuration(Bucket=bucket, ObjectLockConfiguration={
        "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 1}}})
    assert code(b3.put_object_lock_configuration, Bucket=bucket, ObjectLockConfiguration={
        "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 1, "Years": 1}}}) == "InvalidArgument"
    r = b3.put_object(Bucket=bucket, Key="defaulted", Body=b"d")                # 헤더 없이 올려도 기본 보존이 붙는다
    ret = b3.get_object_retention(Bucket=bucket, Key="defaulted")["Retention"]
    hours = (ret["RetainUntilDate"] - datetime.now(timezone.utc)).total_seconds() / 3600
    assert ret["Mode"] == "GOVERNANCE" and 23.9 < hours <= 24
    assert code(b3.delete_object, Bucket=bucket, Key="defaulted", VersionId=r["VersionId"]) == "InvalidRequest"
    # 요청 헤더가 기본값보다 우선한다 (더 길게도, 다른 모드도)
    r2 = b3.put_object(Bucket=bucket, Key="explicit", Body=b"e", ObjectLockMode="GOVERNANCE", ObjectLockRetainUntilDate=soon(5))
    assert (b3.get_object_retention(Bucket=bucket, Key="explicit")["Retention"]["RetainUntilDate"] - datetime.now(timezone.utc)).total_seconds() < 60
    # 규칙을 지워도 이미 붙은 보존은 남는다
    b3.put_object_lock_configuration(Bucket=bucket, ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"})
    assert "Rule" not in b3.get_object_lock_configuration(Bucket=bucket)["ObjectLockConfiguration"]
    assert b3.get_object_retention(Bucket=bucket, Key="defaulted")["Retention"]["Mode"] == "GOVERNANCE"
    # 보존 중인 버전이 있으면 버킷을 지울 수 없다 → GOVERNANCE 는 bypass 로 정리 (conftest.purge_bucket 이 그렇게 한다)
    assert code(b3.delete_bucket, Bucket=bucket) == "BucketNotEmpty"
    assert code(b3.delete_object, Bucket=bucket, Key="defaulted", VersionId=r["VersionId"], BypassGovernanceRetention=True) == "OK"
    wait_for(lambda: code(b3.delete_object, Bucket=bucket, Key="explicit", VersionId=r2["VersionId"]) == "OK", timeout=15, what="explicit 보존 만료")
