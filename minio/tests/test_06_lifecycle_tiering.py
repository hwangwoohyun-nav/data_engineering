"""notes/06-lifecycle-tiering.md 의 증거: ILM 규칙 검증, x-amz-expiration 헤더, 만료 즉시 404(읽기 시 평가) 와 스캐너 삭제, 버저닝 버킷의 만료=마커,
NewerNoncurrentVersions/ExpiredObjectDeleteMarker, 태그/크기 필터, 원격 티어(site2) 로 transition·투명 읽기·restore·삭제 전파."""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from conftest import DATA_DIR, SITE2_PORT, boto_client, mc, wait_for, xl_meta

YESTERDAY = (datetime.now(timezone.utc) - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


def head(b3, bucket, key):
    """(상태 코드, x-amz-expiration 헤더)"""
    try:
        h = b3.head_object(Bucket=bucket, Key=key)
        return 200, h["ResponseMetadata"]["HTTPHeaders"].get("x-amz-expiration")
    except ClientError as e:
        return e.response["ResponseMetadata"]["HTTPStatusCode"], None


def rule(id_, prefix, **actions):
    return {"ID": id_, "Status": "Enabled", "Filter": {"Prefix": prefix}, **actions}


def test_rule_validation(b3, make_bucket):
    b = make_bucket("ilm-val")
    put = lambda *rules: code(b3.put_bucket_lifecycle_configuration, Bucket=b, LifecycleConfiguration={"Rules": list(rules)})
    assert put(rule("d0", "x/", Expiration={"Days": 0})) == "InvalidArgument"                        # Days 는 양수
    assert put(rule("dt", "x/", Expiration={"Date": datetime.now(timezone.utc) - timedelta(hours=1)})) == "InvalidArgument"   # Date 는 자정(UTC)
    assert put(rule("sc", "x/", Transitions=[{"Days": 1, "StorageClass": "NO-SUCH-TIER"}])) == "InvalidStorageClass"
    # AbortIncompleteMultipartUpload 는 지원하지 않는다: 그것만 있는 규칙은 거부하고, 다른 동작과 함께 주면 받되 **조용히 버린다**. mc 에도 플래그가 없다
    assert put(rule("mpu", "x/", AbortIncompleteMultipartUpload={"DaysAfterInitiation": 1})) == "InvalidArgument"
    assert put(rule("mpu2", "x/", Expiration={"Days": 1}, AbortIncompleteMultipartUpload={"DaysAfterInitiation": 1})) == "OK"
    stored = b3.get_bucket_lifecycle_configuration(Bucket=b)["Rules"][0]
    assert "AbortIncompleteMultipartUpload" not in stored and stored["Expiration"] == {"Days": 1}      # 미완료 업로드 정리는 api stale_uploads_expiry(24h) 몫
    # 과거 Date 는 받아 준다 (= 지금 당장 만료)
    assert put(rule("past", "x/", Expiration={"Date": YESTERDAY})) == "OK"
    assert mc("ilm", "rule", "ls", f"local/{b}")["config"]["Rules"][0]["ID"] == "past"


def test_expiration_header_and_expire_on_read(b3, make_bucket):
    b = make_bucket("ilm-plain")
    b3.put_bucket_lifecycle_configuration(Bucket=b, LifecycleConfiguration={"Rules": [
        rule("keep3d", "keep/", Expiration={"Days": 3}), rule("past", "exp/", Expiration={"Date": YESTERDAY})]})
    # 규칙에 걸리는 객체는 PUT 응답/HEAD 에 x-amz-expiration (만료 예정일 + 규칙 id) 이 붙는다. 날짜는 자정으로 올림이라 3일 뒤 자정
    r = b3.put_object(Bucket=b, Key="keep/a", Body=b"a")
    assert 'rule-id="keep3d"' in r["Expiration"] and "expiry-date=" in r["Expiration"]
    assert head(b3, b, "keep/a") == (200, r["Expiration"])
    assert head(b3, b, "other/a") == (404, None)
    # 이미 만료된 규칙(과거 Date) 에 걸리는 객체는 스캐너가 돌기 전이라도 GET/HEAD 가 404 다 (읽기 시 ILM 평가). 디스크엔 아직 있다
    b3.put_object(Bucket=b, Key="exp/a", Body=b"a")
    assert head(b3, b, "exp/a")[0] == 404
    assert code(b3.get_object, Bucket=b, Key="exp/a") == "NoSuchKey"
    # 버저닝 없는 버킷: 스캐너가 지나가면 객체가 진짜 사라진다 (MINIO_SCANNER_SPEED=fastest 라 수십 초 안)
    wait_for(lambda: not (DATA_DIR / b / "exp" / "a").exists(), timeout=180, interval=2, what="스캐너가 exp/a 삭제")
    assert [o["Key"] for o in b3.list_objects_v2(Bucket=b).get("Contents", [])] == ["keep/a"]


def test_versioned_bucket_expiration_and_noncurrent_rules(b3, make_bucket):
    b = make_bucket("ilm-ver", versioning=True)
    b3.put_bucket_lifecycle_configuration(Bucket=b, LifecycleConfiguration={"Rules": [
        rule("past", "exp/", Expiration={"Date": YESTERDAY}),
        rule("newer1", "nc/", NoncurrentVersionExpiration={"NewerNoncurrentVersions": 1}),
        rule("zombie", "mk/", Expiration={"ExpiredObjectDeleteMarker": True})]})
    v_exp = b3.put_object(Bucket=b, Key="exp/a", Body=b"a")["VersionId"]
    vids = [b3.put_object(Bucket=b, Key="nc/v", Body=f"v{i}".encode())["VersionId"] for i in range(4)]
    v_mk = b3.put_object(Bucket=b, Key="mk/m", Body=b"m")["VersionId"]
    b3.delete_object(Bucket=b, Key="mk/m")                        # 마커
    b3.delete_object(Bucket=b, Key="mk/m", VersionId=v_mk)        # 데이터 버전 삭제 → 마커만 남은 "좀비"

    def snapshot():
        lv = b3.list_object_versions(Bucket=b)
        return {"versions": [(v["Key"], v["VersionId"], v["IsLatest"]) for v in lv.get("Versions", [])],
                "markers": [(m["Key"], m["IsLatest"]) for m in lv.get("DeleteMarkers", [])]}

    def settled():
        s = snapshot()
        return (("exp/a", True) in s["markers"] and ("mk/m", True) not in s["markers"]
                and len([v for v in s["versions"] if v[0] == "nc/v"]) == 2) and s
    s = wait_for(settled, timeout=180, interval=2, what="스캐너 ILM 적용")
    # 버저닝 버킷의 현재 버전 만료 = 삭제가 아니라 delete marker. 데이터 버전은 noncurrent 로 남는다 (NoncurrentVersionExpiration 이 따로 필요)
    assert ("exp/a", v_exp, False) in s["versions"]
    # NewerNoncurrentVersions=1: 최신 + noncurrent 1개만 남긴다 (오래된 noncurrent 부터 삭제)
    assert [v[1] for v in s["versions"] if v[0] == "nc/v"] == [vids[3], vids[2]]
    # ExpiredObjectDeleteMarker: 데이터 버전이 하나도 없는 마커를 치운다
    assert not [k for k, _ in s["markers"] if k == "mk/m"]
    assert code(b3.get_object, Bucket=b, Key="exp/a", VersionId=v_exp) == "OK"      # 버전 id 로는 여전히 읽힌다


def test_tag_and_size_filters_via_expiration_header(b3, make_bucket):
    b = make_bucket("ilm-filter")
    b3.put_bucket_lifecycle_configuration(Bucket=b, LifecycleConfiguration={"Rules": [
        {"ID": "tagged", "Status": "Enabled", "Filter": {"And": {"Prefix": "t/", "Tags": [{"Key": "tmp", "Value": "yes"}]}}, "Expiration": {"Days": 2}},
        {"ID": "big", "Status": "Enabled", "Filter": {"And": {"Prefix": "s/", "ObjectSizeGreaterThan": 1000}}, "Expiration": {"Days": 5}}]})
    b3.put_object(Bucket=b, Key="t/yes", Body=b"x", Tagging="tmp=yes")
    b3.put_object(Bucket=b, Key="t/no", Body=b"x", Tagging="tmp=no")
    b3.put_object(Bucket=b, Key="s/big", Body=b"x" * 2000)
    b3.put_object(Bucket=b, Key="s/small", Body=b"x" * 10)
    # 규칙 평가 결과는 헤더로 바로 확인할 수 있다 (스캐너를 기다릴 필요 없음)
    assert 'rule-id="tagged"' in head(b3, b, "t/yes")[1] and head(b3, b, "t/no")[1] is None
    assert 'rule-id="big"' in head(b3, b, "s/big")[1] and head(b3, b, "s/small")[1] is None
    # 태그를 나중에 붙여도 그때부터 걸린다
    b3.put_object_tagging(Bucket=b, Key="t/no", Tagging={"TagSet": [{"Key": "tmp", "Value": "yes"}]})
    assert 'rule-id="tagged"' in head(b3, b, "t/no")[1]


def test_transition_to_remote_tier_and_restore(b3, make_bucket, site2):
    """원격 티어 = 다른 S3(여기선 site2 MinIO). 규칙에 걸리면 데이터를 티어로 옮기고 로컬엔 메타데이터(xl.meta) 만 남긴다. 읽기는 투명하다."""
    tier = f"LEARN{uuid.uuid4().hex[:6].upper()}"
    remote = boto_client(port=SITE2_PORT)
    if code(remote.head_bucket, Bucket="tier-target") != "OK":
        remote.create_bucket(Bucket="tier-target")
    mc("ilm", "tier", "add", "minio", "local", tier, "--endpoint", "http://minio-site2:9000", "--access-key", "learn",
       "--secret-key", "learn-minio-pw0", "--bucket", "tier-target", "--prefix", f"{tier}/")
    try:
        assert tier in {t["Name"] for t in mc("ilm", "tier", "ls", "local")["tiers"]}
        b = make_bucket("ilm-tier", versioning=True)
        b3.put_bucket_lifecycle_configuration(Bucket=b, LifecycleConfiguration={"Rules": [
            rule("cold", "cold/", Transitions=[{"Date": YESTERDAY, "StorageClass": tier}])]})
        body = b"cold data " * 20000
        b3.put_object(Bucket=b, Key="cold/obj.bin", Body=body)
        b3.put_object(Bucket=b, Key="hot/obj.bin", Body=body)
        h = wait_for(lambda: (lambda h: h if h.get("StorageClass") == tier else None)(b3.head_object(Bucket=b, Key="cold/obj.bin")),
                     timeout=120, interval=2, what="transition")
        assert "StorageClass" not in b3.head_object(Bucket=b, Key="hot/obj.bin")                 # STANDARD 는 헤더 생략
        # 로컬엔 xl.meta 만 남고(데이터 디렉터리 없음) 티어 정보가 MetaSys 에 기록된다
        assert [p.name for p in (DATA_DIR / b / "cold" / "obj.bin").iterdir()] == ["xl.meta"]
        sysmeta = xl_meta(b, "cold/obj.bin")["Versions"][0]["Metadata"]["V2Obj"]["MetaSys"]
        assert sysmeta["x-minio-internal-transition-tier"] == __import__("base64").b64encode(tier.encode()).decode()
        # 티어 쪽엔 <prefix>/<해시>/xx/yy/<uuid> 이름으로 저장된다 (원래 키 이름이 아니다)
        remote_keys = [o["Key"] for o in remote.list_objects_v2(Bucket="tier-target", Prefix=f"{tier}/").get("Contents", [])]
        assert len(remote_keys) == 1 and remote_keys[0].startswith(f"{tier}/") and "obj.bin" not in remote_keys[0]
        # 읽기는 투명: 클라이언트는 티어를 모른다
        assert b3.get_object(Bucket=b, Key="cold/obj.bin")["Body"].read() == body
        # RestoreObject 로 일정 기간 로컬 복사본을 되살린다 (StorageClass 는 그대로, Restore 헤더에 만료일)
        b3.restore_object(Bucket=b, Key="cold/obj.bin", RestoreRequest={"Days": 1})
        # 비동기: 처음엔 ongoing-request="true", 티어에서 가져오면 "false" + expiry-date
        rh = wait_for(lambda: (lambda r: r if r and 'ongoing-request="false"' in r else None)(b3.head_object(Bucket=b, Key="cold/obj.bin").get("Restore")),
                      timeout=60, what="restore 완료")
        assert "expiry-date=" in rh
        assert len([p for p in (DATA_DIR / b / "cold" / "obj.bin").iterdir()]) == 2          # 로컬 복사본(데이터 디렉터리) 이 다시 생긴다
        # 버전을 지우면 티어의 객체도 지운다
        b3.delete_object(Bucket=b, Key="cold/obj.bin", VersionId=h["VersionId"])
        wait_for(lambda: not remote.list_objects_v2(Bucket="tier-target", Prefix=f"{tier}/").get("Contents"), timeout=30, what="티어 객체 삭제")
        b3.delete_bucket_lifecycle(Bucket=b)
    finally:
        mc("ilm", "tier", "rm", "local", tier, check=False)
