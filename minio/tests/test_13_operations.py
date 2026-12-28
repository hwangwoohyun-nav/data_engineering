"""notes/13-operations.md 의 증거: 설정 서브시스템(mc admin config get/set/reset/export, 동적 vs 재시작), 헬스 엔드포인트, Prometheus v2/v3 메트릭과 bearer 토큰,
audit webhook 로그 형식, mc admin trace, 버킷 쿼터, mc admin info/logs/scanner, 서비스 재시작 시간."""
import base64
import json
import re
import subprocess
import time

import pytest
import requests
from botocore.exceptions import ClientError

from conftest import CONTAINER, admin, config_get, docker, endpoint, json_stream, mc, service_restart, wait_for


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("ops")


def test_config_subsystems_and_export(server):
    api = config_get("api")
    assert api["requests_max"] == "0" and api["stale_uploads_expiry"] == "24h" and api["root_access"] == "on"
    # export 는 "subsystem key=value ..." 한 줄 형식이고 바뀐 값만 남지 않고 전부 나온다 (import 로 복원 가능)
    exported = docker("exec", CONTAINER, "mc", "admin", "config", "export", "local")
    assert re.search(r"^api requests_max=0 .*root_access=on", exported, re.M)
    # 환경 변수로 준 값은 저장된 설정을 덮지만 export 엔 주석으로만 표시된다 (저장값은 default 그대로)
    assert "# MINIO_SCANNER_SPEED=fastest\nscanner speed=default" in exported
    # set 은 즉시 저장되고 get 에 보인다. 재시작이 필요한 키는 응답에 "restart" 안내가 붙는다 (api 는 동적)
    mc("admin", "config", "set", "local", "api", "requests_max=5")
    try:
        assert config_get("api")["requests_max"] == "5"
    finally:
        mc("admin", "config", "reset", "local", "api")
    assert config_get("api")["requests_max"] == "0"
    bad = mc("admin", "config", "set", "local", "api", "no_such_key=1", check=False)
    assert bad["status"] == "error"
    assert "unknown subsystem" in mc("admin", "config", "get", "local", "prometheus", check=False)["error"]["cause"]["message"]


def test_health_endpoints_and_admin_info(server, bucket):
    for path in ("live", "ready", "cluster", "cluster/read"):
        assert requests.get(f"{endpoint()}/minio/health/{path}", timeout=5).status_code == 200
    r = requests.get(f"{endpoint()}/minio/health/cluster", timeout=5)
    assert r.headers["X-Minio-Write-Quorum"] == "1" and r.headers["X-Minio-Storage-Class-Defaults"] == "false"       # 단일 드라이브
    assert requests.get(f"{endpoint()}/minio/health/cluster?maintenance=true", timeout=5).status_code == 412          # 이 노드를 내리면 쿼럼이 깨진다
    info = mc("admin", "info", "local")["info"]
    assert info["mode"] == "online" and info["backend"]["backendType"] == "Erasure" and info["servers"][0]["drives"][0]["state"] == "ok"
    assert {"buckets", "objects", "versions", "usage", "deploymentID", "pools"} <= set(info)
    # 사용량은 스캐너가 집계하므로 즉시 값이 아니다. mc du 는 즉시 (목록을 훑는다)
    b3 = __import__("conftest").boto_client()
    b3.put_object(Bucket=bucket, Key="u.bin", Body=b"x" * 1000)
    assert mc("du", f"local/{bucket}")["size"] == 1000
    assert mc("stat", f"local/{bucket}")["Versioning"]["status"] == ""
    t0 = time.monotonic()
    service_restart()
    assert time.monotonic() - t0 < 30                                                                                # 재시작은 수 초 (연결은 끊긴다)


def test_prometheus_metrics_need_bearer_token(server, bucket):
    b3 = __import__("conftest").boto_client()
    b3.put_object(Bucket=bucket, Key="m.bin", Body=b"x" * 10)
    assert requests.get(f"{endpoint()}/minio/v2/metrics/cluster", timeout=5).status_code == 403                      # 기본은 JWT 필요 (MINIO_PROMETHEUS_AUTH_TYPE=public 이면 공개)
    gen = docker("exec", CONTAINER, "mc", "admin", "prometheus", "generate", "local", "cluster")                       # scrape_config 조각 + 토큰
    token = re.search(r"bearer_token: (\S+)", gen).group(1)
    claims = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=="))
    assert claims["iss"] == "prometheus" and claims["sub"] == "learn" and "metrics_path: /minio/v2/metrics/cluster" in gen
    h = {"Authorization": f"Bearer {token}"}
    v2 = requests.get(f"{endpoint()}/minio/v2/metrics/cluster", headers=h, timeout=5).text
    assert re.search(r'^minio_cluster_drive_total\{server="[^"]+"\} 1$', v2, re.M) and "minio_cluster_usage_total_bytes" in v2
    v2b = requests.get(f"{endpoint()}/minio/v2/metrics/bucket", headers=h, timeout=5).text
    assert f'bucket="{bucket}"' in v2b
    # v3: 경로로 메트릭 그룹을 고른다 (/minio/metrics/v3/<group>). 전체 루트도 된다
    assert requests.get(f"{endpoint()}/minio/metrics/v3", headers=h, timeout=5).status_code == 200
    v3api = requests.get(f"{endpoint()}/minio/metrics/v3/api/requests", headers=h, timeout=5).text
    assert re.search(r'^minio_api_requests_total\{name="PutObject",server="[^"]+",type="s3"\} \d+$', v3api, re.M)
    v3set = requests.get(f"{endpoint()}/minio/metrics/v3/cluster/erasure-set", headers=h, timeout=5).text
    assert 'minio_cluster_erasure_set_health{pool_id="0",set_id="0"} 1' in v3set
    v3drive = requests.get(f"{endpoint()}/minio/metrics/v3/system/drive", headers=h, timeout=5).text
    assert re.search(r'^minio_system_drive_total_bytes\{drive="/data",drive_index="0",pool_index="0",server="[^"]+",set_index="0"\} ', v3drive, re.M)


def test_audit_webhook_records_every_request(audit, bucket):
    b3 = __import__("conftest").boto_client()
    assert config_get("audit_webhook", target="learn")["batch_size"] == "1"
    while audit.raw(timeout=0.5):
        pass
    b3.put_object(Bucket=bucket, Key="a.txt", Body=b"x", Metadata={"a": "b"})
    assert code(b3.get_object, Bucket=bucket, Key="missing") == "NoSuchKey"
    entries = []
    deadline = time.monotonic() + 120          # 수신기가 없던 동안 쌓인 백로그(queue_dir) 를 순서대로 먼저 보내므로 오래 걸릴 수 있다
    by_name = {}
    while time.monotonic() < deadline and not {("PutObject", "a.txt"), ("GetObject", "missing")} <= set(by_name):
        item = audit.raw(timeout=1)
        if item:
            assert item[0]["Authorization"] == "audit-token" and item[0]["Content-Type"] == "application/json"        # Bearer 접두사 없음
            entries += json_stream(item[1])
            by_name = {(e["api"].get("name"), e["api"].get("object")): e for e in entries if e.get("api", {}).get("bucket") == bucket}
    put, miss = by_name[("PutObject", "a.txt")], by_name[("GetObject", "missing")]
    # 요청마다 한 건: 누가(accessKey/remotehost/userAgent), 무엇을(api.name/bucket/object), 결과(status/statusCode), 소요(timeToResponse), 요청/응답 헤더
    assert (put["version"], put["trigger"], put["accessKey"], put["api"]["status"], put["api"]["statusCode"]) == ("1", "incoming", "learn", "OK", 200)
    assert put["requestHeader"]["X-Amz-Meta-A"] == "b" and put["responseHeader"]["ETag"] and put["requestPath"] == f"/{bucket}/a.txt"
    assert put["requestID"] == put["responseHeader"]["X-Amz-Request-Id"] and put["api"]["timeToResponseInNS"].isdigit()
    assert (miss["api"]["statusCode"], miss["api"]["status"]) == (404, "Not Found")
    assert "GetObjectInfo" in put["tags"]                                                                            # 내부 호출 태그 (pool/set 위치)


def test_admin_trace_streams_requests(server, bucket):
    """mc admin trace 는 실시간 요청 스트림(감사 로그보다 가볍고 필터가 많다). JSON 은 여러 줄이라 스트림 파서로 읽는다."""
    b3 = __import__("conftest").boto_client()
    proc = subprocess.Popen(["docker", "exec", CONTAINER, "mc", "--json", "admin", "trace", "local", "--call", "s3"],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        time.sleep(2)
        b3.put_object(Bucket=bucket, Key="traced.txt", Body=b"t")
        b3.get_object(Bucket=bucket, Key="traced.txt")["Body"].read()
        time.sleep(2)
    finally:
        proc.terminate()
        out, _ = proc.communicate(timeout=10)
    entries = [e for e in json_stream(out) if e.get("path") == f"/{bucket}/traced.txt"]
    assert [(e["api"], e["statusCode"], e["type"]) for e in entries] == [("s3.PutObject", 200, "S3"), ("s3.GetObject", 200, "S3")]
    assert entries[0]["callStats"]["rx"] > 0 and entries[0]["duration"] > 0 and entries[0]["client"]


def test_bucket_quota_is_hard_limit(server, make_bucket):
    b3 = __import__("conftest").boto_client()
    b = make_bucket("quota")
    assert mc("quota", "set", f"local/{b}", "--size", "1MiB") == {"status": "success", "bucket": b, "quota": 1048576, "type": "hard"}
    assert mc("quota", "info", f"local/{b}")["quota"] == 1048576
    # 사용량이 한도를 넘기 전까지는 받아 주고(600K+600K), 넘어선 뒤의 쓰기나 한도보다 큰 단일 객체는 거부
    assert code(b3.put_object, Bucket=b, Key="a", Body=b"x" * 600_000) == "OK"
    assert code(b3.put_object, Bucket=b, Key="b", Body=b"x" * 600_000) == "OK"
    assert code(b3.put_object, Bucket=b, Key="c", Body=b"x" * 2_000_000) == "XMinioAdminBucketQuotaExceeded"
    # 사용량은 스캐너가 집계한 값이라 한도를 막 넘긴 직후의 작은 쓰기는 통과할 수 있다. 집계가 따라오면 거부된다
    wait_for(lambda: code(b3.put_object, Bucket=b, Key="d", Body=b"x" * 10) == "XMinioAdminBucketQuotaExceeded", timeout=90, interval=2, what="쿼터 집계")
    mc("quota", "clear", f"local/{b}")
    assert code(b3.put_object, Bucket=b, Key="d", Body=b"x" * 10) == "OK"
