"""09 감사 로그와 텔레메트리: file/socket audit device, 엔트리 구조, HMAC(audit-hash), 모든 장치 실패 시 요청 실패, elide_list_responses, log_raw,
audit_non_hmac_*, sys/metrics(prometheus), counters, host-info, in-flight-req, monitor."""
import json
import socket
import socketserver
import subprocess
import threading
import time

import pytest
import requests

from conftest import ADDR, CONTAINER, ROOT_TOKEN, client, docker_exec, raw, unique, wait_for

AUDIT_FILE = "/vault/logs/audit.log"


def host_gateway():
    return docker_exec(CONTAINER, "getent", "hosts", "host.docker.internal").split()[0]


def tail_entries(n=400):
    out = docker_exec(CONTAINER, "sh", "-c", f"tail -n {n} {AUDIT_FILE} 2>/dev/null || true")
    return [json.loads(l) for l in out.splitlines() if l.strip()]


def entries_for(path, since=0):
    return [e for e in tail_entries() if e.get("request", {}).get("path") == path and e["time"] > since]


class Receiver:
    """socket audit device 수신기. 라인(JSON) 을 모은다. stop() 뒤 같은 포트로 start() 할 수 있다."""

    def __init__(self, host):
        self.host, self.lines, self.server, self.thread, self.conns = host, [], None, None, []
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind((host, 0)); self.port = s.getsockname()[1]

    def start(self):
        lines, conns = self.lines, self.conns

        class H(socketserver.StreamRequestHandler):
            def handle(self):
                conns.append(self.connection)
                for line in self.rfile:
                    lines.append(line.decode().strip())

        socketserver.ThreadingTCPServer.allow_reuse_address = True
        self.server = socketserver.ThreadingTCPServer((self.host, self.port), H)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True); self.thread.start()
        return self

    def stop(self):
        if self.server:
            self.server.shutdown(); self.server.server_close(); self.server = None
        for c in self.conns:                                   # shutdown() 은 이미 받은 연결을 끊지 않는다 → Vault 의 write 가 계속 성공해 버린다
            try:
                c.shutdown(socket.SHUT_RDWR); c.close()
            except OSError:
                pass
        self.conns.clear()


@pytest.fixture(scope="module")
def audit_file(vault, reg):
    name = unique("file")
    vault.sys.enable_audit_device("file", path=name, options={"file_path": AUDIT_FILE})
    reg.add(lambda: vault.sys.disable_audit_device(path=name))
    return name


@pytest.fixture(scope="module")
def kv(reg):
    return reg.mount("kv", prefix="09", options={"version": "2"})


# ---------------------------------------------------------------- 엔트리 구조와 HMAC

def test_request_and_response_entries_with_hmac_values(vault, audit_file, kv):
    devices = vault.sys.list_enabled_audit_devices()["data"]
    assert devices[f"{audit_file}/"]["type"] == "file" and devices[f"{audit_file}/"]["options"]["file_path"] == AUDIT_FILE
    t0 = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 1))
    vault.secrets.kv.v2.create_or_update_secret(path="db", secret={"password": "s3cret-pw"}, mount_point=kv)
    r = vault.secrets.kv.v2.read_secret_version(path="db", mount_point=kv, raise_on_deleted_version=True)
    es = wait_for(lambda: (lambda x: x if len(x) >= 2 else None)(entries_for(f"{kv}/data/db", since=t0)), what="감사 엔트리")
    reqs = [e for e in es if e["type"] == "request"]; resps = [e for e in es if e["type"] == "response"]
    assert len(reqs) >= 2 and len(resps) >= 2                                            # 쓰기 1 + 읽기 1, 각각 request/response
    rd = [e for e in resps if e["request"]["operation"] == "read"][-1]
    # 평문으로 남는 것: 경로, 동사, 정책, 출발지, 마운트 타입, request_id
    assert rd["request"]["path"] == f"{kv}/data/db" and rd["request"]["operation"] == "read" and rd["request"]["mount_type"] == "kv"
    assert rd["auth"]["policies"] == ["root"] and rd["auth"]["display_name"] == "root" and rd["request"]["remote_address"]
    assert rd["request"]["id"] == r["request_id"]
    # HMAC 으로 남는 것: 토큰, accessor, 응답의 비밀값
    assert rd["auth"]["client_token"].startswith("hmac-sha256:") and rd["auth"]["accessor"].startswith("hmac-sha256:")
    assert rd["response"]["data"]["data"]["password"].startswith("hmac-sha256:")
    assert rd["response"]["data"]["metadata"]["created_time"].startswith("hmac-sha256:")   # 비밀이 아닌 문자열도 기본은 HMAC
    assert rd["response"]["data"]["metadata"]["version"] == 1                                # 숫자/불리언은 HMAC 대상이 아니다 (문자열만)
    wr = [e for e in reqs if e["request"]["operation"] in ("update", "create")][-1]
    assert wr["request"]["data"]["data"]["password"].startswith("hmac-sha256:")           # 요청 본문도
    # 파일 어디에도 평문 비밀/루트 토큰은 없다
    txt = docker_exec(CONTAINER, "cat", AUDIT_FILE)
    assert "s3cret-pw" not in txt and ROOT_TOKEN not in txt
    # sys/audit-hash/<device>: 같은 salt 로 HMAC 해 주므로 "이 값이 로그의 저 값인가" 를 대조할 수 있다
    h = raw("POST", f"sys/audit-hash/{audit_file}", json={"input": "s3cret-pw"}).json()["data"]["hash"]
    assert h == rd["response"]["data"]["data"]["password"]
    assert raw("POST", f"sys/audit-hash/{audit_file}", json={"input": ROOT_TOKEN}).json()["data"]["hash"] == rd["auth"]["client_token"]


def test_denied_requests_are_logged_with_error(vault, reg, audit_file, kv):
    tok = reg.token(policies=["default"], ttl="5m")
    t0 = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 1))
    assert raw("GET", f"{kv}/data/db", token=tok["client_token"]).status_code == 403
    es = wait_for(lambda: [e for e in entries_for(f"{kv}/data/db", since=t0) if e["type"] == "response" and e.get("error")] or None, what="403 엔트리")
    e = es[-1]
    assert "permission denied" in e["error"] and e["auth"]["policies"] == ["default"]
    assert e["auth"]["accessor"] == raw("POST", f"sys/audit-hash/{audit_file}", json={"input": tok["accessor"]}).json()["data"]["hash"]
    # 토큰이 아예 틀린 요청도 남는다 (auth 비어 있음)
    t1 = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 1))
    raw("GET", f"{kv}/data/db", token="hvs.bogus")
    es = wait_for(lambda: [e for e in entries_for(f"{kv}/data/db", since=t1) if e.get("error")] or None, what="invalid token 엔트리")
    assert any("invalid token" in e["error"] or "permission denied" in e["error"] for e in es)


# ---------------------------------------------------------------- 옵션: elide_list_responses, log_raw, hmac_accessor, audit_non_hmac_*

def test_elide_list_responses_and_hmac_accessor_off(vault, reg, kv):
    name = unique("elide")
    vault.sys.enable_audit_device("file", path=name, options={"file_path": "/vault/logs/elide.log", "elide_list_responses": "true", "hmac_accessor": "false"})
    reg.add(lambda: vault.sys.disable_audit_device(path=name))
    for i in range(3):
        vault.secrets.kv.v2.create_or_update_secret(path=f"list/{i}", secret={"v": "1"}, mount_point=kv)
    vault.secrets.kv.v2.list_secrets(path="list", mount_point=kv)
    tok = reg.token(policies=["default"], ttl="5m")
    client(token=tok["client_token"]).auth.token.lookup_self()

    def read():
        out = docker_exec(CONTAINER, "sh", "-c", "cat /vault/logs/elide.log")
        return [json.loads(l) for l in out.splitlines() if l.strip()]
    es = wait_for(lambda: (lambda x: x if any(e["type"] == "response" and e["request"]["operation"] == "list" and e["request"]["path"] == f"{kv}/metadata/list/" for e in x) and any(e["request"]["path"] == "auth/token/lookup-self" and e["type"] == "response" for e in x) else None)(read()), what="elide 로그")
    lst = [e for e in es if e["type"] == "response" and e["request"]["operation"] == "list" and e["request"]["path"] == f"{kv}/metadata/list/"][-1]
    assert lst["response"]["data"]["keys"] == 3                              # 키 목록 대신 개수 (큰 LIST 로 로그가 터지는 걸 막는다)
    me = [e for e in es if e["request"]["path"] == "auth/token/lookup-self" and e["type"] == "response"][-1]
    assert me["auth"]["accessor"] == tok["accessor"]                          # hmac_accessor=false → accessor 평문 (토큰 추적용)
    assert me["auth"]["client_token"].startswith("hmac-sha256:")             # 토큰 자체는 여전히 HMAC


def test_log_raw_and_audit_non_hmac_keys(vault, reg, kv):
    name = unique("raw")
    vault.sys.enable_audit_device("file", path=name, options={"file_path": "/vault/logs/raw.log", "log_raw": "true"})
    reg.add(lambda: vault.sys.disable_audit_device(path=name))
    vault.secrets.kv.v2.create_or_update_secret(path="rawtest", secret={"password": "visible-in-raw"}, mount_point=kv)
    wait_for(lambda: "visible-in-raw" in docker_exec(CONTAINER, "sh", "-c", "cat /vault/logs/raw.log || true"), what="log_raw")
    # 다른 장치(기본) 엔 여전히 HMAC. 로그 위험도는 장치마다 다르다
    assert "visible-in-raw" not in docker_exec(CONTAINER, "cat", AUDIT_FILE)
    vault.sys.disable_audit_device(path=name); reg._cleanups.pop()
    # 마운트 tune: 특정 키만 평문으로 (비밀 아닌 메타데이터를 로그에서 바로 보려고)
    vault.sys.tune_mount_configuration(path=kv, audit_non_hmac_response_keys=["version", "created_time"], audit_non_hmac_request_keys=["options"])
    t0 = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 1))
    vault.secrets.kv.v2.read_secret_version(path="db", mount_point=kv, raise_on_deleted_version=True)
    es = wait_for(lambda: [e for e in entries_for(f"{kv}/data/db", since=t0) if e["type"] == "response"] or None, what="tune 뒤 엔트리")
    md = es[-1]["response"]["data"]["metadata"]
    assert md["created_time"].startswith("20") and es[-1]["response"]["data"]["data"]["password"].startswith("hmac-sha256:")


# ---------------------------------------------------------------- socket device 와 "모든 장치 실패 → 요청 실패"

def test_all_audit_devices_failing_blocks_requests(vault, reg, audit_file, kv):
    gw = host_gateway()
    rx = Receiver(gw).start()
    name = unique("sock")
    others = {}
    # 등록 시점에 연결을 시도하므로 수신기가 먼저 떠 있어야 한다
    vault.sys.enable_audit_device("socket", path=name, options={"address": f"host.docker.internal:{rx.port}", "socket_type": "tcp", "write_timeout": "2s"})
    reg.add(lambda: vault.sys.disable_audit_device(path=name) if f"{name}/" in vault.sys.list_enabled_audit_devices()["data"] else None)
    vault.secrets.kv.v2.read_secret_version(path="db", mount_point=kv, raise_on_deleted_version=True)
    wait_for(lambda: any(json.loads(l)["request"]["path"] == f"{kv}/data/db" for l in rx.lines if l), what="socket 수신")
    try:
        # 1) 수신기를 내려도 file 장치가 살아 있으니 요청은 성공한다 (하나만 성공하면 된다)
        rx.stop()
        assert subprocess.run(["ss", "-ltn", f"sport = :{rx.port}"], capture_output=True, text=True).stdout.strip().count("\n") == 0   # 리스너가 정말 없어졌다
        vault.secrets.kv.v2.read_secret_version(path="db", mount_point=kv, raise_on_deleted_version=True)
        #    일부 장치만 실패하면 서버 로그에 "audit: log request underlying pipeline error(s)" 만 남고 요청은 성공한다
        logs = subprocess.run(["docker", "logs", "--since", "5s", CONTAINER], capture_output=True, text=True).stderr
        assert "underlying pipeline error(s)" in logs
        # 2) 나머지 장치(앞 테스트의 elide 장치 포함) 를 전부 끄면 살아 있는 장치가 없다. 마지막 장치를 끄는 요청 자체의 "응답 감사" 가
        #    실패하면 500 이 오지만 장치는 이미 꺼져 있다 (끊긴 TCP 연결에 대한 첫 write 는 커널이 받아 주므로 204 가 올 때도 있다 → 상태로 확인)
        others = {k: v for k, v in vault.sys.list_enabled_audit_devices()["data"].items() if k != f"{name}/"}
        for k in others:
            r = raw("DELETE", f"sys/audit/{k}")
            assert r.status_code in (204, 500), r.text
        # 이제 비밀 읽기는 물론 lookup-self, sys/audit 조회까지 전부 500 "internal error" (원인은 서버 로그: event not processed by enough 'sink' nodes)
        r = wait_for(lambda: (lambda x: [x] if x.status_code == 500 else None)(raw("GET", f"{kv}/data/db")), timeout=20, interval=0.3, what="감사 실패로 500")[0]   # Response 500 은 falsy
        assert r.json() == {"errors": ["internal error"]}, r.text
        assert raw("GET", "auth/token/lookup-self").status_code == 500 and raw("GET", "sys/audit").status_code == 500
        logs = subprocess.run(["docker", "logs", "--since", "10s", CONTAINER], capture_output=True, text=True).stderr
        assert "failed to audit response" in logs and "event not processed by enough 'sink' nodes" in logs
        # 인증이 필요 없는 상태 조회는 감사 대상이 아니라 된다
        assert raw("GET", "sys/health", token=None).status_code == 200 and raw("GET", "sys/seal-status", token=None).status_code == 200
        # 3) 수신기를 다시 띄우면 바로 복구된다 (Vault 가 재연결)
        rx.start()
        wait_for(lambda: raw("GET", f"{kv}/data/db").status_code == 200, timeout=20, what="socket 복구")
    finally:
        if rx.server is None:
            rx.start()
        # 껐던 장치 복구 (레지스트리의 disable 은 그대로 둔다)
        for k, v in others.items():
            if k not in vault.sys.list_enabled_audit_devices()["data"]:
                vault.sys.enable_audit_device(v["type"], path=k.rstrip("/"), options=v["options"])
        vault.sys.disable_audit_device(path=name)
        rx.stop()
    assert f"{audit_file}/" in vault.sys.list_enabled_audit_devices()["data"]


def test_enabling_socket_device_without_listener_fails(vault):
    with pytest.raises(Exception, match="connection refused|dial tcp|i/o timeout|failed"):
        vault.sys.enable_audit_device("socket", path=unique("dead"), options={"address": "host.docker.internal:1", "socket_type": "tcp"})
    assert not any(k.startswith("learn-dead") for k in vault.sys.list_enabled_audit_devices()["data"])
    # 감사 장치 조작은 sudo 경로 (02장) — 여기선 루트라 통과. 장치 이름 목록만 확인
    assert raw("GET", "sys/audit").status_code == 200


# ---------------------------------------------------------------- 텔레메트리

def test_prometheus_metrics_unauthenticated(vault, kv):
    txt = requests.get(f"{ADDR}/v1/sys/metrics", params={"format": "prometheus"}, timeout=10).text   # 토큰 없이 (listener 설정)
    lines = {l.split(" ")[0]: l.split(" ")[1] for l in txt.splitlines() if l and not l.startswith("#") and " " in l and "{" not in l}
    assert int(lines["vault_expire_num_leases"]) >= 0 and "vault_barrier_get_count" in lines and "vault_runtime_alloc_bytes" in lines
    active = [l for l in txt.splitlines() if l.startswith("vault_core_active{")]
    assert active and active[0].endswith(" 1") and 'cluster="' in active[0]          # unsealed 게이지는 없고 active(리더) 게이지에 cluster 라벨
    assert any(l.startswith("vault_core_mount_table_num_entries{") for l in txt.splitlines())      # 라벨 있는 메트릭 (type=logical/auth…)
    # vault_token_count_by_policy 같은 usage gauge 는 usage_gauge_period(기본 10m) 마다 모이므로 시작 직후엔 없을 수 있다
    # JSON 형식(기본) 은 같은 엔드포인트. 이름은 점 표기
    j = raw("GET", "sys/metrics").json()
    assert "Gauges" in j and any(g["Name"] == "vault.core.active" for g in j["Gauges"])
    assert raw("GET", "sys/metrics", token=None).status_code == 200                   # listener 의 unauthenticated_metrics_access 는 형식과 무관


def test_counters_host_info_in_flight(vault, reg):
    ents = raw("GET", "sys/internal/counters/entities").json()["data"]["counters"]["entities"]["total"]
    assert ents >= 1
    cfg = raw("GET", "sys/internal/counters/config").json()["data"]
    assert cfg["enabled"] in ("default-disabled", "disabled", "enable", "enabled", "default-enabled") and cfg["retention_months"] >= 1
    # activity log(클라이언트 수) 는 CE 기본이 꺼져 있다. 켜 두면 월별 집계가 쌓인다 (즉시 값은 없다)
    assert raw("GET", "sys/internal/counters/tokens").status_code == 404           # 옛 엔드포인트는 제거됐다
    hi = raw("GET", "sys/host-info").json()["data"]
    assert {"cpu", "disk", "host", "memory", "timestamp"} <= set(hi) and hi["host"]["os"] == "linux"
    inflight = raw("GET", "sys/in-flight-req").json()
    assert any(v["request_path"] == "/v1/sys/in-flight-req" for v in inflight.values())    # 자기 자신이 보인다


def test_monitor_streams_server_logs(vault, kv):
    # sys/monitor 는 서버 로그의 chunked 스트림. 비밀 읽기는 로그를 안 남기므로(debug 에도) 마운트/언마운트로 info 줄을 만든다
    got = []
    def stream():
        try:
            with requests.get(f"{ADDR}/v1/sys/monitor", params={"log_level": "info", "log_format": "json"}, headers={"X-Vault-Token": ROOT_TOKEN}, stream=True, timeout=(5, 15)) as r:
                for line in r.iter_lines():
                    if line:
                        got.append(json.loads(line.decode()))
                        if len(got) >= 2:
                            break
        except requests.exceptions.RequestException:
            pass
    t = threading.Thread(target=stream, daemon=True); t.start()
    time.sleep(1)
    probe = unique("mon")
    vault.sys.enable_secrets_engine("kv", path=probe); vault.sys.disable_secrets_engine(probe)
    t.join(timeout=20)
    msgs = [g["@message"] for g in got]
    assert "successful mount" in msgs and got[0]["@module"] == "core" and got[0]["path"] == f"{probe}/", got
