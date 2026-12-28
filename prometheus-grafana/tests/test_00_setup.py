"""notes/00-setup.md 의 증거. Prometheus 서버/설정/플래그/HTTP API 의 기본 모양."""
import time

import pytest
import requests
import yaml

from conftest import PROM_URL, RULES_DIR, install_rules, wait_for, write_atomic


def test_buildinfo_and_health(prom):
    info = prom.get("/api/v1/status/buildinfo")
    assert info["version"] == "3.17.0"
    assert requests.get(f"{PROM_URL}/-/healthy", timeout=5).status_code == 200
    assert requests.get(f"{PROM_URL}/-/ready", timeout=5).status_code == 200
    # 자기 자신의 /metrics 도 긁힌다
    text = requests.get(f"{PROM_URL}/metrics", timeout=5).text
    assert 'prometheus_build_info{' in text and 'version="3.17.0"' in text


def test_config_endpoint_is_the_effective_config(prom):
    """/api/v1/status/config 는 내가 쓴 파일이 아니라 기본값이 채워진 '유효 설정' 이다."""
    cfg = yaml.safe_load(prom.get("/api/v1/status/config")["yaml"])
    assert cfg["global"]["scrape_interval"] == "5s"
    assert cfg["global"]["external_labels"] == {"cluster": "learn", "replica": "main"}
    jobs = {s["job_name"]: s for s in cfg["scrape_configs"]}
    assert {"prometheus", "learn-app", "learn-relabel", "pushgateway", "node", "blackbox-http", "learn-down"} <= set(jobs)
    assert cfg["rule_files"] == ["/etc/prometheus/rules/*.yml"]
    assert cfg["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"] == ["alertmanager:9093"]
    # 파일에 없는 기본값들이 들어 있다
    self_job = jobs["prometheus"]
    assert self_job["metrics_path"] == "/metrics" and self_job["honor_timestamps"] is True
    assert self_job["scrape_protocols"][0].startswith("OpenMetricsText")      # 협상 순서: OpenMetrics 우선
    assert cfg["global"]["metric_name_validation_scheme"] == "utf8"            # 3.x 기본: UTF-8 메트릭 이름 허용
    assert cfg["runtime"] == {"gogc": 75, "log_level": "info"}
    # 플래그로 준 retention 이 config 의 storage 섹션에 비친다 (3.x 에선 설정 파일에서도 줄 수 있고 reload 된다)
    assert cfg["storage"]["tsdb"]["retention"]["time"] == "2d"


def test_flags_vs_config(prom):
    """저장소 경로/lifecycle/admin-api 는 플래그다. 설정 파일에 없고 reload 로 바뀌지 않는다."""
    flags = prom.get("/api/v1/status/flags")
    assert flags["web.enable-lifecycle"] == "true"
    assert flags["web.enable-admin-api"] == "true"
    assert flags["storage.tsdb.retention.time"] == "2d"
    assert flags["storage.tsdb.path"] == "/prometheus"
    assert flags["config.file"] == "/etc/prometheus/prometheus.yml"
    rt = prom.get("/api/v1/status/runtimeinfo")
    assert rt["storageRetention"] == "2d"
    assert rt["reloadConfigSuccess"] is True
    cfg = yaml.safe_load(prom.get("/api/v1/status/config")["yaml"])
    assert "web" not in cfg and "path" not in cfg["storage"]["tsdb"]


def test_retention_is_reloadable_from_config_file(tmp_path):
    """일회용 Prometheus 를 띄워 storage.tsdb.retention.time 을 파일에서 바꾸고 reload 하면 재시작 없이 바뀐다 (플래그는 deprecated)."""
    import subprocess
    cfg = tmp_path / "p.yml"
    cfg.write_text("global:\n  scrape_interval: 5s\nstorage:\n  tsdb:\n    retention:\n      time: 3d\n")
    tmp_path.chmod(0o755)
    cid = subprocess.run(["docker", "run", "-d", "--rm", "-p", "127.0.0.1::9090", "-v", f"{tmp_path}:/t",
                          "prom/prometheus:v3.17.0", "--config.file=/t/p.yml", "--storage.tsdb.path=/tmp/data",
                          "--storage.tsdb.retention.time=1d", "--web.enable-lifecycle"],
                         capture_output=True, text=True, check=True).stdout.strip()
    try:
        port = subprocess.run(["docker", "port", cid, "9090"], capture_output=True, text=True, check=True).stdout.split(":")[-1].strip()
        url = f"http://127.0.0.1:{port}"
        wait_for(lambda: requests.get(f"{url}/-/ready", timeout=2).status_code == 200, timeout=30, what="tmp prometheus ready")
        p = __import__("conftest").Prom(url)
        assert p.get("/api/v1/status/runtimeinfo")["storageRetention"] == "3d"      # 파일이 플래그를 이긴다
        assert p.get("/api/v1/status/flags")["storage.tsdb.retention.time"] == "3d"  # flags 엔드포인트도 덮어쓴 값을 보여준다 (--…=1d 가 아니라)
        cfg.write_text(cfg.read_text().replace("3d", "12h"))
        p.reload()
        assert p.get("/api/v1/status/runtimeinfo")["storageRetention"] == "12h"
        assert p.get("/api/v1/status/flags")["storage.tsdb.retention.time"] == "3d"   # flags 는 시작 시점 값에 머문다. 진실은 runtimeinfo
    finally:
        subprocess.run(["docker", "rm", "-f", cid], capture_output=True)


def test_up_metric_for_self_and_dead_target(prom):
    assert prom.value('up{job="prometheus"}') == 1.0
    # host.docker.internal:1 은 아무도 듣지 않는다 → up 0, lastError 에 connection refused
    assert prom.wait_value('up{job="learn-down"}', lambda v: v == 0.0) == 0.0
    t = prom.targets("learn-down")[0]
    assert t["health"] == "down" and "refused" in t["lastError"]
    # up 은 job/instance 레이블만 갖는다. external_labels 는 로컬 시계열에 붙지 않는다.
    (series,) = prom.query('up{job="prometheus"}')
    assert series["metric"] == {"__name__": "up", "instance": "localhost:9090", "job": "prometheus"}


def test_instant_query_result_types(prom):
    vec = prom.query_full("up")
    assert vec["resultType"] == "vector"
    sample = vec["result"][0]
    assert set(sample) == {"metric", "value"}
    ts, v = sample["value"]
    assert isinstance(ts, float) and isinstance(v, str)     # 값은 항상 문자열 (NaN/Inf 를 JSON 으로 보내려고)

    scalar = prom.query_full("1 + 1")
    assert scalar["resultType"] == "scalar" and scalar["result"][1] == "2"
    assert prom.query_full('"hello"')["resultType"] == "string"
    now = prom.query_full("time()")
    assert now["resultType"] == "scalar" and abs(float(now["result"][1]) - time.time()) < 5
    # 비교 연산은 필터다: 거짓인 시계열은 사라진다. bool 을 붙이면 0/1 이 남는다
    assert prom.query('up{job="learn-down"} == 1') == []
    assert prom.value('up{job="learn-down"} == bool 1') == 0.0


def test_time_parameter_evaluates_at_that_instant(prom):
    """time= 을 주면 그 시각 기준으로 평가하고, 결과 타임스탬프도 그 시각이다 (샘플 시각이 아니다)."""
    t = int(time.time()) - 20
    (s,) = prom.query('up{job="prometheus"}', time_=t)
    assert s["value"][0] == t
    # RFC3339 도 된다
    (s2,) = prom.query('up{job="prometheus"}', time_=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t)))
    assert s2["value"][0] == t
    # 데이터가 없는 과거는 오류가 아니라 빈 결과
    assert prom.query("up", time_=t - 7 * 24 * 3600) == []
    # POST 폼 바디로도 같은 API
    r = requests.post(f"{PROM_URL}/api/v1/query", data={"query": "vector(42)"}, timeout=5).json()
    assert r["data"]["result"][0]["value"][1] == "42"


def test_error_responses(prom):
    # 문법 오류 → 400 bad_data
    r = prom.api("/api/v1/query", params={"query": "sum(up"})
    assert r.status_code == 400
    body = r.json()
    assert body["status"] == "error" and body["errorType"] == "bad_data"
    assert "parse error" in body["error"]
    # 잘못된 time 파라미터도 400
    assert prom.api("/api/v1/query", params={"query": "up", "time": "yesterday"}).status_code == 400
    # 파싱은 되지만 실행 중 실패(다대다 매칭) → 422 execution
    r = prom.api("/api/v1/query", params={"query": "up + on() up"})
    assert r.status_code == 422
    assert r.json()["errorType"] == "execution"
    assert "multiple matches" in r.json()["error"] or "duplicate series" in r.json()["error"]
    # 없는 엔드포인트는 404, lifecycle 엔드포인트에 GET 은 405
    assert prom.api("/api/v1/nothing").status_code == 404
    assert prom.api("/-/reload").status_code == 405


def test_format_and_parse_query(prom):
    assert prom.get("/api/v1/format_query", query="sum(up)by(job)") == "sum by (job) (up)"
    ast = prom.get("/api/v1/parse_query", query='rate(up{job="x"}[5m])')
    assert ast["type"] == "call" and ast["func"]["name"] == "rate"
    assert ast["args"][0]["type"] == "matrixSelector" and ast["args"][0]["range"] == 300000


def test_reload_picks_up_rule_files_only_after_post(prom):
    """rule_files 는 glob 이라 파일을 새로 놓아도 reload 전엔 모른다. reload 는 POST /-/reload (lifecycle 플래그 필요)."""
    before = prom.value('prometheus_config_last_reload_success_timestamp_seconds{job="prometheus"}')
    assert prom.value('prometheus_config_last_reload_successful{job="prometheus"}') == 1.0
    path = RULES_DIR / "learn-00-reload.yml"
    write_atomic(path, yaml.safe_dump({"groups": [{"name": "learn-00", "rules": [{"record": "learn_00:one", "expr": "vector(1)"}]}]}))
    try:
        time.sleep(6)   # evaluation_interval 보다 길게 기다려도
        assert "learn-00" not in {g["name"] for g in prom.rules()}
        prom.reload()
        wait_for(lambda: "learn-00" in {g["name"] for g in prom.rules()}, timeout=10, what="rule group after reload")
        # 메트릭은 다음 스크레이프(5s) 뒤에야 바뀐다
        prom.wait_value('prometheus_config_last_reload_success_timestamp_seconds{job="prometheus"}', lambda v: v > before, timeout=15)
        # 다음 평가 주기(5s) 에 레코딩 규칙 결과가 생긴다
        assert prom.wait_value("learn_00:one", lambda v: v == 1.0, timeout=15) == 1.0
    finally:
        path.unlink(missing_ok=True)
        prom.reload()
    wait_for(lambda: "learn-00" not in {g["name"] for g in prom.rules()}, timeout=10, what="rule group removed")


def test_broken_config_reload_fails_but_keeps_old_config(prom):
    """잘못된 규칙 파일로 reload 하면 500 + last_reload_successful 0, 기존 설정은 그대로 동작한다."""
    path = RULES_DIR / "learn-00-broken.yml"
    write_atomic(path, "groups:\n  - name: broken\n    rules:\n      - record: bad\n        expr: 'sum(up'\n")
    try:
        r = prom.api("/-/reload", method="POST")
        assert r.status_code == 500 and "failed to reload config" in r.text
        assert prom.wait_value('prometheus_config_last_reload_successful{job="prometheus"}', lambda v: v == 0.0) == 0.0
        assert prom.get("/api/v1/status/runtimeinfo")["reloadConfigSuccess"] is False
        assert prom.value('up{job="prometheus"}') == 1.0      # 여전히 서비스 중
        assert "learn-base" in {g["name"] for g in prom.rules()}
    finally:
        path.unlink(missing_ok=True)
        prom.reload()
    assert prom.wait_value('prometheus_config_last_reload_successful{job="prometheus"}', lambda v: v == 1.0) == 1.0


def test_alertmanager_discovered_from_config(prom):
    ams = prom.get("/api/v1/alertmanagers")["activeAlertmanagers"]
    assert {a["url"] for a in ams} == {"http://alertmanager:9093/api/v2/alerts"}
