"""notes/14-federation-remote-write.md 의 증거. /federate 와 honor_labels, remote_write(relabel/외부 레이블/stale/큐 지표), remote write 수신기(protobuf+snappy 수작업), agent 모드, OTLP 수신."""
import json
import struct
import time
import uuid

import pytest
import requests
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.metrics import Counter, MeterProvider
from opentelemetry.sdk.metrics.export import AggregationTemporality, PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from prometheus_client import Gauge

from conftest import PROM_AGENT_URL, PROM_REMOTE_URL, PROM_URL, ROOT, MetricsApp, Prom, Target, docker_run, wait_for

OTLP_URL = f"{PROM_URL}/api/v1/otlp/v1/metrics"


@pytest.fixture(scope="module")
def agent(prom):
    try:
        if requests.get(f"{PROM_AGENT_URL}/-/ready", timeout=3).status_code != 200:
            raise RuntimeError
    except Exception:
        pytest.skip(f"prometheus-agent 가 {PROM_AGENT_URL} 에 없다")
    return Prom(PROM_AGENT_URL)


def scrape_metrics(url):
    return requests.get(f"{url}/metrics", timeout=10).text


def metric_value(text, name_with_labels_prefix):
    for line in text.splitlines():
        if line.startswith(name_with_labels_prefix):
            return float(line.rsplit(" ", 1)[1])
    return None


# ---------------------------------------------------------------- federation

def test_federate_adds_external_labels_and_needs_match(prom):
    r = requests.get(f"{PROM_URL}/federate", params={"match[]": ['up{job="prometheus"}', '{__name__=~"job:.*"}']}, timeout=10)
    assert r.status_code == 200 and r.headers["Content-Type"].startswith("text/plain")
    lines = [l for l in r.text.splitlines() if l and not l.startswith("#")]
    (up_line,) = [l for l in lines if l.startswith("up{")]
    own, rest = up_line.split("}")
    assert own == 'up{instance="localhost:9090",job="prometheus",cluster="learn",replica="main"'   # 저장된 레이블 뒤에 external_labels 가 붙는다 (저장된 시계열엔 없다)
    value, ts = rest.split()
    assert value == "1" and len(ts) == 13                                       # 원래 샘플의 ms 타임스탬프가 함께 나간다
    assert prom.query('up{job="prometheus"}')[0]["metric"].get("cluster") is None
    # 이미 replica 레이블이 있는 시계열(remote 에서 federate 해 온 것) 은 덮어쓰지 않는다
    r = requests.get(f"{PROM_URL}/federate", params={"match[]": 'prometheus_build_info{job="prometheus", replica="remote"}'}, timeout=10)
    (other,) = [l for l in r.text.splitlines() if not l.startswith("#")]
    assert 'cluster="learn"' in other and 'replica="remote"' in other and 'replica="main"' not in other
    # 집계 규칙(instance 없음) 은 instance="" 가 명시된다 → 받는 쪽이 honor_labels 로 빈 instance 를 지운다
    assert any(l.startswith('job:up:sum{job="prometheus",cluster="learn",instance="",replica="main"}') for l in lines)
    assert all('# TYPE' in l and 'untyped' in l for l in r.text.splitlines() if l.startswith("# TYPE"))  # 타입 정보는 사라진다
    # match[] 가 없으면 오류가 아니라 빈 응답
    r = requests.get(f"{PROM_URL}/federate", timeout=10)
    assert r.status_code == 200 and r.text == ""
    assert requests.post(f"{PROM_URL}/federate", timeout=10).status_code == 405


def test_federate_scrape_honor_labels_vs_exported(prom):
    # prometheus.yml: job=federate(honor_labels) 와 federate-nohonor 가 prometheus-remote:9090/federate?match[]=up{job="prometheus"} 를 긁는다
    t = prom.target("federate", "prometheus-remote:9090")
    assert t["health"] == "up" and t["scrapeUrl"].startswith('http://prometheus-remote:9090/federate?match%5B%5D=prometheus_build_info%7Bjob%3D%22prometheus%22%2C')
    honored = prom.query('prometheus_build_info{job="prometheus", replica="remote"}')
    assert len(honored) == 1 and {k: v for k, v in honored[0]["metric"].items() if k in ("__name__", "cluster", "instance", "job", "replica")} == \
        {"__name__": "prometheus_build_info", "cluster": "learn", "instance": "localhost:9090", "job": "prometheus", "replica": "remote"}
    assert len(prom.query('up{job="prometheus"}')) == 1                        # up 은 가져오지 않으므로 다른 장이 보는 up{job="prometheus"} 는 하나다
    nohonor = prom.query('prometheus_build_info{job="federate-nohonor", exported_job="prometheus"}')
    assert nohonor and all(s["metric"]["exported_instance"] == "localhost:9090" and s["metric"]["instance"] == "prometheus-remote:9090" for s in nohonor)
    # 스크레이프 자체의 건강 상태는 별도 up 이다
    assert prom.value('up{job="federate", instance="prometheus-remote:9090"}') == 1


# ---------------------------------------------------------------- remote_write (main → remote)

def test_remote_write_relabel_external_labels_and_queue_metrics(prom, prom_remote, metrics_app):
    Gauge("learn_rw_gauge", "x", registry=metrics_app.registry).set(7)
    Gauge("other_rw_gauge", "x", registry=metrics_app.registry).set(8)
    prom.wait_value("other_rw_gauge", lambda v: v == 8)
    got = wait_for(lambda: prom_remote.query('learn_rw_gauge{job="learn-app", replica="main"}'), timeout=60, what="learn_rw_gauge on remote")
    assert got[0]["metric"] == {"__name__": "learn_rw_gauge", "cluster": "learn", "replica": "main", "job": "learn-app",
                                "instance": metrics_app.address, "module": "test_14_federation_remote_write"}
    assert prom.query("learn_rw_gauge")[0]["metric"].get("cluster") is None      # 보내는 쪽 로컬엔 external_labels 가 없다
    time.sleep(6)                                                               # batch_send_deadline 5s 보다 길게
    assert prom_remote.query('other_rw_gauge{replica="main"}') == []           # write_relabel_configs keep 에 안 맞는 건 안 간다
    assert prom_remote.query('other_rw_gauge{replica="agent"}')                 # (agent 는 relabel 없이 다 보내므로 agent 복사본은 있다)
    m = scrape_metrics(PROM_URL)
    assert metric_value(m, 'prometheus_remote_storage_samples_dropped_total{reason="dropped_series",remote_name="to-remote"') > 0
    assert metric_value(m, 'prometheus_remote_storage_samples_failed_total{remote_name="to-remote"') == 0
    assert metric_value(m, 'prometheus_remote_storage_shards{remote_name="to-remote"') >= 1
    lag = metric_value(m, "prometheus_remote_storage_highest_timestamp_in_seconds") - \
        metric_value(m, 'prometheus_remote_storage_queue_highest_sent_timestamp_seconds{remote_name="to-remote"')
    assert 0 <= lag < 30
    # 설정 API 는 기본값이 채워진 유효 설정을 돌려준다 (queue_config 가 파일에 없어도 보인다)
    cfg = prom.get("/api/v1/status/config")["yaml"]
    assert "batch_send_deadline: 5s" in cfg and "max_samples_per_send: 2000" in cfg and "promote_resource_attributes" in cfg


def test_remote_write_forwards_staleness(prom, prom_remote):
    app = MetricsApp()
    Gauge("learn_rw_second", "x", registry=app.registry).set(1)
    t = Target("app", app.address, {"module": "second"})
    try:
        wait_for(lambda: prom_remote.query("learn_rw_second"), timeout=60, what="learn_rw_second on remote")
    finally:
        t.remove()
        app.close()
    prom.wait_absent("learn_rw_second", timeout=30)                              # 타깃 제거 → stale marker
    prom_remote.wait_absent("learn_rw_second", timeout=60)                       # stale marker 도 remote_write 로 전달된다
    assert prom_remote.query_range("learn_rw_second", time.time() - 120, time.time(), 5)  # 과거 구간엔 남아 있다


# ---------------------------------------------------------------- remote write 수신기: protobuf + snappy 를 손으로 만든다

def _varint(n):
    out = bytearray()
    while True:
        b, n = n & 0x7F, n >> 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _field(num, wire_type, payload):
    return _varint((num << 3) | wire_type) + payload


def _ld(num, data):
    return _field(num, 2, _varint(len(data)) + data)


def timeseries(labels, samples):
    """prompb.TimeSeries: labels(1) = repeated Label{name(1), value(2)}, samples(2) = repeated Sample{value(1 double), timestamp(2 int64 ms)}."""
    body = b"".join(_ld(1, _ld(1, k.encode()) + _ld(2, v.encode())) for k, v in sorted(labels.items()))
    body += b"".join(_ld(2, _field(1, 1, struct.pack("<d", v)) + _field(2, 0, _varint(ts))) for v, ts in samples)
    return body


def snappy_block(data):
    """snappy 블록 포맷(프레이밍 없음): varint(원래 길이) + literal 청크들. 압축은 안 하지만 올바른 snappy 다."""
    out = bytearray(_varint(len(data)))
    for i in range(0, len(data), 65536):
        chunk = data[i:i + 65536]
        n = len(chunk) - 1
        if n < 60:
            out.append(n << 2)
        elif n < 256:
            out += bytes([60 << 2, n])
        else:
            out += bytes([61 << 2, n & 0xFF, n >> 8])
        out += chunk
    return bytes(out)


def remote_write(series, url=PROM_URL, headers=None):
    body = snappy_block(b"".join(_ld(1, ts) for ts in series))                 # prompb.WriteRequest.timeseries(1)
    h = {"Content-Encoding": "snappy", "Content-Type": "application/x-protobuf", "X-Prometheus-Remote-Write-Version": "0.1.0"}
    h.update(headers or {})
    return requests.post(f"{url}/api/v1/write", data=body, headers=h, timeout=10)


def test_remote_write_receiver_accepts_and_rejects(prom, prom_remote):
    name = f"learn_rw_manual_{uuid.uuid4().hex[:6]}"
    now = int(time.time() * 1000)
    r = remote_write([timeseries({"__name__": name, "source": "test"}, [(1.0, now - 2000), (2.0, now)])])
    assert r.status_code == 204 and r.text == ""
    assert prom.value(name) == 2
    # 쓰기 규칙: 같은 시계열에 더 오래된 샘플 → out of order, 같은 ts 다른 값 → duplicate, 같은 ts 같은 값 → 204
    r = remote_write([timeseries({"__name__": name, "source": "test"}, [(3.0, now - 60_000)])])
    assert r.status_code == 400 and "out of order sample" in r.text
    r = remote_write([timeseries({"__name__": name, "source": "test"}, [(4.0, now)])])
    assert r.status_code == 400 and "duplicate sample for timestamp" in r.text
    assert remote_write([timeseries({"__name__": name, "source": "test"}, [(2.0, now)])]).status_code == 204
    # 새 시계열이라도 head 범위(최근 ~1h 블록 경계) 보다 오래되면 out of bounds, 10분 넘는 미래도 거부
    r = remote_write([timeseries({"__name__": name + "_old", "source": "test"}, [(1.0, now - 3 * 3600 * 1000)])])
    assert r.status_code == 400 and "out of bounds" in r.text
    r = remote_write([timeseries({"__name__": name + "_future", "source": "test"}, [(1.0, now + 20 * 60 * 1000)])])
    assert r.status_code == 400 and "too far in the future" in r.text
    # 압축/포맷 함정
    r = requests.post(f"{PROM_URL}/api/v1/write", data=b"", headers={"Content-Type": "application/x-protobuf"}, timeout=10)
    assert r.status_code == 400 and "s2: corrupt input" in r.text                # snappy 디코더는 s2 라이브러리
    r = remote_write([timeseries({"__name__": name, "source": "v2"}, [(9.0, now)])],
                     headers={"Content-Type": "application/x-protobuf;proto=io.prometheus.write.v2.Request"})
    assert r.status_code == 204 and r.headers["X-Prometheus-Remote-Write-Samples-Written"] == "0"   # v1 본문을 v2 로 읽으면 조용히 0건
    assert prom.query(f'{name}{{source="v2"}}') == []
    # Prometheus 3 은 UTF-8 이름을 받는다 → 쿼리는 따옴표 문법
    r = remote_write([timeseries({"__name__": f"{name}.dotted name", "source": "test"}, [(5.0, now)])])
    assert r.status_code == 204
    assert prom.value(f'{{"{name}.dotted name"}}') == 5
    # 받은 것도 보통 샘플이라 main 의 remote_write 로 remote 까지 간다
    got = wait_for(lambda: prom_remote.query(f'{name}{{source="test"}}'), timeout=60, what="forwarded")
    assert got[0]["metric"]["replica"] == "main" and float(got[0]["value"][1]) == 2


# ---------------------------------------------------------------- agent 모드

def test_agent_mode_has_no_query_or_rules(agent, prom_remote, metrics_app):
    for path in ["/api/v1/query?query=up", "/api/v1/series?match[]=up", "/api/v1/labels", "/api/v1/rules", "/api/v1/alerts", "/api/v1/status/tsdb"]:
        r = requests.get(f"{PROM_AGENT_URL}{path}", timeout=10)
        assert r.status_code == 422 and r.json()["error"] == "unavailable with Prometheus Agent", path
    assert requests.get(f"{PROM_AGENT_URL}/federate", params={"match[]": "up"}, timeout=10).status_code == 500
    assert agent.get("/api/v1/status/flags")["agent"] == "true"
    assert agent.get("/api/v1/status/buildinfo")["version"] == "3.17.0"
    assert agent.api("/-/reload", method="POST").status_code == 200
    # 스크레이프는 한다: 같은 file_sd(app-*.json) 를 보므로 metrics_app 이 agent 의 타깃이기도 하다
    wait_for(lambda: (agent.target("learn-app", metrics_app.address) or {}).get("health") == "up", timeout=30, what="agent target up")
    m = scrape_metrics(PROM_AGENT_URL)
    assert metric_value(m, "prometheus_agent_active_series") > 0 and metric_value(m, "prometheus_tsdb_head_series") is None
    assert metric_value(m, 'prometheus_remote_storage_samples_total{remote_name="agent-to-remote"') > 0
    # 결과는 remote 에 replica="agent" 로 쌓인다 (main 이 보낸 replica="main" 과 별개 시계열)
    got = wait_for(lambda: prom_remote.series_values(f'up{{job="learn-app", instance="{metrics_app.address}"}}', "replica"), timeout=60, what="agent data on remote")
    assert got.get(("agent",)) == 1 and got.get(("main",)) == 1


def test_promtool_check_config_agent_rejects_rules():
    bad = ROOT / ".prom" / "agent-bad.yml"
    (ROOT / ".prom" / "x.yml").write_text("groups: []\n")
    bad.write_text('global: {scrape_interval: 5s}\nrule_files: [x.yml]\nscrape_configs: [{job_name: a, static_configs: [{targets: ["localhost:9090"]}]}]\n')
    r = docker_run("prom/prometheus:v3.17.0", "check", "config", "--agent", "/w/agent-bad.yml", mounts=[(str(ROOT / ".prom"), "/w")], entrypoint="promtool", check=False)
    assert r.returncode == 1 and "field rule_files is not allowed in agent mode" in r.stdout + r.stderr
    r = docker_run("prom/prometheus:v3.17.0", "check", "config", "/w/agent-bad.yml", mounts=[(str(ROOT / ".prom"), "/w")], entrypoint="promtool", check=False)
    assert r.returncode == 0                                                    # 서버 모드로는 문제 없는 설정
    r = docker_run("prom/prometheus:v3.17.0", "check", "config", "--agent", "/w/agent.yml",
                   mounts=[(str(ROOT / "config" / "prometheus"), "/w")], entrypoint="promtool", check=False)
    assert r.returncode == 0


# ---------------------------------------------------------------- OTLP 수신

def otlp_provider(instance_id, temporality=None, **extra_resource):
    res = Resource.create({"service.name": "learn-otlp", "service.namespace": "learn", "service.instance.id": instance_id,
                           "deployment.environment.name": "test", "host.name": "test-host", **extra_resource})
    exporter = OTLPMetricExporter(endpoint=OTLP_URL, preferred_temporality=temporality or {})
    reader = PeriodicExportingMetricReader(exporter, export_interval_millis=3_600_000)
    return MeterProvider(resource=res, metric_readers=[reader])


def test_otlp_names_units_job_and_target_info(prom):
    iid = f"inst-{uuid.uuid4().hex[:6]}"
    mp = otlp_provider(iid)
    m = mp.get_meter("learn.meter", "0.1")
    m.create_counter("learn.otlp.requests", unit="1").add(3, {"route": "/a", "http.method": "GET"})
    m.create_counter("learn.otlp.bytes", unit="By").add(1024)
    m.create_counter("learn_otlp_already_total", unit="1").add(1)
    m.create_histogram("learn.otlp.latency", unit="s").record(0.25)
    m.create_up_down_counter("learn.otlp.inflight", unit="{request}").add(2)
    m.create_gauge("learn.otlp.temp", unit="Cel").set(21.5)
    assert mp.force_flush()
    try:
        series = {s["metric"]["__name__"]: s for s in prom.query(f'{{instance="{iid}"}}')}
        job = "learn/learn-otlp"                                                 # service.namespace/service.name
        assert series["learn_otlp_requests_total"]["metric"] == {"__name__": "learn_otlp_requests_total", "job": job, "instance": iid,
                                                                 "route": "/a", "http_method": "GET", "deployment_environment_name": "test"}
        assert set(series) >= {"learn_otlp_bytes_total", "learn_otlp_already_total", "learn_otlp_latency_seconds_sum",
                               "learn_otlp_latency_seconds_count", "learn_otlp_latency_seconds_bucket", "learn_otlp_inflight", "learn_otlp_temp_celsius", "target_info"}
        assert "learn_otlp_already_total_total" not in series and "learn_otlp_inflight_request" not in series
        ti = series["target_info"]["metric"]
        assert ti["host_name"] == "test-host" and ti["telemetry_sdk_language"] == "python" and ti["job"] == job and float(series["target_info"]["value"][1]) == 1
        assert "host_name" not in series["learn_otlp_temp_celsius"]["metric"]    # 승격 안 한 리소스 속성은 target_info 에만
        assert "otel_scope_name" not in series["learn_otlp_temp_celsius"]["metric"]
        # 조인으로 리소스 속성을 붙인다
        v = prom.query(f'learn_otlp_temp_celsius{{instance="{iid}"}} * on (job, instance) group_left (host_name) target_info')
        assert v[0]["metric"]["host_name"] == "test-host"
        # 스크레이프 메타데이터 API 엔 OTLP 메트릭의 TYPE 이 없다
        assert prom.get("/api/v1/metadata", metric="learn_otlp_requests_total") == {}
    finally:
        mp.shutdown()


def test_otlp_delta_counter_and_json(prom):
    iid = f"inst-{uuid.uuid4().hex[:6]}"
    mp = otlp_provider(iid, temporality={Counter: AggregationTemporality.DELTA})
    c = mp.get_meter("learn.meter").create_counter("learn.otlp.delta", unit="1")
    c.add(3)
    assert mp.force_flush()
    c.add(5)
    assert mp.force_flush()
    mp.shutdown()
    # 예측은 "마지막 delta 값 5 가 그대로 저장" 이었지만 실제로는 버려진다: 응답은 2xx 인데 번역 경고 카운터만 오른다 (--enable-feature=otlp-deltatocumulative 가 없으면)
    assert prom.query(f'learn_otlp_delta_total{{instance="{iid}"}}') == []
    assert metric_value(scrape_metrics(PROM_URL), 'prometheus_api_otlp_translation_warnings_total{category="invalid_temporality"}') >= 2
    # OTLP/JSON 도 받는다
    now_ns = time.time_ns()
    payload = {"resourceMetrics": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "learn-json"}},
                                                                {"key": "service.instance.id", "value": {"stringValue": iid}}]},
                                    "scopeMetrics": [{"scope": {"name": "manual"}, "metrics": [
                                        {"name": "learn.otlp.json.gauge", "unit": "ms",
                                         "gauge": {"dataPoints": [{"asDouble": 12.5, "timeUnixNano": str(now_ns), "attributes": [{"key": "k", "value": {"stringValue": "v"}}]}]}}]}]}]}
    r = requests.post(OTLP_URL, json=payload, timeout=10)
    assert r.status_code == 200, r.text
    got = prom.query(f'learn_otlp_json_gauge_milliseconds{{instance="{iid}"}}')
    assert got[0]["metric"]["job"] == "learn-json" and got[0]["metric"]["k"] == "v" and float(got[0]["value"][1]) == 12.5
    assert requests.post(OTLP_URL, data=b"{}", timeout=10).status_code == 400   # content-type 없음
