"""notes/09-pushgateway-exporters.md 의 증거. Pushgateway(push/pushadd/delete, grouping key, honor_labels, 신선도), node_exporter(textfile), blackbox(multi-target), 자체 /metrics."""
import subprocess
import time
import uuid

import pytest
import requests
from prometheus_client import CollectorRegistry, Counter, Gauge, delete_from_gateway, push_to_gateway, pushadd_to_gateway

from conftest import BLACKBOX_URL, NODE_URL, PGW_URL, TEXTFILE_DIR, Target, wait_for, write_atomic

PGW = PGW_URL.replace("http://", "")


def pgw_text():
    return requests.get(f"{PGW_URL}/metrics", timeout=5).text


def pgw_groups():
    return requests.get(f"{PGW_URL}/api/v1/metrics", timeout=5).json()["data"]


@pytest.fixture(scope="module")
def job():
    name = f"learn-batch-{uuid.uuid4().hex[:6]}"
    yield name
    for g in pgw_groups():
        if g["labels"]["job"] == name:
            delete_from_gateway(PGW, job=name, grouping_key={k: v for k, v in g["labels"].items() if k != "job"})


def test_push_replaces_group_and_pushadd_merges(prom, job):
    reg = CollectorRegistry()
    Gauge("learn_batch_last_success_seconds", "x", registry=reg).set_to_current_time()
    Gauge("learn_batch_rows", "x", registry=reg).set(100)
    push_to_gateway(PGW, job=job, registry=reg)
    text = pgw_text()
    assert f'learn_batch_rows{{instance="",job="{job}"}} 100' in text          # 그룹 레이블(job, instance="") 이 붙는다
    assert f'push_time_seconds{{instance="",job="{job}"}}' in text               # 마지막 push 시각 (신선도 알림의 재료)
    assert f'push_failure_time_seconds{{instance="",job="{job}"}} 0' in text
    # PUT(push_to_gateway) 은 그룹 전체를 교체한다: rows 만 보내면 last_success 가 사라진다
    reg2 = CollectorRegistry()
    Gauge("learn_batch_rows", "x", registry=reg2).set(200)
    push_to_gateway(PGW, job=job, registry=reg2)
    text = pgw_text()
    assert f'learn_batch_rows{{instance="",job="{job}"}} 200' in text and "learn_batch_last_success_seconds" not in text
    # POST(pushadd_to_gateway) 은 보낸 메트릭만 갱신/추가하고 나머지는 둔다
    reg3 = CollectorRegistry()
    Gauge("learn_batch_duration_seconds", "x", registry=reg3).set(3.5)
    pushadd_to_gateway(PGW, job=job, registry=reg3)
    text = pgw_text()
    assert f'learn_batch_rows{{instance="",job="{job}"}} 200' in text and f'learn_batch_duration_seconds{{instance="",job="{job}"}} 3.5' in text
    (g,) = [g for g in pgw_groups() if g["labels"] == {"job": job}]
    assert set(g) >= {"learn_batch_rows", "learn_batch_duration_seconds", "push_time_seconds", "push_failure_time_seconds"}


def test_grouping_key_makes_separate_groups(job):
    reg = CollectorRegistry()
    Gauge("learn_batch_rows", "x", registry=reg).set(7)
    push_to_gateway(PGW, job=job, registry=reg, grouping_key={"instance": "worker-1", "shard": "a"})
    text = pgw_text()
    assert f'learn_batch_rows{{instance="worker-1",job="{job}",shard="a"}} 7' in text
    assert f'learn_batch_rows{{instance="",job="{job}"}} 200' in text            # 다른 그룹은 그대로
    delete_from_gateway(PGW, job=job, grouping_key={"instance": "worker-1", "shard": "a"})
    assert 'shard="a"' not in pgw_text()
    # 메트릭 레이블이 그룹 레이블(job) 과 겹치면 오류가 아니라 그룹 레이블이 조용히 덮어쓴다
    reg2 = CollectorRegistry()
    Gauge("learn_batch_rows2", "x", ["job"], registry=reg2).labels("other").set(1)
    push_to_gateway(PGW, job=job, registry=reg2, grouping_key={"instance": "tmp"})
    assert f'learn_batch_rows2{{instance="tmp",job="{job}"}} 1' in pgw_text() and 'job="other"' not in pgw_text()
    delete_from_gateway(PGW, job=job, grouping_key={"instance": "tmp"})


def test_prometheus_scrapes_pushgateway_with_honor_labels(prom, job):
    """honor_labels: true 라 push 한 job 이 그대로 저장되고, 빈 instance="" 는 레이블 자체가 없어진다."""
    (s,) = prom.wait_present(f'learn_batch_rows{{job="{job}"}}', timeout=15)
    assert s["metric"] == {"__name__": "learn_batch_rows", "job": job}         # instance 없음, exported_job 없음
    assert float(s["value"][1]) == 200.0
    assert prom.value('up{job="pushgateway"}') == 1.0
    # Pushgateway 는 값을 지우지 않는다: 잡이 끝나도 계속 같은 값이 스크레이프된다. 신선도는 push_time_seconds 로 본다
    age = prom.value(f'time() - push_time_seconds{{job="{job}"}}')
    assert 0 <= age < 120
    time.sleep(11)
    assert prom.value(f'count_over_time(learn_batch_rows{{job="{job}"}}[30s])') >= 2  # 5s 스크레이프마다 같은 값이 쌓인다


def test_node_exporter_basics_and_textfile():
    text = requests.get(f"{NODE_URL}/metrics", timeout=10).text
    assert "node_exporter_build_info{" in text and 'version="1.13.1"' in text
    assert 'node_scrape_collector_success{collector="cpu"} 1' in text
    modes = {l.split('mode="')[1].split('"')[0] for l in text.splitlines() if l.startswith('node_cpu_seconds_total{cpu="0"')}
    assert {"idle", "user", "system", "iowait"} <= modes
    kernel = subprocess.run(["uname", "-r"], capture_output=True, text=True).stdout.strip()
    assert f'release="{kernel}"' in next(l for l in text.splitlines() if l.startswith("node_uname_info{"))   # 호스트의 /proc 을 본다
    assert "node_filesystem_size_bytes{" in text
    # textfile collector: *.prom 파일을 스크레이프마다 읽는다
    f = TEXTFILE_DIR / "learn.prom"
    write_atomic(f, "# HELP learn_textfile_metric 배치가 남긴 값\n# TYPE learn_textfile_metric gauge\nlearn_textfile_metric{source=\"cron\"} 42\n")
    try:
        text = requests.get(f"{NODE_URL}/metrics", timeout=10).text
        assert 'learn_textfile_metric{source="cron"} 42' in text and "node_textfile_scrape_error 0" in text
        assert 'node_textfile_mtime_seconds{file="/textfile/learn.prom"}' in text    # 컨테이너 안 경로
        write_atomic(f, "this is not a metric line\n")
        text = requests.get(f"{NODE_URL}/metrics", timeout=10).text
        assert "node_textfile_scrape_error 1" in text and "learn_textfile_metric" not in text
    finally:
        f.unlink(missing_ok=True)


def test_blackbox_probe_endpoint():
    def probe(module, target, **extra):
        r = requests.get(f"{BLACKBOX_URL}/probe", params={"module": module, "target": target, **extra}, timeout=15)
        return r.text
    ok = probe("http_2xx", "http://prometheus:9090/-/healthy")
    assert "probe_success 1" in ok and "probe_http_status_code 200" in ok and "probe_duration_seconds" in ok
    assert 'probe_ip_protocol 4' in ok and "probe_http_version 1.1" in ok
    bad = probe("http_2xx", "http://prometheus:9090/nope")
    assert "probe_success 0" in bad and "probe_http_status_code 404" in bad
    assert "probe_success 1" in probe("tcp_connect", "prometheus:9090")
    assert "probe_success 0" in probe("tcp_connect", "prometheus:1")
    assert "module unknown" in probe("nope", "x").lower() or "Unknown module" in probe("nope", "x")
    dbg = probe("http_2xx", "http://prometheus:9090/-/healthy", debug="true")
    assert "Logs for the probe" in dbg and "Probe succeeded" in dbg


def test_blackbox_via_prometheus_relabel(prom):
    """file_sd 의 __address__ 가 probe 대상이 되고(instance), 실제 스크레이프는 blackbox:9115/probe 로 간다."""
    tg = Target("blackbox", "http://grafana:3000/api/health", {})
    tg2 = Target("blackbox", "http://prometheus:9090/does-not-exist", {})          # Grafana 는 모르는 경로에도 200(SPA) 을 주므로 Prometheus 의 404 로
    try:
        wait_for(lambda: len(prom.targets("blackbox-http")) >= 2, timeout=20, what="blackbox targets")
        t = next(t for t in prom.targets("blackbox-http") if t["labels"]["instance"] == "http://grafana:3000/api/health")
        assert t["scrapeUrl"] == "http://blackbox:9115/probe?module=http_2xx&target=http%3A%2F%2Fgrafana%3A3000%2Fapi%2Fhealth"
        assert t["discoveredLabels"]["__address__"] == "http://grafana:3000/api/health"
        assert prom.wait_value('probe_success{job="blackbox-http",instance="http://grafana:3000/api/health"}', lambda v: v == 1.0, timeout=20) == 1.0
        assert prom.wait_value('probe_success{job="blackbox-http",instance="http://prometheus:9090/does-not-exist"}', lambda v: v == 0.0, timeout=20) == 0.0
        assert prom.value('probe_http_status_code{job="blackbox-http",instance="http://prometheus:9090/does-not-exist"}') == 404.0
        assert prom.value('up{job="blackbox-http",instance="http://prometheus:9090/does-not-exist"}') == 1.0   # up 은 blackbox 가 응답했는지일 뿐
    finally:
        tg.remove(); tg2.remove()


def test_components_expose_their_own_metrics(prom):
    assert prom.value('up{job="grafana"}') == 1.0 and prom.value('up{job="alertmanager"}') == 1.0 and prom.value('up{job="node"}') == 1.0
    assert prom.value('grafana_build_info{job="grafana"}') == 1.0
    assert prom.value('alertmanager_build_info{job="alertmanager"}') == 1.0
    assert prom.value('alertmanager_alerts{job="alertmanager",state="active"}') >= 1   # TargetDown 이 항상 있다
    # exporter 들은 go_*/process_* 표준 메트릭도 낸다
    assert prom.value('process_resident_memory_bytes{job="node"}') > 0
    assert prom.value('go_goroutines{job="alertmanager"}') > 0
