"""notes/02-scrape-relabel.md 의 증거. file_sd, 타깃 레이블, relabel_configs/metric_relabel_configs, honor_labels, 한도, staleness."""
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from prometheus_client import Gauge

from conftest import HOST_BIND, HOST_FROM_CONTAINER, MetricsApp, Target, free_port, register_target, wait_for


def test_file_sd_is_watched_without_reload(prom, metrics_app):
    """파일을 놓으면 몇 초 안에 타깃이 생기고, 지우면 사라진다. reload 는 필요 없다."""
    t0 = time.monotonic()
    t = prom.target("learn-app", metrics_app.address)
    assert t is not None and t["health"] == "up"
    # 발견 레이블(__ 로 시작) 과 최종 레이블
    d = t["discoveredLabels"]
    assert d["__address__"] == metrics_app.address and d["__metrics_path__"] == "/metrics" and d["__scheme__"] == "http"
    assert d["__scrape_interval__"] == "1s" and d["__scrape_timeout__"] == "1s"
    assert d["__meta_filepath"] == f"/etc/prometheus/targets/{metrics_app.target.path.name}"
    assert d["job"] == "learn-app" and d["module"] == "test_02_scrape_relabel"
    assert t["labels"] == {"instance": metrics_app.address, "job": "learn-app", "module": "test_02_scrape_relabel"}   # __* 는 버려진다
    assert t["scrapePool"] == "learn-app" and t["scrapeUrl"] == f"http://{metrics_app.address}/metrics"
    assert t["scrapeInterval"] == "1s" and t["scrapeTimeout"] == "1s"
    # 두 번째 타깃 파일: 생성 → 발견까지 걸리는 시간
    extra = MetricsApp()
    try:
        t0 = time.monotonic()
        tg = register_target(prom, "app", extra.address, {"module": "x"}, job="learn-app", timeout=15)
        assert time.monotonic() - t0 < 10
        tg.remove()
        wait_for(lambda: prom.target("learn-app", extra.address) is None, timeout=15, what="target gone")
    finally:
        extra.close()


def test_auto_scrape_metrics(prom, metrics_app):
    me = f'job="learn-app",instance="{metrics_app.address}"'
    for name in ("up", "scrape_duration_seconds", "scrape_samples_scraped", "scrape_samples_post_metric_relabeling", "scrape_series_added"):
        assert prom.value(f"{name}{{{me}}}") is not None, name
    assert prom.query(f"scrape_timeout_seconds{{{me}}}") == []          # extra_scrape_metrics: false 기본
    assert prom.value(f"scrape_duration_seconds{{{me}}}") < 1.0
    # 파이썬 클라이언트 기본 collector(process_*, python_gc_*) 때문에 빈 레지스트리는 아니다. 커스텀 레지스트리라 0 에 가깝다
    assert prom.value(f"scrape_samples_scraped{{{me}}}") >= 0


def test_relabel_configs_shape_targets(prom):
    """learn-relabel 잡의 relabel_configs: drop / name→instance / labelmap / 합치기 / labeldrop. 정규식은 전체 일치다."""
    app = MetricsApp()
    try:
        dropped = Target("relabel", app.address, {"drop_me": "yes", "name": "dropped"})
        not_dropped = Target("relabel", app.address, {"drop_me": "yes!", "name": "kept-by-anchor"})   # 'yes' 정규식은 ^(?:yes)$
        shaped = Target("relabel", app.address, {"name": "svc-1", "team": "data", "env": "prod", "tmp_debug": "1",
                                                 "__metrics_path__": "/custom/path", "__param_fmt": "x", "__scrape_interval__": "3s"})
        try:
            wait_for(lambda: {t["labels"].get("instance") for t in prom.targets("learn-relabel")} >= {"svc-1", "kept-by-anchor"},
                     timeout=20, what="relabel targets")
            active = {t["labels"]["instance"]: t for t in prom.targets("learn-relabel")}
            assert "dropped" not in active
            t = active["svc-1"]
            assert t["labels"] == {"instance": "svc-1", "job": "learn-relabel", "name": "svc-1", "team": "data", "env": "prod",
                                   "owner": "data/prod", "filepath": f"/etc/prometheus/targets/{shaped.path.name}"}
            assert "tmp_debug" not in t["labels"]
            assert t["scrapeUrl"] == f"http://{app.address}/custom/path?fmt=x"     # __metrics_path__/__param_* 는 relabel 없이도 먹는다
            assert t["scrapeInterval"] == "3s"                                     # 타깃별 간격 덮어쓰기
            # 버려진 타깃도 조회된다 (keep_dropped_targets 기본 무제한)
            dl = [d["discoveredLabels"] for d in prom.targets(state="dropped") if d["discoveredLabels"].get("job") == "learn-relabel"]
            assert any(d["name"] == "dropped" for d in dl)
            # 스크레이프된 메트릭에 타깃 레이블이 붙는다
            assert prom.wait_value('up{job="learn-relabel",instance="svc-1",owner="data/prod"}', lambda v: v == 1.0, timeout=20) == 1.0
        finally:
            dropped.remove(); not_dropped.remove(); shaped.remove()
        wait_for(lambda: prom.targets("learn-relabel") == [], timeout=20, what="relabel targets gone")
    finally:
        app.close()


def test_metric_relabel_configs_filter_before_storage(prom):
    app = MetricsApp()
    Gauge("learn_secret_token_age", "x", registry=app.registry).set(1)
    Gauge("learn_public", "x", ["old"], registry=app.registry).labels("v").set(2)
    tg = Target("relabel", app.address, {"name": "mr"})
    try:
        assert prom.wait_value('learn_public{job="learn-relabel",instance="mr",new="v"}', lambda v: v == 2.0, timeout=20) == 2.0
        (s,) = prom.query('learn_public{job="learn-relabel",instance="mr"}')
        assert "old" not in s["metric"]                                      # replace 로 new 를 만들고 labeldrop 으로 old 제거
        assert prom.query('learn_secret_token_age{job="learn-relabel"}') == []
        me = 'job="learn-relabel",instance="mr"'
        scraped = prom.value(f"scrape_samples_scraped{{{me}}}")
        kept = prom.value(f"scrape_samples_post_metric_relabeling{{{me}}}")
        assert scraped - kept == 1                                           # 비밀 메트릭 1 개가 저장 전에 걸러졌다
    finally:
        tg.remove(); app.close()


def test_honor_labels(prom, metrics_app):
    """노출된 메트릭에 job/instance 레이블이 있으면: honor_labels=false(기본) 는 exported_ 로 비켜 두고, true 는 노출된 값을 쓴다."""
    g = Gauge("learn_honor", "x", ["job", "instance"], registry=metrics_app.registry)
    g.labels("batch", "worker-7").set(1)
    honor = Target("honor", metrics_app.address, {})
    try:
        (s,) = prom.wait_present(f'learn_honor{{job="learn-app",instance="{metrics_app.address}"}}', timeout=15)
        assert s["metric"]["exported_job"] == "batch" and s["metric"]["exported_instance"] == "worker-7"
        (s2,) = prom.wait_present('learn_honor{job="batch",instance="worker-7"}', timeout=20)
        assert "exported_job" not in s2["metric"]
        # honor_labels=true 라도 타깃의 다른 레이블(up 등) 은 그대로
        assert prom.value(f'up{{job="learn-honor",instance="{metrics_app.address}"}}') == 1.0
    finally:
        honor.remove()


class SlowHandler(BaseHTTPRequestHandler):
    delay = 2.0

    def do_GET(self):
        time.sleep(self.delay)
        body = b"# TYPE learn_slow gauge\nlearn_slow 1\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def test_scrape_timeout_makes_target_down(prom):
    port = free_port()
    srv = ThreadingHTTPServer((HOST_BIND, port), SlowHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    addr = f"{HOST_FROM_CONTAINER}:{port}"
    tg = Target("app", addr, {"module": "slow"})
    try:
        t = wait_for(lambda: (lambda x: x if x and x["health"] == "down" else None)(prom.target("learn-app", addr)), timeout=20, what="slow target down")
        assert "context deadline exceeded" in t["lastError"]
        assert prom.wait_value(f'up{{job="learn-app",instance="{addr}"}}', lambda v: v == 0.0, timeout=10) == 0.0
        assert prom.query(f'learn_slow{{instance="{addr}"}}') == []
    finally:
        tg.remove(); srv.shutdown(); srv.server_close()


def test_sample_limit_fails_whole_scrape(prom):
    app = MetricsApp()
    g = Gauge("learn_many", "x", ["i"], registry=app.registry)
    for i in range(10):
        g.labels(str(i)).set(i)
    tg = Target("limit", app.address, {})
    try:
        t = wait_for(lambda: (lambda x: x if x and x["health"] == "down" else None)(prom.target("learn-limit", app.address)), timeout=20, what="limit target down")
        assert "sample limit exceeded" in t["lastError"]
        me = f'job="learn-limit",instance="{app.address}"'
        assert prom.wait_value(f"up{{{me}}}", lambda v: v == 0.0, timeout=10) == 0.0
        assert prom.query(f"learn_many{{{me}}}") == []                       # 일부만 저장되지 않는다. 전부 버린다
        assert prom.value(f"scrape_samples_scraped{{{me}}}") == 10.0         # 몇 개를 봤는지는 기록된다
        prom.wait_value('prometheus_target_scrapes_exceeded_sample_limit_total{job="prometheus"}', lambda v: v >= 1, timeout=15)   # 자기 메트릭은 5s 뒤
    finally:
        tg.remove(); app.close()


def test_staleness_markers_vs_lookback(prom):
    """서버가 죽으면 다음 실패 스크레이프에서 staleness 마커가 찍혀 시계열이 '즉시' 사라진다. 마커 전 시각으로 물으면 여전히 보인다."""
    app = MetricsApp()
    Gauge("learn_stale", "x", registry=app.registry).set(5)
    tg = Target("app", app.address, {"module": "stale"})
    me = f'job="learn-app",instance="{app.address}"'
    try:
        assert prom.wait_value(f"learn_stale{{{me}}}", lambda v: v == 5.0, timeout=20) == 5.0
        before = time.time()
        app.close()                                                  # 타깃은 등록된 채 서버만 죽인다
        t0 = time.monotonic()
        prom.wait_absent(f"learn_stale{{{me}}}", timeout=15)
        gone_after = time.monotonic() - t0
        assert gone_after < 10, gone_after                           # 5분 lookback 을 기다리지 않는다
        assert prom.value(f"up{{{me}}}") == 0.0                      # up 은 0 으로 계속 기록된다
        assert prom.value(f"learn_stale{{{me}}}", time_=before) == 5.0    # 과거 시각 평가엔 마커가 영향 없다
        assert prom.value(f"learn_stale{{{me}}} @ {before:.3f}") == 5.0
        tg.remove()
        prom.wait_absent(f"up{{{me}}}", timeout=15)                  # 타깃 자체가 빠지면 up 에도 마커가 찍힌다
    finally:
        tg.remove()
