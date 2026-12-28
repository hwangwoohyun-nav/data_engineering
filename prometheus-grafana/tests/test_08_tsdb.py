"""notes/08-tsdb.md 의 증거. 데이터 디렉터리/WAL/블록, status/tsdb 와 카디널리티, series/labels API, 백필, admin API(snapshot/delete_series/clean_tombstones), retention, out-of-order."""
import json
import subprocess
import time
import uuid

import pytest
from prometheus_client import Gauge
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector

from conftest import PROM_URL, docker_exec, wait_for

C = "learn-prometheus"


def ls(path):
    return docker_exec(C, "ls", "-1", path).stdout.split()


def blocks():
    return [d for d in ls("/prometheus") if len(d) == 26 and d[0] == "0"]      # ULID 디렉터리


def meta(block):
    return json.loads(docker_exec(C, "cat", f"/prometheus/{block}/meta.json").stdout)


def aligned(hours_ago, span=3600):
    """2시간 블록 경계에 맞춘 시작 시각 (한 블록 안에 들어가도록).
    이전 실행이 남긴 블록과 범위가 겹치면 2시간씩 더 과거로 간다: 겹치는 블록은 수직 압축으로 합쳐져 ULID 가 바뀐다."""
    now = int(time.time())
    ranges = [(meta(b)["minTime"], meta(b)["maxTime"]) for b in blocks()]
    start = (now // 7200) * 7200 - hours_ago * 3600
    while any(lo < (start + span) * 1000 and start * 1000 < hi for lo, hi in ranges):
        start -= 7200
    return start


def backfill(prom, name, start, end, step=60, labels='k="x"'):
    """OpenMetrics 텍스트를 promtool 로 블록으로 만들어 데이터 디렉터리에 넣는다. 돌려주는 값은 새로 생긴 블록 ULID 들.
    블록은 2시간 경계로 잘리므로 구간이 경계를 걸치면 블록이 둘 생긴다."""
    before = set(blocks())
    lines = [f"# TYPE {name} gauge"]
    i = 0
    for ts in range(int(start), int(end) + 1, step):
        lines.append(f"{name}{{{labels}}} {i} {ts}")
        i += 1
    lines.append("# EOF")
    local = f"/tmp/claude-1000/bf-{uuid.uuid4().hex[:8]}.txt"
    open(local, "w").write("\n".join(lines) + "\n")
    subprocess.run(["docker", "cp", local, f"{C}:/tmp/bf.txt"], check=True, capture_output=True)
    r = docker_exec(C, "promtool", "tsdb", "create-blocks-from", "openmetrics", "/tmp/bf.txt", "/prometheus")
    assert "BLOCK ULID" in r.stdout
    return sorted(set(blocks()) - before)


def test_data_dir_layout_and_wal(prom):
    top = ls("/prometheus")
    assert {"wal", "chunks_head", "lock", "queries.active"} <= set(top)
    wal = ls("/prometheus/wal")
    assert all(len(w) == 8 and w.isdigit() or w.startswith("checkpoint.") for w in wal)   # 세그먼트 파일(8자리) + 체크포인트 디렉터리
    assert prom.value('prometheus_tsdb_wal_segment_current{job="prometheus"}') >= 0
    # 아직 2시간이 안 지나 head 만 있고 블록은 없을 수 있다. 블록은 head 가 min-block-duration(2h) 의 1.5배를 채우면 잘린다
    flags = prom.get("/api/v1/status/flags")
    assert flags["storage.tsdb.min-block-duration"] == "2h"
    assert flags["storage.tsdb.max-block-duration"] == "4h48m"                 # 기본값은 retention 의 10% (2d → 4h48m), 상한 31d


def test_status_tsdb_and_cardinality(prom, metrics_app):
    st = prom.get("/api/v1/status/tsdb")
    assert set(st["headStats"]) >= {"numSeries", "numLabelPairs", "chunkCount", "minTime", "maxTime"}
    assert len(st["seriesCountByMetricName"]) == 10 and "__name__" in {x["name"] for x in st["labelValueCountByLabelName"]}   # 기본 limit 10
    st = prom.get("/api/v1/status/tsdb", limit=50)
    assert {x["name"] for x in st["labelValueCountByLabelName"]} >= {"__name__", "instance", "job"}   # instance 는 Grafana/node_exporter 레이블에 밀려 10위 밖일 수 있다
    before = prom.value('prometheus_tsdb_head_series{job="prometheus"}')
    g = Gauge("learn_card_explode", "x", ["id"], registry=metrics_app.registry)
    for _ in range(2000):
        g.labels(uuid.uuid4().hex).set(1)
    prom.wait_value(f'count(learn_card_explode{{instance="{metrics_app.address}"}})', lambda v: v == 2000, timeout=20)
    prom.wait_value('prometheus_tsdb_head_series{job="prometheus"}', lambda v: v >= before + 2000, timeout=20)
    st = prom.get("/api/v1/status/tsdb", limit=5)
    assert next(x["value"] for x in st["seriesCountByMetricName"] if x["name"] == "learn_card_explode") >= 2000   # 이전 실행 잔재가 head 에 남아 더 클 수 있다
    assert next(x["value"] for x in st["labelValueCountByLabelName"] if x["name"] == "id") >= 2000   # 다른 id 레이블 값도 섞인다
    assert len(st["seriesCountByMetricName"]) == 5                                        # limit
    # 레지스트리에서 지워도(= 타깃이 더 이상 노출 안 함) head 의 시계열 수는 바로 줄지 않는다 (다음 head 압축 때 GC)
    metrics_app.registry.unregister(g)
    prom.wait_absent(f'learn_card_explode{{instance="{metrics_app.address}"}}', timeout=15)
    time.sleep(2)
    assert prom.value('prometheus_tsdb_head_series{job="prometheus"}') >= before + 2000


def test_series_labels_api(prom):
    s = prom.get("/api/v1/series", **{"match[]": 'up{job="prometheus"}'})
    assert s == [{"__name__": "up", "instance": "localhost:9090", "job": "prometheus"}]
    labels = prom.get("/api/v1/labels")
    assert {"__name__", "job", "instance", "le"} <= set(labels)
    assert set(prom.get("/api/v1/label/job/values")) >= {"prometheus", "learn-down", "node"}
    # match[] 로 좁히기, limit
    assert prom.get("/api/v1/label/job/values", **{"match[]": 'up{instance="localhost:9090"}'}) == ["prometheus"]
    assert len(prom.get("/api/v1/label/__name__/values", limit=3)) == 3
    assert prom.get("/api/v1/labels", **{"match[]": "job:up:sum"}) == ["__name__", "job"]
    # 시간 범위 밖이면 빈 결과
    t = time.time() - 10 * 24 * 3600
    assert prom.get("/api/v1/series", **{"match[]": "up", "start": t - 60, "end": t}) == []


def test_backfill_creates_block_that_is_picked_up_without_restart(prom):
    start = aligned(6); end = start + 3600                       # 2h 경계에 맞춘 6시간 전부터 1시간, 1분 간격 61 샘플
    new = backfill(prom, "learn_backfill", start, end)
    assert len(new) == 1
    m = meta(new[0])
    assert m["version"] == 1 and m["compaction"]["level"] == 1
    assert m["stats"].items() >= {"numSamples": 61, "numFloatSamples": 61, "numSeries": 1, "numChunks": 1}.items()
    assert m["minTime"] == start * 1000 and m["maxTime"] == end * 1000 + 1          # maxTime 은 배타 경계 = 마지막 샘플 + 1ms (2h 격자가 아니다)
    assert set(ls(f"/prometheus/{new[0]}")) == {"chunks", "index", "meta.json", "tombstones"}
    # 다음 블록 리로드(≤1분) 때 읽힌다
    v = wait_for(lambda: prom.query("learn_backfill", time_=end) or None, timeout=120, what="backfilled data")
    assert v[0]["value"][1] == "60"
    assert prom.value("learn_backfill", time_=start) == 0.0
    assert prom.query("learn_backfill") == []                                    # 지금 시각엔 없다 (5시간 전 데이터)
    (m2,) = prom.query_range("learn_backfill", start, start + 600, 60)
    assert [float(v) for _, v in m2["values"]] == list(range(11))                # 결정적 과거 데이터
    r = docker_exec(C, "promtool", "tsdb", "list", "-r", "/prometheus")
    assert new[0] in r.stdout


def test_delete_series_is_tombstone_until_clean(prom):
    start = aligned(10); end = start + 3600
    (blk,) = backfill(prom, "learn_del", start, end)
    wait_for(lambda: prom.query("learn_del", time_=end) or None, timeout=120, what="block loaded")
    r = prom.api("/api/v1/admin/tsdb/delete_series", method="POST", params={"match[]": "learn_del"})
    assert r.status_code == 204
    assert prom.query("learn_del", time_=end) == []                              # 즉시 안 보인다
    assert blk in blocks()                                                       # 하지만 블록은 그대로 (tombstone 만)
    assert int(docker_exec(C, "stat", "-c", "%s", f"/prometheus/{blk}/tombstones").stdout) > 0
    r = prom.api("/api/v1/admin/tsdb/clean_tombstones", method="POST")
    assert r.status_code == 204
    wait_for(lambda: blk not in blocks(), timeout=60, what="block rewritten/removed")   # 전부 지워진 블록은 사라진다


def test_snapshot_includes_head(prom):
    """스냅샷 = 로드된 블록 하드링크 + head 를 잘라 만든 블록. 디스크에 있어도 아직 로드 안 된 블록은 빠진다."""
    r = prom.api("/api/v1/admin/tsdb/snapshot", method="POST").json()
    name = r["data"]["name"]
    snap = set(ls(f"/prometheus/snapshots/{name}"))
    on_disk = set(blocks())
    assert snap - on_disk and len(snap - on_disk) == 1                           # 디스크 블록은 같은 ULID 로(하드링크), head 는 새 ULID 블록 하나
    (head_blk,) = snap - on_disk
    hm = json.loads(docker_exec(C, "cat", f"/prometheus/snapshots/{name}/{head_blk}/meta.json").stdout)
    assert abs(hm["maxTime"] / 1000 - time.time()) < 300 and hm["stats"]["numSeries"] > 1000
    assert snap & on_disk                                                       # 로드된 디스크 블록도 들어 있다
    docker_exec(C, "rm", "-rf", f"/prometheus/snapshots/{name}")
    r = prom.api("/api/v1/admin/tsdb/snapshot", method="POST", params={"skip_head": "true"}).json()
    name2 = r["data"]["name"]
    assert set(ls(f"/prometheus/snapshots/{name2}")) <= on_disk                 # skip_head: 디스크 블록만
    docker_exec(C, "rm", "-rf", f"/prometheus/snapshots/{name2}")


def test_retention_deletes_old_blocks(prom):
    """retention 2d: 3일 전 블록을 넣으면 다음 리로드 때 통째로 삭제된다 (블록 단위)."""
    before = prom.value('prometheus_tsdb_time_retentions_total{job="prometheus"}')
    start = aligned(72)                                                         # 2h 경계에 맞춰야 블록이 하나만 생긴다
    (blk,) = backfill(prom, "learn_old", start, start + 600)
    wait_for(lambda: blk not in blocks(), timeout=120, what="old block deleted")
    prom.wait_value('prometheus_tsdb_time_retentions_total{job="prometheus"}', lambda v: v > before, timeout=30)
    assert prom.query("learn_old", time_=start + 300) == []


def test_out_of_order_sample_is_rejected_but_scrape_succeeds(prom, metrics_app):
    """타임스탬프가 뒤로 가는 샘플은 out-of-order 로 버려진다 (out_of_order_time_window 0). 스크레이프 자체는 성공."""
    state = {"ts": int(time.time()) - 10}

    class Rewind(Collector):
        def collect(self):
            g = GaugeMetricFamily("learn_ooo", "x")
            g.add_metric([], 1, timestamp=state["ts"])
            state["ts"] -= 1                                                    # 매 스크레이프마다 1초씩 과거로
            yield g
    metrics_app.registry.register(Rewind())
    before = prom.value('prometheus_target_scrapes_sample_out_of_order_total{job="prometheus"}')
    prom.wait_value('prometheus_target_scrapes_sample_out_of_order_total{job="prometheus"}', lambda v: v > before, timeout=20)
    assert prom.value(f'up{{instance="{metrics_app.address}"}}') == 1.0
    (t,) = [t for t in prom.targets("learn-app") if t["labels"]["instance"] == metrics_app.address]
    assert t["health"] == "up"
    # 너무 오래된(head 범위 밖) 타임스탬프는 out-of-bounds
    state["ts"] = int(time.time()) - 30 * 3600
    b2 = prom.value('prometheus_target_scrapes_sample_out_of_bounds_total{job="prometheus"}')
    prom.wait_value('prometheus_target_scrapes_sample_out_of_bounds_total{job="prometheus"}', lambda v: v > b2, timeout=20)


def test_promtool_tsdb_analyze(prom):
    """promtool tsdb analyze: 블록(기본 최신) 의 카디널리티 통계."""
    start = aligned(8)
    (blk,) = backfill(prom, "learn_an", start, start + 3600, labels='k="x",big="1"')   # OpenMetrics 는 레이블 사이 공백 불허
    r = docker_exec(C, "promtool", "tsdb", "analyze", "/prometheus", blk)
    assert f"Block ID: {blk}" in r.stdout and "Series: 1" in r.stdout
    assert "Highest cardinality labels" in r.stdout and "Most common label pairs" in r.stdout
    prom.api("/api/v1/admin/tsdb/delete_series", method="POST", params={"match[]": "learn_an"})
    prom.api("/api/v1/admin/tsdb/clean_tombstones", method="POST")
