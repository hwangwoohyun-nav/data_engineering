"""notes/15-operations.md 의 증거: fs 스냅샷 저장소 등록/증분 스냅샷/복원(열린 인덱스 불가·rename·close 뒤 덮어쓰기), _cat API, 클러스터 설정(transient/persistent/기본값), 노드 통계·tasks, alerting monitor + notifications webhook."""
import json
import subprocess
import threading
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from opensearchpy import TransportError

from conftest import wait_for

SNAPSHOT_ROOT = "/usr/share/opensearch/snapshots"


@pytest.fixture(scope="module")
def repo(osc):
    name = "learn-repo-" + uuid.uuid4().hex[:8]
    osc.snapshot.create_repository(repository=name, body={"type": "fs", "settings": {"location": f"{SNAPSHOT_ROOT}/{name}", "compress": True}})
    yield name
    for s in osc.snapshot.get(repository=name, snapshot="_all")["snapshots"]:
        osc.snapshot.delete(repository=name, snapshot=s["snapshot"])
    osc.snapshot.delete_repository(repository=name)


def test_snapshot_and_restore(osc, repo, index):
    """스냅샷은 증분(같은 세그먼트 파일은 다시 안 쓴다), 복원은 같은 이름의 열린 인덱스엔 불가 → rename 하거나 close 한다."""
    assert osc.cluster.get_settings(include_defaults=True)["defaults"]["path"]["repo"] == [SNAPSHOT_ROOT]   # path.repo 에 없는 경로는 등록 거부
    with pytest.raises(TransportError) as e:
        osc.snapshot.create_repository(repository="learn-bad", body={"type": "fs", "settings": {"location": "/tmp/nope"}})
    assert e.value.error == "repository_exception"
    assert list(osc.snapshot.verify_repository(repository=repo)["nodes"].values())[0]["name"] == "os-single"
    name = index("snap", settings={"number_of_replicas": 0})
    osc.index(index=name, id="1", body={"v": 1}, refresh=True)
    s1 = osc.snapshot.create(repository=repo, snapshot="s1", body={"indices": name, "include_global_state": False}, wait_for_completion=True)["snapshot"]
    assert s1["state"] == "SUCCESS" and s1["shards"] == {"total": 1, "failed": 0, "successful": 1}
    osc.index(index=name, id="2", body={"v": 2}, refresh=True)
    s2 = osc.snapshot.create(repository=repo, snapshot="s2", body={"indices": name, "include_global_state": False}, wait_for_completion=True)["snapshot"]
    assert s2["state"] == "SUCCESS"
    stats = osc.snapshot.status(repository=repo, snapshot="s2")["snapshots"][0]["stats"]
    assert 0 < stats["incremental"]["file_count"] < stats["total"]["file_count"]                            # 증분: 첫 세그먼트는 s1 과 공유
    assert [s["snapshot"] for s in osc.snapshot.get(repository=repo, snapshot="_all")["snapshots"]] == ["s1", "s2"]
    assert [r["id"] for r in osc.cat.snapshots(repository=repo, format="json")] == ["s1", "s2"]
    with pytest.raises(TransportError) as e:                                                                # 열린 같은 이름 인덱스로는 복원 불가
        osc.snapshot.restore(repository=repo, snapshot="s1", body={"indices": name}, wait_for_completion=True)
    assert e.value.error == "snapshot_restore_exception"
    restored = name + "-restored"
    r = osc.snapshot.restore(repository=repo, snapshot="s1", body={"indices": name, "rename_pattern": "(.+)", "rename_replacement": "$1-restored"}, wait_for_completion=True)
    assert r["snapshot"]["indices"] == [restored]
    try:
        assert osc.count(index=restored)["count"] == 1 and osc.count(index=name)["count"] == 2
    finally:
        osc.indices.delete(index=restored)
    osc.indices.close(index=name)
    osc.snapshot.restore(repository=repo, snapshot="s1", body={"indices": name}, wait_for_completion=True)    # close 하면 제자리 복원(현재 내용은 사라진다)
    assert osc.count(index=name)["count"] == 1
    assert osc.snapshot.delete(repository=repo, snapshot="s1") == {"acknowledged": True}
    assert osc.count(index=name)["count"] == 1                                                              # 스냅샷 삭제는 복원된 인덱스에 영향 없음
    assert osc.snapshot.get(repository=repo, snapshot="s2")["snapshots"][0]["state"] == "SUCCESS"            # s1 과 공유하던 파일은 s2 를 위해 남는다


def test_cat_apis(osc, index):
    name = index("cat", settings={"number_of_replicas": 0, "number_of_shards": 2})
    osc.index(index=name, id="1", body={"v": 1}, refresh=True)
    row = osc.cat.indices(index=name, format="json", h="index,health,status,pri,rep,docs.count")[0]
    assert row == {"index": name, "health": "green", "status": "open", "pri": "2", "rep": "0", "docs.count": "1"}   # _cat 값은 전부 문자열
    assert osc.cat.indices(index=name, h="docs.count").strip() == "1"                                         # 기본은 텍스트(표)
    shards = osc.cat.shards(index=name, format="json", h="shard,prirep,state,node", s="shard")
    assert [(s["shard"], s["prirep"], s["state"]) for s in shards] == [("0", "p", "STARTED"), ("1", "p", "STARTED")]
    node = osc.cat.nodes(format="json", h="name,node.role,cluster_manager,heap.percent")[0]
    assert node["name"] == "os-single" and node["node.role"] == "dimr" and node["cluster_manager"] == "*"      # master 가 아니라 cluster_manager
    assert int(node["heap.percent"]) < 100
    pools = {p["name"]: p for p in osc.cat.thread_pool(thread_pool_patterns="search,write", format="json", h="name,active,queue,rejected")}
    assert set(pools) == {"search", "write"} and pools["write"]["rejected"] == "0"
    plugins = {p["component"] for p in osc.cat.plugins(format="json")}
    assert {"analysis-nori", "opensearch-security", "opensearch-knn", "opensearch-sql", "opensearch-index-management", "opensearch-alerting", "opensearch-ml"} <= plugins
    assert "disk.percent" in osc.cat.allocation(format="json")[0]
    assert osc.cat.health(format="json")[0]["status"] in ("green", "yellow")
    assert osc.cat.segments(index=name, format="json", h="segment,docs.count")[0]["docs.count"] == "1"


def test_cluster_settings_and_stats(osc):
    """설정 우선순위 transient > persistent > opensearch.yml > 기본값. transient 는 재시작하면 사라진다. 디스크 워터마크 85/90/95%."""
    defaults = osc.cluster.get_settings(include_defaults=True)["defaults"]
    assert defaults["cluster"]["routing"]["allocation"]["disk"]["watermark"] == {"low": "85%", "high": "90%", "flood_stage": "95%", "enable_for_single_data_node": "false"}
    assert defaults["cluster"]["routing"]["allocation"]["enable"] == "all"
    try:
        r = osc.cluster.put_settings(body={"transient": {"cluster.routing.allocation.enable": "primaries"}})
        assert r["transient"] == {"cluster": {"routing": {"allocation": {"enable": "primaries"}}}}
        assert osc.cluster.get_settings(include_defaults=True)["transient"]["cluster"]["routing"]["allocation"]["enable"] == "primaries"
        assert "enable" not in osc.cluster.get_settings(include_defaults=True)["defaults"]["cluster"]["routing"]["allocation"]       # 명시한 키는 defaults 에서 빠진다
    finally:
        assert osc.cluster.put_settings(body={"transient": {"cluster.routing.allocation.enable": None}})["transient"] == {}
    with pytest.raises(TransportError) as e:                                                              # 없는 설정 키
        osc.cluster.put_settings(body={"transient": {"cluster.nope": 1}})
    assert e.value.status_code == 400 and e.value.error == "settings_exception" and "not recognized" in e.value.info["error"]["reason"]
    with pytest.raises(TransportError) as e:                                                              # 정적 설정은 API 로 못 바꾼다
        osc.cluster.put_settings(body={"persistent": {"node.name": "x"}})
    assert e.value.status_code == 400
    stats = osc.nodes.stats(metric="jvm,fs,indices")["nodes"]
    n = list(stats.values())[0]
    assert 0 < n["jvm"]["mem"]["heap_used_percent"] < 100 and n["fs"]["total"]["free_in_bytes"] > 0 and n["indices"]["docs"]["count"] >= 0
    assert "cpu" in osc.nodes.hot_threads()[:400] or "Hot threads" in osc.nodes.hot_threads()[:400]
    tasks = osc.tasks.list(actions="cluster:monitor/*")["nodes"]
    assert any(t["action"].startswith("cluster:monitor/tasks/lists") for node in tasks.values() for t in node["tasks"].values())   # 자기 자신이 보인다
    pending = osc.cluster.pending_tasks()["tasks"]
    assert isinstance(pending, list)
    health = osc.cluster.health(level="indices")
    assert health["number_of_nodes"] == 1 and ".opendistro_security" in health["indices"]


class Receiver:
    def __init__(self, host, port):
        self.got = []
        got = self.got

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                got.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *a):
                pass
        self.srv = HTTPServer((host, port), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self):
        self.srv.shutdown()


@pytest.fixture(scope="module")
def receiver():
    try:
        gw = subprocess.run(["docker", "network", "inspect", "opensearch_default", "-f", "{{(index .IPAM.Config 0).Gateway}}"], capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception:
        gw = ""
    if not gw:
        pytest.skip("docker 네트워크 opensearch_default 가 없어 컨테이너 → 호스트 webhook 을 받을 수 없다")
    r = Receiver(gw, 19350)
    yield r, f"http://{gw}:19350/hook"
    r.close()


def test_alerting_monitor_and_notification(osc, index, receiver):
    """query-level monitor: 입력 검색 → 트리거 조건(painless, ctx.results) → 액션(notifications 채널, mustache 템플릿). _execute 로 즉시 실행하고 alert 상태 ACTIVE → COMPLETED 를 본다."""
    rcv, url = receiver
    u = uuid.uuid4().hex[:8]
    name = index("alert", settings={"number_of_replicas": 0})
    for i in range(3):
        osc.index(index=name, id=str(i), body={"level": "error" if i < 2 else "info"}, refresh=True)
    ch = osc.http.post("/_plugins/_notifications/configs", body={"config_id": f"learn-ch-{u}", "config": {"name": f"learn-ch-{u}", "config_type": "webhook", "is_enabled": True, "webhook": {"url": url}}})
    assert ch == {"config_id": f"learn-ch-{u}"}
    features = osc.http.get("/_plugins/_notifications/features")
    assert {"slack", "webhook", "email", "sns"} <= set(features["allowed_config_type_list"])
    monitor = {"type": "monitor", "name": f"learn-mon-{u}", "monitor_type": "query_level_monitor", "enabled": False,        # 스케줄 실행은 끄고 _execute 로만
               "schedule": {"period": {"interval": 1, "unit": "MINUTES"}},
               "inputs": [{"search": {"indices": [name], "query": {"size": 0, "query": {"term": {"level": "error"}}}}}],
               "triggers": [{"name": "too-many-errors", "severity": "1",
                             "condition": {"script": {"source": "ctx.results[0].hits.total.value > 1", "lang": "painless"}},
                             "actions": [{"name": "notify", "destination_id": ch["config_id"], "throttle_enabled": False,
                                          "message_template": {"source": '{"monitor":"{{ctx.monitor.name}}","errors":{{ctx.results.0.hits.total.value}}}', "lang": "mustache"}}]}]}
    mid = osc.http.post("/_plugins/_alerting/monitors", body=monitor)["_id"]
    try:
        ex = osc.http.post(f"/_plugins/_alerting/monitors/{mid}/_execute", params={"dryrun": "false"})
        assert ex["input_results"]["results"][0]["hits"]["total"]["value"] == 2 and ex["error"] is None
        trig = list(ex["trigger_results"].values())[0]
        assert trig["triggered"] is True and list(trig["action_results"].values())[0]["error"] is None
        wait_for(lambda: rcv.got, timeout=10, what="webhook 수신")
        assert rcv.got == [{"monitor": f"learn-mon-{u}", "errors": 2}]
        alerts = osc.http.get("/_plugins/_alerting/monitors/alerts", params={"monitorId": mid})["alerts"]
        assert [(a["state"], a["trigger_name"]) for a in alerts] == [("ACTIVE", "too-many-errors")]
        dry = osc.http.post(f"/_plugins/_alerting/monitors/{mid}/_execute", params={"dryrun": "true"})            # dryrun: 액션은 안 보낸다
        assert list(dry["trigger_results"].values())[0]["triggered"] is True and len(rcv.got) == 1
        osc.delete(index=name, id="0", refresh=True)                                                            # error 1 건 → 조건 거짓 → COMPLETED
        ex = osc.http.post(f"/_plugins/_alerting/monitors/{mid}/_execute", params={"dryrun": "false"})
        assert list(ex["trigger_results"].values())[0]["triggered"] is False
        alerts = osc.http.get("/_plugins/_alerting/monitors/alerts", params={"monitorId": mid})["alerts"]
        assert [a["state"] for a in alerts] == ["COMPLETED"] and len(rcv.got) == 1
    finally:
        osc.http.delete(f"/_plugins/_alerting/monitors/{mid}")
        osc.http.delete(f"/_plugins/_notifications/configs/{ch['config_id']}")
