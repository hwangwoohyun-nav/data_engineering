"""notes/13-operations-observability.md 의 증거: asadm(info/summary/show statistics·config/manage config/-j), asinfo latencies·histogram·log-set·best-practices,
asconfig validate/convert, asbackup/asrestore(.asb 포맷·sindex/UDF 포함·복원 정책 기본/-g/-r/--unique·다른 네임스페이스), asbench, Prometheus exporter."""
import json
import os
import re
import subprocess
import time

import urllib.request

import aerospike
import pytest

from conftest import CONTAINER, MEM_NS, NS, ROOT, aql, docker, info, set_config, set_stats, sindex_list, tools, unique, wait_for

pytestmark = pytest.mark.usefixtures("server")


def asadm(cmd, *extra):
    return docker("exec", CONTAINER, "asadm", *extra, "-e", cmd)


def test_asadm_info_summary_show(client, setname):
    s = setname("13")
    for i in range(20):
        client.put((NS, s, i), {"a": i})
    out = asadm("info")                                                         # 네트워크/네임스페이스/오브젝트 표
    assert "Network Information" in out and "C-8.2.0.2" in out and "BB902001CAC4202" in out
    assert "Namespace Usage Information" in out and re.search(r"\btest\s*\|", out)
    summ = asadm("summary")
    assert re.search(r"Cluster Name\s*\|learn", summ) and re.search(r"Cluster Size\s*\|1", summ) and re.search(r"Server Version\s*\|C-8.2.0.2", summ)
    assert re.search(r"Namespaces Total\s*\|2", summ) and "Active Features" in summ
    assert re.search(r"objects\s*\|20", asadm(f"show statistics sets for test {s} like objects"))   # 'for <ns> <set>'
    assert re.search(r"nsup-period\s*\|5", asadm("show config namespace like nsup-period"))
    j = json.loads(asadm("show statistics namespace for test like ^objects$", "-j"))             # -j 로 JSON
    rec = j["groups"][0]["records"][0]
    assert rec["Node"]["raw"] == "9367c23daacc:3000" or rec["Node"]["raw"].endswith(":3000")
    assert rec["objects"]["raw"] == int(info(client, "namespace/test").split("objects=")[1].split(";")[0])
    # manage config = set-config. 동적 설정은 재시작 없이 바뀌고 설정 파일엔 안 남는다
    assert re.search(r"3000\|ok", asadm("manage config namespace test param nsup-threads to 2", "--enable"))
    assert "nsup-threads=2" in info(client, "get-config:context=namespace;id=test")
    set_config(client, "namespace;id=test", **{"nsup-threads": "1"})
    assert "nsup-threads=1" in info(client, "get-config:context=namespace;id=test")
    health = asadm("health")
    assert "WARNING" in health and "THP may be enabled" in health                 # 컨테이너라 OS 권고 위반이 보인다
    assert "thp-enabled" in info(client, "best-practices")                       # 같은 내용의 info 명령 (failed_best_practices=...)


def test_latency_histograms_and_log_levels(client, setname):
    s = setname("13")
    for i in range(300):
        client.put((NS, s, i), {"a": i})
        client.get((NS, s, i))
    time.sleep(0.5)
    names = [h.split(":")[0] for h in info(client, "latencies:").split(";")]
    assert "{test}-read" in names and "{test}-write" in names and "batch-index" in names and "{test}-si-query" in names
    w = wait_for(lambda: (lambda v: v if "," in v else None)(info(client, "latencies:hist={test}-write")), timeout=15, what="write slice")   # "{ns}-write:msec,ops/sec,>1ms%,>2ms%,..." — ticker(10초) 슬라이스라 비어 있으면 다음 틱까지 기다린다
    unit, ops, *pcts = w.split(":", 1)[1].split(",")
    assert unit == "msec" and float(ops) > 0 and len(pcts) == 17 and float(pcts[0]) < 100
    assert "ops/sec" in asadm("show latencies") and ">1ms" in asadm("show latencies")
    with pytest.raises(aerospike.exception.InvalidRequest, match="bad hist name"):
        info(client, "latencies:hist={test}-nope")
    # 상세(benchmarks) 히스토그램은 끄고 켠다. 켜도 latencies: 목록엔 안 나오고 ticker 로그의 histogram dump 로 본다
    assert "enable-benchmarks-read=false" in info(client, "get-config:context=namespace;id=test")
    set_config(client, "namespace;id=test", **{"enable-benchmarks-read": "true"})
    try:
        assert "enable-benchmarks-read=true" in info(client, "get-config:context=namespace;id=test")
        for i in range(50):
            client.get((NS, s, i))
        assert "{test}-read-start" not in info(client, "latencies:")
        with pytest.raises(aerospike.exception.InvalidRequest):
            info(client, "latencies:hist={test}-read-start")
        logs = wait_for(lambda: [l for l in docker_logs(15).splitlines() if "histogram dump: {test}-read-start" in l] or None, timeout=25, what="read-start dump")
        assert re.search(r"\{test\}-read-start \(\d+ total\) (msec|usec)", logs[-1])
    finally:
        set_config(client, "namespace;id=test", **{"enable-benchmarks-read": "false"})
    th = info(client, "histogram:namespace=test;type=ttl")                      # TTL/오브젝트 크기 분포
    assert th.startswith("units=seconds:hist-width=") and "buckets=" in th
    osz = info(client, "histogram:namespace=test;type=object-size")
    assert osz.startswith("units=bytes:") and re.search(r"\[64-128\)=\d+", osz)
    # 로그 레벨은 sink 별·context 별로 런타임에 바뀐다
    assert "nsup:INFO" in info(client, "log/0")
    assert info(client, "log-set:id=0;nsup=debug") == "ok"
    try:
        assert "nsup:DEBUG" in info(client, "log/0")
        lines = wait_for(lambda: [l for l in docker_logs(8).splitlines() if "DEBUG (nsup)" in l] or None, timeout=15, what="nsup debug log")
        assert "no eviction limit breached" in lines[-1]
    finally:
        assert info(client, "log-set:id=0;nsup=info") == "ok"
    assert "nsup:INFO" in info(client, "log/0")
    assert re.search(r"\{test\} objects: all \d+ master \d+", docker_logs(15))    # ticker-interval 10 초마다 요약


def docker_logs(since_sec):
    return subprocess.run(["docker", "logs", "--since", f"{since_sec}s", CONTAINER], capture_output=True, text=True).stderr


def test_asconfig_validate_and_convert(tmp_path):
    conf = ROOT / "config" / "single" / "aerospike.conf"
    assert tools("asconfig", "validate", "-a", "8.2.0", "/c.conf", volumes=[f"{conf}:/c.conf:ro"]) == ""     # 통과하면 출력 없음
    y = tools("asconfig", "convert", "-a", "8.2.0", "/c.conf", volumes=[f"{conf}:/c.conf:ro"])
    assert "namespaces:" in y and "nsup-period: 5" in y and "filesize: 2147483648" in y                   # 2G → 바이트
    bad = tmp_path / "bad.conf"
    bad.write_text(conf.read_text().replace("nsup-period 5", "nsup-period abc", 1) + "\nnamespace broken {\n}\n")
    out = tools("asconfig", "validate", "-a", "8.2.0", "/bad.conf", check=False, volumes=[f"{bad}:/bad.conf:ro"])
    assert "namespaces.test.nsup-period" in out and "Expected: integer" in out
    assert "namespaces.broken" in out and "storage-engine is required" in out


def test_asbackup_asrestore(client, setname, sindex):
    s = setname("13")
    for i in range(50):
        client.put((NS, s, i), {"i": i, "name": f"n{i}", "tags": [i, i + 1], "m": {"k": i}},
                   policy={"key": aerospike.POLICY_KEY_SEND if i % 2 else aerospike.POLICY_KEY_DIGEST, "ttl": 0 if i % 5 else 100000})
    idx = sindex(s, "i", aerospike.INDEX_INTEGER, "i")
    client.udf_put(str(ROOT / "udf" / "learn.lua"))
    d = f"bk-{unique('13')}"
    try:
        out = tools("asbackup", "-h", "aerospike", "-n", "test", "-s", s, "-d", f"/backup/{d}", service="asbackup")
        assert "Backed up 50 record(s), 1 secondary index(es), 1 UDF file(s)" in out
        files = os.listdir(ROOT / ".aerospike" / "backup" / d)
        assert files == ["test_00000.asb"]
        text = (ROOT / ".aerospike" / "backup" / d / files[0]).read_text()
        assert text.startswith("Version 3.1\n# namespace test\n# first-file\n")
        assert f"* i test {s} {idx} N 1 i N" in text and "* u L learn.lua" in text               # 메타: 인덱스/UDF 는 '*'
        assert text.count("+ n test\n") == 50 and text.count("+ k I ") == 25                     # 레코드는 '+' (키는 저장된 25개만)
        assert re.search(r"\+ d [A-Za-z0-9+/=]{28}\n\+ s " + s + r"\n\+ g 1\n\+ t \d+\n\+ b 4\n- I i \d+\n- S name \d+ n\d+\n- L tags ", text)
        assert "Estimated total backup file size" in tools("asbackup", "-h", "aerospike", "-n", "test", "-s", s, "--estimate", service="asbackup")
        client.truncate(NS, s, 0)
        client.index_remove(NS, idx)
        client.udf_remove("learn.lua")
        wait_for(lambda: set_stats(client, NS, s)["objects"] == "0" and idx not in sindex_list(client), timeout=10, what="truncate")
        out = tools("asrestore", "-h", "aerospike", "-n", "test", "-d", f"/backup/{d}", service="asbackup")
        assert "inserted 50: failed 0" in out and "Restoring UDF file learn.lua" in out
        wait_for(lambda: set_stats(client, NS, s)["objects"] == "50", timeout=10, what="restore")
        assert idx in sindex_list(client) and "learn.lua" in [u["name"] for u in client.udf_list()]
        _, meta, bins = client.get((NS, s, 3))
        assert bins == {"i": 3, "name": "n3", "tags": [3, 4], "m": {"k": 3}} and meta["gen"] == 1 and meta["ttl"] == aerospike.TTL_NEVER_EXPIRE
        assert 99000 < client.get((NS, s, 5))[1]["ttl"] <= 100000                               # TTL 은 만료 시각으로 보존
        assert client.get((NS, s, 3), policy={"key": aerospike.POLICY_KEY_SEND})[0][2] == 3
        assert aql(f"SELECT PK FROM test.{s} WHERE PK=2") and '"2"' not in aql(f"SELECT * FROM test.{s}")   # 짝수 키는 백업 전처럼 digest 만
        # 복원 정책: 기본은 generation 비교(백업이 더 오래됐으면 fresher 로 skip)
        out = tools("asrestore", "-h", "aerospike", "-n", "test", "-d", f"/backup/{d}", service="asbackup")
        assert "inserted 0: failed 50 (existed 0 , fresher 50)" in out
        client.put((NS, s, 3), {"changed": True})
        tools("asrestore", "-h", "aerospike", "-n", "test", "-d", f"/backup/{d}", service="asbackup")
        assert client.get((NS, s, 3))[2]["changed"] is True
        tools("asrestore", "-h", "aerospike", "-n", "test", "-d", f"/backup/{d}", "--no-generation", service="asbackup")
        assert client.get((NS, s, 3))[2] == {"i": 3, "name": "n3", "tags": [3, 4], "m": {"k": 3}, "changed": True}   # -g: 덮어쓰되 bin 은 병합
        tools("asrestore", "-h", "aerospike", "-n", "test", "-d", f"/backup/{d}", "--no-generation", "--replace", service="asbackup")
        assert client.get((NS, s, 3))[2] == {"i": 3, "name": "n3", "tags": [3, 4], "m": {"k": 3}}   # -g -r: 레코드 통째 교체
        client.remove((NS, s, 4))
        client.put((NS, s, 3), {"extra": 1})
        tools("asrestore", "-h", "aerospike", "-n", "test", "-d", f"/backup/{d}", "--unique", service="asbackup")
        assert client.exists((NS, s, 4))[1] is not None and client.get((NS, s, 3))[2]["extra"] == 1   # --unique: 없는 것만
        out = tools("asrestore", "-h", "aerospike", "-n", "test,mem", "-d", f"/backup/{d}", service="asbackup")    # 다른 네임스페이스로
        assert "inserted 50" in out and wait_for(lambda: set_stats(client, MEM_NS, s)["objects"] == "50", timeout=10, what="restore to mem")
    finally:
        client.udf_remove("learn.lua")
        subprocess.run(["rm", "-rf", str(ROOT / ".aerospike" / "backup" / d)])


def test_asbench(client, setname):
    s = setname("13")
    out = tools("asbench", "-h", "aerospike", "-n", "test", "-s", s, "-k", "2000", "-o", "I", "-w", "RU,50", "-z", "4", "-t", "3", "--latency")
    assert "Start 4 transaction threads" in out
    m = re.findall(r"write\(tps=(\d+) \(hit=\d+ miss=0\) timeouts=0 errors=0\) read\(tps=(\d+) \(hit=(\d+) miss=(\d+)\)", out)
    assert len(m) >= 3 and all(int(w) > 1000 and int(r) > 1000 for w, r, _, _ in m[:3])   # 마지막 줄은 종료 직전 잔여분
    assert int(m[0][3]) > 0 and int(m[-1][3]) == 0                                        # 처음엔 읽기 miss(아직 안 쓴 키), 2000 키가 다 쓰이면 0
    assert re.search(r"hdr: write \S+ \d+, \d+, \d+, \d+, \d+, \d+, \d+, \d+, \d+", out)   # HDR: min, max, 50/90/99/99.9/99.99 백분위 (us)
    assert set_stats(client, NS, s)["objects"] == "2000"


def test_prometheus_exporter(client, setname):
    s = setname("13")
    for i in range(7):
        client.put((NS, s, i), {"a": i})
    subprocess.run(["docker", "compose", "--profile", "tools", "up", "-d", "exporter"], cwd=ROOT, check=True, capture_output=True)
    try:
        body = wait_for(lambda: _scrape(), timeout=60, what="exporter metrics")
        lines = [l for l in body.splitlines() if l.startswith("aerospike_")]
        assert len(lines) > 1000
        objs = re.search(r'aerospike_namespace_objects\{[^}]*ns="test"[^}]*\} (\d+)', body).group(1)      # 네임스페이스 통계가 label 로
        assert int(objs) == int(info(client, "namespace/test").split("objects=")[1].split(";")[0])
        assert re.search(r'aerospike_sets_objects\{[^}]*set="' + s + r'"[^}]*\} 7', body)
        assert re.search(r'aerospike_node_stats_client_connections\{[^}]*\} \d+', body) and 'cluster_name="learn"' in body
        assert re.search(r'aerospike_latencies_read_ms_bucket\{[^}]*le="1"', body) or re.search(r"aerospike_latencies_read", body)
    finally:
        subprocess.run(["docker", "compose", "--profile", "tools", "rm", "-sf", "exporter"], cwd=ROOT, capture_output=True)


def _scrape():
    try:
        body = urllib.request.urlopen("http://127.0.0.1:19145/metrics", timeout=3).read().decode()
    except OSError:
        return None
    return body if "aerospike_namespace_objects" in body else None
