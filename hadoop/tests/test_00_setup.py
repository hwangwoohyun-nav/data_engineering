"""notes/00-setup.md 의 증거: 데몬 역할 분담, 환경변수→설정 파일, WebHDFS 2 단계 쓰기, 첫 MapReduce 잡."""
import json

import pytest

from conftest import (DATANODES, EXAMPLES_JAR, NN_CONTAINER, NODEMANAGERS, USER, app_id_from_output, docker_exec,
                      hadoop, hdfs_dfs, hs_get, nn_jmx, rm_get, wait_app)


def test_cluster_has_one_namenode_three_datanodes_two_nodemanagers(cluster):
    assert cluster["version"].startswith("3.5.0")
    assert set(cluster["live_datanodes"]) == {f"{ip}:9866" for ip in DATANODES.values()}
    assert cluster["active_nodemanagers"] == 2
    report = hadoop("hdfs", "dfsadmin", "-report").stdout
    assert "Live datanodes (3)" in report
    # YARN 자원 = 노드매니저 2 × (4096MB, 16 vcores). 데이터노드 수와는 무관하다.
    m = rm_get("/metrics")["clusterMetrics"]
    assert (m["totalMB"], m["totalVirtualCores"]) == (8192, 32)


def test_env_vars_become_xml_config_files():
    """hadoop.env 의 `HDFS-SITE.XML_dfs.replication=2` 가 hdfs-site.xml 이 되고 데몬이 그 값을 쓴다."""
    xml = docker_exec(NN_CONTAINER, "cat", "/opt/hadoop/etc/hadoop/hdfs-site.xml").stdout
    assert "<name>dfs.replication</name>" in xml and "<value>2</value>" in xml
    assert hadoop("hdfs", "getconf", "-confKey", "dfs.replication").stdout.strip() == "2"
    assert hadoop("hdfs", "getconf", "-confKey", "fs.defaultFS").stdout.strip() == "hdfs://namenode:8020"
    # 설정 안 한 키는 *-default.xml 의 기본값 (블록 128MB)
    assert hadoop("hdfs", "getconf", "-confKey", "dfs.blocksize").stdout.strip() == "134217728"


def test_namenode_keeps_metadata_only_datanodes_keep_blocks(webhdfs, workdir):
    webhdfs.write(f"{workdir}/hello.txt", b"hello hadoop\n")
    # NameNode 의 디렉터리엔 fsimage/edits 만 있고 블록(blk_*) 은 없다
    nn_files = docker_exec(NN_CONTAINER, "bash", "-c", "ls /data/name/current; ls /data/name/current | grep -c blk_ || true").stdout
    assert "VERSION" in nn_files and "fsimage" in nn_files
    assert nn_files.strip().splitlines()[-1] == "0"
    # 블록은 데이터노드의 /data/dn/current/BP-*/ 아래에 blk_<id> + .meta 로 놓인다
    found = 0
    for dn in DATANODES:
        out = docker_exec(f"learn-hadoop-{dn}", "bash", "-c", "find /data/dn/current -name 'blk_*' -not -name '*.meta' | wc -l").stdout
        found += int(out.strip())
    assert found >= 2  # dfs.replication=2 이므로 블록 하나가 두 데이터노드에 있다


def test_webhdfs_write_is_two_steps_namenode_then_datanode(webhdfs, workdir):
    """CREATE 는 NN 이 307 로 데이터노드 주소를 주고, 데이터는 그 데이터노드로 바로 보낸다."""
    path = f"{workdir}/two-step.txt"
    r1 = webhdfs.put(path, "CREATE", overwrite="true")
    assert r1.status_code == 307 and r1.content == b""
    location = r1.headers["Location"]
    dn_host = location.split("//", 1)[1].split(":", 1)[0]
    assert dn_host in DATANODES.values(), location
    assert ":9864/webhdfs/v1" in location  # 데이터노드 HTTP 포트
    import requests
    r2 = requests.put(location, data=b"abc", timeout=60)
    assert r2.status_code == 201
    # OPEN 도 같은 구조: NN 이 307 → 데이터노드가 바이트를 준다
    r3 = webhdfs.get(path, "OPEN")  # requests 가 307 을 따라간다
    assert r3.content == b"abc" and r3.history and r3.history[0].status_code == 307
    # 메타데이터 op 는 NN 이 바로 답한다 (리다이렉트 없음)
    st = webhdfs.status(path)
    assert (st["length"], st["replication"], st["owner"], st["type"]) == (3, 2, USER, "FILE")


def test_cli_and_webhdfs_and_fsspec_see_the_same_namespace(webhdfs, fs, workdir):
    webhdfs.write(f"{workdir}/a.txt", b"from webhdfs\n")
    hadoop("hdfs", "dfs", "-put", "-", f"{workdir}/b.txt", input="from cli\n")
    with fs.open(f"{workdir}/c.txt", "wb") as f:
        f.write(b"from fsspec\n")
    names = {s["pathSuffix"] for s in webhdfs.liststatus(workdir)}
    assert {"a.txt", "b.txt", "c.txt"} <= names
    assert hdfs_dfs("-cat", f"{workdir}/c.txt") == "from fsspec\n"
    assert fs.cat(f"{workdir}/b.txt") == b"from cli\n"
    ls = hdfs_dfs("-ls", workdir)
    # `-rw-r--r--   2 hadoop users  13 ... /learn/.../a.txt`: 두 번째 열이 복제 수
    line = next(l for l in ls.splitlines() if l.endswith("/a.txt"))
    assert line.split()[1] == "2" and line.split()[2] == USER


def test_first_mapreduce_job_runs_on_yarn_not_on_namenode(webhdfs):
    """pi 예제: 맵 2 개 → 리듀스 1 개. AM/태스크 컨테이너는 노드매니저에서 돈다."""
    p = hadoop("hadoop", "jar", EXAMPLES_JAR, "pi", "2", "10")
    assert "Estimated value of Pi is" in p.stdout
    app_id = app_id_from_output(p.stderr + p.stdout)
    app = wait_app(app_id)
    assert (app["state"], app["finalStatus"], app["applicationType"]) == ("FINISHED", "SUCCEEDED", "MAPREDUCE")
    # 오해 → 실제: 큐 이름은 "default" 가 아니라 전체 경로 "root.default" 로 나온다 (Capacity Scheduler)
    assert app["queue"] == "root.default"
    assert app["amHostHttpAddress"].split(":")[0] in NODEMANAGERS
    # JobHistoryServer 는 끝난 잡의 태스크 수를 안다
    job_id = app_id.replace("application_", "job_")
    job = hs_get(f"/mapreduce/jobs/{job_id}")["job"]
    assert (job["mapsTotal"], job["reducesTotal"], job["state"]) == (2, 1, "SUCCEEDED")
    # 잡의 입출력은 HDFS 의 사용자 홈 아래 임시 디렉터리였다 (끝나면 지워진다)
    assert webhdfs.status(f"/user/{USER}")["type"] == "DIRECTORY"


def test_safemode_and_jmx_expose_cluster_state():
    """NN 은 JMX 로 상태를 내놓는다. Safemode 가 빈 문자열이면 꺼진 것."""
    info = nn_jmx("NameNodeInfo")
    assert info["Safemode"] == ""
    assert len(json.loads(info["LiveNodes"])) == 3 and json.loads(info["DeadNodes"]) == {}
    assert hadoop("hdfs", "dfsadmin", "-safemode", "get").stdout.strip() == "Safe mode is OFF"
