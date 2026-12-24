"""notes/08-resource-requests.md 의 증거: 최소 할당 올림, 최대 할당 초과, vcore 도 자원, 물리 메모리 초과 kill, 자원이 차면 대기."""
import re
import subprocess
import threading
import time

import pytest

from conftest import (EXAMPLES_JAR, NN_CONTAINER, app_id_from_output, docker_exec, hadoop, hs_get, refresh_queues, rm_app, rm_get,
                      set_cs_property, unique, wait_app, wait_for)

DSHELL_JAR = "/opt/hadoop/share/hadoop/yarn/hadoop-yarn-applications-distributedshell-3.5.0.jar"


def dshell_args(name, command, containers, memory, vcores=1):
    how = ["-shell_script", command[len("script:"):]] if command.startswith("script:") else ["-shell_command", command]
    return ["yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, *how, "-num_containers", str(containers),
            "-container_memory", str(memory), "-container_vcores", str(vcores), "-appname", name]


def run_dshell_watching(command, containers, memory, vcores=1, interval=0.5):
    """command 가 "script:<경로>" 면 클라이언트 로컬 스크립트를 -shell_script 로 배포해 돌린다."""
    """앱을 돌리면서 RM 의 allocatedMB/allocatedVCores/runningContainers 최대값을 기록한다. (app, peaks)"""
    name = unique("learn08")
    peaks = {"allocatedMB": 0, "allocatedVCores": 0, "runningContainers": 0}
    stop = threading.Event()

    def poll():
        while not stop.is_set():
            for a in rm_get("/apps", applicationTypes="YARN").get("apps", {}).get("app") or []:
                if a["name"] == name:
                    for k in peaks:
                        peaks[k] = max(peaks[k], a[k])
            time.sleep(interval)

    t = threading.Thread(target=poll, daemon=True)
    t.start()
    p = hadoop(*dshell_args(name, command, containers, memory, vcores), check=False)
    app = wait_app(app_id_from_output(p.stdout + p.stderr))
    time.sleep(1)
    stop.set()
    t.join()
    return app, peaks, p


def test_requests_are_rounded_up_to_the_minimum_allocation():
    assert hadoop("hdfs", "getconf", "-confKey", "yarn.scheduler.minimum-allocation-mb").stdout.strip() == "256"
    app, peaks, _ = run_dshell_watching("sleep 6", containers=1, memory=1000)
    assert app["finalStatus"] == "SUCCEEDED"
    assert peaks["allocatedMB"] == 256 + 1024                # AM(10MB 요청 → 256) + 1000 → 1024
    app, peaks, _ = run_dshell_watching("sleep 6", containers=1, memory=100)
    assert peaks["allocatedMB"] == 256 + 256                 # 100 → 256


def test_vcores_are_a_resource_too():
    app, peaks, _ = run_dshell_watching("sleep 6", containers=2, memory=256, vcores=3)
    assert peaks["allocatedVCores"] == 1 + 2 * 3 and peaks["allocatedMB"] == 256 * 3
    # 오해 → 실제: 최대 할당(2048MB, 4 vcores) 을 넘는 분산 셸 요청은 오류 없이 최대값으로 잘려(normalize) 할당된다
    app, peaks, p = run_dshell_watching("sleep 6", containers=1, memory=3000, vcores=9)
    assert app["finalStatus"] == "SUCCEEDED"
    assert peaks["allocatedMB"] == 256 + 2048 and peaks["allocatedVCores"] == 1 + 4


def test_mapreduce_request_above_maximum_allocation_is_rejected():
    """MapReduce 의 AM 은 맵 요구량이 클러스터 최대를 넘으면 스스로 잡을 죽인다 (오해 → 실제: RM 의 InvalidResourceRequestException 이 아니다)."""
    p = hadoop("hadoop", "jar", EXAMPLES_JAR, "pi", "-D", "mapreduce.map.memory.mb=3000", "1", "1", check=False)
    assert p.returncode != 0
    app = wait_app(app_id_from_output(p.stdout + p.stderr))
    assert (app["state"], app["finalStatus"]) == ("FINISHED", "KILLED")
    assert "The required MAP capability is more than the supported max container capability in the cluster. Killing the Job." in app["diagnostics"]
    assert "mapResourceRequest: <memory:3000, vCores:1> maxContainerCapability:<memory:2048, vCores:4>" in app["diagnostics"]
    # AM 컨테이너 자체가 너무 크면 제출 단계에서 RM 이 거부한다
    p = hadoop("hadoop", "jar", EXAMPLES_JAR, "pi", "-D", "yarn.app.mapreduce.am.resource.mb=3000", "1", "1", check=False)
    assert p.returncode != 0
    assert "InvalidResourceRequestException" in p.stdout + p.stderr and "greater than maximum allowed allocation" in p.stdout + p.stderr
    # 정상 크기는 JobHistory 의 잡 설정에서 확인된다
    p = hadoop("hadoop", "jar", EXAMPLES_JAR, "pi", "-D", "mapreduce.map.memory.mb=1024", "1", "1")
    job_id = app_id_from_output(p.stdout + p.stderr).replace("application_", "job_")
    conf = {c["name"]: c["value"] for c in hs_get(f"/mapreduce/jobs/{job_id}/conf")["conf"]["property"]}
    assert (str(conf["mapreduce.map.memory.mb"]), str(conf["mapreduce.reduce.memory.mb"])) == ("1024", "512")   # JSON 에선 숫자로 온다


def test_container_exceeding_physical_memory_is_killed():
    """256MB 컨테이너에서 600MB 를 잡으면 노드매니저의 모니터(3 초 간격) 가 죽인다."""
    assert hadoop("hdfs", "getconf", "-confKey", "yarn.nodemanager.pmem-check-enabled").stdout.strip() == "true"
    hog = "#!/bin/bash\npython3 -c 'import time; b = b\"x\" * (600 * 1024 * 1024); time.sleep(30)'\n"
    docker_exec(NN_CONTAINER, "bash", "-c", "cat > /tmp/hog.sh", input=hog)
    assert hadoop("bash", "-n", "/tmp/hog.sh").returncode == 0
    app, peaks, p = run_dshell_watching("script:/tmp/hog.sh", containers=1, memory=256)
    assert (app["state"], app["finalStatus"]) == ("FINISHED", "FAILED")
    d = app["diagnostics"]
    assert "beyond the 'PHYSICAL' memory limit" in d and "of 256 MB physical memory used" in d
    assert "Killing container" in d
    assert "Container killed on request. Exit code is 143" in d          # SIGTERM(143), -104 가 아니다
    assert app["elapsedTime"] < 30000                        # sleep 30 이 끝나기 전에 죽었다


def test_when_the_cluster_is_full_containers_wait():
    """8192MB / 256MB = 32 컨테이너가 상한. 40 개를 요청하면 동시에 최대 32(AM 포함) 만 돌고 나머지는 앞이 끝나야 들어간다."""
    # 오해 → 실제: 먼저 걸리는 건 클러스터가 아니라 큐의 유저 한도다. default 60% × user-limit-factor 1 = 4915MB → 컨테이너 하나 넘겨 20 개(5120MB)
    # 스케줄러는 노드 heartbeat(1 초) 마다 배정하므로 꽉 차는 데 십수 초가 걸린다. 컨테이너가 그보다 오래 살아야 한다
    app, peaks, _ = run_dshell_watching("sleep 25", containers=40, memory=256, interval=0.3)
    assert app["finalStatus"] == "SUCCEEDED"
    assert peaks["runningContainers"] == 20 and peaks["allocatedMB"] == 5120
    assert app["elapsedTime"] >= 50000                       # 최소 두 바퀴(25 초 × 2)
    # 유저 한도를 풀면(factor 2 → 120%, 상한 100% 에 걸림) 8192MB / 256MB = 32 개가 상한이다
    set_cs_property("yarn.scheduler.capacity.root.default.user-limit-factor", "2")
    refresh_queues()
    try:
        app, peaks, _ = run_dshell_watching("sleep 25", containers=40, memory=256, interval=0.3)
        assert app["finalStatus"] == "SUCCEEDED"
        assert peaks["runningContainers"] == 32 and peaks["allocatedMB"] == 8192
    finally:
        set_cs_property("yarn.scheduler.capacity.root.default.user-limit-factor", "1")
        refresh_queues()
    m = rm_get("/metrics")["clusterMetrics"]
    assert m["allocatedMB"] == 0 and m["availableMB"] == 8192
