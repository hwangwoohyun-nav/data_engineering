"""notes/06-yarn-architecture.md 의 증거: 분산 셸로 본 RM/NM/AM/컨테이너, 앱 상태 전이, 로그 집계, kill, 실패 전파."""
import re
import subprocess
import threading
import time

import pytest
import requests

from conftest import NN_CONTAINER, NODEMANAGERS, USER, app_id_from_output, hadoop, hdfs_dfs, rm_app, rm_get, unique, wait_app, wait_for

DSHELL_JAR = "/opt/hadoop/share/hadoop/yarn/hadoop-yarn-applications-distributedshell-3.5.0.jar"


def dshell(*extra, command="hostname", containers=2, memory=256, check=True):
    """분산 셸 앱을 제출하고 끝날 때까지 기다린다 (클라이언트가 폴링). (CompletedProcess, app_id)"""
    name = unique("learn06")
    p = hadoop("yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, "-shell_command", command, "-num_containers", str(containers),
               "-container_memory", str(memory), "-appname", name, *extra, check=check)
    return p, app_id_from_output(p.stdout + p.stderr)


def yarn_logs(app_id, *extra, containers=1):
    """로그 집계(노드매니저마다 따로 HDFS 에 올린다) 가 컨테이너 `containers` 개 분량 올라올 때까지 기다렸다가 `yarn logs` 출력을 돌려준다."""
    def ready():
        p = hadoop("yarn", "logs", "-applicationId", app_id, *extra, check=False)
        ids = set(re.findall(r"^Container: (container_\S+) on", p.stdout, re.M))
        return p.stdout if p.returncode == 0 and len(ids) >= containers else None
    return wait_for(ready, timeout=120, interval=2, what=f"로그 집계 (컨테이너 {containers} 개)")


def test_two_nodemanagers_report_resources_to_the_resourcemanager():
    nodes = rm_get("/nodes")["nodes"]["node"]
    assert sorted(n["nodeHostName"] for n in nodes) == sorted(NODEMANAGERS)
    for n in nodes:
        assert n["state"] == "RUNNING" and n["availMemoryMB"] + n["usedMemoryMB"] == 4096 and n["availableVirtualCores"] + n["usedVirtualCores"] == 16
        assert n["nodeHTTPAddress"] == f"{n['nodeHostName']}:8042"
    out = hadoop("yarn", "node", "-list").stdout
    assert "Total Nodes:2" in out
    # 노드매니저 자신의 REST 도 같은 숫자를 말한다 (컨테이너 IP 로 직접)
    info = requests.get(f"http://{NODEMANAGERS['nodemanager1']}:8042/ws/v1/node/info", timeout=10).json()["nodeInfo"]
    assert info["totalPmemAllocatedContainersMB"] == 4096 and info["totalVCoresAllocatedContainers"] == 16


def test_distributed_shell_runs_command_in_containers_on_nodemanagers():
    """셸 명령 하나를 컨테이너 2 개에서: 컨테이너는 AM 1 + 작업 2 = 3 개. 명령은 노드매니저에서 돈다 (hostname 출력)."""
    p, app_id = dshell(command="hostname", containers=2)
    assert "Application completed successfully" in p.stdout + p.stderr
    app = rm_app(app_id)
    assert (app["applicationType"], app["state"], app["finalStatus"]) == ("YARN", "FINISHED", "SUCCEEDED")
    assert app["user"] == USER and app["queue"] == "root.default"
    assert app["amHostHttpAddress"].split(":")[0] in NODEMANAGERS
    attempts = rm_get(f"/apps/{app_id}/appattempts")["appAttempts"]["appAttempt"]
    assert len(attempts) == 1 and attempts[0]["containerId"].endswith("_000001")   # AM 은 그 attempt 의 첫 컨테이너
    assert attempts[0]["nodeId"].split(":")[0] in NODEMANAGERS

    logs = yarn_logs(app_id, containers=3)
    containers = {c: host for c, host in re.findall(r"^Container: (container_\S+) on (\S+)", logs, re.M)}   # 로그 파일마다 한 줄씩 반복된다
    assert len(containers) == 3                                                    # AM + 2
    assert {host.split("_")[0] for host in containers.values()} <= set(NODEMANAGERS)
    assert any(c.endswith("_000001") for c in containers)                         # AM 컨테이너
    # 작업 컨테이너의 stdout 은 그 노드매니저의 hostname 이다
    stdout_logs = yarn_logs(app_id, "-log_files", "stdout", containers=2)   # AM 의 로그 파일 이름은 AppMaster.stdout 이라 빠진다
    hostnames = re.findall(r"^(nodemanager\d)$", stdout_logs, re.M)
    assert len(hostnames) == 2 and set(hostnames) <= set(NODEMANAGERS)
    # 집계된 로그는 HDFS 에 있다
    assert app_id in hdfs_dfs("-ls", "-R", "/tmp/yarn-logs")


def test_application_states_accepted_running_finished(webhdfs):
    """RM 에서 본 상태 전이. 클라이언트 제출 → ACCEPTED(큐에 들어감, AM 아직) → RUNNING(AM 등록) → FINISHED."""
    seen = []
    stop = threading.Event()
    found = {}

    def poll():
        while not stop.is_set():
            for a in rm_get("/apps", applicationTypes="YARN").get("apps", {}).get("app") or []:
                if found.get("name") and a["name"] == found["name"]:
                    if not seen or seen[-1] != a["state"]:
                        seen.append(a["state"])
            time.sleep(0.2)

    t = threading.Thread(target=poll, daemon=True)
    name = unique("learn06-states")
    found["name"] = name
    t.start()
    p = hadoop("yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, "-shell_command", "sleep 4", "-num_containers", "1",
               "-container_memory", "256", "-appname", name)
    app_id = app_id_from_output(p.stdout + p.stderr)
    wait_app(app_id)
    time.sleep(1)
    stop.set()
    t.join()
    order = [s for s in ["SUBMITTED", "ACCEPTED", "RUNNING", "FINISHED"] if s in seen]
    assert seen == order and "ACCEPTED" in seen and "RUNNING" in seen and seen[-1] == "FINISHED", seen
    app = rm_app(app_id)
    assert app["elapsedTime"] >= 4000 and app["memorySeconds"] > 0 and app["vcoreSeconds"] > 0


def test_kill_a_running_application():
    name = unique("learn06-kill")
    proc = subprocess.Popen(["docker", "exec", NN_CONTAINER, "yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, "-shell_command", "sleep 300",
                             "-num_containers", "1", "-container_memory", "256", "-appname", name],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    app = wait_for(lambda: next((a for a in (rm_get("/apps", applicationTypes="YARN").get("apps", {}).get("app") or [])
                                 if a["name"] == name and a["state"] == "RUNNING"), None), timeout=120, interval=1, what="RUNNING")
    app_id = app["id"]
    # 돌고 있는 동안 노드매니저 REST 에 컨테이너가 보인다
    def running_containers():
        out = []
        for ip in NODEMANAGERS.values():
            cs = requests.get(f"http://{ip}:8042/ws/v1/node/containers", timeout=10).json().get("containers") or {}
            out += [c for c in (cs.get("container") or []) if app_id.replace("application_", "") in c["id"] and c["state"] == "RUNNING"]
        return out
    assert len(wait_for(lambda: running_containers() if len(running_containers()) >= 2 else None, timeout=60, what="컨테이너 2 개 RUNNING")) == 2
    assert rm_app(app_id)["runningContainers"] == 2

    hadoop("yarn", "application", "-kill", app_id)
    app = wait_app(app_id)
    assert (app["state"], app["finalStatus"]) == ("KILLED", "KILLED")
    assert f"was killed by user {USER}" in app["diagnostics"]
    proc.communicate(timeout=120)
    assert proc.returncode != 0                                   # 클라이언트도 실패로 끝난다
    assert running_containers() == []
    out = hadoop("yarn", "application", "-list", "-appStates", "KILLED").stdout
    assert app_id in out


def test_container_failure_makes_the_application_fail():
    """명령이 0 이 아닌 코드로 끝나면 AM 이 실패로 보고하고 finalStatus 가 FAILED 다."""
    p, app_id = dshell(command="exit 3", containers=1, check=False)
    assert p.returncode != 0
    app = wait_app(app_id)
    assert (app["state"], app["finalStatus"]) == ("FINISHED", "FAILED")       # YARN 상태는 FINISHED, 앱이 말한 결과가 FAILED
    assert "desired = 1, completed = 1, allocated = 1, failed = 1" in app["diagnostics"] and "Exit code: 3" in app["diagnostics"]
