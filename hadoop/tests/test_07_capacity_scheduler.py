"""notes/07-capacity-scheduler.md 의 증거: 큐 용량/최대 용량, 큐 지정 제출, 없는 큐, 최대 용량에 걸린 pending, refreshQueues, STOPPED."""
import subprocess
import time

import pytest

from conftest import NN_CONTAINER, docker_exec, hadoop, rm_app, rm_get, unique, wait_app, wait_for

DSHELL_JAR = "/opt/hadoop/share/hadoop/yarn/hadoop-yarn-applications-distributedshell-3.5.0.jar"
RM = "learn-hadoop-resourcemanager"
CS_XML = "/opt/hadoop/etc/hadoop/capacity-scheduler.xml"


def queues():
    return {q["queueName"]: q for q in rm_get("/scheduler")["scheduler"]["schedulerInfo"]["queues"]["queue"]}


def submit_sleep(queue, containers, seconds=120, memory=256):
    """분산 셸 `sleep` 앱을 백그라운드로 제출하고 (Popen, app) 를 돌려준다. app 은 RUNNING 또는 ACCEPTED 상태."""
    name = unique(f"learn07-{queue}")
    proc = subprocess.Popen(["docker", "exec", NN_CONTAINER, "yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, "-shell_command", f"sleep {seconds}",
                             "-num_containers", str(containers), "-container_memory", str(memory), "-queue", queue, "-appname", name],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    app = wait_for(lambda: next((a for a in (rm_get("/apps", applicationTypes="YARN").get("apps", {}).get("app") or [])
                                 if a["name"] == name and a["state"] in ("ACCEPTED", "RUNNING")), None), timeout=120, interval=1, what="제출")
    return proc, app


def kill(app_id):
    hadoop("yarn", "application", "-kill", app_id, check=False)
    wait_app(app_id)


def set_cs_property(name, value):
    """RM 컨테이너의 capacity-scheduler.xml 에서 속성 하나를 바꾸거나 추가한다 (한 줄 형식)."""
    line = f"<property><name>{name}</name><value>{value}</value></property>"
    script = (f"grep -q '<name>{name}</name>' {CS_XML} && sed -i 's#<property><name>{name}</name><value>[^<]*</value></property>#{line}#' {CS_XML} "
              f"|| sed -i 's#</configuration>#{line}\\n</configuration>#' {CS_XML}")
    docker_exec(RM, "bash", "-c", script)


def refresh():
    hadoop("yarn", "rmadmin", "-refreshQueues")


@pytest.fixture(scope="module", autouse=True)
def restore_scheduler_config():
    yield
    set_cs_property("yarn.scheduler.capacity.root.adhoc.maximum-capacity", "10")
    set_cs_property("yarn.scheduler.capacity.root.adhoc.state", "RUNNING")
    set_cs_property("yarn.scheduler.capacity.root.adhoc.user-limit-factor", "1")
    refresh()
    wait_for(lambda: queues()["adhoc"]["maxCapacity"] == 10.0 and queues()["adhoc"]["state"] == "RUNNING", what="설정 복원")


def test_queues_and_capacities_from_capacity_scheduler_xml(cluster):
    q = queues()
    assert set(q) == {"default", "batch", "adhoc"}
    assert [round(q[n]["capacity"]) for n in ("default", "batch", "adhoc")] == [60, 30, 10]
    assert [q[n]["maxCapacity"] for n in ("default", "batch", "adhoc")] == [100.0, 100.0, 10.0]
    assert all(q[n]["queuePath"] == f"root.{n}" and q[n]["state"] == "RUNNING" for n in q)
    assert rm_get("/scheduler")["scheduler"]["schedulerInfo"]["type"] == "capacityScheduler"
    out = hadoop("yarn", "queue", "-status", "batch").stdout
    assert "Capacity : 30.00%" in out and "Maximum Capacity : 100.00%" in out


def test_submit_to_a_queue_and_to_an_unknown_queue():
    p = hadoop("yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, "-shell_command", "true", "-num_containers", "1", "-container_memory", "256",
               "-queue", "batch", "-appname", unique("learn07-q"))
    from conftest import app_id_from_output
    app = wait_app(app_id_from_output(p.stdout + p.stderr))
    assert app["queue"] == "root.batch" and app["finalStatus"] == "SUCCEEDED"
    p = hadoop("yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, "-shell_command", "true", "-num_containers", "1", "-container_memory", "256",
               "-queue", "nope", "-appname", unique("learn07-nope"), check=False)
    # 분산 셸 클라이언트가 제출 전에 큐 목록을 확인해 거른다 (RM 까지 가면 "submitted … to unknown queue")
    assert p.returncode != 0 and "Queue nope not present in scheduler configuration" in (p.stdout + p.stderr)


def test_small_queue_stays_small_even_when_the_cluster_is_idle_but_default_grows():
    """adhoc(10%, max 10% = 819MB): AM 256 + 작업 컨테이너 2 개 = 768MB 에서 멈추고 나머지 2 개는 pending.
    default(60%, max 100%): 같은 요청이 전부(AM + 4 = 1280MB) 할당된다."""
    m = rm_get("/metrics")["clusterMetrics"]
    assert (m["totalMB"], m["totalVirtualCores"]) == (8192, 32)
    # DominantResourceCalculator: 메모리와 vcore 중 '지배적인' 비율로 용량을 센다. adhoc 10% = 819MB, 3.2 vcores
    eff = queues()["adhoc"]["maxEffectiveCapacity"]
    assert (eff["memory"], eff["vCores"]) == (819, 3)
    running = []
    try:
        proc_a, app_a = submit_sleep("adhoc", containers=4)
        running.append((app_a, proc_a))
        def adhoc_settled():
            a = rm_app(app_a["id"])
            return a if a["allocatedMB"] == 768 and a["runningContainers"] == 3 else None
        a = wait_for(adhoc_settled, timeout=90, interval=1, what="adhoc 768MB 에서 멈춤")
        time.sleep(5)                                                   # 더 받지 않는지 잠시 더 본다
        a = rm_app(app_a["id"])
        assert (a["allocatedMB"], a["allocatedVCores"], a["runningContainers"]) == (768, 3, 3)   # AM + 2
        assert a["queue"] == "root.adhoc"
        qa = queues()["adhoc"]
        assert 9 < qa["absoluteUsedCapacity"] <= 10 and qa["usedCapacity"] > 90   # 자기 용량 기준으론 거의 100%
        assert rm_get("/metrics")["clusterMetrics"]["pendingMB"] >= 512           # 컨테이너 2 개가 기다린다

        proc_d, app_d = submit_sleep("default", containers=4)
        running.append((app_d, proc_d))
        d = wait_for(lambda: (x := rm_app(app_d["id"])) and x["allocatedMB"] == 1280 and x, timeout=90, interval=1, what="default 1280MB")
        assert (d["allocatedMB"], d["runningContainers"]) == (1280, 5)
        qd = queues()["default"]
        assert 15 < qd["absoluteUsedCapacity"] < 16 and 25 < qd["usedCapacity"] < 27   # 1280/8192 = 15.6%, 60% 용량의 26%
    finally:
        for app, proc in running:
            kill(app["id"])
            proc.communicate(timeout=120)


def test_refresh_queues_changes_limits_without_restart():
    set_cs_property("yarn.scheduler.capacity.root.adhoc.maximum-capacity", "50")
    assert queues()["adhoc"]["maxCapacity"] == 10.0                           # 파일만 바꿔선 반영되지 않는다
    refresh()
    assert queues()["adhoc"]["maxCapacity"] == 50.0
    # 오해 → 실제: max-capacity 만 올려선 한 유저의 앱은 1280 이 아니라 1024MB 에 멈춘다. user-limit-factor(기본 1) 가
    # "유저 하나 ≤ 큐의 configured capacity × factor = 819MB" 로 막고, 그 한계는 컨테이너 하나만큼 넘을 수 있어 1024 다
    proc, app = submit_sleep("adhoc", containers=4)
    try:
        a = wait_for(lambda: (x := rm_app(app["id"])) and x["runningContainers"] == 4 and x, timeout=90, interval=1, what="adhoc 1024MB")
        time.sleep(5)
        assert rm_app(app["id"])["allocatedMB"] == 1024
        assert queues()["adhoc"]["userLimitFactor"] == 1.0
        set_cs_property("yarn.scheduler.capacity.root.adhoc.user-limit-factor", "5")
        refresh()
        # 돌고 있는 앱에도 바로 적용돼 나머지 컨테이너를 받는다: AM + 4 × 256 = 1280MB
        a = wait_for(lambda: (x := rm_app(app["id"])) and x["allocatedMB"] == 1280 and x, timeout=90, interval=1, what="adhoc 1280MB")
        assert a["runningContainers"] == 5
    finally:
        kill(app["id"])
        proc.communicate(timeout=120)
    # 용량 합이 100 이 아니면 refresh 가 거부되고 이전 설정이 유지된다
    set_cs_property("yarn.scheduler.capacity.root.adhoc.capacity", "20")
    p = hadoop("yarn", "rmadmin", "-refreshQueues", check=False)
    assert p.returncode != 0 and "Illegal capacity" in (p.stdout + p.stderr)
    assert round(queues()["adhoc"]["capacity"]) == 10
    set_cs_property("yarn.scheduler.capacity.root.adhoc.capacity", "10")


def test_stopped_queue_rejects_new_submissions():
    # 돌고 있는 앱이 있으면 STOPPED 가 아니라 DRAINING(새 제출만 막고 기존 앱은 끝까지) 이 된다
    proc, app = submit_sleep("adhoc", containers=1)
    set_cs_property("yarn.scheduler.capacity.root.adhoc.state", "STOPPED")
    refresh()
    assert queues()["adhoc"]["state"] == "DRAINING"
    kill(app["id"])
    proc.communicate(timeout=120)
    wait_for(lambda: queues()["adhoc"]["state"] == "STOPPED", timeout=60, what="STOPPED")
    p = hadoop("yarn", "jar", DSHELL_JAR, "-jar", DSHELL_JAR, "-shell_command", "true", "-num_containers", "1", "-container_memory", "256",
               "-queue", "adhoc", "-appname", unique("learn07-stopped"), check=False)
    assert p.returncode != 0 and "root.adhoc is STOPPED" in (p.stdout + p.stderr)
    set_cs_property("yarn.scheduler.capacity.root.adhoc.state", "RUNNING")
    refresh()
    assert queues()["adhoc"]["state"] == "RUNNING"
