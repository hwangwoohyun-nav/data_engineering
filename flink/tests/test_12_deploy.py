"""notes/12-deploy.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.

k8s 테스트는 kind 클러스터(kind-learn, LEARN_KUBE_CONTEXT 로 변경) + Flink Kubernetes Operator(CRD) + apache/flink:2.4.0-java17
이미지(kind load) 가 없으면 skip. 네임스페이스 learn-flink-12 를 만들고 지운다.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

TOPIC = Path(__file__).resolve().parent.parent
MANIFESTS = TOPIC / "manifests" / "12-deploy"
CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
IMAGE = "apache/flink:2.4.0-java17"
NS = "learn-flink-12"

CONF_PROBE = """
from pyflink.common import Configuration
from pyflink.datastream import StreamExecutionEnvironment
env = StreamExecutionEnvironment.get_execution_environment()
conf = env._j_stream_execution_environment.getConfiguration().toMap()
print("RESULT", env.get_parallelism(), conf.get("pipeline.name"), conf.get("learn.source"))
conf_obj = Configuration()
conf_obj.set_string("parallelism.default", "5")
env = StreamExecutionEnvironment.get_execution_environment(conf_obj)
before = env.get_parallelism()
env.set_parallelism(7)
print("RESULT2", before, env.get_parallelism(), env._j_stream_execution_environment.getConfiguration().toMap().get("parallelism.default"))
"""


def test_local_pyflink_does_not_read_flink_conf_dir_but_code_overrides_configuration(tmp_path):
    conf_dir = tmp_path / "conf"
    conf_dir.mkdir()
    (conf_dir / "config.yaml").write_text("parallelism:\n  default: 3\npipeline:\n  name: from-config-yaml\nlearn:\n  source: config-yaml\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYFLINK_")}
    env["FLINK_CONF_DIR"] = str(conf_dir)
    proc = subprocess.run([sys.executable, "-c", CONF_PROBE], capture_output=True, text=True, timeout=180, env=env)
    assert proc.returncode == 0, proc.stderr[-1500:]
    lines = {l.split()[0]: l.split()[1:] for l in proc.stdout.splitlines() if l.startswith("RESULT")}
    assert lines["RESULT"] == [str(os.cpu_count()), "None", "None"]       # config.yaml 은 로컬 env 에 안 들어온다: 병렬도 = 코어 수
    assert lines["RESULT2"] == ["5", "7", "7"]                             # Configuration < 코드(set_parallelism)


def kubectl(*args, check=True, timeout=120):
    r = subprocess.run(["kubectl", "--context", CONTEXT, *args], capture_output=True, text=True, timeout=timeout)
    if check:
        assert r.returncode == 0, r.stderr[-2000:]
    return r.stdout


def status(kind, name):
    return json.loads(kubectl("get", "-n", NS, kind, name, "-o", "json")).get("status", {})


def wait_until(fn, timeout, every=2.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(every)
    raise AssertionError(f"timeout {timeout}s: last={value!r}")


def pods(prefix):
    out = kubectl("get", "pods", "-n", NS, "-o", "jsonpath={range .items[*]}{.metadata.name} {.status.phase}{'\\n'}{end}")
    return sorted(l for l in out.splitlines() if l.startswith(prefix))


@pytest.fixture(scope="module")
def k8s_ns():
    if shutil.which("kubectl") is None or subprocess.run(["kubectl", "config", "get-contexts", CONTEXT],
                                                         capture_output=True).returncode != 0:
        pytest.skip(f"kube context {CONTEXT} 없음")
    if kubectl("get", "crd", "flinkdeployments.flink.apache.org", check=False) == "":
        pytest.skip("Flink Kubernetes Operator 가 없다 (README 의 helm install 참고)")
    if subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True).returncode != 0:
        pytest.skip(f"docker image {IMAGE} 없음 (docker pull {IMAGE} && kind load docker-image {IMAGE} --name learn)")
    kubectl("delete", "namespace", NS, "--ignore-not-found", "--wait=true", timeout=300)
    kubectl("create", "namespace", NS)
    kubectl("apply", "-n", NS, "-f", str(MANIFESTS / "rbac.yaml"))
    yield NS
    kubectl("delete", "namespace", NS, "--wait=false")


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class PortForward:
    def __init__(self, service):
        self.port = free_port()
        self.proc = subprocess.Popen(["kubectl", "--context", CONTEXT, "port-forward", "-n", NS, f"svc/{service}", f"{self.port}:8081"],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def get(self, path):
        for _ in range(20):
            try:
                return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=5).read())
            except Exception:
                time.sleep(0.5)
        raise AssertionError(f"port-forward 실패: {path}")

    def close(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)


def test_application_mode_one_cr_becomes_cluster_plus_job(k8s_ns):
    kubectl("apply", "-n", NS, "-f", str(MANIFESTS / "application.yaml"))
    kubectl("wait", "-n", NS, "--for=condition=Running", "flinkdeployment/app-example", "--timeout=240s", timeout=260)
    st = status("flinkdeployment", "app-example")
    assert (st["lifecycleState"], st["jobManagerDeploymentStatus"], st["jobStatus"]["state"]) == ("STABLE", "READY", "RUNNING")
    assert len(pods("app-example-taskmanager")) == 1 and len(pods("app-example-")) == 2     # JM 파드 1 + TM 파드 1

    pf = PortForward("app-example-rest")
    try:
        conf = {e["key"]: e["value"] for e in pf.get("/jobmanager/config")}
        assert conf["learn.source"] == "flinkConfiguration"                                 # CR 의 flinkConfiguration → 클러스터 설정
        assert conf["parallelism.default"] == "2" and conf["taskmanager.numberOfTaskSlots"] == "2"   # job.parallelism → parallelism.default
        assert conf["kubernetes.namespace"] == NS and conf["kubernetes.cluster-id"] == "app-example"
        job = pf.get(f"/jobs/{st['jobStatus']['jobId']}")
        assert job["state"] == "RUNNING" and {v["parallelism"] for v in job["vertices"]} == {2}
        overview = pf.get("/overview")
        assert (overview["taskmanagers"], overview["slots-total"], overview["slots-available"]) == (1, 2, 0)   # 슬롯 2개를 꽉 채웠다
    finally:
        pf.close()


def test_suspend_removes_all_pods_and_resume_starts_a_new_job(k8s_ns):
    old = status("flinkdeployment", "app-example")["jobStatus"]["jobId"]
    kubectl("patch", "-n", NS, "flinkdeployment", "app-example", "--type=merge", "-p", '{"spec":{"job":{"state":"suspended"}}}')
    st = wait_until(lambda: (lambda s: s if s["lifecycleState"] == "SUSPENDED" else None)(status("flinkdeployment", "app-example")), 120)
    assert st["jobManagerDeploymentStatus"] == "MISSING"
    assert wait_until(lambda: not pods("app-example-") or None, 120)                        # 파드가 전부 사라진다
    kubectl("patch", "-n", NS, "flinkdeployment", "app-example", "--type=merge", "-p", '{"spec":{"job":{"state":"running"}}}')
    kubectl("wait", "-n", NS, "--for=condition=Running", "flinkdeployment/app-example", "--timeout=240s", timeout=260)
    new = status("flinkdeployment", "app-example")["jobStatus"]["jobId"]
    assert new != old                                                                        # stateless: 새 잡 (상태 없이)


def test_session_mode_cluster_has_no_taskmanager_until_a_job_is_submitted(k8s_ns):
    kubectl("apply", "-n", NS, "-f", str(MANIFESTS / "session-cluster.yaml"))
    kubectl("wait", "-n", NS, "--for=jsonpath={.status.jobManagerDeploymentStatus}=READY", "flinkdeployment/session-cluster",
            "--timeout=240s", timeout=260)
    st = status("flinkdeployment", "session-cluster")
    assert st["lifecycleState"] == "STABLE" and st["jobStatus"].get("state") in (None, "")  # 잡이 없다
    assert pods("session-cluster-taskmanager") == []                                          # TM 은 잡이 슬롯을 요구할 때 만든다

    kubectl("apply", "-n", NS, "-f", str(MANIFESTS / "session-job.yaml"))
    st = wait_until(lambda: (lambda s: s if s.get("jobStatus", {}).get("state") == "RUNNING" else None)(status("flinksessionjob", "session-job")), 240)
    assert st["lifecycleState"] == "STABLE" and len(pods("session-cluster-taskmanager")) == 1
    pf = PortForward("session-cluster-rest")
    try:
        assert [j["name"] for j in pf.get("/jobs/overview")["jobs"] if j["state"] == "RUNNING"] == ["CarTopSpeedWindowingExample"]
    finally:
        pf.close()
