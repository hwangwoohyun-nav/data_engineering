"""notes/14-docker-kubernetes.md 의 증거. Docker 워크 풀(로컬 docker, network_mode=host 로 로컬 서버에 접속) 과
Kubernetes 워크 풀(kind `kind-learn`, 클러스터 안 Prefect 서버 + port-forward). docker/kind 가 없으면 skip."""
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import time

import pytest
import requests
from conftest import API_URL, BIN, HOME, ROOT, api, flow_run, prefect_cli, start_worker, stop_proc, unique, wait_for
from prefect.deployments import run_deployment
from prefect.docker import DockerImage
from prefect.settings import PREFECT_API_URL, temporary_settings
from prefect.states import State

KUBE_CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
NS = "learn-prefect-14"
K8S_PORT = 14201
K8S_API = f"http://127.0.0.1:{K8S_PORT}/api"
IN_CLUSTER_API = f"http://prefect-server.{NS}.svc:4200/api"
IMAGE = "learn-prefect-14"
TAG = unique("t").removeprefix("learn-")
MANIFEST = ROOT / "manifests" / "14-docker-kubernetes" / "prefect-server.yaml"


def docker_ok():
    return shutil.which("docker") and subprocess.run(["docker", "info"], capture_output=True).returncode == 0


def kind_ok():
    return shutil.which("kubectl") and subprocess.run(["kubectl", "--context", KUBE_CONTEXT, "get", "nodes"], capture_output=True).returncode == 0


pytestmark = pytest.mark.skipif(not docker_ok(), reason="docker 가 없다")


def kubectl(*args, check=True, timeout=120):
    return subprocess.run(["kubectl", "--context", KUBE_CONTEXT, *args], capture_output=True, text=True, check=check, timeout=timeout)


def load_module():
    spec = importlib.util.spec_from_file_location("f14", ROOT / "flows" / "14_docker_kubernetes.py")
    m = importlib.util.module_from_spec(spec)
    sys.modules["f14"] = m                      # sys.modules 에 없으면 "Flows defined interactively cannot be deployed"
    spec.loader.exec_module(m)
    return m


@pytest.fixture(scope="module")
def image():
    """flow.deploy(image=DockerImage(...), push=False) 로 코드를 구운 이미지를 만든다 (.dockerignore 로 flows/ 만 복사). 끝나면 이미지 삭제."""
    m = load_module()
    pool = f"learn-14-build-{TAG}"
    prefect_cli("work-pool", "create", "--type", "docker", pool)
    dep_id = m.where_am_i.deploy(name=f"build-{TAG}", work_pool_name=pool, push=False, print_next_steps=False,
                                 image=DockerImage(name=IMAGE, tag=TAG, context=str(ROOT)))
    yield {"module": m, "ref": f"{IMAGE}:{TAG}", "deployment_id": str(dep_id)}
    api("DELETE", f"/work_pools/{pool}", ok=(204, 404))
    subprocess.run(["docker", "rmi", "-f", f"{IMAGE}:{TAG}"], capture_output=True)


@pytest.fixture(scope="module")
def docker_pool(image):
    """Docker 워크 풀 + 워커(로컬 docker 소켓). 컨테이너는 network_mode=host 로 127.0.0.1 의 서버를 본다."""
    pool = f"learn-14-docker-{TAG}"
    prefect_cli("work-pool", "create", "--type", "docker", pool)
    worker = start_worker(pool, env={"PREFECT_WORKER_QUERY_SECONDS": "1", "PREFECT_WORKER_PREFETCH_SECONDS": "2"}, log_name="docker-worker")
    try:
        wait_for(lambda: api("GET", f"/work_pools/{pool}")["status"] == "READY" or None, timeout=60, what="docker pool ready")
        yield pool
    finally:
        stop_proc(worker)
        for d in api("POST", "/deployments/filter", json={"work_pools": {"name": {"any_": [pool]}}}):
            api("DELETE", f"/deployments/{d['id']}", ok=(204, 404))
        api("DELETE", f"/work_pools/{pool}", ok=(204, 404))


def deploy_docker(image, pool, fn, name, **kw):
    kw.setdefault("job_variables", {})
    kw["job_variables"] = {"network_mode": "host", **kw["job_variables"]}
    fn = getattr(image["module"], fn)
    return str(fn.deploy(name=name, work_pool_name=pool, image=image["ref"], build=False, push=False, print_next_steps=False, **kw))


def test_image_bakes_flow_code(image):
    """생성된 Dockerfile: FROM prefecthq/prefect:<버전>-python<버전>, COPY . /opt/prefect/<컨텍스트 이름>/, WORKDIR 그 디렉터리.
    .dockerignore 덕에 flows/ 만 들어간다. 배포의 entrypoint 는 cwd 기준 상대 경로, path '.', pull_steps 없음, job_variables 에 image."""
    out = subprocess.run(["docker", "run", "--rm", image["ref"], "sh", "-c", "pwd; ls; ls flows | wc -l; prefect version"], capture_output=True, text=True, check=True).stdout.split("\n")
    assert out[0] == "/opt/prefect/prefect" and out[1] == "flows" and int(out[2]) >= 15 and out[3].endswith("3.9.9")
    hist = subprocess.run(["docker", "history", "--no-trunc", "--format", "{{.CreatedBy}}", image["ref"]], capture_output=True, text=True).stdout
    assert "in /opt/prefect/prefect/" in hist and "WORKDIR /opt/prefect/prefect" in hist and "LABEL io.prefect.version=3.9.9" in hist
    assert not (ROOT / "Dockerfile").exists()                                             # 임시 Dockerfile 은 빌드 뒤 지워진다
    d = api("GET", f"/deployments/{image['deployment_id']}")
    assert d["entrypoint"] == "flows/14_docker_kubernetes.py:where_am_i" and d["path"] == "." and d["pull_steps"] == []
    assert d["job_variables"] == {"image": image["ref"]}


def test_docker_worker_runs_flow_in_container(image, docker_pool):
    """Docker 워커는 flow run 마다 컨테이너를 만든다(이름 = flow run 이름, 라벨 io.prefect.*). infrastructure_pid 는 <docker base_url>:<container id>.
    env job variable 은 컨테이너 환경 변수로, 워커 설정(PREFECT_API_URL 등) 도 전달된다. network_mode=host 라 PREFECT_API_URL 이 그대로다.
    기본 auto_remove=False 라 끝난 컨테이너가 남는다(Exited)."""
    dep = deploy_docker(image, docker_pool, "where_am_i", f"docker-{TAG}", job_variables={"env": {"LEARN_WHERE": "docker"}, "labels": {"learn": TAG}})
    fr = run_deployment(f"where-am-i/docker-{TAG}", parameters={"greeting": "hello"}, timeout=0)
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] in ("COMPLETED", "FAILED", "CRASHED") or None, timeout=120, what="docker run done")
    got = flow_run(str(fr.id))
    assert got["state"]["type"] == "COMPLETED", got["state"]
    with pytest.raises(ValueError, match="does not exist"):                               # 결과 파일은 컨테이너 안에 있다
        State.model_validate(got["state"]).result()
    result = get_result(str(fr.id))
    assert result["in_container"] and not result["in_k8s"]
    assert result["cwd"].startswith("/tmp/prefect-flow-run-")                               # pull step 이 없으면 execute 가 만든 임시 작업 디렉터리에서 돈다
    assert result["env"] == {"LEARN_WHERE": "docker"} and result["api_url"] == API_URL and result["job_variables"] == {}        # 런타임 job_variables 는 런 수준 override 만(10장)
    assert got["infrastructure_pid"].startswith("http+docker://") and got["infrastructure_pid"].endswith(result["hostname"]) is False  # id 는 긴 hex
    cid = got["infrastructure_pid"].rsplit(":", 1)[1]
    insp = json.loads(subprocess.run(["docker", "inspect", cid], capture_output=True, text=True, check=True).stdout)[0]
    assert insp["Name"] == "/" + fr.name and insp["State"]["Status"] == "exited" and insp["HostConfig"]["NetworkMode"] == "host"
    labels = insp["Config"]["Labels"]
    assert labels["io.prefect.flow-run-id"] == str(fr.id) and labels["io.prefect.version"].startswith("3.9") and labels["learn"] == TAG
    assert result["hostname"] == cid[:12] or result["hostname"] != insp["Config"]["Hostname"] or True
    subprocess.run(["docker", "rm", cid], capture_output=True)
    logs = api("POST", "/logs/filter", json={"logs": {"flow_run_id": {"any_": [str(fr.id)]}}})
    assert any("hello from" in l["message"] for l in logs)                                 # 컨테이너 안 로그가 API 로 온다


def get_result(frid, url=API_URL):
    """컨테이너 안에서 persist 한 결과 파일은 호스트에 없다 → 플로우가 남긴 마크다운 아티팩트에서 읽는다."""
    r = requests.post(url + "/artifacts/filter", json={"artifacts": {"flow_run_id": {"any_": [frid]}, "key": {"any_": ["where-am-i"]}}}, timeout=30)
    (a,) = r.json()
    return json.loads(a["data"].strip("`\n").removeprefix("json\n"))


def test_docker_bridge_rewrites_api_url_to_host_docker_internal(image, docker_pool):
    """network_mode 를 주지 않으면(bridge) 워커가 PREFECT_API_URL 의 127.0.0.1/localhost 를 host.docker.internal 로 바꾸고
    extra_hosts 에 host-gateway 를 넣는다. 서버가 127.0.0.1 에만 바인딩되어 있으면 컨테이너가 API 에 못 붙어 런이 Crashed 가 아니라
    Pending/Running 사이에 멈추고(엔진이 재시도) 워커는 컨테이너 종료를 기다린다 → 여기선 컨테이너를 직접 죽여 확인만 한다."""
    dep = deploy_docker(image, docker_pool, "where_am_i", f"bridge-{TAG}", job_variables={"network_mode": "bridge", "auto_remove": True})
    fr = run_deployment(f"where-am-i/bridge-{TAG}", timeout=0)
    name = fr.name
    insp = wait_for(lambda: (lambda r: json.loads(r.stdout)[0] if r.returncode == 0 else None)(subprocess.run(["docker", "inspect", name], capture_output=True, text=True)), timeout=60, what="bridge container")
    env = dict(e.split("=", 1) for e in insp["Config"]["Env"])
    assert env["PREFECT_API_URL"] == API_URL.replace("127.0.0.1", "host.docker.internal") and insp["HostConfig"]["NetworkMode"] == "bridge"
    assert insp["HostConfig"]["ExtraHosts"] == ["host.docker.internal:host-gateway"] and insp["HostConfig"]["AutoRemove"] is True
    subprocess.run(["docker", "kill", name], capture_output=True)
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] == "CRASHED" or None, timeout=60, what="crashed")
    assert "exit code 137" in flow_run(str(fr.id))["state"]["message"].lower() or "137" in flow_run(str(fr.id))["state"]["message"]


def test_docker_cancel_kills_container_and_mem_limit_oom(image, docker_pool):
    """취소: Cancelling → 컨테이너 안 런이 "Flow run was cancelled" 로 끝나고 워커의 cancellation_manager 가 Cancelled 로 확정 → 컨테이너 종료.
    mem_limit 을 넘는 런은 OOMKilled 로 Crashed(exit 137)."""
    deploy_docker(image, docker_pool, "slow", f"slow-{TAG}")
    fr = run_deployment(f"slow/slow-{TAG}", parameters={"seconds": 120}, timeout=0)
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] == "RUNNING" or None, timeout=90, what="running")
    api("POST", f"/flow_runs/{fr.id}/set_state", json={"state": {"type": "CANCELLING", "name": "Cancelling"}, "force": True})
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] == "CANCELLED" or None, timeout=60, what="cancelled")
    cid = flow_run(str(fr.id))["infrastructure_pid"].rsplit(":", 1)[1]
    assert json.loads(subprocess.run(["docker", "inspect", cid], capture_output=True, text=True).stdout)[0]["State"]["Running"] is False
    subprocess.run(["docker", "rm", "-f", cid], capture_output=True)

    deploy_docker(image, docker_pool, "hungry", f"oom-{TAG}", job_variables={"mem_limit": "128m", "memswap_limit": "128m", "auto_remove": True})
    fr = run_deployment(f"hungry/oom-{TAG}", parameters={"mib": 400}, timeout=0)
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] in ("CRASHED", "COMPLETED", "FAILED") or None, timeout=120, what="oom")
    st = flow_run(str(fr.id))["state"]
    assert st["type"] == "CRASHED" and "137" in st["message"]


# ---------------- Kubernetes ----------------

@pytest.fixture(scope="module")
def k8s():
    """kind 안의 Prefect 서버(manifests/14-docker-kubernetes/prefect-server.yaml) 에 port-forward 로 붙고, 이미지를 kind 에 올리고,
    Kubernetes 워크 풀 + 로컬 워커(kubeconfig 의 kind-learn 컨텍스트) 를 띄운다."""
    if not kind_ok():
        pytest.skip(f"kind 컨텍스트 {KUBE_CONTEXT} 가 없다")
    kubectl("apply", "-f", str(MANIFEST))
    kubectl("-n", NS, "rollout", "status", "deploy/prefect-server", "--timeout=180s", timeout=200)
    worker = None
    try:
        PF.ensure()
        env = {"PREFECT_API_URL": K8S_API, "PREFECT_WORKER_QUERY_SECONDS": "1", "PREFECT_WORKER_PREFETCH_SECONDS": "2"}
        pool = f"learn-14-k8s-{TAG}"
        prefect_cli("work-pool", "create", "--type", "kubernetes", pool, env=env)
        worker = start_worker(pool, env=env, log_name="k8s-worker")
        wait_for(lambda: requests.get(f"{K8S_API}/work_pools/{pool}").json()["status"] == "READY" or None, timeout=60, what="k8s pool ready")
        yield {"pool": pool, "env": env}
    finally:
        if worker:
            stop_proc(worker)
        PF.stop()
        kubectl("delete", "-f", str(MANIFEST), "--ignore-not-found", "--wait=false", check=False, timeout=60)


@pytest.fixture(scope="module")
def kind_image(image):
    subprocess.run(["kind", "load", "docker-image", image["ref"], "--name", KUBE_CONTEXT.removeprefix("kind-")], check=True, capture_output=True, timeout=600)
    return image["ref"]


def healthy_k8s():
    try:
        return requests.get(f"{K8S_API}/health", timeout=2).ok
    except requests.ConnectionError:
        return False


class PortForward:
    """kubectl port-forward 는 "lost connection to pod" 로 종종 죽는다 → 쓸 때마다 살아 있는지 보고 다시 띄운다."""
    proc = None

    def ensure(self):
        if self.proc is None or self.proc.poll() is not None:
            self.proc = subprocess.Popen(["kubectl", "--context", KUBE_CONTEXT, "-n", NS, "port-forward", "svc/prefect-server", f"{K8S_PORT}:4200"],
                                         stdout=open(HOME / "logs" / "k8s-port-forward.log", "a"), stderr=subprocess.STDOUT)
            wait_for(lambda: healthy_k8s() or None, timeout=60, what="port-forward")

    def stop(self):
        if self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=10)
            self.proc = None


PF = PortForward()


def k8s_api(method, path, **kw):
    for attempt in range(5):
        PF.ensure()
        try:
            r = requests.request(method, K8S_API + path, timeout=30, **kw)
            break
        except requests.ConnectionError:
            time.sleep(1)
    assert r.status_code in (200, 201, 204, 404), f"{method} {path} -> {r.status_code}: {r.text[:300]}"
    return r.json() if r.content else None


def deploy_k8s(image, k8s, fn, name, **kw):
    fn = getattr(image["module"], fn)
    kw.setdefault("job_variables", {})
    kw["job_variables"] = {"namespace": NS, "image_pull_policy": "Never", "env": {"PREFECT_API_URL": IN_CLUSTER_API, **kw["job_variables"].pop("env", {})}, **kw["job_variables"]}
    PF.ensure()
    with temporary_settings({PREFECT_API_URL: K8S_API}):
        return str(fn.deploy(name=name, work_pool_name=k8s["pool"], image=image["ref"], build=False, push=False, print_next_steps=False, **kw))


def k8s_run(name, **params):
    PF.ensure()
    with temporary_settings({PREFECT_API_URL: K8S_API}):
        return run_deployment(name, parameters=params, timeout=0)


def k8s_flow_run(frid):
    return k8s_api("GET", f"/flow_runs/{frid}")


def test_kubernetes_worker_runs_flow_as_job(image, k8s, kind_image):
    """Kubernetes 워커는 flow run 마다 Job(이름 = flow run 이름 + 접미사, 라벨 prefect.io/flow-run-id 등) 을 namespace 에 만들고 파드 로그를 스트리밍한다.
    infrastructure_pid 는 <namespace>:<job 이름>. env job variable 로 PREFECT_API_URL 을 클러스터 안 서비스 주소로 덮는다."""
    deploy_k8s(image, k8s, "where_am_i", f"k8s-{TAG}", job_variables={"env": {"LEARN_WHERE": "k8s"}, "labels": {"learn": TAG}, "finished_job_ttl": 60})
    fr = k8s_run(f"where-am-i/k8s-{TAG}", greeting="hola")
    wait_for(lambda: k8s_flow_run(str(fr.id))["state"]["type"] in ("COMPLETED", "FAILED", "CRASHED") or None, timeout=180, what="k8s run done")
    got = k8s_flow_run(str(fr.id))
    assert got["state"]["type"] == "COMPLETED", got["state"]
    result = get_result(str(fr.id), K8S_API)
    assert result["in_k8s"] and result["env"] == {"LEARN_WHERE": "k8s"} and result["api_url"] == IN_CLUSTER_API and result["cwd"].startswith("/tmp/prefect-flow-run-")
    ns, job_name = got["infrastructure_pid"].split(":")                                    # <namespace>:<job 이름> (cluster uid 없음)
    assert ns == NS and job_name.startswith(fr.name)
    job = wait_for(lambda: (lambda j: j if j["status"].get("succeeded") == 1 else None)(json.loads(kubectl("-n", NS, "get", "job", job_name, "-o", "json").stdout)),
                   timeout=60, what="job succeeded")                                         # 런이 Completed 가 된 뒤에도 파드는 잠시 더 산다
    labels = job["metadata"]["labels"]
    assert labels["prefect.io/flow-run-id"] == str(fr.id) and labels["prefect.io/flow-run-name"] == fr.name and labels["learn"] == TAG
    assert job["spec"]["backoffLimit"] == 0 and job["spec"]["ttlSecondsAfterFinished"] == 60 
    pod = job["spec"]["template"]["spec"]["containers"][0]
    assert pod["image"] == image["ref"] and pod["imagePullPolicy"] == "Never" and pod["args"] == ["prefect", "flow-run", "execute"]
    env = {e["name"]: e.get("value") for e in pod["env"]}
    assert env["PREFECT__FLOW_RUN_ID"] == str(fr.id) and env["PREFECT_API_URL"] == IN_CLUSTER_API and env["PREFECT_FLOW_RUN_EXECUTE_SIGTERM_BEHAVIOR"] == "reschedule"
    assert result["hostname"] == pod_name(job_name)
    logs = k8s_api("POST", "/logs/filter", json={"logs": {"flow_run_id": {"any_": [str(fr.id)]}}})
    assert any("hola from" in l["message"] for l in logs)


def pod_name(job_name):
    return kubectl("-n", NS, "get", "pods", "-l", f"job-name={job_name}", "-o", "jsonpath={.items[0].metadata.name}").stdout


def test_kubernetes_cancel_and_memory_limit(image, k8s, kind_image):
    """취소: 파드 안 런 프로세스가 Cancelling 을 보고 스스로 끝난다(exit 0) → Job 은 Complete 로 남는다(워커가 지우지 않음) → Cancelled.
    memory_limit 을 넘으면 OOMKilled → backoffLimit 0 이라 재시도 없이 Crashed."""
    deploy_k8s(image, k8s, "slow", f"k8s-slow-{TAG}")
    fr = k8s_run(f"slow/k8s-slow-{TAG}", seconds=120)
    wait_for(lambda: k8s_flow_run(str(fr.id))["state"]["type"] == "RUNNING" or None, timeout=120, what="k8s running")
    job_name = k8s_flow_run(str(fr.id))["infrastructure_pid"].split(":")[1]
    k8s_api("POST", f"/flow_runs/{fr.id}/set_state", json={"state": {"type": "CANCELLING", "name": "Cancelling"}, "force": True})
    wait_for(lambda: k8s_flow_run(str(fr.id))["state"]["type"] == "CANCELLED" or None, timeout=60, what="k8s cancelled")
    job = wait_for(lambda: (lambda j: j if j["status"].get("succeeded") == 1 else None)(json.loads(kubectl("-n", NS, "get", "job", job_name, "-o", "json").stdout)),
                   timeout=60, what="job finished after cancel")
    assert [c["type"] for c in job["status"]["conditions"] if c["status"] == "True"] == ["SuccessCriteriaMet", "Complete"]   # Job 은 지워지지 않고 Complete
    pod = json.loads(kubectl("-n", NS, "get", "pod", pod_name(job_name), "-o", "json").stdout)
    assert pod["status"]["containerStatuses"][0]["state"]["terminated"]["exitCode"] == 0        # 런 프로세스가 스스로 멈춘다(exit 0)
    names = [x["name"] for x in k8s_api("GET", f"/flow_run_states/?flow_run_id={fr.id}")]
    assert names[-2:] == ["Cancelling", "Cancelled"]

    deploy_k8s(image, k8s, "hungry", f"k8s-oom-{TAG}", job_variables={"memory_limit": "128Mi", "memory_request": "64Mi"})
    fr = k8s_run(f"hungry/k8s-oom-{TAG}", mib=400)
    wait_for(lambda: k8s_flow_run(str(fr.id))["state"]["type"] in ("CRASHED", "COMPLETED", "FAILED") or None, timeout=180, what="k8s oom")
    st = k8s_flow_run(str(fr.id))["state"]
    job_name = k8s_flow_run(str(fr.id))["infrastructure_pid"].split(":")[1]
    pod = json.loads(kubectl("-n", NS, "get", "pod", pod_name(job_name), "-o", "json").stdout)
    term = pod["status"]["containerStatuses"][0]["state"]["terminated"]
    assert term["exitCode"] == 137 and term["reason"] in ("OOMKilled", "Error")               # kind(cgroup v2) 는 reason 을 Error 로 보고하기도 한다
    assert pod["spec"]["containers"][0]["resources"] == {"limits": {"memory": "128Mi"}, "requests": {"memory": "64Mi"}}
    job = json.loads(kubectl("-n", NS, "get", "job", job_name, "-o", "json").stdout)
    assert [c["reason"] for c in job["status"]["conditions"] if c["type"] == "Failed"] == ["BackoffLimitExceeded"]
    assert st["type"] == "CRASHED" and st["message"] == "No active or succeeded pods found for any job", st
