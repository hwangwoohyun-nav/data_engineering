"""notes/12-deploy.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.
k8s 테스트는 kind 클러스터(kind-learn, LEARN_KUBE_CONTEXT 로 변경)와 apache/spark:4.3.0 이미지가 없으면 skip."""
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

TOPIC = Path(__file__).resolve().parent.parent
SPARK_SUBMIT = Path(sys.executable).parent / "spark-submit"
CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
IMAGE = "apache/spark:4.3.0"
NS = "learn-spark-12"


def submit(*args, env=None, timeout=180):
    r = subprocess.run([str(SPARK_SUBMIT), *args], capture_output=True, text=True, timeout=timeout,
                       env={**os.environ, **(env or {})})
    assert r.returncode == 0, r.stderr[-3000:]
    return r


def result_of(r):
    line = [l for l in r.stdout.splitlines() if l.startswith("RESULT ")][0]
    return json.loads(line[len("RESULT "):])


def test_spark_submit_runs_a_script_and_conf_precedence(tmp_path):
    conf_dir = tmp_path / "conf"
    conf_dir.mkdir()
    (conf_dir / "spark-defaults.conf").write_text("spark.executor.memory 777m\nspark.learn.source defaults\n")
    env = {"SPARK_CONF_DIR": str(conf_dir)}
    script = str(TOPIC / "jobs" / "submit_demo.py")

    only_defaults = result_of(submit("--master", "local[1]", script, env=env))
    assert only_defaults["executor_memory"] == "777m" and only_defaults["source"] == "defaults"   # spark-defaults.conf
    assert only_defaults["master"] == "local[1]" and only_defaults["count"] == 100

    flag = result_of(submit("--master", "local[1]", "--conf", "spark.executor.memory=888m",
                            "--conf", "spark.learn.source=flag", "--name", "from-flag", script, env=env))
    assert flag["executor_memory"] == "888m" and flag["source"] == "flag"     # --conf 가 defaults 를 이긴다
    assert flag["app_name"] == "from-flag"

    code = result_of(submit("--master", "local[1]", "--conf", "spark.learn.source=flag", "--name", "from-flag",
                            script, "--set-in-code", env=env))
    assert code["source"] == "code" and code["app_name"] == "from-code"        # 코드의 builder.config 가 --conf 를 이긴다


def test_driver_memory_only_applies_before_the_jvm_starts(tmp_path):
    script = str(TOPIC / "jobs" / "submit_demo.py")
    small = result_of(submit("--master", "local[1]", "--driver-memory", "600m", script))
    assert small["driver_memory"] == "600m" and small["jvm_max_mb"] <= 600   # JVM 힙이 실제로 제한됐다

    r = subprocess.run([sys.executable, "-c", """
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[1]").config("spark.driver.memory", "600m").config("spark.ui.enabled", "false").getOrCreate()
print("MAX", s._jvm.java.lang.Runtime.getRuntime().maxMemory() // (1024*1024), s.conf.get("spark.driver.memory"))
s.stop()
"""], capture_output=True, text=True, timeout=120, env={**os.environ, "PYSPARK_SUBMIT_ARGS": "pyspark-shell"})
    assert r.returncode == 0, r.stderr[-2000:]
    _, max_mb, conf_value = r.stdout.strip().split()[-3:]
    assert conf_value == "600m" and int(max_mb) <= 600                    # Python 에서 띄운 JVM 도 builder.config 로 힙이 잡힌다 (JVM 기동 전이라서)


CONNECT_CLIENT = """
import json
from pyspark.sql import SparkSession
client = SparkSession.builder.remote("local[2]").getOrCreate()      # 로컬 Connect 서버를 띄우고 gRPC 로 붙는다
def raises(fn):
    try:
        fn(); return None
    except Exception as e:
        return type(e).__name__
print("RESULT " + json.dumps({
    "module": type(client).__module__,
    "count": client.range(10).filter("id % 2 = 0").count(),
    "version": client.version,
    "rdd_error": raises(lambda: client.range(1).rdd),
    "sc_error": raises(lambda: client.sparkContext),
    "has_jdf": hasattr(client.range(1), "_jdf"),
    "plan": client.range(10).filter("id > 3")._explain_string(),
}))
client.stop()
"""


def test_spark_connect_separates_client_from_server(spark):
    with pytest.raises(Exception, match="SESSION_ALREADY_EXIST"):
        SparkSession.builder.remote("local[2]").getOrCreate()            # classic 세션이 있는 프로세스에서는 못 만든다

    r = subprocess.run([sys.executable, "-c", CONNECT_CLIENT], capture_output=True, text=True, timeout=180)
    assert r.returncode == 0, r.stderr[-3000:]
    out = result_of(r)
    assert out["module"].startswith("pyspark.sql.connect")
    assert out["count"] == 5 and out["version"] == "4.3.0"
    assert out["rdd_error"] == "PySparkNotImplementedError"               # RDD API 는 Connect 에 없다
    assert out["sc_error"] is not None and out["has_jdf"] is False        # JVM 핸들도 없다
    assert "Filter" in out["plan"]


# ---- Kubernetes (cluster mode) ----
def kubectl(*args, check=True, timeout=120):
    r = subprocess.run(["kubectl", "--context", CONTEXT, *args], capture_output=True, text=True, timeout=timeout)
    if check:
        assert r.returncode == 0, r.stderr
    return r.stdout


@pytest.fixture(scope="module")
def k8s_ns(tmp_path_factory):
    if shutil.which("kubectl") is None or subprocess.run(["kubectl", "config", "get-contexts", CONTEXT],
                                                          capture_output=True).returncode != 0:
        pytest.skip(f"kube context {CONTEXT} 없음")
    if subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True).returncode != 0:
        pytest.skip(f"docker image {IMAGE} 없음 (docker pull {IMAGE})")
    kubectl("delete", "namespace", NS, "--ignore-not-found", "--wait=true", timeout=180)
    kubectl("create", "namespace", NS)
    kubectl("apply", "-n", NS, "-f", str(TOPIC / "manifests" / "12-deploy" / "rbac.yaml"))
    kubeconfig = tmp_path_factory.mktemp("kube") / "config"                # spark-submit 은 --context 가 없어 전용 kubeconfig 를 만든다
    kubeconfig.write_text(kubectl("config", "view", "--minify", "--flatten", "--raw"))
    yield kubeconfig
    kubectl("delete", "namespace", NS, "--wait=false")


def test_cluster_mode_on_kubernetes_runs_driver_and_executors_as_pods(k8s_ns):
    kubeconfig = k8s_ns
    load = subprocess.run(["kind", "load", "docker-image", IMAGE, "--name", CONTEXT.removeprefix("kind-")],
                          capture_output=True, text=True, timeout=600)
    assert load.returncode == 0, load.stderr
    api = kubectl("config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}")

    r = submit("--master", f"k8s://{api}", "--deploy-mode", "cluster", "--name", "learn-pi",
               "--conf", f"spark.kubernetes.namespace={NS}",
               "--conf", f"spark.kubernetes.container.image={IMAGE}",
               "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
               "--conf", "spark.executor.instances=2",
               "--conf", "spark.executor.memory=512m", "--conf", "spark.driver.memory=512m",
               "--conf", "spark.kubernetes.executor.deleteOnTermination=false",
               "local:///opt/spark/examples/src/main/python/pi.py", "20",
               env={"KUBECONFIG": str(kubeconfig)}, timeout=600)
    assert "phase: Succeeded" in r.stderr or "state: FINISHED" in r.stderr    # submit 이 driver 종료까지 기다린다

    pods = json.loads(kubectl("get", "pods", "-n", NS, "-o", "json"))["items"]
    by_role = {}
    for p in pods:
        by_role.setdefault(p["metadata"]["labels"].get("spark-role"), []).append(p)
    assert len(by_role["driver"]) == 1 and len(by_role["executor"]) == 2
    driver = by_role["driver"][0]
    assert driver["status"]["phase"] == "Succeeded"
    assert driver["spec"]["serviceAccountName"] == "spark"
    mem = driver["spec"]["containers"][0]["resources"]["limits"]["memory"]
    assert mem == "896Mi"                                                    # 512m + overhead max(384m, 10%) = 896Mi
    logs = kubectl("logs", "-n", NS, driver["metadata"]["name"])
    assert "Pi is roughly 3" in logs
    assert all(p["spec"]["containers"][0]["image"].endswith(IMAGE) for p in pods)
