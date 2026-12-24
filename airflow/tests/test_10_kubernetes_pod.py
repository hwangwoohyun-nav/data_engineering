"""notes/10-kubernetes-pod.md 의 증거. kind 클러스터(kind-learn, LEARN_KUBE_CONTEXT 로 변경)가 없으면 skip.
전용 네임스페이스 learn-airflow-10 을 만들고 끝나면 지운다."""
import json
import os
import subprocess
import time
from pathlib import Path

import pytest
from airflow.models import DagBag
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

from conftest import DAGS

CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
NS = "learn-airflow-10"


def kubectl(*args, check=True):
    r = subprocess.run(["kubectl", "--context", CONTEXT, *args], capture_output=True, text=True)
    if check:
        assert r.returncode == 0, r.stderr
    return r.stdout


def pods(label):
    out = kubectl("get", "pods", "-n", NS, "-l", label, "-o", "json")
    return json.loads(out)["items"]


def wait_until(pred, timeout=90, what=""):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if pred():
            return
        time.sleep(2)
    raise AssertionError(f"timeout: {what}")


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    if subprocess.run(["kubectl", "--context", CONTEXT, "get", "ns", "--request-timeout=5s"], capture_output=True).returncode != 0:
        pytest.skip(f"kube context {CONTEXT} 에 접속할 수 없음")
    kubectl("create", "ns", NS)
    kube_config = os.environ.get("KUBECONFIG", str(Path.home() / ".kube" / "config"))
    conns = tmp_path_factory.mktemp("conn") / "conns.yaml"
    conns.write_text("kubernetes_default:\n  conn_type: kubernetes\n"
                     f"  extra: '{json.dumps({'kube_config_path': kube_config, 'context': CONTEXT})}'\n")
    yield {"conn_file": str(conns)}
    kubectl("delete", "ns", NS, "--wait=false")


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


def run(bag, cluster, dag_id):
    r = bag.get_dag(dag_id).test(run_conf={"namespace": NS}, conn_file_path=cluster["conn_file"])
    return r, {ti.task_id: ti for ti in r.get_task_instances()}


def test_namespace_image_and_arguments_are_template_fields():
    assert {"namespace", "image", "cmds", "arguments", "env_vars", "labels"} <= set(KubernetesPodOperator.template_fields)


def test_pod_runs_to_completion_and_is_deleted_afterwards(bag, cluster):
    r, tis = run(bag, cluster, "kpo_basic")
    assert r.state == "success" and tis["hello"].state == "success"
    wait_until(lambda: pods("dag_id=kpo_basic") == [], what="delete_pod 뒤 Pod 소멸")   # 삭제는 비동기


def test_return_json_in_the_pod_becomes_xcom_for_the_next_task(bag, cluster):
    r, tis = run(bag, cluster, "kpo_xcom")
    assert r.state == "success"
    assert tis["produce"].xcom_pull(task_ids="produce") == {"rows": 42, "source": "pod"}   # /airflow/xcom/return.json
    assert tis["consume"].xcom_pull(task_ids="consume") == 84                              # 일반 @task 가 그대로 받는다


def test_kept_pod_shows_airflow_labels_env_and_resources(bag, cluster):
    r, tis = run(bag, cluster, "kpo_inspect")
    assert r.state == "success"
    [pod] = pods("dag_id=kpo_inspect")                       # on_finish_action="keep_pod"
    assert pod["status"]["phase"] == "Succeeded"
    labels = pod["metadata"]["labels"]
    assert labels["learn"] == "kpo"                          # 우리가 준 라벨
    assert (labels["dag_id"], labels["task_id"], labels["try_number"], labels["kubernetes_pod_operator"]) == \
        ("kpo_inspect", "inspect", "1", "True")              # Airflow 가 자동으로 붙이는 라벨
    assert pod["metadata"]["name"].startswith("inspect-")    # name + random suffix
    [c] = pod["spec"]["containers"]
    assert c["name"] == "base" and c["image"] == "busybox:1.36"
    assert {e["name"]: e["value"] for e in c["env"]} == {"GREETING": "annyeong"}
    assert c["resources"] == {"requests": {"cpu": "50m", "memory": "32Mi"}, "limits": {"memory": "64Mi"}}
    assert "GREETING=annyeong" in kubectl("logs", "-n", NS, pod["metadata"]["name"])
    kubectl("delete", "pod", "-n", NS, pod["metadata"]["name"], "--wait=false")


def test_nonzero_exit_fails_the_task_and_still_deletes_the_pod(bag, cluster):
    r, tis = run(bag, cluster, "kpo_fail")
    assert r.state == "failed" and tis["exit1"].state == "failed"
    wait_until(lambda: pods("dag_id=kpo_fail") == [], what="실패한 Pod 도 delete_pod 로 삭제")
