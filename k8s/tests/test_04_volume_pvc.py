"""notes/04-volume-pvc.md 의 증거."""
from conftest import MANIFESTS, get_json, kubectl, wait_for

NS = "learn-test-04"
DIR = MANIFESTS / "04-volume-pvc"


def pvc_phase(ns):
    return kubectl("get", "pvc", "data-pvc", "-o", "jsonpath={.status.phase}", ns=ns)


def test_emptydir_is_shared_between_containers_in_a_pod(ns):
    kubectl("apply", "-f", DIR / "01-emptydir.yaml", ns=ns)
    kubectl("wait", "--for=condition=Ready", "pod/emptydir-demo", "--timeout=120s", ns=ns)
    wait_for(lambda: "line" in kubectl("logs", "emptydir-demo", "-c", "reader", "--tail=3", ns=ns),
             timeout=60, what="reader 가 writer 의 파일을 읽음")
    # 두 컨테이너가 같은 파일을 본다
    assert "line 0" in kubectl("exec", "emptydir-demo", "-c", "reader", "--", "cat", "/shared/log.txt", ns=ns)
    kubectl("delete", "pod", "emptydir-demo", "--now", ns=ns)


def test_pvc_stays_pending_until_a_pod_uses_it(ns):
    """StorageClass standard 는 WaitForFirstConsumer 라서 PVC 만 만들면 Pending 이다."""
    kubectl("apply", "-f", DIR / "02-pvc.yaml", ns=ns)
    assert pvc_phase(ns) == "Pending"
    sc = get_json("get", "storageclass", "standard")
    assert sc["volumeBindingMode"] == "WaitForFirstConsumer"


def test_pv_is_created_and_bound_when_pod_mounts_pvc(ns):
    kubectl("apply", "-f", DIR / "03-pod-with-pvc.yaml", ns=ns)
    kubectl("wait", "--for=condition=Ready", "pod/pvc-demo", "--timeout=120s", ns=ns)
    assert pvc_phase(ns) == "Bound"
    pv_name = kubectl("get", "pvc", "data-pvc", "-o", "jsonpath={.spec.volumeName}", ns=ns)
    pv = get_json("get", "pv", pv_name)
    assert pv["spec"]["persistentVolumeReclaimPolicy"] == "Delete"
    assert pv["spec"]["claimRef"]["name"] == "data-pvc"


def test_data_survives_pod_recreation_and_pod_is_pinned_to_the_pv_node(ns):
    kubectl("exec", "pvc-demo", "--", "sh", "-c", "echo keep-me > /data/hello.txt", ns=ns)
    node1 = kubectl("get", "pod", "pvc-demo", "-o", "jsonpath={.spec.nodeName}", ns=ns)

    kubectl("delete", "pod", "pvc-demo", "--now", ns=ns)
    kubectl("apply", "-f", DIR / "03-pod-with-pvc.yaml", ns=ns)
    kubectl("wait", "--for=condition=Ready", "pod/pvc-demo", "--timeout=120s", ns=ns)

    assert kubectl("exec", "pvc-demo", "--", "cat", "/data/hello.txt", ns=ns) == "keep-me"
    node2 = kubectl("get", "pod", "pvc-demo", "-o", "jsonpath={.spec.nodeName}", ns=ns)
    assert node2 == node1  # local-path PV 는 노드 디렉토리라서 PV 의 nodeAffinity 가 Pod 를 같은 노드로 보낸다
    pv_name = kubectl("get", "pvc", "data-pvc", "-o", "jsonpath={.spec.volumeName}", ns=ns)
    pv = get_json("get", "pv", pv_name)
    pinned = pv["spec"]["nodeAffinity"]["required"]["nodeSelectorTerms"][0]["matchExpressions"][0]["values"]
    assert pinned == [node1]


def test_deleting_pvc_deletes_pv_because_reclaim_policy_is_delete(ns):
    pv_name = kubectl("get", "pvc", "data-pvc", "-o", "jsonpath={.spec.volumeName}", ns=ns)
    kubectl("delete", "pod", "pvc-demo", "--now", ns=ns)
    kubectl("delete", "pvc", "data-pvc", ns=ns)
    wait_for(lambda: kubectl("get", "pv", pv_name, "--ignore-not-found") == "",
             timeout=90, what="PV 자동 삭제")
