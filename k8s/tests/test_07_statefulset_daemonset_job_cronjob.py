"""notes/07-statefulset-daemonset-job-cronjob.md 의 증거."""
import re
import uuid

from conftest import MANIFESTS, get_json, kubectl, pods, wait_for

NS = "learn-test-07"
DIR = MANIFESTS / "07-statefulset-daemonset-job-cronjob"


def run_in(ns, *cmd) -> str:
    return kubectl("run", f"tmp-{uuid.uuid4().hex[:6]}", "--rm", "-i", "--restart=Never",
                   "--image=busybox:1.36", "--", *cmd, ns=ns)


def ready_time(pod):
    return next(c["lastTransitionTime"] for c in pod["status"]["conditions"] if c["type"] == "Ready")


def test_statefulset_pods_are_numbered_and_start_in_order_with_their_own_pvc(ns):
    kubectl("apply", "-f", DIR / "01-statefulset.yaml", ns=ns)
    kubectl("rollout", "status", "sts/web", "--timeout=300s", ns=ns)
    ps = pods(ns, "app=web")
    assert sorted(ps) == ["web-0", "web-1", "web-2"]
    # web-0 이 Ready 가 된 뒤에야 web-1 이 만들어진다 (순차 생성)
    assert ready_time(ps["web-0"]) <= ps["web-1"]["metadata"]["creationTimestamp"]
    assert ready_time(ps["web-1"]) <= ps["web-2"]["metadata"]["creationTimestamp"]
    pvcs = {p["metadata"]["name"]: p["status"]["phase"] for p in get_json("get", "pvc", ns=ns)["items"]}
    assert pvcs == {"data-web-0": "Bound", "data-web-1": "Bound", "data-web-2": "Bound"}


def test_headless_service_gives_each_pod_a_dns_name(ns):
    assert get_json("get", "svc", "web", ns=ns)["spec"]["clusterIP"] == "None"
    assert "Welcome to nginx!" in run_in(ns, "wget", "-qO-", "http://web-1.web")
    # headless Service 이름 자체는 Pod IP 들로 풀린다 (A 레코드 3개). busybox nslookup 은 종료 코드가 불안정해 출력만 본다
    lookup = kubectl("exec", "web-0", "--", "nslookup", "web", ns=ns, check=False)
    pod_ips = {p["status"]["podIP"] for p in pods(ns, "app=web").values()}
    assert all(ip in lookup for ip in pod_ips)


def test_replaced_pod_keeps_its_name_and_its_data(ns):
    kubectl("exec", "web-1", "--", "sh", "-c", "echo keep-me > /data/note.txt", ns=ns)
    old_uid = get_json("get", "pod", "web-1", ns=ns)["metadata"]["uid"]
    kubectl("delete", "pod", "web-1", "--now", ns=ns)
    wait_for(lambda: (p := pods(ns, "app=web", running_only=True).get("web-1")) and p["metadata"]["uid"] != old_uid,
             timeout=120, what="web-1 재생성")
    kubectl("wait", "--for=condition=Ready", "pod/web-1", "--timeout=120s", ns=ns)
    assert kubectl("exec", "web-1", "--", "cat", "/data/note.txt", ns=ns) == "keep-me"   # 같은 PVC 가 다시 붙었다
    assert get_json("get", "pod", "web-1", ns=ns)["spec"]["volumes"][0]["persistentVolumeClaim"]["claimName"] == "data-web-1"


def test_scale_down_deletes_pods_but_keeps_pvcs(ns):
    kubectl("scale", "sts/web", "--replicas=1", ns=ns)
    wait_for(lambda: sorted(pods(ns, "app=web")) == ["web-0"], timeout=120, what="web-0 만 남음")
    pvcs = sorted(p["metadata"]["name"] for p in get_json("get", "pvc", ns=ns)["items"])
    assert pvcs == ["data-web-0", "data-web-1", "data-web-2"]   # PVC 는 지우지 않는다 (데이터 보호)


def test_daemonset_runs_exactly_one_pod_per_node(ns):
    kubectl("apply", "-f", DIR / "02-daemonset.yaml", ns=ns)
    kubectl("rollout", "status", "ds/node-agent", "--timeout=180s", ns=ns)
    nodes = sorted(n["metadata"]["name"] for n in get_json("get", "nodes")["items"])
    ds = get_json("get", "ds", "node-agent", ns=ns)["status"]
    assert ds["desiredNumberScheduled"] == ds["numberReady"] == len(nodes)
    on_nodes = sorted(p["spec"]["nodeName"] for p in pods(ns, "app=node-agent").values())
    assert on_nodes == nodes                                   # control-plane 포함, 노드마다 정확히 하나


def test_job_runs_until_completions_and_keeps_finished_pods(ns):
    kubectl("apply", "-f", DIR / "03-job.yaml", ns=ns)
    kubectl("wait", "--for=condition=complete", "job/batch", "--timeout=180s", ns=ns)
    assert get_json("get", "job", "batch", ns=ns)["status"]["succeeded"] == 3
    phases = [p["status"]["phase"] for p in pods(ns, "batch.kubernetes.io/job-name=batch").values()]
    assert phases == ["Succeeded"] * 3                         # 끝난 Pod 가 로그 확인용으로 남아 있다
    assert kubectl("logs", "job/batch", ns=ns).endswith("done")


def test_job_gives_up_after_backoff_limit(ns):
    kubectl("apply", "-f", DIR / "04-job-fail.yaml", ns=ns)
    kubectl("wait", "--for=condition=failed", "job/always-fail", "--timeout=180s", ns=ns)
    status = get_json("get", "job", "always-fail", ns=ns)["status"]
    failed_cond = next(c for c in status["conditions"] if c["type"] == "Failed")
    assert failed_cond["reason"] == "BackoffLimitExceeded"
    assert status["failed"] == 2                                # backoffLimit 1 = 시도 2번
    assert "succeeded" not in status


def owned_by_cronjob(job) -> bool:
    return any(o["kind"] == "CronJob" for o in job["metadata"].get("ownerReferences", []))


def test_cronjob_can_be_triggered_manually_and_fires_on_schedule(ns):
    kubectl("apply", "-f", DIR / "05-cronjob.yaml", ns=ns)
    kubectl("create", "job", "hello-manual", "--from=cronjob/hello", ns=ns)
    kubectl("wait", "--for=condition=complete", "job/hello-manual", "--timeout=120s", ns=ns)
    assert "hello from cron" in kubectl("logs", "job/hello-manual", ns=ns)
    # 수동 Job 도 CronJob 이 소유한다 (CronJob 을 지우면 같이 지워지고, history limit 에도 포함)
    assert owned_by_cronjob(get_json("get", "job", "hello-manual", ns=ns))
    # 하지만 스케줄러가 만든 게 아니므로 lastScheduleTime 은 아직 없다
    assert "lastScheduleTime" not in get_json("get", "cronjob", "hello", ns=ns)["status"]

    def scheduled_jobs():
        return [j["metadata"]["name"] for j in get_json("get", "jobs", ns=ns)["items"]
                if re.fullmatch(r"hello-\d+", j["metadata"]["name"])]

    names = wait_for(scheduled_jobs, timeout=90, interval=5, what="스케줄에 의한 Job 생성 (최대 1분)")
    assert all(owned_by_cronjob(get_json("get", "job", n, ns=ns)) for n in names)
    assert "lastScheduleTime" in get_json("get", "cronjob", "hello", ns=ns)["status"]
