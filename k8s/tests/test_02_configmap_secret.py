"""notes/02-configmap-secret.md 의 증거."""
import base64

from conftest import MANIFESTS, kubectl, pods, wait_for

NS = "learn-test-02"
DIR = MANIFESTS / "02-configmap-secret"


def the_pod(ns):
    return next(iter(pods(ns, "app=config-demo", running_only=True)))


def env_of(ns, pod):
    return dict(line.split("=", 1) for line in kubectl("exec", pod, "--", "env", ns=ns).splitlines() if "=" in line)


def test_configmap_and_secret_arrive_as_env_vars(ns):
    kubectl("apply", "-f", DIR, ns=ns)
    kubectl("rollout", "status", "deploy/config-demo", "--timeout=180s", ns=ns)
    env = env_of(ns, the_pod(ns))
    assert env["APP_ENV"] == "dev"            # env.valueFrom.configMapKeyRef
    assert env["LOG_LEVEL"] == "debug"        # envFrom.configMapRef (전체 키)
    assert env["DB_USER"] == "appuser"        # envFrom.secretRef
    assert env["DB_PASSWORD"] == "s3cret-p@ss"  # env.valueFrom.secretKeyRef


def test_secret_is_base64_not_encrypted(ns):
    stored = kubectl("get", "secret", "db-secret", "-o", "jsonpath={.data.DB_PASSWORD}", ns=ns)
    assert stored != "s3cret-p@ss"                                 # 평문 그대로는 아니지만
    assert base64.b64decode(stored).decode() == "s3cret-p@ss"      # 누구나 디코딩 가능


def test_configmap_and_secret_arrive_as_files(ns):
    pod = the_pod(ns)
    assert kubectl("exec", pod, "--", "cat", "/etc/db/DB_USER", ns=ns) == "appuser"
    # items 로 index.html 만 골랐으므로 다른 키(APP_ENV 등)는 파일로 생기지 않는다
    assert kubectl("exec", pod, "--", "ls", "/usr/share/nginx/html", ns=ns) == "index.html"
    assert "Hello from ConfigMap" in kubectl("exec", pod, "--", "wget", "-qO-", "localhost", ns=ns)


def test_volume_mount_updates_but_env_does_not(ns):
    """ConfigMap 을 바꾸면 볼륨 파일은 kubelet 이 주기적으로 갱신하지만 환경변수는 Pod 시작 때 고정된다."""
    pod = the_pod(ns)
    kubectl("patch", "cm", "app-config", "-p",
            '{"data":{"index.html":"<h1>Updated!</h1>","APP_ENV":"prod"}}', ns=ns)

    wait_for(lambda: "Updated!" in kubectl("exec", pod, "--", "wget", "-qO-", "localhost", ns=ns),
             timeout=180, interval=5, what="볼륨 마운트된 index.html 갱신")
    assert env_of(ns, pod)["APP_ENV"] == "dev"      # 파일은 바뀌었지만 env 는 그대로

    kubectl("rollout", "restart", "deploy/config-demo", ns=ns)
    kubectl("rollout", "status", "deploy/config-demo", "--timeout=180s", ns=ns)
    new_pod = wait_for(lambda: (p := the_pod(ns)) != pod and p, timeout=60, what="새 Pod")
    assert env_of(ns, new_pod)["APP_ENV"] == "prod"  # 재시작해야 반영
