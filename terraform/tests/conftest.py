"""terraform CLI 를 subprocess 로 호출하는 공용 헬퍼.

- 바이너리: PATH 의 terraform, 없으면 ~/.local/bin/terraform. 둘 다 없으면 전체 skip.
- 플러그인 캐시: terraform/.terraform.d/plugin-cache (gitignore). configs/ 의 .terraform.lock.hcl 을
  커밋해 두었으므로 두 번째 init 부터는 캐시에서 바로 링크한다.
- 작업 디렉터리: configs/NN-제목/ 을 tmp 로 복사해서 돌린다 (state/.terraform 이 레포에 남지 않는다).
  모듈 스코프이므로 한 테스트 파일 안의 테스트는 같은 state 를 순서대로 공유한다.
"""
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
CONFIGS = ROOT / "configs"
PLUGIN_CACHE = ROOT / ".terraform.d" / "plugin-cache"
TERRAFORM = shutil.which("terraform") or str(Path.home() / ".local" / "bin" / "terraform")


def base_env(**extra) -> dict:
    env = {k: v for k, v in os.environ.items() if not k.startswith("TF_VAR_")}
    env.update({
        "TF_IN_AUTOMATION": "1",
        "TF_PLUGIN_CACHE_DIR": str(PLUGIN_CACHE),
        "TF_INPUT": "0",
    })
    env.update(extra)
    return env


ANSI = re.compile(r"\x1b\[[0-9;]*m")


def tf(*args, cwd, check=True, env=None, input=None, timeout=600) -> subprocess.CompletedProcess:
    """terraform <args> 를 cwd 에서 실행. check=True 면 실패 시 stderr 를 담아 예외.
    terraform 은 NO_COLOR 를 보지 않으므로(명령마다 -no-color) 출력의 ANSI 코드를 여기서 지운다."""
    cmd = [TERRAFORM, "-chdir=" + str(cwd)] + [str(a) for a in args]
    r = subprocess.run(cmd, capture_output=True, text=True, input=input, timeout=timeout,
                       env=base_env(**(env or {})))
    r.stdout, r.stderr = ANSI.sub("", r.stdout), ANSI.sub("", r.stderr)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ {' '.join(cmd)}\nexit={r.returncode}\n{r.stdout}\n{r.stderr}")
    return r


def tf_json(*args, cwd, env=None) -> dict | list:
    return json.loads(tf(*args, cwd=cwd, env=env).stdout)


def init(cwd, *args, env=None):
    return tf("init", "-no-color", *args, cwd=cwd, env=env)


def apply(cwd, *args, env=None, check=True):
    return tf("apply", "-auto-approve", "-no-color", *args, cwd=cwd, env=env, check=check)


def destroy(cwd, *args, env=None, check=True):
    return tf("destroy", "-auto-approve", "-no-color", *args, cwd=cwd, env=env, check=check)


def plan_json(cwd, *args, env=None) -> dict:
    """plan 을 파일로 저장하고 show -json 으로 읽는다 (plan 의 기계 판독 형식)."""
    tf("plan", "-no-color", "-out=tfplan", *args, cwd=cwd, env=env)
    return tf_json("show", "-json", "tfplan", cwd=cwd, env=env)


def changes(plan: dict) -> dict[str, list[str]]:
    """plan JSON → {리소스 주소: actions}. no-op 은 제외."""
    out = {}
    for rc in plan.get("resource_changes", []):
        actions = rc["change"]["actions"]
        if actions != ["no-op"]:
            out[rc["address"]] = actions
    return out


def state_json(cwd, env=None) -> dict:
    return tf_json("show", "-json", cwd=cwd, env=env)


def state_resources(cwd, env=None) -> dict[str, dict]:
    """state JSON → {주소: values}. 모듈 안 리소스도 평평하게 모은다."""
    out = {}

    def walk(mod):
        for r in mod.get("resources", []):
            out[r["address"]] = r["values"]
        for child in mod.get("child_modules", []):
            walk(child)

    st = state_json(cwd, env=env)
    walk(st.get("values", {}).get("root_module", {}))
    return out


def outputs(cwd, env=None) -> dict:
    return {k: v["value"] for k, v in tf_json("output", "-json", cwd=cwd, env=env).items()}


def state_list(cwd, env=None) -> list[str]:
    r = tf("state", "list", cwd=cwd, env=env)
    return [line for line in r.stdout.splitlines() if line.strip()]


def copy_config(name: str, dst: Path) -> Path:
    """configs/<name> 을 dst 로 복사한다. 이전 실행 산출물(.terraform, state)은 빼고 lock 파일은 가져간다."""
    src = CONFIGS / name
    if not src.is_dir():
        raise FileNotFoundError(src)
    shutil.copytree(src, dst, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".terraform", "*.tfstate", "*.tfstate.*", "tfplan", "*.tfplan"))
    return dst


@pytest.fixture(scope="session", autouse=True)
def terraform_available():
    if not Path(TERRAFORM).exists():
        pytest.skip("terraform 바이너리가 없음. README 의 설치 방법 참고")
    PLUGIN_CACHE.mkdir(parents=True, exist_ok=True)
    v = json.loads(subprocess.run([TERRAFORM, "version", "-json"], capture_output=True, text=True).stdout)
    return v["terraform_version"]


@pytest.fixture(scope="module")
def workdir(request, tmp_path_factory) -> Path:
    """모듈의 CONFIG 상수(configs/ 아래 폴더 이름)를 임시 디렉터리로 복사해 돌려준다."""
    name = request.module.CONFIG
    dst = tmp_path_factory.mktemp(name.replace("/", "_"))
    return copy_config(name, dst)


# ---------- AWS 대체물: moto server (07/11/13장) ----------
# 실제 AWS 자격 증명은 절대 쓰지 않는다. 더미 키 + 엔드포인트 환경변수로 모든 SDK 호출을 moto 로 보낸다.

AWS_DUMMY = {
    "AWS_ACCESS_KEY_ID": "test",
    "AWS_SECRET_ACCESS_KEY": "test",
    "AWS_REGION": "us-east-1",
    "AWS_DEFAULT_REGION": "us-east-1",
}


def _free_port() -> int:
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def moto():
    """moto_server 를 띄우고 엔드포인트 URL 을 돌려준다. 세션 끝에 내린다."""
    import sys
    import urllib.request

    port = _free_port()
    log = open(ROOT / ".terraform.d" / f"moto-{port}.log", "w")
    p = subprocess.Popen([sys.executable, "-m", "moto.server", "-H", "127.0.0.1", "-p", str(port)],
                         stdout=log, stderr=subprocess.STDOUT)
    url = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            urllib.request.urlopen(url + "/moto-api/", timeout=1)
            break
        except Exception:
            if p.poll() is not None:
                raise RuntimeError("moto_server 가 죽음. 로그: " + log.name)
            import time
            time.sleep(0.1)
    else:
        p.kill()
        raise RuntimeError("moto_server 가 뜨지 않음")
    yield url
    p.terminate()
    p.wait(timeout=10)
    log.close()


def aws_env(endpoint: str, **extra) -> dict:
    """terraform(프로바이더/백엔드) 와 boto3 가 moto 를 보도록 하는 환경변수."""
    env = dict(AWS_DUMMY)
    env["AWS_ENDPOINT_URL"] = endpoint
    env.update(extra)
    return env


def boto(endpoint: str, service: str):
    import boto3
    return boto3.client(service, endpoint_url=endpoint, aws_access_key_id="test",
                        aws_secret_access_key="test", region_name="us-east-1")


def s3_keys(endpoint: str, bucket: str) -> list[str]:
    resp = boto(endpoint, "s3").list_objects_v2(Bucket=bucket)
    return sorted(o["Key"] for o in resp.get("Contents", []))
