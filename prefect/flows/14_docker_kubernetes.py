"""14장: Docker / Kubernetes 워크 풀. 이 파일은 이미지에 구워져 컨테이너/파드 안에서 실행된다."""
import json
import os
import platform
import socket
import time

from prefect import flow, get_run_logger
from prefect.artifacts import create_markdown_artifact
from prefect.runtime import flow_run


@flow(persist_result=True, log_prints=True)
def where_am_i(greeting: str = "hi") -> dict:
    """어디서 돌고 있는지 알려 준다: 호스트명, 환경 변수, 작업 디렉터리."""
    log = get_run_logger()
    log.info("%s from %s", greeting, socket.gethostname())
    info = {
        "hostname": socket.gethostname(),
        "cwd": os.getcwd(),
        "python": platform.python_version(),
        "api_url": os.environ.get("PREFECT_API_URL"),
        "env": {k: v for k, v in os.environ.items() if k.startswith("LEARN_")},
        "in_container": os.path.exists("/.dockerenv"),
        "in_k8s": bool(os.environ.get("KUBERNETES_SERVICE_HOST")),
        "flow_run_id": str(flow_run.id),
        "job_variables": flow_run.job_variables,
    }
    # 결과 파일은 컨테이너/파드 안 로컬 스토리지에 남아 호스트에서 못 읽으므로 아티팩트로도 남긴다
    create_markdown_artifact(key="where-am-i", markdown=f"```json\n{json.dumps(info)}\n```")
    return info


@flow(persist_result=True)
def slow(seconds: float = 60) -> float:
    time.sleep(seconds)
    return seconds


@flow(persist_result=True)
def hungry(mib: int = 300) -> int:
    """메모리를 mib 만큼 잡는다. mem_limit/memory_limit 보다 크면 OOM 으로 죽는다."""
    blob = bytearray(mib * 1024 * 1024)
    for i in range(0, len(blob), 4096):
        blob[i] = 1
    return mib
