"""notes/13-object-store.md 의 증거. kind(kind-learn) 에 RustFS(S3 호환) 를 띄워 s3:// 경로에 쓰고 읽는다.
LEARN_S3_ENDPOINT 가 .env/환경에 있으면 그 저장소를 쓰고, 없으면 kind 가 필요하다 (둘 다 없으면 skip)."""
import os
import socket
import subprocess
import threading
import time
import uuid
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import CommitProperties, DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError
from pyarrow import fs

from conftest import read

HERE = Path(__file__).resolve().parent.parent
MANIFEST = HERE / "manifests" / "13-object-store" / "rustfs.yaml"
NS = "learn-deltalake-13"


def load_dotenv() -> dict:
    env = {}
    p = HERE / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            if line.strip() and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    env.update({k: v for k, v in os.environ.items() if k.startswith("LEARN_S3_")})
    return env


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_http(url, timeout=120):
    import urllib.request, urllib.error
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            urllib.request.urlopen(url, timeout=2)
            return
        except urllib.error.HTTPError:
            return                                                            # 403 등도 "응답한다"
        except Exception:
            time.sleep(1)
    raise TimeoutError(url)


@pytest.fixture(scope="module")
def s3env():
    env = load_dotenv()
    if "LEARN_S3_ACCESS_KEY" not in env:
        pytest.skip(".env 에 LEARN_S3_ACCESS_KEY/SECRET_KEY 가 필요하다 (.env.example 참고)")
    if env.get("LEARN_S3_ENDPOINT"):
        yield env
        return
    ctx = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
    k = ["kubectl", "--context", ctx]
    if subprocess.run(k + ["cluster-info"], capture_output=True).returncode != 0:
        pytest.skip(f"k8s 컨텍스트 {ctx} 없음 (LEARN_S3_ENDPOINT 로 외부 저장소를 줄 수도 있다)")
    subprocess.run(k + ["delete", "ns", NS, "--ignore-not-found", "--wait=true"], check=True, capture_output=True)
    subprocess.run(k + ["create", "ns", NS], check=True, capture_output=True)
    pf = None
    try:
        subprocess.run(k + ["-n", NS, "create", "secret", "generic", "s3-creds",
                            f"--from-literal=LEARN_S3_ACCESS_KEY={env['LEARN_S3_ACCESS_KEY']}",
                            f"--from-literal=LEARN_S3_SECRET_KEY={env['LEARN_S3_SECRET_KEY']}"], check=True, capture_output=True)
        subprocess.run(k + ["-n", NS, "apply", "-f", str(MANIFEST)], check=True, capture_output=True)
        subprocess.run(k + ["-n", NS, "rollout", "status", "deploy/rustfs", "--timeout=300s"], check=True, capture_output=True)
        port = free_port()
        pf = subprocess.Popen(k + ["-n", NS, "port-forward", "svc/rustfs", f"{port}:9000"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_http(f"http://127.0.0.1:{port}/")
        yield {**env, "LEARN_S3_ENDPOINT": f"http://127.0.0.1:{port}"}
    finally:
        if pf:
            pf.terminate()
        subprocess.run(k + ["delete", "ns", NS, "--ignore-not-found", "--wait=false"], capture_output=True)


@pytest.fixture(scope="module")
def opts(s3env):
    return {"AWS_ENDPOINT_URL": s3env["LEARN_S3_ENDPOINT"], "AWS_ACCESS_KEY_ID": s3env["LEARN_S3_ACCESS_KEY"],
            "AWS_SECRET_ACCESS_KEY": s3env["LEARN_S3_SECRET_KEY"], "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true"}


@pytest.fixture(scope="module")
def bucket(s3env):
    s3 = fs.S3FileSystem(access_key=s3env["LEARN_S3_ACCESS_KEY"], secret_key=s3env["LEARN_S3_SECRET_KEY"],
                         endpoint_override=s3env["LEARN_S3_ENDPOINT"].replace("http://", ""), scheme="http",
                         region="us-east-1", allow_bucket_creation=True)
    name = "learn"
    s3.create_dir(name, recursive=True)
    return s3, name


@pytest.fixture
def uri(bucket):
    return f"s3://{bucket[1]}/t-{uuid.uuid4().hex[:8]}"


def test_a_table_on_s3_has_the_same_layout_as_on_disk(uri, opts, bucket):
    s3, name = bucket
    write_deltalake(uri, pa.table({"id": [1, 2]}), storage_options=opts)
    write_deltalake(uri, pa.table({"id": [3]}), mode="append", storage_options=opts)
    dt = DeltaTable(uri, storage_options=opts)
    assert dt.version() == 1 and read(dt).column("id").to_pylist() == [1, 2, 3]
    keys = sorted(i.path.split(f"{name}/", 1)[1].split("/", 1)[1] for i in s3.get_file_info(fs.FileSelector(uri.replace("s3://", ""), recursive=True)) if i.type == fs.FileType.File)
    assert [k for k in keys if k.startswith("_delta_log/")] == ["_delta_log/00000000000000000000.json", "_delta_log/00000000000000000001.json"]
    assert len([k for k in keys if k.endswith(".parquet")]) == 2
    assert dt.file_uris()[0].startswith("s3://")


def test_b_concurrent_appends_all_commit_exactly_once(uri, opts):
    """S3 에는 rename 원자성이 없다. conditional put(If-None-Match) 으로 같은 버전 파일을 두 번 못 만들게 한다.
    20개가 한꺼번에 밀리면 기본 재시도 15회가 모자랄 수 있어("Failed to commit transaction: 15") 넉넉히 준다."""
    write_deltalake(uri, pa.table({"id": [0]}), storage_options=opts)
    errors = []

    def append(n):
        try:
            write_deltalake(uri, pa.table({"id": [n]}), mode="append", storage_options=opts,
                            commit_properties=CommitProperties(max_commit_retries=200))
        except Exception as e:                                                # noqa: BLE001
            errors.append(repr(e))

    threads = [threading.Thread(target=append, args=(i,)) for i in range(1, 21)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    dt = DeltaTable(uri, storage_options=opts)
    assert errors == [] and dt.version() == 20 and dt.count() == 21            # 잃어버린 커밋도, 중복 버전도 없다


def test_c_without_retries_the_losers_get_commit_failed(uri, opts):
    """기본 max_commit_retries(15) 가 충돌을 숨긴다. 0 으로 두면 conditional put 거부가 그대로 보인다."""
    write_deltalake(uri, pa.table({"id": [0]}), storage_options=opts)
    results = []

    def append(n):
        try:
            write_deltalake(uri, pa.table({"id": [n]}), mode="append", storage_options=opts,
                            commit_properties=CommitProperties(max_commit_retries=0))
            results.append("ok")
        except CommitFailedError:
            results.append("conflict")

    threads = [threading.Thread(target=append, args=(i,)) for i in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert results.count("ok") >= 1 and results.count("conflict") >= 1 and len(results) == 8
    assert DeltaTable(uri, storage_options=opts).version() == results.count("ok")   # 성공한 수만큼만 버전이 올랐다


def test_d_wrong_secret_is_refused_and_env_vars_work_instead_of_storage_options(uri, opts, monkeypatch):
    write_deltalake(uri, pa.table({"id": [1]}), storage_options=opts)
    with pytest.raises(OSError, match="lacked the necessary privileges|Forbidden|403|SignatureDoesNotMatch"):
        DeltaTable(uri, storage_options={**opts, "AWS_SECRET_ACCESS_KEY": "wrong"})
    for k, v in opts.items():
        monkeypatch.setenv(k, v)
    assert DeltaTable(uri).version() == 0                                     # storage_options 없이 환경변수만으로


def test_e_polars_reads_s3_tables_with_the_same_storage_options(uri, opts):
    import polars as pl
    write_deltalake(uri, pa.table({"id": [7, 8]}), storage_options=opts)
    assert pl.scan_delta(uri, storage_options=opts).select("id").collect().to_series().to_list() == [7, 8]


def test_f_checkpoint_and_vacuum_work_on_s3(uri, opts, bucket):
    s3, _ = bucket
    write_deltalake(uri, pa.table({"id": [1]}), storage_options=opts)
    write_deltalake(uri, pa.table({"id": [2]}), mode="overwrite", storage_options=opts)
    dt = DeltaTable(uri, storage_options=opts)
    dt.create_checkpoint()
    keys = [i.path.rsplit("/", 1)[1] for i in s3.get_file_info(fs.FileSelector(uri.replace("s3://", "") + "/_delta_log", recursive=True))]
    assert "_last_checkpoint" in keys and "00000000000000000001.checkpoint.parquet" in keys
    deleted = DeltaTable(uri, storage_options=opts).vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
    assert len(deleted) == 1                                                  # overwrite 로 밀려난 v0 의 parquet
    assert read(uri if False else DeltaTable(uri, storage_options=opts)).column("id").to_pylist() == [2]
