"""notes/07-backend.md 의 증거: s3 백엔드(moto) 부분 설정, 원격 state 와 잠금, workspace, remote_state, 마이그레이션."""
import json
import subprocess
import time

import pytest

from conftest import (TERRAFORM, apply, aws_env, base_env, boto, changes, copy_config, destroy, init, outputs,
                      plan_json, s3_keys, state_list, tf, tf_json)

CONFIG = "07-backend"
BUCKET = "tfstate"
KEY = "learn/07/terraform.tfstate"


@pytest.fixture(scope="module")
def env(moto):
    boto(moto, "s3").create_bucket(Bucket=BUCKET)
    return aws_env(moto)


def backend_args(key=KEY, lock=True):
    return [f"-backend-config=bucket={BUCKET}", f"-backend-config=key={key}",
            "-backend-config=region=us-east-1", f"-backend-config=use_lockfile={'true' if lock else 'false'}"]


def test_backend_block_cannot_use_variables(workdir, env):
    (workdir / "bad.tf").write_text(
        'variable "b" {\n  default = "x"\n}\nterraform {\n  backend "local" {\n    path = var.b\n  }\n}\n')
    r = tf("init", "-no-color", cwd=workdir, env=env, check=False)
    (workdir / "bad.tf").unlink()
    assert r.returncode == 1 and "Variables not allowed" in r.stderr


def test_init_with_partial_backend_config_stores_state_remotely(workdir, env, moto):
    r = init(workdir, *backend_args(), env=env)
    assert 'Successfully configured the backend "s3"' in r.stdout
    # 백엔드 설정은 .terraform/terraform.tfstate 에 (로컬 메타데이터), 실제 state 는 아니다
    meta = json.loads((workdir / ".terraform/terraform.tfstate").read_text())
    assert meta["backend"]["type"] == "s3" and meta["backend"]["config"]["key"] == KEY
    apply(workdir, env=env)
    assert not (workdir / "terraform.tfstate").exists()                # 로컬 state 파일 없음
    assert KEY in s3_keys(moto, BUCKET)
    remote = json.loads(boto(moto, "s3").get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
    assert remote["outputs"]["pet"]["value"] == outputs(workdir, env=env)["pet"]
    assert json.loads(tf("state", "pull", cwd=workdir, env=env).stdout)["lineage"] == remote["lineage"]


def test_use_lockfile_puts_tflock_object(workdir, env, moto):
    cmd = [TERRAFORM, f"-chdir={workdir}", "apply", "-auto-approve", "-no-color", "-var", "slow=true"]
    p = subprocess.Popen(cmd, env=base_env(**env), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.time() + 10
        while KEY + ".tflock" not in s3_keys(moto, BUCKET) and time.time() < deadline:
            time.sleep(0.1)
        lock = json.loads(boto(moto, "s3").get_object(Bucket=BUCKET, Key=KEY + ".tflock")["Body"].read())
        assert lock["Operation"] == "OperationTypeApply"
        r = tf("plan", "-no-color", "-lock-timeout=0s", cwd=workdir, env=env, check=False)
        assert r.returncode == 1 and "Error acquiring the state lock" in r.stderr
        assert "PreconditionFailed" in r.stderr                        # 조건부 PutObject(If-None-Match) 로 잠근다
    finally:
        out, err = p.communicate(timeout=60)
    assert p.returncode == 0, err
    assert KEY + ".tflock" not in s3_keys(moto, BUCKET)
    apply(workdir, env=env)                                            # slow 제거


def test_workspaces_have_separate_state_keys(workdir, env, moto):
    default_pet = outputs(workdir, env=env)["pet"]
    tf("workspace", "new", "dev", cwd=workdir, env=env)
    assert (workdir / ".terraform/environment").read_text() == "dev"
    assert state_list(workdir, env=env) == []                           # 새 workspace 는 빈 state
    apply(workdir, env=env)
    out = outputs(workdir, env=env)
    assert out["workspace"] == "dev" and out["pet"] != default_pet
    assert f"env:/dev/{KEY}" in s3_keys(moto, BUCKET)                   # 키 앞에 env:/<이름>/
    ws = tf_json("workspace", "list", "-json", cwd=workdir, env=env)
    assert [w["name"] for w in ws["workspaces"]] == ["default", "dev"]
    assert [w for w in ws["workspaces"] if w.get("is_current")][0]["name"] == "dev"
    tf("workspace", "select", "default", cwd=workdir, env=env)
    assert outputs(workdir, env=env)["pet"] == default_pet
    r = tf("workspace", "delete", "dev", cwd=workdir, env=env, check=False)
    assert r.returncode == 1 and "Workspace is not empty" in r.stderr
    r = tf("workspace", "delete", "-force", "dev", cwd=workdir, env=env)
    assert 'was non-empty' in r.stdout                                  # 리소스는 고아가 된다
    assert f"env:/dev/{KEY}" not in s3_keys(moto, BUCKET)


def test_remote_state_data_source_reads_outputs(workdir, env, tmp_path):
    consumer = copy_config("07-backend/consumer", tmp_path / "consumer")
    init(consumer, env=env)
    apply(consumer, "-var", f"bucket={BUCKET}", "-var", f"key={KEY}", env=env)
    assert outputs(consumer, env=env)["producer_pet"] == outputs(workdir, env=env)["pet"]


def test_changing_backend_config_needs_migrate_or_reconfigure(workdir, env, moto):
    new_key = "learn/07/moved.tfstate"
    r = tf("init", "-no-color", *backend_args(key=new_key), cwd=workdir, env=env, check=False)
    assert r.returncode == 1 and "Backend configuration changed" in r.stderr
    r = tf("init", "-no-color", "-migrate-state", "-force-copy", *backend_args(key=new_key), cwd=workdir, env=env)
    assert new_key in s3_keys(moto, BUCKET)
    assert "random_pet.name" in state_list(workdir, env=env)
    # -reconfigure 는 옮기지 않고 새 위치를 그냥 쓴다 → state 자체가 없다
    other_key = "learn/07/fresh.tfstate"
    tf("init", "-no-color", "-reconfigure", *backend_args(key=other_key), cwd=workdir, env=env)
    r = tf("state", "list", cwd=workdir, env=env, check=False)
    assert r.returncode == 1 and "State management commands require a state file" in r.stderr
    assert changes(plan_json(workdir, env=env)) == {"random_pet.name": ["create"]}   # 처음부터 다시 만들려 한다
    assert other_key not in s3_keys(moto, BUCKET)                       # plan 만으로는 객체도 안 생긴다
    tf("init", "-no-color", "-reconfigure", *backend_args(key=new_key), cwd=workdir, env=env)
    assert "random_pet.name" in state_list(workdir, env=env)
    destroy(workdir, env=env)


def test_migrate_local_state_to_s3(env, moto, tmp_path):
    wd = copy_config("07-backend/migrate", tmp_path / "migrate")
    init(wd, env=env)
    apply(wd, env=env)
    assert (wd / "terraform.tfstate").exists()
    local_lineage = json.loads((wd / "terraform.tfstate").read_text())["lineage"]
    (wd / "backend.tf.after").rename(wd / "backend.tf")
    r = tf("init", "-no-color", "-migrate-state", "-force-copy", cwd=wd, env=env)
    assert "Successfully configured the backend" in r.stdout
    remote = json.loads(boto(moto, "s3").get_object(Bucket=BUCKET, Key="migrate/terraform.tfstate")["Body"].read())
    assert remote["lineage"] != local_lineage                           # 복사본은 새 lineage 를 받는다
    assert remote["serial"] == 1 and [r["type"] for r in remote["resources"]] == ["terraform_data"]
    assert state_list(wd, env=env) == ["terraform_data.x"]
    assert changes(plan_json(wd, env=env)) == {}
    assert (wd / "terraform.tfstate").stat().st_size == 0               # 로컬 파일은 0 바이트로 비워진다
    backup = json.loads((wd / "terraform.tfstate.backup").read_text())
    assert backup["lineage"] == local_lineage and len(backup["resources"]) == 1   # 옛 내용은 backup 에
