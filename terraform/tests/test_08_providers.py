"""notes/08-providers.md 의 증거: required_providers/lock 파일/providers lock/-upgrade, alias 와 모듈 전달,
프로바이더 함수, Docker 프로바이더로 이미지·네트워크·컨테이너."""
import json
import re
import subprocess
import urllib.request

import pytest

from conftest import apply, copy_config, destroy, init, outputs, plan_json, tf, tf_json

CONFIG = "08-providers"


@pytest.fixture(scope="module", autouse=True)
def docker_available():
    r = subprocess.run(["docker", "info"], capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("로컬 docker 데몬이 없음")


def docker_inspect(name):
    r = subprocess.run(["docker", "inspect", name], capture_output=True, text=True)
    return json.loads(r.stdout)[0] if r.returncode == 0 else None


def test_init_records_every_provider_in_lock_file(workdir):
    init(workdir)
    lock = (workdir / ".terraform.lock.hcl").read_text()
    assert sorted(re.findall(r'provider "registry.terraform.io/([^"]+)"', lock)) == [
        "hashicorp/local", "hashicorp/time", "kreuzwerker/docker"]
    assert lock.count("h1:") == 3                                      # 플랫폼(linux_amd64) 하나 → h1 하나씩
    tree = tf("providers", "-no-color", cwd=workdir).stdout
    assert "module.net" in tree and tree.count("kreuzwerker/docker") == 2   # 모듈도 요구한다
    schema = tf_json("providers", "schema", "-json", cwd=workdir)
    docker = schema["provider_schemas"]["registry.terraform.io/kreuzwerker/docker"]
    assert "docker_container" in docker["resource_schemas"]
    assert "rfc3339_parse" in schema["provider_schemas"]["registry.terraform.io/hashicorp/time"]["functions"]


def test_providers_lock_adds_hashes_for_other_platforms(tmp_path):
    wd = copy_config("00-setup", tmp_path / "lock")                      # 작은 프로바이더(local)로
    init(wd)
    before = (wd / ".terraform.lock.hcl").read_text()
    tf("providers", "lock", "-platform=linux_amd64", "-platform=darwin_arm64", cwd=wd)
    after = (wd / ".terraform.lock.hcl").read_text()
    assert before.count("h1:") == 1 and after.count("h1:") == 2         # 플랫폼마다 h1 하나
    assert after.count("zh:") >= before.count("zh:")                    # zh 는 레지스트리의 모든 zip 해시


def test_constraint_change_conflicts_with_lock_until_upgrade(tmp_path):
    wd = copy_config("00-setup", tmp_path / "upgrade")
    init(wd)
    main = wd / "main.tf"
    main.write_text(main.read_text().replace('version = "~> 2.9"', 'version = "= 2.9.0"'))
    r = tf("init", "-no-color", cwd=wd, check=False)
    assert r.returncode == 1 and "locked provider registry.terraform.io/hashicorp/local 2.9.1" in r.stderr
    r = tf("init", "-no-color", "-upgrade", cwd=wd)
    assert "Installing hashicorp/local v2.9.0" in r.stdout
    assert 'version     = "2.9.0"' in (wd / ".terraform.lock.hcl").read_text()


def test_alias_provider_is_visible_in_plan_config_only(workdir):
    plan = plan_json(workdir)
    cfg = plan["configuration"]
    assert cfg["provider_config"]["docker.other"]["alias"] == "other"
    res = {r["address"]: r["provider_config_key"] for r in cfg["root_module"]["resources"]}
    assert res == {"docker_container.web": "docker", "docker_image.nginx": "docker"}
    mod = cfg["root_module"]["module_calls"]["net"]["module"]["resources"]
    assert [(r["address"], r["provider_config_key"]) for r in mod] == [("docker_network.this", "docker.other")]
    planned = plan["planned_values"]["root_module"]["child_modules"][0]["resources"][0]
    assert planned["provider_name"] == "registry.terraform.io/kreuzwerker/docker"   # state 쪽엔 alias 가 없다


def test_apply_runs_a_container_on_a_random_host_port(workdir):
    apply(workdir)
    out = outputs(workdir)
    port = out["host_port"]
    assert 1024 < port < 65536
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as resp:
        assert resp.status == 200 and b"nginx" in resp.read()
    info = docker_inspect("learn-tf-08")
    assert info["Id"] == out["container_id"]
    assert "LEARN=terraform" in info["Config"]["Env"]
    assert list(info["NetworkSettings"]["Networks"]) == ["learn-tf-08-net"]
    assert out["year"] == 2026                                         # provider::time::rfc3339_parse


def test_drift_container_removed_outside_is_recreated(workdir):
    subprocess.run(["docker", "rm", "-f", "learn-tf-08"], check=True, capture_output=True)
    plan = plan_json(workdir)
    assert {r["address"]: r["change"]["actions"] for r in plan["resource_changes"]
            if r["change"]["actions"] != ["no-op"]} == {"docker_container.web": ["create"]}
    apply(workdir)
    assert docker_inspect("learn-tf-08") is not None


def test_destroy_keeps_image_locally(workdir):
    destroy(workdir)
    assert docker_inspect("learn-tf-08") is None
    assert docker_inspect("learn-tf-08-net") is None
    assert docker_inspect("nginx:1.27-alpine") is not None             # keep_locally = true
