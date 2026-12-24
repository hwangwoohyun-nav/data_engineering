"""notes/01-workflow.md 의 증거: init → plan → apply → (plan 재실행) → destroy 한 바퀴와 state 파일."""
import json
from pathlib import Path

from conftest import apply, changes, destroy, init, outputs, plan_json, state_list, state_resources, tf

CONFIG = "01-workflow"


def test_init_creates_dot_terraform_and_lock(workdir):
    init(workdir)
    assert (workdir / ".terraform" / "providers").is_dir()
    assert (workdir / ".terraform.lock.hcl").exists()
    assert not (workdir / "terraform.tfstate").exists()    # init 은 state 를 만들지 않는다


def test_first_plan_creates_both_and_values_are_unknown(workdir):
    plan = plan_json(workdir)
    assert changes(plan) == {"random_pet.name": ["create"], "local_file.hello": ["create"]}
    rc = {r["address"]: r["change"] for r in plan["resource_changes"]}
    assert rc["random_pet.name"]["before"] is None                  # 아직 없음
    assert rc["random_pet.name"]["after_unknown"]["id"] is True      # apply 해 봐야 아는 값
    assert rc["local_file.hello"]["after_unknown"]["filename"] is True
    assert rc["local_file.hello"]["after_unknown"].get("content") is True
    # -detailed-exitcode: 변경이 있으면 2
    r = tf("plan", "-detailed-exitcode", cwd=workdir, check=False)
    assert r.returncode == 2


def test_apply_creates_file_and_state(workdir):
    apply(workdir)
    out = outputs(workdir)
    pet = out["pet"]
    assert "-" in pet and len(pet.split("-")) == 2                  # length = 2 → "adj-noun"
    f = Path(out["file"])
    assert f.read_text() == f"hello {pet}\n"
    # state 파일은 JSON. 핵심 키: version/serial/lineage/resources
    st = json.loads((workdir / "terraform.tfstate").read_text())
    assert st["version"] == 4
    assert st["terraform_version"].startswith("1.17")
    assert {r["type"] for r in st["resources"]} == {"random_pet", "local_file"}
    assert sorted(state_list(workdir)) == ["local_file.hello", "random_pet.name"]
    # local_file 은 내용 해시(sha256 등)를 state 에 같이 기록한다
    vals = state_resources(workdir)["local_file.hello"]
    assert vals["content"] == f"hello {pet}\n" and len(vals["content_sha256"]) == 64


def test_second_plan_and_apply_are_noop(workdir):
    serial_before = json.loads((workdir / "terraform.tfstate").read_text())["serial"]
    assert changes(plan_json(workdir)) == {}
    r = tf("plan", "-detailed-exitcode", cwd=workdir, check=False)
    assert r.returncode == 0
    r = apply(workdir)
    assert "No changes." in r.stdout
    serial_after = json.loads((workdir / "terraform.tfstate").read_text())["serial"]
    assert serial_after == serial_before
    assert outputs(workdir)["pet"] == outputs(workdir)["pet"]       # random 값은 state 에 고정된다


def test_changing_content_replaces_local_file(workdir):
    pet = outputs(workdir)["pet"]
    plan = plan_json(workdir, "-var", "greeting=bye")
    assert changes(plan) == {"local_file.hello": ["delete", "create"]}   # update 가 아니라 replace
    rc = {r["address"]: r for r in plan["resource_changes"]}
    assert rc["local_file.hello"]["change"]["replace_paths"] == [["content"]]
    apply(workdir, "-var", "greeting=bye")
    assert Path(outputs(workdir)["file"]).read_text() == f"bye {pet}\n"
    assert outputs(workdir)["pet"] == pet                          # random_pet 은 건드리지 않는다


def test_deleting_file_outside_is_detected_by_refresh(workdir):
    f = Path(outputs(workdir)["file"])
    f.unlink()
    plan = plan_json(workdir, "-var", "greeting=bye")
    assert changes(plan) == {"local_file.hello": ["create"]}
    rc = {r["address"]: r for r in plan["resource_changes"]}
    assert rc["local_file.hello"]["change"]["before"] is None       # refresh 가 "사라짐" 으로 갱신
    apply(workdir, "-var", "greeting=bye")
    assert f.exists()


def test_destroy_removes_resources_and_keeps_backup(workdir):
    f = Path(outputs(workdir)["file"])
    r = destroy(workdir, "-var", "greeting=bye")
    assert "Destroy complete! Resources: 2 destroyed." in r.stdout
    assert not f.exists()
    assert state_list(workdir) == []
    assert (workdir / "terraform.tfstate.backup").exists()
    backup = json.loads((workdir / "terraform.tfstate.backup").read_text())
    assert len(backup["resources"]) == 2                            # 직전 state 가 백업에 남는다
    assert outputs(workdir) == {}                                   # 출력도 사라진다
