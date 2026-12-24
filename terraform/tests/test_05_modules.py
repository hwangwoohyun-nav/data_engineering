"""notes/05-modules.md 의 증거: 모듈 설치(init), 주소, for_each 모듈, 출력 전달, deprecated 출력 경고, moved 리팩터링."""
import json
import os

from conftest import apply, changes, init, outputs, plan_json, state_list, tf

CONFIG = "05-modules"


def test_init_installs_modules_into_dot_terraform(workdir):
    r = init(workdir)
    assert "Initializing modules..." in r.stdout
    manifest = json.loads((workdir / ".terraform/modules/modules.json").read_text())
    keys = sorted(m["Key"] for m in manifest["Modules"])
    assert keys == ["", "greet", "index", "many"]                     # for_each 모듈도 한 항목 (인스턴스 아님)
    assert all(m["Dir"] == "modules/textfile" for m in manifest["Modules"] if m["Key"])


def test_apply_module_addresses_and_outputs(workdir):
    apply(workdir)
    addrs = sorted(state_list(workdir))
    assert addrs == [
        "local_file.legacy",
        "module.greet.local_file.this",
        "module.index.local_file.this",
        'module.many["x"].local_file.this',
        'module.many["y"].local_file.this',
    ]
    out = outputs(workdir)
    assert out["greet_path"].endswith("/out/greet.txt")
    assert sorted(out["many_paths"]) == ["x", "y"]
    assert (workdir / "out/index.txt").read_text().count("\n") == 2   # 모듈 출력이 다른 모듈 입력으로 흘렀다
    assert len(out["greet_sha"]) == 64
    # 모듈 내부 리소스는 루트 output 으로 꺼내지 않으면 보이지 않지만 state 에는 전부 있다
    assert "sha" not in out


def test_referencing_deprecated_module_output_warns(workdir):
    (workdir / "dep.tf").write_text('output "old" {\n  value = module.greet.filename\n}\n')
    r = tf("plan", "-no-color", cwd=workdir)
    (workdir / "dep.tf").unlink()
    assert "Warning:" in r.stdout and "filename 대신 path 를 쓰세요" in r.stdout
    r = tf("plan", "-no-color", cwd=workdir)
    assert "filename 대신" not in r.stdout                             # 참조하지 않으면 조용


def test_module_sensitive_output_must_stay_sensitive(workdir):
    (workdir / "leak.tf").write_text('output "leak" {\n  value = module.greet.sha\n}\n')
    r = tf("plan", "-no-color", cwd=workdir, check=False)
    (workdir / "leak.tf").unlink()
    assert r.returncode == 1 and "Output refers to sensitive values" in r.stderr


def test_new_module_block_requires_init(workdir):
    (workdir / "extra.tf").write_text(
        'module "extra" {\n  source = "./modules/textfile"\n  dir = local.out\n  name = "extra"\n}\n')
    r = tf("plan", "-no-color", cwd=workdir, check=False)
    assert r.returncode == 1 and "Module not installed" in r.stderr
    init(workdir)
    assert changes(plan_json(workdir)) == {"module.extra.local_file.this": ["create"]}
    (workdir / "extra.tf").unlink()
    init(workdir)                                                      # 지운 뒤에도 init 으로 manifest 갱신


def test_moved_block_renames_state_without_recreating(workdir):
    legacy = workdir / "out/legacy.txt"
    before = (legacy.stat().st_ino, legacy.stat().st_mtime_ns)
    os.replace(workdir / "legacy.tf.after", workdir / "legacy.tf")
    init(workdir)                                                      # 새 모듈 블록
    plan = plan_json(workdir)
    assert changes(plan) == {}                                         # 교체 없음
    moved = [r for r in plan["resource_changes"] if r.get("previous_address")]
    assert [(r["previous_address"], r["address"]) for r in moved] == [
        ("local_file.legacy", "module.legacy.local_file.this")]
    assert moved[0]["change"]["actions"] == ["no-op"]
    r = apply(workdir)
    assert "local_file.legacy" not in state_list(workdir)
    assert "module.legacy.local_file.this" in state_list(workdir)
    assert (legacy.stat().st_ino, legacy.stat().st_mtime_ns) == before   # 파일을 건드리지 않았다
    assert "0 added, 0 changed, 0 destroyed" in r.stdout
