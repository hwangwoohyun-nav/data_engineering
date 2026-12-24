"""notes/06-state.md 의 증거: state 명령, import 블록, drift/refresh 옵션, taint, 잠금, removed 블록."""
import json
import re
import subprocess
import time
from conftest import TERRAFORM, apply, base_env, changes, init, plan_json, state_list, tf, tf_json

CONFIG = "06-state"


def rc(plan):
    return {r["address"]: r for r in plan["resource_changes"]}


def test_state_list_show_pull(workdir):
    init(workdir)
    apply(workdir)
    assert sorted(state_list(workdir)) == ["local_file.a", "local_file.b", "random_string.token"]
    shown = tf_json("state", "show", "-json", "local_file.a", cwd=workdir)     # 1.16: 기계 판독 가능
    assert shown["format_version"] == "1.0" and shown["resource"]["values"]["content"] == "a"
    assert re.search(r'content\s+= "a"', tf("state", "show", "local_file.a", cwd=workdir).stdout)
    pulled = json.loads(tf("state", "pull", cwd=workdir).stdout)
    assert pulled["serial"] >= 1 and len(pulled["lineage"]) == 36
    assert {r["type"] for r in pulled["resources"]} == {"local_file", "random_string"}


def test_state_mv_matches_config_rename(workdir):
    main = workdir / "main.tf"
    main.write_text(main.read_text().replace('resource "local_file" "a" {', 'resource "local_file" "a_renamed" {'))
    assert changes(plan_json(workdir)) == {"local_file.a": ["delete"], "local_file.a_renamed": ["create"]}
    r = tf("state", "mv", "local_file.a", "local_file.a_renamed", cwd=workdir)
    assert "Successfully moved 1 object(s)." in r.stdout
    assert changes(plan_json(workdir)) == {}
    assert "local_file.a_renamed" in state_list(workdir)


def test_state_rm_forgets_then_create_overwrites(workdir):
    tf("state", "rm", "local_file.b", cwd=workdir)
    assert "local_file.b" not in state_list(workdir)
    assert (workdir / "out/b.txt").exists()                             # 파일은 그대로
    plan = plan_json(workdir)
    assert changes(plan) == {"local_file.b": ["create"]}                 # state 가 모르면 "새로 만든다"
    apply(workdir)
    assert "local_file.b" in state_list(workdir)


def test_import_block_with_generated_config(workdir):
    (workdir / "import.tf").write_text('import {\n  to = random_string.adopted\n  id = "abc12345"\n}\n')
    r = tf("plan", "-no-color", "-generate-config-out=generated.tf", cwd=workdir)
    assert "random_string.adopted will be imported" in r.stdout and "(config will be generated)" in r.stdout
    gen = (workdir / "generated.tf").read_text()
    assert 'resource "random_string" "adopted"' in gen and "length           = 8" in gen
    plan = plan_json(workdir)                                           # generated.tf 가 설정이 됐다
    assert changes(plan) == {}                                          # import 는 변경이 아니다
    assert rc(plan)["random_string.adopted"]["change"]["importing"] == {"id": "abc12345"}
    r = apply(workdir)
    assert "1 imported, 0 added" in r.stdout
    assert tf_json("state", "show", "-json", "random_string.adopted", cwd=workdir)["resource"]["values"]["result"] == "abc12345"
    (workdir / "import.tf").unlink()                                    # 블록은 한 번 쓰고 지운다
    assert changes(plan_json(workdir)) == {}


def test_import_is_provider_specific(workdir):
    (workdir / "out/pre.txt").write_text("pre")
    (workdir / "import2.tf").write_text(
        f'import {{\n  to = local_file.pre\n  id = "{workdir}/out/pre.txt"\n}}\n'
        'resource "local_file" "pre" {\n  filename = "' + str(workdir) + '/out/pre.txt"\n  content = "pre"\n}\n')
    r = tf("plan", "-no-color", cwd=workdir, check=False)
    (workdir / "import2.tf").unlink()
    assert r.returncode == 1 and "Resource Import Not Implemented" in r.stderr


def test_refresh_only_records_drift_without_fixing(workdir):
    (workdir / "out/a.txt").unlink()
    r = tf("plan", "-no-color", "-refresh-only", cwd=workdir)
    assert "local_file.a_renamed has been deleted" in r.stdout
    r = apply(workdir, "-refresh-only")
    assert "local_file.a_renamed" not in state_list(workdir)             # state 만 고쳤다
    assert not (workdir / "out/a.txt").exists()                         # 다시 만들지 않았다
    assert changes(plan_json(workdir)) == {"local_file.a_renamed": ["create"]}


def test_refresh_false_and_minimal_refresh_skip_drift(workdir):
    apply(workdir)                                                      # a 복구
    (workdir / "out/a.txt").unlink()                                    # 다시 drift
    assert changes(plan_json(workdir, "-refresh=false")) == {}          # refresh 없음 → 못 본다
    ch = changes(plan_json(workdir, "-minimal-refresh", "-var", "content_b=b2"))
    assert ch == {"local_file.b": ["delete", "create"]}                 # 변경 제안이 있는 b 만 refresh, a 는 건너뜀
    assert changes(plan_json(workdir, "-var", "content_b=b2")) == {
        "local_file.b": ["delete", "create"], "local_file.a_renamed": ["create"]}
    apply(workdir)


def test_taint_and_untaint(workdir):
    tf("taint", "local_file.b", cwd=workdir)
    plan = plan_json(workdir)
    assert changes(plan) == {"local_file.b": ["delete", "create"]}
    assert rc(plan)["local_file.b"]["action_reason"] == "replace_because_tainted"
    tf("untaint", "local_file.b", cwd=workdir)
    assert changes(plan_json(workdir)) == {}


def test_state_lock_blocks_concurrent_operations(workdir):
    cmd = [TERRAFORM, f"-chdir={workdir}", "apply", "-auto-approve", "-no-color", "-var", "slow=true"]
    p = subprocess.Popen(cmd, env=base_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.time() + 10
        while not (workdir / ".terraform.tfstate.lock.info").exists() and time.time() < deadline:
            time.sleep(0.1)
        info = json.loads((workdir / ".terraform.tfstate.lock.info").read_text())
        assert info["Operation"] == "OperationTypeApply" and info["Who"]
        r = tf("plan", "-no-color", "-lock-timeout=0s", cwd=workdir, check=False)
        assert r.returncode == 1 and "Error acquiring the state lock" in r.stderr
        r = tf("plan", "-no-color", "-lock=false", cwd=workdir)        # 잠금 무시 (위험)
        assert "Refreshing state" in r.stdout or "No changes" in r.stdout or "Plan:" in r.stdout
    finally:
        out, err = p.communicate(timeout=60)
    assert p.returncode == 0, err
    assert not (workdir / ".terraform.tfstate.lock.info").exists()
    apply(workdir)                                                      # slow=false → 제거


def test_removed_block_forgets_without_destroy(workdir):
    main = workdir / "main.tf"
    s = main.read_text()
    start = s.index('resource "local_file" "b" {')
    end = s.index("}\n", start) + 2
    main.write_text(s[:start] + s[end:])
    (workdir / "removed.tf").write_text(
        'removed {\n  from = local_file.b\n  lifecycle {\n    destroy = false\n  }\n}\n')
    plan = plan_json(workdir)
    assert changes(plan) == {"local_file.b": ["forget"]}
    r = apply(workdir)
    assert "0 destroyed" in r.stdout
    assert "local_file.b" not in state_list(workdir)
    assert (workdir / "out/b.txt").exists()                             # 실제 파일은 남는다
