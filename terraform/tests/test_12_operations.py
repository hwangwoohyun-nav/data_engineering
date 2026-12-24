"""notes/12-operations.md 의 증거: 환경별 tfvars, plan 파일(-out/apply/stale), -detailed-exitcode, -target,
-parallelism, -json UI, TF_LOG, 민감값이 plan/state 에 남는 문제."""
import json
import time
import zipfile

from conftest import apply, changes, destroy, init, outputs, plan_json, state_json, tf

CONFIG = "12-operations"
DEV = ["-var-file=envs/dev.tfvars"]
PROD = ["-var-file=envs/prod.tfvars"]


def test_plan_file_is_a_zip_with_config_state_and_variables(workdir):
    init(workdir)
    tf("plan", "-no-color", *DEV, "-out=tfplan", cwd=workdir)
    with zipfile.ZipFile(workdir / "tfplan") as z:
        names = z.namelist()
    assert {"tfplan", "tfstate", "tfstate-prev", "tfconfig/m-/main.tf", "tfconfig/modules.json", ".terraform.lock.hcl"} <= set(names)
    shown = json.loads(tf("show", "-json", "tfplan", cwd=workdir).stdout)
    assert shown["variables"]["env"]["value"] == "dev"
    assert shown["variables"]["db_password"]["value"] == "p@ss"          # 민감 변수도 plan 파일에 평문
    assert shown["applyable"] is True and shown["complete"] is True


def test_apply_saved_plan_then_it_is_stale(workdir):
    r = tf("apply", "-no-color", "tfplan", cwd=workdir)                 # 변수/승인 없이 그대로 적용
    assert "Resources: 2 added" in r.stdout and outputs(workdir)["worker_count"] == 1
    r = tf("apply", "-no-color", "tfplan", cwd=workdir, check=False)
    assert r.returncode == 1 and "Saved plan is stale" in r.stderr      # state serial 이 바뀌었다


def test_detailed_exitcode_for_ci(workdir):
    assert tf("plan", "-no-color", *DEV, "-detailed-exitcode", cwd=workdir, check=False).returncode == 0
    assert tf("plan", "-no-color", *PROD, "-detailed-exitcode", cwd=workdir, check=False).returncode == 2
    assert tf("plan", "-no-color", "-detailed-exitcode", cwd=workdir, check=False).returncode == 1   # env 누락


def test_target_applies_only_the_target_and_warns(workdir):
    r = tf("plan", "-no-color", *PROD, "-target=local_file.config", cwd=workdir)
    assert "Warning: Resource targeting is in effect" in r.stdout
    assert "Plan: 1 to add, 0 to change, 1 to destroy." in r.stdout     # worker 들은 건드리지 않음
    plan = plan_json(workdir, *PROD, "-target=local_file.config")
    assert set(changes(plan)) == {"local_file.config"}
    assert changes(plan_json(workdir, *PROD)) == {                       # 타깃 없이면 4건
        "local_file.config": ["delete", "create"], "local_file.worker[0]": ["delete", "create"],
        "local_file.worker[1]": ["create"], "local_file.worker[2]": ["create"]}


def test_parallelism_limits_concurrent_operations(workdir):
    t0 = time.monotonic()
    apply(workdir, *DEV, "-var", "sleep=2")                              # 3개 동시에 → ~2초
    parallel = time.monotonic() - t0
    assert "terraform_data.slow[2]" in tf("state", "list", cwd=workdir).stdout
    apply(workdir, *DEV)                                                 # sleep=0 → 3개 삭제
    t0 = time.monotonic()
    apply(workdir, *DEV, "-var", "sleep=2", "-parallelism=1")           # 하나씩 → ~6초
    serial = time.monotonic() - t0
    assert parallel < 4.5 and serial >= 6
    apply(workdir, *DEV)


def test_json_ui_stream_for_automation(workdir):
    r = tf("apply", "-auto-approve", "-json", *PROD, cwd=workdir)
    events = [json.loads(line) for line in r.stdout.splitlines()]
    types = [e["type"] for e in events]
    assert types[0] == "version" and events[0]["ui"] == "1.3"
    assert "change_summary" in types and types[-1] == "outputs"
    summary = [e for e in events if e["type"] == "change_summary" and e["changes"]["operation"] == "apply"][0]
    assert summary["changes"]["add"] == 4 and summary["changes"]["remove"] == 2   # replace 2 + 새 worker 2
    assert events[-1]["outputs"]["worker_count"]["value"] == 3


def test_tf_log_writes_debug_log_to_file(workdir, tmp_path):
    log = tmp_path / "tf.log"
    tf("plan", "-no-color", *PROD, cwd=workdir, env={"TF_LOG": "DEBUG", "TF_LOG_PATH": str(log)})
    text = log.read_text()
    assert "[DEBUG]" in text and "[TRACE]" not in text
    assert "terraform-provider-local" in text                            # 프로바이더 플러그인 기동 로그


def test_sensitive_values_are_plaintext_in_state(workdir):
    raw = (workdir / "terraform.tfstate").read_text()
    assert "password=p@ss" in raw                                        # state 파일엔 평문
    res = [r for r in state_json(workdir)["values"]["root_module"]["resources"] if r["address"] == "local_file.config"][0]
    assert res["sensitive_values"]["content"] is True                    # 표시만 sensitive
    assert res["values"]["content"].endswith("password=p@ss\n")
    r = tf("plan", "-no-color", *PROD, "-var", "db_password=other", cwd=workdir)
    assert "(sensitive value)" in r.stdout and "other" not in r.stdout   # 사람 출력만 가린다
    destroy(workdir, *PROD)
