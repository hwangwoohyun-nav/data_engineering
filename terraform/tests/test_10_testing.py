"""notes/10-testing.md 의 증거: fmt/validate, variable validation vs precondition vs check, terraform test (plan/apply/mock/junit)."""
import re
import xml.etree.ElementTree as ET

from conftest import apply, init, outputs, plan_json, tf

CONFIG = "10-testing"


def test_fmt_check_exit_code_3_and_fmt_fixes(workdir):
    init(workdir)
    assert tf("fmt", "-check", "-recursive", cwd=workdir).returncode == 0
    ugly = workdir / "ugly.tf"
    ugly.write_text('variable   "x" {\n   default="y"\n}\n')
    r = tf("fmt", "-check", cwd=workdir, check=False)
    assert r.returncode == 3 and r.stdout.strip() == "ugly.tf"           # 3 = 고칠 파일이 있다
    r = tf("fmt", "-diff", cwd=workdir)
    assert '+  default = "y"' in r.stdout
    assert ugly.read_text() == 'variable "x" {\n  default = "y"\n}\n'    # -diff 도 실제로 고친다
    ugly.unlink()


def test_validate_does_not_evaluate_variable_validation(workdir, tmp_path):
    r = tf("validate", "-json", cwd=workdir)
    assert '"valid": true' in r.stdout
    main = workdir / "main.tf"
    original = main.read_text()
    main.write_text(original.replace("default = 1\n", "default = 99\n"))
    try:
        assert '"valid": true' in tf("validate", "-json", cwd=workdir).stdout   # 기본값이 validation 을 어겨도 통과
        r = tf("plan", "-no-color", cwd=workdir, check=False)
        assert r.returncode == 1 and "size 는 1..10 이어야 한다" in r.stderr    # 값이 들어가는 plan 에서 잡힌다
        main.write_text(original.replace("default = 1\n", 'default = "one"\n'))
        r = tf("validate", "-no-color", cwd=workdir, check=False)
        assert r.returncode == 1 and "Invalid default value for variable" in r.stderr   # 타입 오류는 validate 가 잡는다
    finally:
        main.write_text(original)


def test_precondition_blocks_plan_but_check_only_warns(workdir):
    r = tf("plan", "-no-color", "-var", "size=7", cwd=workdir, check=False)
    assert r.returncode == 1 and "Resource precondition failed" in r.stderr
    assert "dev 에서는 size 가 5 이하여야 한다 (받은 값: 7)" in r.stderr
    r = apply(workdir, "-var", "env=prod", "-var", "size=9")              # validation/precondition 통과, check 만 실패
    assert "Warning: Check block assertion failed" in r.stdout and "size 가 8 을 넘는다" in r.stdout
    assert "Apply complete!" in r.stdout
    assert (workdir / "out/report-prod.txt").read_text() == "size=9"
    plan = plan_json(workdir, "-var", "env=prod", "-var", "size=9")
    assert plan["checks"][0]["status"] == "fail"                         # plan JSON 에도 check 결과가 남는다
    assert plan["checks"][0]["address"]["name"] == "size_is_small"


def test_postcondition_runs_after_apply_with_self(workdir):
    assert len(outputs(workdir)["sha"]) == 64
    (workdir / "post.tf").write_text(
        'resource "terraform_data" "p" {\n  input = "x"\n  lifecycle {\n    postcondition {\n'
        '      condition     = self.output == "y"\n      error_message = "output 이 y 가 아니다: ${self.output}"\n    }\n  }\n}\n')
    r = apply(workdir, "-var", "env=prod", "-var", "size=9", check=False)
    (workdir / "post.tf").unlink()
    assert r.returncode == 1 and "Resource postcondition failed" in r.stderr and "output 이 y 가 아니다: x" in r.stderr
    tf("destroy", "-auto-approve", "-no-color", "-var", "env=prod", "-var", "size=9", cwd=workdir)


def test_terraform_test_runs_all_files_and_cleans_up(workdir):
    state_mtime = (workdir / "terraform.tfstate").stat().st_mtime_ns   # 앞 테스트의 destroy 가 남긴 빈 state
    r = tf("test", "-no-color", cwd=workdir)
    assert "Success! 8 passed, 0 failed." in r.stdout
    for name in ["defaults_render_size_1", "size_out_of_range_is_rejected", "dev_with_big_size_fails_precondition",
                 "prod_allows_big_size", "check_failure_can_be_expected", "apply_writes_file",
                 "second_run_sees_first_runs_state", "mocked_apply_touches_nothing"]:
        assert re.search(rf'run "{name}"\.\.\. pass', r.stdout), name
    assert not (workdir / "out").exists() or list((workdir / "out").iterdir()) == []   # apply run 의 파일은 정리됐다
    assert (workdir / "terraform.tfstate").stat().st_mtime_ns == state_mtime   # test 는 작업 디렉터리 state 를 안 쓴다


def test_terraform_test_filter_verbose_and_junit(workdir):
    r = tf("test", "-no-color", "-filter=tests/plan.tftest.hcl", "-verbose", cwd=workdir)
    assert "Success! 5 passed, 0 failed." in r.stdout
    assert "tests/apply.tftest.hcl" not in r.stdout
    assert "# local_file.report will be created" in r.stdout            # -verbose: plan 내용까지
    tf("test", "-no-color", "-junit-xml=report.xml", cwd=workdir)
    root = ET.parse(workdir / "report.xml").getroot()
    suites = {s.get("name"): s for s in root.findall("testsuite")}
    assert set(suites) == {"tests/plan.tftest.hcl", "tests/apply.tftest.hcl", "tests/mock.tftest.hcl"}
    assert suites["tests/apply.tftest.hcl"].get("tests") == "2" and suites["tests/apply.tftest.hcl"].get("failures") == "0"


def test_failing_assertion_reports_and_exits_1(workdir):
    (workdir / "tests/bad.tftest.hcl").write_text(
        'run "wrong" {\n  command = plan\n  assert {\n    condition     = local_file.report.content == "size=2"\n'
        '    error_message = "기본값은 size=1 인데 2 를 기대했다"\n  }\n}\n')
    r = tf("test", "-no-color", "-filter=tests/bad.tftest.hcl", cwd=workdir, check=False)
    (workdir / "tests/bad.tftest.hcl").unlink()
    assert r.returncode == 1
    assert 'run "wrong"... fail' in r.stdout and "Failure! 0 passed, 1 failed." in r.stdout
    assert "기본값은 size=1 인데 2 를 기대했다" in r.stderr + r.stdout
