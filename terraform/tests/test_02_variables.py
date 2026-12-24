"""notes/02-variables.md 의 증거: 변수 타입/검증/우선순위, sensitive, optional(), output 타입/deprecated."""
import json

from conftest import apply, init, outputs, plan_json, tf

CONFIG = "02-variables"


def test_required_variable_without_value_fails(workdir):
    init(workdir)
    r = tf("plan", cwd=workdir, check=False)
    assert r.returncode == 1
    assert "No value for required variable" in r.stderr


def test_validation_and_type_conversion(workdir):
    r = tf("plan", "-var", "name=x", "-var", "env=staging", cwd=workdir, check=False)
    assert r.returncode == 1 and "env 는 dev 또는 prod 여야 한다. 받은 값: staging" in r.stderr
    plan = plan_json(workdir, "-var", "name=x", "-var", "size=3")   # 문자열 "3" → number 3
    assert plan["planned_values"]["outputs"]["size"]["value"] == 3
    r = tf("plan", "-var", "name=x", "-var", "size=abc", cwd=workdir, check=False)
    assert r.returncode == 1 and "Invalid value for input variable" in r.stderr


def test_precedence_env_tfvars_auto_cli(workdir):
    def resolved(*args, env=None):
        return plan_json(workdir, *args, env=env)["planned_values"]["outputs"]["full_name"]["value"]

    assert resolved(env={"TF_VAR_name": "env"}) == "env-dev"
    (workdir / "terraform.tfvars").write_text('name = "tfvars"\n')
    assert resolved(env={"TF_VAR_name": "env"}) == "tfvars-dev"           # 파일이 환경변수를 이긴다
    (workdir / "a.auto.tfvars").write_text('name = "auto"\n')
    assert resolved() == "auto-dev"                                        # *.auto.tfvars 가 terraform.tfvars 를 이긴다
    (workdir / "custom.tfvars").write_text('name = "varfile"\n')
    assert resolved("-var-file=custom.tfvars") == "varfile-dev"
    assert resolved("-var-file=custom.tfvars", "-var", "name=cli") == "cli-dev"
    assert resolved("-var", "name=cli", "-var-file=custom.tfvars") == "varfile-dev"  # 명령줄은 적은 순서, 뒤가 이김
    (workdir / "terraform.tfvars").unlink()
    (workdir / "custom.tfvars").unlink()


def test_nullable_false_and_optional_defaults(workdir):
    plan = plan_json(workdir, "-var", "region=null")
    assert plan["planned_values"]["outputs"]["region"]["value"] == "null"  # -var 의 null 은 string 변수엔 문자열 "null"
    (workdir / "null.tfvars").write_text("region = null\n")
    plan = plan_json(workdir, "-var-file=null.tfvars")                     # HCL 의 null 이 진짜 null
    (workdir / "null.tfvars").unlink()
    pv = plan["planned_values"]["outputs"]
    assert pv["region"]["value"] == "ap-northeast-2"                       # nullable=false: null → default
    assert pv["owner_or_default"]["value"] == "nobody"
    assert pv["settings"]["value"] == {"port": 8080, "debug": False, "labels": []}   # optional 기본값이 채워진다
    plan = plan_json(workdir, "-var", 'settings={port=9000, labels=["a"]}')
    assert plan["planned_values"]["outputs"]["settings"]["value"] == {"port": 9000, "debug": False, "labels": ["a"]}


def test_sensitive_is_redacted_only_for_humans(workdir):
    apply(workdir)
    human = tf("output", cwd=workdir).stdout
    assert "secret = <sensitive>" in human
    assert "s3cr3t" not in human
    assert outputs(workdir)["secret"] == "s3cr3t"                          # -json 은 평문
    assert tf("output", "-raw", "secret", cwd=workdir).stdout == "s3cr3t"
    st = json.loads((workdir / "terraform.tfstate").read_text())
    assert st["outputs"]["secret"] == {"value": "s3cr3t", "type": "string", "sensitive": True}   # state 도 평문
    plan = plan_json(workdir, "-var", "secret=other")
    assert plan["output_changes"]["secret"]["after_sensitive"] is True
    assert plan["output_changes"]["secret"]["after"] == "other"           # plan JSON 도 평문


def test_sensitive_value_in_non_sensitive_output_is_an_error(workdir):
    (workdir / "leak.tf").write_text('output "leak" {\n  value = var.secret\n}\n')
    r = tf("plan", cwd=workdir, check=False)
    (workdir / "leak.tf").unlink()
    assert r.returncode == 1 and "Output refers to sensitive values" in r.stderr


def test_deprecated_variable_warns_only_when_set(workdir):
    r = tf("plan", "-var", "old_name=x", cwd=workdir)
    assert "Warning:" in r.stdout and "old_name 대신 name 을 쓰세요" in r.stdout
    r = tf("plan", cwd=workdir)
    assert "old_name 대신" not in r.stdout                                 # 값을 안 주면 조용하다


def test_root_output_cannot_be_deprecated(workdir):
    (workdir / "legacy.tf").write_text('output "legacy" {\n  value      = "legacy"\n  deprecated = "곧 사라진다"\n}\n')
    r = tf("plan", cwd=workdir, check=False)
    (workdir / "legacy.tf").unlink()
    assert r.returncode == 1 and "Root module outputs cannot be deprecated" in r.stderr
