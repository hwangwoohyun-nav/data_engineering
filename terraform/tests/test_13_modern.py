"""notes/13-modern.md 의 증거: ephemeral 변수/리소스(1.10), write-only 인자(1.11), terraform_data store(1.16),
action 블록과 -invoke(1.14), list 리소스와 terraform query(1.14). AWS 는 moto."""
import json
import time

import pytest

from conftest import apply, aws_env, boto, changes, destroy, init, outputs, plan_json, tf

CONFIG = "13-modern"


@pytest.fixture(scope="module")
def env(moto):
    return aws_env(moto)


def receive_all(moto, queue_url, wait=5):
    sqs = boto(moto, "sqs")
    bodies, deadline = [], time.time() + wait
    while time.time() < deadline:
        msgs = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1).get("Messages", [])
        for m in msgs:
            bodies.append(m["Body"])
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
        if bodies and not msgs:
            break
    return bodies


def test_plan_hides_ephemeral_and_write_only_values(workdir, env):
    init(workdir, env=env)
    plan = plan_json(workdir, env=env)
    rc = {r["address"]: r["change"] for r in plan["resource_changes"]}
    assert rc["aws_secretsmanager_secret_version.db"]["after"]["secret_string_wo"] is None      # 값이 plan 에 없다
    assert rc["aws_secretsmanager_secret_version.token"]["after"]["secret_string_wo"] is None   # ephemeral 변수도
    assert rc["terraform_data.db_password_keeper"]["after"]["store"]["input"] is None
    assert not any(a.startswith("ephemeral.") for a in rc)                                      # ephemeral 리소스는 변경 목록에 없음
    assert "Actions: 1 to invoke" in tf("plan", "-no-color", cwd=workdir, env=env).stdout


def test_ephemeral_variable_cannot_feed_a_normal_argument(workdir, env):
    (workdir / "leak.tf").write_text('resource "terraform_data" "leak" {\n  input = var.api_token\n}\n')
    r = tf("plan", "-no-color", cwd=workdir, env=env, check=False)
    (workdir / "leak.tf").unlink()
    assert r.returncode == 1 and "Invalid use of ephemeral value" in r.stderr


def test_apply_writes_secrets_but_state_keeps_none(workdir, env, moto):
    r = apply(workdir, env=env)
    assert "Resources: 13 added" in r.stdout and "Actions: 1 invoked" in r.stdout
    assert "Action complete: action.aws_sns_publish.deployed (triggered by terraform_data.release)" in r.stdout
    sm = boto(moto, "secretsmanager")
    db = sm.get_secret_value(SecretId="learn/db")["SecretString"]
    assert len(db) == 16
    assert sm.get_secret_value(SecretId="learn/db-copy")["SecretString"] == db      # ephemeral 로 읽어 write-only 로 복사
    assert sm.get_secret_value(SecretId="learn/api-token")["SecretString"] == "tok-default"
    raw = (workdir / "terraform.tfstate").read_text()
    assert "tok-default" not in raw                                                  # ephemeral 변수 값 없음
    st = json.loads(raw)
    assert [x["type"] for x in st["resources"] if x.get("mode") == "ephemeral"] == []
    versions = {x["name"]: x["instances"][0]["attributes"] for x in st["resources"] if x["type"] == "aws_secretsmanager_secret_version"}
    for v in versions.values():
        assert v["secret_string_wo"] is None and v["has_secret_string_wo"] is True and v["secret_string"] == ""
    keeper = [x for x in st["resources"] if x["name"] == "db_password_keeper"][0]["instances"][0]["attributes"]["store"]
    assert keeper["sensitive_output"]["value"] == db and keeper["input"] is None     # store 만 의도적으로 보존
    assert outputs(workdir, env=env)["db_password_from_store"] == db
    assert receive_all(moto, outputs(workdir, env=env)["queue_url"]) == ["release rotation=1"]   # action → SNS → SQS


def test_same_version_means_no_changes_even_though_ephemeral_regenerates(workdir, env):
    plan = plan_json(workdir, env=env)
    assert changes(plan) == {}
    assert "to invoke" not in tf("plan", "-no-color", cwd=workdir, env=env).stdout


def test_query_lists_existing_roles_without_state(workdir, env):
    r = tf("query", "-no-color", cwd=workdir, env=env)
    assert "list.aws_iam_role.all" in r.stdout and "learn-worker" in r.stdout
    r = tf("query", "-no-color", "-generate-config-out=imports.tf", cwd=workdir, env=env)
    gen = (workdir / "imports.tf").read_text()
    (workdir / "imports.tf").unlink()
    assert 'import {' in gen and 'resource "aws_iam_role"' in gen                      # 나열 → import 설정 초안


def test_bumping_wo_version_rotates_and_triggers_action(workdir, env, moto):
    old = outputs(workdir, env=env)["db_password_from_store"]
    ch = changes(plan_json(workdir, "-var", "rotation=2", env=env))
    assert ch["aws_secretsmanager_secret_version.db"] == ["delete", "create"]         # *_wo_version 변경은 replace
    assert ch["terraform_data.db_password_keeper"] == ["update"]
    assert ch["terraform_data.release"] == ["update"]
    apply(workdir, "-var", "rotation=2", env=env)
    new = outputs(workdir, env=env)["db_password_from_store"]
    assert new != old and len(new) == 16
    assert boto(moto, "secretsmanager").get_secret_value(SecretId="learn/db")["SecretString"] == new
    assert receive_all(moto, outputs(workdir, env=env)["queue_url"]) == ["release rotation=2"]


def test_invoke_runs_action_without_resource_changes(workdir, env, moto):
    r = apply(workdir, "-var", "rotation=2", "-invoke=action.aws_sns_publish.deployed", env=env)
    assert "Actions: 1 invoked" in r.stdout and "0 added, 0 changed, 0 destroyed" in r.stdout
    assert receive_all(moto, outputs(workdir, env=env)["queue_url"]) == ["release rotation=2"]


def test_destroy(workdir, env, moto):
    r = destroy(workdir, "-var", "rotation=2", env=env)
    assert "Resources: 13 destroyed" in r.stdout
    assert boto(moto, "secretsmanager").list_secrets()["SecretList"] == []
