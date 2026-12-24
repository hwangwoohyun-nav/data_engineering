"""notes/11-aws.md 의 증거: AWS 프로바이더를 moto 로 — S3/SQS/IAM/DynamoDB 로 데이터 파이프라인 인프라,
default_tags, S3→SQS 알림, 객체 갱신(etag), 버킷 이름 변경의 연쇄 replace."""
import json
import time
import urllib.parse

import pytest

from conftest import apply, aws_env, boto, changes, destroy, init, outputs, plan_json, tf

CONFIG = "11-aws"


@pytest.fixture(scope="module")
def env(moto):
    return aws_env(moto)


def test_apply_builds_pipeline_infra(workdir, env, moto):
    init(workdir, env=env)
    r = apply(workdir, env=env)
    assert "Resources: 9 added" in r.stdout
    out = outputs(workdir, env=env)
    assert out["account_id"] == "123456789012"                           # moto 의 고정 계정
    assert out["bucket"] == "learn-pipeline-raw-123456789012"
    assert out["role_arn"] == "arn:aws:iam::123456789012:role/learn-pipeline-role"
    s3 = boto(moto, "s3")
    assert s3.get_bucket_versioning(Bucket=out["bucket"])["Status"] == "Enabled"
    tags = {t["Key"]: t["Value"] for t in s3.get_bucket_tagging(Bucket=out["bucket"])["TagSet"]}
    assert tags == {"project": "learn-pipeline", "managed_by": "terraform"}   # default_tags
    body = s3.get_object(Bucket=out["bucket"], Key="landing/sample.csv")["Body"].read()
    assert body == (workdir / "sample.csv").read_bytes()
    notif = s3.get_bucket_notification_configuration(Bucket=out["bucket"])["QueueConfigurations"][0]
    assert notif["Events"] == ["s3:ObjectCreated:*"] and notif["QueueArn"].endswith(":learn-pipeline-events")
    iam = boto(moto, "iam")
    assert iam.list_role_policies(RoleName="learn-pipeline-role")["PolicyNames"] == ["pipeline"]
    assert boto(moto, "dynamodb").describe_table(TableName="learn-pipeline-checkpoints")["Table"]["KeySchema"] == [
        {"AttributeName": "source", "KeyType": "HASH"}, {"AttributeName": "partition", "KeyType": "RANGE"}]


def test_policy_document_is_rendered_locally(workdir, env):
    doc = json.loads(outputs(workdir, env=env)["pipeline_policy_json"])
    sids = {s["Sid"]: s for s in doc["Statement"]}
    assert set(sids) == {"ReadRaw", "ConsumeEvents"}
    assert sids["ReadRaw"]["Resource"] == ["arn:aws:s3:::learn-pipeline-raw-123456789012/*",
                                           "arn:aws:s3:::learn-pipeline-raw-123456789012"]
    assert sids["ConsumeEvents"]["Action"] == ["sqs:ReceiveMessage", "sqs:DeleteMessage"]
    plan = plan_json(workdir, env=env)
    assert changes(plan) == {}                                           # default_tags 도 drift 를 만들지 않는다
    assert plan["prior_state"]["values"]["root_module"]["resources"]


def test_s3_event_lands_in_sqs_with_url_encoded_key(workdir, env, moto):
    out = outputs(workdir, env=env)
    boto(moto, "s3").put_object(Bucket=out["bucket"], Key="landing/new file.csv", Body=b"x")
    boto(moto, "s3").put_object(Bucket=out["bucket"], Key="other/ignored.csv", Body=b"x")   # prefix 밖
    sqs = boto(moto, "sqs")
    keys = []
    for _ in range(10):
        msgs = sqs.receive_message(QueueUrl=out["queue_url"], MaxNumberOfMessages=10, WaitTimeSeconds=1).get("Messages", [])
        for m in msgs:
            for rec in json.loads(m["Body"]).get("Records", []):
                keys.append(rec["s3"]["object"]["key"])
        if keys:
            break
        time.sleep(0.5)
    assert len(keys) == 1 and keys[0] != "landing/new file.csv"          # 키가 URL 인코딩되어 온다
    assert urllib.parse.unquote_plus(keys[0]) == "landing/new file.csv"  # (moto 는 / 까지 %2F 로, 실제 S3 는 공백→+ 정도)


def test_changing_source_file_updates_object_in_place(workdir, env, moto):
    (workdir / "sample.csv").write_text("id,value\n1,a\n2,b\n3,c\n")
    plan = plan_json(workdir, env=env)
    assert changes(plan) == {"aws_s3_object.sample": ["update"]}
    rc = [r for r in plan["resource_changes"] if r["address"] == "aws_s3_object.sample"][0]
    assert rc["change"]["before"]["etag"] != rc["change"]["after"]["etag"]   # filemd5 가 바뀌어 다시 올린다
    apply(workdir, env=env)
    body = boto(moto, "s3").get_object(Bucket=outputs(workdir, env=env)["bucket"], Key="landing/sample.csv")["Body"].read()
    assert body.endswith(b"3,c\n")


def test_renaming_project_cascades_replacements(workdir, env):
    plan = plan_json(workdir, "-var", "project=renamed", env=env)
    ch = changes(plan)
    assert ch["aws_s3_bucket.raw"] == ["delete", "create"]               # 버킷 이름은 ForceNew
    assert ch["aws_s3_object.sample"] == ["delete", "create"]            # bucket 참조가 바뀌니 따라서 replace
    assert ch["aws_s3_bucket_versioning.raw"] == ["delete", "create"]
    assert ch["aws_s3_bucket_notification.raw"] == ["delete", "create"]
    assert ch["aws_sqs_queue.events"] == ["delete", "create"]            # 큐 이름도 ForceNew
    assert ch["aws_iam_role.pipeline"] == ["delete", "create"]
    assert ch["aws_dynamodb_table.checkpoints"] == ["delete", "create"]
    assert ch["aws_sqs_queue_policy.events"] == ["update"] or ch["aws_sqs_queue_policy.events"] == ["delete", "create"]


def test_destroy_empties_the_mock_account(workdir, env, moto):
    # 테스트가 올린 추가 객체와 버전이 남아 있지만 force_destroy = true 라 버킷째 지운다 (없으면 destroy 가 실패했다)
    r = destroy(workdir, env=env)
    assert "Resources: 9 destroyed" in r.stdout
    # moto 는 세션 공용이라(07장의 tfstate 버킷 등) 이 장의 리소스만 없어졌는지 본다
    assert "learn-pipeline-raw-123456789012" not in [b["Name"] for b in boto(moto, "s3").list_buckets()["Buckets"]]
    assert not [q for q in boto(moto, "sqs").list_queues().get("QueueUrls", []) if "learn-pipeline" in q]
    assert "learn-pipeline-checkpoints" not in boto(moto, "dynamodb").list_tables()["TableNames"]
    assert "learn-pipeline-role" not in [r["RoleName"] for r in boto(moto, "iam").list_roles()["Roles"]]
