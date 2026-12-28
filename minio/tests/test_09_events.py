"""notes/09-events.md 의 증거: notify_webhook 타깃(설정 시 연결 확인·재시작 필요·ARN), mc event add 필터(prefix/suffix) 와 S3 API 설정, 이벤트 payload,
이벤트 종류(Put/Copy/CompleteMultipartUpload/Get/Head/Delete/DeleteMarkerCreated), queue_dir 저장·재전송, ListenBucketNotification, Kafka 타깃."""
import json
import threading
import time
import uuid

import pytest
import requests

from conftest import CONTAINER, KAFKA_BOOTSTRAP, boto_client, docker, mc, minio_client, wait_for

WEBHOOK_ARN = "arn:minio:sqs::learn:webhook"
KAFKA_ARN = "arn:minio:sqs::learn:kafka"


def names(events):
    return [(e["Records"][0]["eventName"], e["Records"][0]["s3"]["object"]["key"]) for _, e in events]


def test_webhook_target_and_prefix_suffix_filter(webhook, b3, make_bucket):
    b = make_bucket("evt")
    assert WEBHOOK_ARN in mc("admin", "info", "local")["info"]["sqsARN"]
    # 타깃은 서버 전역(config), 구독은 버킷별. mc 의 put/delete 는 s3:ObjectCreated:*/s3:ObjectRemoved:* 로 펼쳐진다
    mc("event", "add", f"local/{b}", WEBHOOK_ARN, "--event", "put,delete", "--prefix", "in/", "--suffix", ".csv")
    ls = mc("event", "ls", f"local/{b}", WEBHOOK_ARN)
    assert (ls["event"], ls["prefix"], ls["suffix"]) == (["s3:ObjectCreated:*", "s3:ObjectRemoved:*"], "in/", ".csv")
    cfg = b3.get_bucket_notification_configuration(Bucket=b)["QueueConfigurations"][0]            # 같은 것이 S3 API 로 보인다
    assert cfg["QueueArn"] == WEBHOOK_ARN and cfg["Filter"]["Key"]["FilterRules"] == [{"Name": "prefix", "Value": "in/"}, {"Name": "suffix", "Value": ".csv"}]
    assert "destination ARN does not exist" in mc("event", "add", f"local/{b}", "arn:minio:sqs::nope:webhook", check=False)["error"]["cause"]["message"]
    b3.put_object(Bucket=b, Key="in/a b.csv", Body=b"1,2", ContentType="text/csv", Metadata={"owner": "learn"})
    b3.put_object(Bucket=b, Key="in/x.txt", Body=b"no")          # suffix 불일치
    b3.put_object(Bucket=b, Key="out/a.csv", Body=b"no")         # prefix 불일치
    b3.delete_object(Bucket=b, Key="in/a b.csv")
    got = webhook.drain(b, 3, timeout=20)
    assert names(got) == [("s3:ObjectCreated:Put", "in%2Fa+b.csv"), ("s3:ObjectRemoved:Delete", "in%2Fa+b.csv")]   # 키는 URL 인코딩(공백은 +)
    headers, event = got[0]
    assert headers["Authorization"] == "Bearer learn-token" and headers["Content-Type"] == "application/json"
    assert event["Key"] == f"{b}/in/a b.csv" and event["EventName"] == "s3:ObjectCreated:Put"              # 최상위 Key/EventName 은 MinIO 확장(디코딩된 키)
    rec = event["Records"][0]
    assert rec["eventSource"] == "minio:s3" and rec["eventVersion"] == "2.0" and rec["userIdentity"] == {"principalId": "learn"}
    assert rec["s3"]["bucket"] == {"name": b, "ownerIdentity": {"principalId": "learn"}, "arn": f"arn:aws:s3:::{b}"}
    obj = rec["s3"]["object"]
    assert obj["size"] == 3 and obj["contentType"] == "text/csv" and obj["userMetadata"]["X-Amz-Meta-Owner"] == "learn" and "sequencer" in obj
    assert rec["source"]["userAgent"].startswith("Boto3/") and rec["responseElements"]["x-amz-request-id"]


def test_event_types_via_s3_api_configuration(webhook, b3, make_bucket):
    b = make_bucket("evt")
    b3.put_bucket_notification_configuration(Bucket=b, NotificationConfiguration={"QueueConfigurations": [
        {"Id": "q1", "QueueArn": WEBHOOK_ARN, "Events": ["s3:ObjectCreated:*", "s3:ObjectRemoved:*", "s3:ObjectAccessed:*"],
         "Filter": {"Key": {"FilterRules": [{"Name": "prefix", "Value": "all/"}]}}}]})
    assert mc("event", "ls", f"local/{b}", WEBHOOK_ARN)["id"] == "q1"
    b3.put_object(Bucket=b, Key="all/g.txt", Body=b"g")
    b3.get_object(Bucket=b, Key="all/g.txt")["Body"].read()
    b3.head_object(Bucket=b, Key="all/g.txt")
    b3.copy_object(Bucket=b, Key="all/h.txt", CopySource={"Bucket": b, "Key": "all/g.txt"})
    mp = b3.create_multipart_upload(Bucket=b, Key="all/mp.bin")
    etag = b3.upload_part(Bucket=b, Key="all/mp.bin", UploadId=mp["UploadId"], PartNumber=1, Body=b"x" * 100)["ETag"]
    b3.complete_multipart_upload(Bucket=b, Key="all/mp.bin", UploadId=mp["UploadId"], MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]})
    b3.delete_objects(Bucket=b, Delete={"Objects": [{"Key": "all/g.txt"}, {"Key": "all/h.txt"}]})
    requests.get(minio_client().presigned_get_object(b, "all/mp.bin"), timeout=5)               # presigned 도 Accessed:Get
    b3.put_object(Bucket=b, Key="other/x", Body=b"x")                                            # prefix 밖
    got = webhook.drain(b, 9, timeout=20)
    # 동작마다 다른 이름. upload_part 자체는 이벤트가 없고 Complete 만 온다. 배치 삭제는 키마다 한 건. POST 하나에 Record 하나
    assert names(got) == [("s3:ObjectCreated:Put", "all%2Fg.txt"), ("s3:ObjectAccessed:Get", "all%2Fg.txt"), ("s3:ObjectAccessed:Head", "all%2Fg.txt"),
                          ("s3:ObjectCreated:Copy", "all%2Fh.txt"), ("s3:ObjectCreated:CompleteMultipartUpload", "all%2Fmp.bin"),
                          ("s3:ObjectRemoved:Delete", "all%2Fg.txt"), ("s3:ObjectRemoved:Delete", "all%2Fh.txt"), ("s3:ObjectAccessed:Get", "all%2Fmp.bin")]
    assert all(len(e["Records"]) == 1 for _, e in got)
    # ARN 없이 rm --force 는 버킷의 모든 구독을 지운다
    mc("event", "rm", f"local/{b}", "--force")
    assert "QueueConfigurations" not in b3.get_bucket_notification_configuration(Bucket=b)


def test_queue_dir_keeps_events_while_target_is_down(webhook, b3, make_bucket):
    """queue_dir 가 있으면 타깃이 죽어 있는 동안 이벤트를 디스크(.event 파일) 에 쌓았다가 살아나면 순서대로 다시 보낸다 (queue_limit 까지)."""
    b = make_bucket("evt")
    mc("event", "add", f"local/{b}", WEBHOOK_ARN, "--event", "put")
    webhook.stop()
    try:
        b3.put_object(Bucket=b, Key="offline1.txt", Body=b"o")
        b3.put_object(Bucket=b, Key="offline2.txt", Body=b"o")
        queued = wait_for(lambda: int(docker("exec", CONTAINER, "sh", "-c", "find /tmp/events/minio-webhook-learn -type f | wc -l").strip()) >= 2,
                          timeout=20, what="큐 파일")
        assert queued
    finally:
        webhook.start()
    got = webhook.drain(b, 2, timeout=90)
    assert names(got) == [("s3:ObjectCreated:Put", "offline1.txt"), ("s3:ObjectCreated:Put", "offline2.txt")]
    wait_for(lambda: docker("exec", CONTAINER, "sh", "-c", "find /tmp/events/minio-webhook-learn -type f | wc -l").strip() == "0", timeout=30, what="큐 비움")


def test_listen_bucket_notification_needs_no_target(b3, make_bucket):
    """ListenBucketNotification(MinIO 확장, `mc watch`) 은 타깃 설정 없이 HTTP 스트림으로 이벤트를 받는다. 연결 이후 발생한 것만 온다."""
    b = make_bucket("evtv", versioning=True)
    m = minio_client()
    threading.Timer(1.5, lambda: (b3.put_object(Bucket=b, Key="live/v.txt", Body=b"1"), b3.delete_object(Bucket=b, Key="live/v.txt"),
                                  b3.put_object(Bucket=b, Key="other/x", Body=b"x"))).start()
    seen = []
    with m.listen_bucket_notification(b, prefix="live/", events=["s3:ObjectCreated:*", "s3:ObjectRemoved:*"]) as stream:
        for e in stream:
            r = e["Records"][0]
            seen.append((r["eventName"], r["s3"]["object"]["key"], "versionId" in r["s3"]["object"]))
            if len(seen) == 2:
                break
    # 버저닝 버킷의 삭제는 DeleteMarkerCreated 로 오고 versionId 가 들어 있다. 스트림의 키는 인코딩되지 않는다
    assert seen == [("s3:ObjectCreated:Put", "live/v.txt", True), ("s3:ObjectRemoved:DeleteMarkerCreated", "live/v.txt", True)]


def test_kafka_target(kafka_topic, b3, make_bucket):
    from confluent_kafka import Consumer
    assert KAFKA_ARN in mc("admin", "info", "local")["info"]["sqsARN"]
    # 설정할 때 브로커에 실제로 연결해 본다 (안 되면 설정 거부)
    bad = mc("admin", "config", "set", "local", "notify_kafka:bad", "brokers=nowhere:9092", "topic=x", check=False)
    assert bad["status"] == "error" and "out of available brokers" in bad["error"]["cause"]["message"]
    b = make_bucket("evt")
    mc("event", "add", f"local/{b}", KAFKA_ARN, "--event", "put")
    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": f"learn-{uuid.uuid4().hex[:8]}", "auto.offset.reset": "earliest"})
    consumer.subscribe([kafka_topic])
    try:
        b3.put_object(Bucket=b, Key="k/1.txt", Body=b"1")
        deadline, msg = time.monotonic() + 30, None
        while time.monotonic() < deadline and msg is None:
            m = consumer.poll(1.0)
            if m is not None and not m.error() and json.loads(m.value())["Records"][0]["s3"]["bucket"]["name"] == b:
                msg = m
        assert msg is not None, "Kafka 로 이벤트가 오지 않음"
        # 메시지 키 = "<bucket>/<object>" (파티션 키로 쓰기 좋다), 값 = webhook 과 같은 JSON
        assert msg.key() == f"{b}/k/1.txt".encode()
        assert json.loads(msg.value())["Records"][0]["eventName"] == "s3:ObjectCreated:Put"
    finally:
        consumer.close()
