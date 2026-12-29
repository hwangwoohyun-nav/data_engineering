"""notes/11-notifications.md 의 증거: EventSubscription(Notification/Observability) → webhook 전송, 필터, HMAC 서명, 전송 상태/실패/복구, 테스트 전송, 비활성화."""
import base64
import hashlib
import hmac
import json
import time

import pytest

from conftest import OMError, Receiver, unique

SECRET = "s3cret"


@pytest.fixture(scope="module")
def receiver():
    r = Receiver(19580)
    yield r
    r.close()


@pytest.fixture(scope="module")
def table(api, shop_service):
    return api.get(f"/tables/name/{shop_service['name']}.shop.sales.orders")


@pytest.fixture(scope="module")
def other(api, shop_service):
    return api.get(f"/tables/name/{shop_service['name']}.shop.sales.customers")


def webhook(endpoint, **config):
    return {"category": "External", "type": "Webhook", "config": {"endpoint": endpoint, **config}}


@pytest.fixture(scope="module")
def sub(api, receiver, table):
    s = api.post("/events/subscriptions", {
        "name": unique("sub"), "alertType": "Notification", "resources": ["table"], "enabled": True, "pollInterval": 1, "batchSize": 10, "retries": 1,
        "input": {"filters": [{"name": "filterByFqn", "effect": "include", "arguments": [{"name": "fqnList", "input": [table["fullyQualifiedName"]]}]}],
                  "actions": []},
        "destinations": [webhook(f"{receiver.url}/om", authType={"type": "bearer", "secretKey": SECRET}, headers={"X-Learn": "1"})]})
    yield s
    api.delete(f"/events/subscriptions/{s['id']}")


def test_private_endpoints_are_rejected(api):
    for endpoint in ["http://172.17.0.1:19580/om", "http://10.0.0.5/om", "http://127.0.0.1:19580/om"]:
        with pytest.raises(OMError) as e:
            api.post("/events/subscriptions", {"name": unique("bad"), "alertType": "Notification", "resources": ["table"], "enabled": False,
                                               "input": {"filters": [], "actions": []}, "destinations": [webhook(endpoint)]})
        assert e.value.status == 400 and "private/internal network not allowed" in e.value.message
    with pytest.raises(OMError) as e:  # 1.x 의 config.secretKey 는 없어졌다 → authType
        api.post("/events/subscriptions", {"name": unique("bad"), "alertType": "Notification", "resources": ["table"],
                                           "input": {"filters": [], "actions": []}, "destinations": [webhook("http://198.51.100.1:1/x", secretKey="k")]})
    assert e.value.status == 400 and 'Unrecognized field "secretKey"' in e.value.message


def test_subscription_shape_and_delivery(api, receiver, sub, table, other):
    rule = sub["filteringRules"]["rules"][0]
    assert sub["filteringRules"]["resources"] == ["table"] and rule["effect"] == "include"
    assert rule["condition"] == f"matchAnyEntityFqn({{'{table['fullyQualifiedName']}'}})"  # input → 조건식으로 번역된다
    dest = sub["destinations"][0]
    assert dest["config"]["endpoint"] == "*********" and dest["config"]["authType"]["secretKey"] == "*********"  # 응답에서 마스킹
    assert api.get(f"/events/subscriptions/{sub['id']}/status/{dest['id']}")["status"] == "active"
    time.sleep(2)  # 구독이 현재 offset 부터 시작하도록
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/description", "value": "notify me"}])
    api.patch(f"/tables/{other['id']}", [{"op": "add", "path": "/description", "value": "not me"}])
    got = receiver.wait(timeout=60)
    time.sleep(5)
    assert len(receiver.received) == 1  # 필터에 걸린 orders 만, 한 이벤트에 한 번
    msg = got[0]
    assert msg["path"] == "/om" and msg["headers"]["X-Learn"] == "1" and msg["headers"]["Content-Type"] == "application/json"
    event = msg["json"]  # 본문은 ChangeEvent 하나 (목록 아님)
    assert event["eventType"] == "entityUpdated" and event["entityFullyQualifiedName"] == table["fullyQualifiedName"]
    assert event["changeDescription"]["fieldsUpdated"][0] == {"name": "description", "oldValue": "주문 헤더", "newValue": "notify me"}
    assert json.loads(event["entity"])["name"] == "orders"
    # HMAC-SHA256 서명: X-OM-Signature: sha256=<base64>
    expected = "sha256=" + base64.b64encode(hmac.new(SECRET.encode(), msg["raw"], hashlib.sha256).digest()).decode()
    assert msg["headers"]["X-OM-Signature"] == expected
    sent = api.get(f"/events/subscriptions/id/{sub['id']}/listSuccessfullySentChangeEvents", limit=5)
    assert [e["id"] for e in sent] == [event["id"]]
    diag = api.get(f"/events/subscriptions/id/{sub['id']}/diagnosticInfo")
    assert diag["hasProcessedAllEvents"] is True and diag["successfulEventsCount"] == 1 and diag["failedEventsCount"] == 0
    assert api.get(f"/events/subscriptions/id/{sub['id']}/eventsRecord")["successfulEventsCount"] == 1
    st = api.get(f"/events/subscriptions/{sub['id']}/status/{dest['id']}")
    assert st["status"] == "active" and st["lastSuccessfulAt"] > 0


def test_failure_and_recovery(api, receiver, sub, table):
    dest = sub["destinations"][0]
    receiver.status = 500
    receiver.clear()
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/description", "value": "fail me"}])
    receiver.wait(timeout=60)
    time.sleep(8)
    assert len(receiver.received) == 1  # retries=1 → 한 번 시도
    st = api.get(f"/events/subscriptions/{sub['id']}/status/{dest['id']}")
    assert st["status"] == "awaitingRetry" and st["lastFailedStatusCode"] == 500 and "HTTP 500" in st["lastFailedReason"]
    failed = api.get(f"/events/subscriptions/id/{sub['id']}/failedEvents", limit=5)
    assert failed[0]["failingSubscriptionId"] == dest["id"] and failed[0]["changeEvent"]["changeDescription"]["fieldsUpdated"][0]["newValue"] == "fail me"
    assert api.get(f"/events/subscriptions/id/{sub['id']}/diagnosticInfo")["failedEventsCount"] == 1
    receiver.status = 200
    receiver.clear()
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/description", "value": "recovered"}])
    got = receiver.wait(timeout=60)
    assert got[0]["json"]["changeDescription"]["fieldsUpdated"][0]["newValue"] == "recovered"  # 실패한 이벤트는 다시 안 오고 새 이벤트부터
    assert api.get(f"/events/subscriptions/{sub['id']}/status/{dest['id']}")["status"] == "active"


def test_test_destination_and_disable(api, receiver, sub, table):
    receiver.clear()
    res = api.post("/events/subscriptions/testDestination", {"destinations": [webhook(f"{receiver.url}/test")]})  # alertType 을 주면 400
    assert res[0]["statusDetails"]["status"] == "Success" and res[0]["statusDetails"]["statusCode"] == 200
    assert receiver.wait()[0]["json"] == {"message": "This is a test message from OpenMetadata to confirm your webhook destination is configured correctly."}
    api.patch(f"/events/subscriptions/{sub['id']}", [{"op": "replace", "path": "/enabled", "value": False}])
    receiver.clear()
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/description", "value": "disabled"}])
    time.sleep(6)
    assert receiver.received == []
    assert api.get(f"/events/subscriptions/{sub['id']}/status/{sub['destinations'][0]['id']}")["status"] == "disabled"


def test_observability_alert_for_failed_test(api, receiver, table):
    fqn = table["fullyQualifiedName"]
    resources = {r["name"]: r for r in api.get("/events/subscriptions/Observability/resources")["data"]}
    assert set(resources) == {"container", "dataContract", "ingestionPipeline", "pipeline", "table", "testCase", "testSuite", "topic"}
    assert [a["name"] for a in resources["testCase"]["supportedActions"]] == ["GetTestCaseStatusUpdates", "GetTestCaseStatusUpdatesUnderSuite"]
    api.post("/dataQuality/testSuites/basic", {"name": f"{fqn}.testSuite", "basicEntityReference": fqn})
    tc = api.post("/dataQuality/testCases", {"name": "rows", "testDefinition": "tableRowCountToEqual", "entityLink": f"<#E::table::{fqn}>",
                                             "parameterValues": [{"name": "value", "value": "1"}]})
    obs = api.post("/events/subscriptions", {
        "name": unique("obs"), "alertType": "Observability", "resources": ["testCase"], "enabled": True, "pollInterval": 1, "batchSize": 10,
        "input": {"filters": [{"name": "filterByTableNameTestCaseBelongsTo", "effect": "include", "arguments": [{"name": "tableNameList", "input": [fqn]}]}],
                  "actions": [{"name": "GetTestCaseStatusUpdates", "effect": "include", "arguments": [{"name": "testResultList", "input": ["Failed"]}]}]},
        "destinations": [webhook(f"{receiver.url}/obs")]})
    try:
        assert obs["filteringRules"]["actions"][0]["condition"] == "matchTestResult({'Failed'})"
        time.sleep(2)
        receiver.clear()
        api.post(f"/dataQuality/testCases/testCaseResults/{tc['fullyQualifiedName']}", {"timestamp": int(time.time() * 1000), "testCaseStatus": "Success", "result": "ok"})
        time.sleep(1)
        api.post(f"/dataQuality/testCases/testCaseResults/{tc['fullyQualifiedName']}", {"timestamp": int(time.time() * 1000), "testCaseStatus": "Failed", "result": "bad"})
        got = receiver.wait(timeout=60)
        time.sleep(4)
        assert len(receiver.received) == 1  # Success 는 action 필터에 걸러지고 Failed 만
        event = got[0]["json"]
        assert event["entityType"] == "testCase" and event["entityFullyQualifiedName"] == tc["fullyQualifiedName"]
        result = event["changeDescription"]["fieldsUpdated"][0]
        assert result["name"] == "testCaseResult" and result["newValue"]["testCaseStatus"] == "Failed" and result["newValue"]["incidentId"]
    finally:
        api.delete(f"/events/subscriptions/{obs['id']}")
