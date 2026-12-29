"""notes/10-versions-events.md 의 증거: 엔티티 버전/changeDescription, /events 변경 이벤트, 대화(conversation)·답글·반응, 태스크(요청 → 담당자 resolve/close), 공지."""
import json
import time

import pytest

from conftest import Api, OMError, login, unique

PW = "Learn-user-pw1!"
LABEL = {"tagFQN": "PII.Sensitive", "source": "Classification", "labelType": "Manual", "state": "Confirmed"}


def make_user(api, registry, prefix):
    u = api.post("/users", {"name": unique(prefix), "email": f"{unique(prefix)}@example.com",
                            "createPasswordType": "ADMIN_CREATE", "password": PW, "confirmPassword": PW})
    registry.add("/users", u)
    return u, Api(login(u["email"], PW))


@pytest.fixture(scope="module")
def t0():
    return int(time.time() * 1000) - 1000


@pytest.fixture(scope="module")
def table(api, shop_service):
    return api.get(f"/tables/name/{shop_service['name']}.shop.sales.orders")


@pytest.fixture(scope="module")
def link(table):
    return f"<#E::table::{table['fullyQualifiedName']}>"


def test_versions_and_change_description(api, shop_service, table):
    assert table["version"] == 0.2  # 0.1 생성 + ingestion 의 tableConstraints 갱신
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/description", "value": "d1"}])
    assert api.get(f"/tables/{table['id']}")["version"] == 0.3  # 설명 변경 = minor +0.1
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/tags", "value": [LABEL]}])
    assert api.get(f"/tables/{table['id']}")["version"] == 0.3  # 같은 사용자의 연속 변경은 한 버전으로 합쳐진다(01장)
    # 열 삭제 = major +1.0 (하위 호환 깨짐). PUT 은 보낸 필드만 남기므로 description/tags 도 지워진다
    schema = f"{shop_service['name']}.shop.sales"
    t = api.put("/tables", {"name": "orders", "databaseSchema": schema, "columns": [c for c in table["columns"] if c["name"] != "status"]})
    assert t["version"] == 1.3
    deleted = {f["name"] for f in t["changeDescription"]["fieldsDeleted"]}
    assert {"columns", "description"} <= deleted and t["changeDescription"]["previousVersion"] == 0.3
    # 열 타입 변경도 major
    cols = json.loads(json.dumps(table["columns"]))
    next(c for c in cols if c["name"] == "customer_id").update({"dataType": "BIGINT", "dataTypeDisplay": "bigint"})
    t = api.put("/tables", {"name": "orders", "databaseSchema": schema, "columns": cols})
    assert t["version"] == 2.3
    versions = [json.loads(v) for v in api.get(f"/tables/{table['id']}/versions")["versions"]]  # 각 버전은 JSON 문자열
    assert [(v["version"], (v.get("changeDescription") or {}).get("previousVersion")) for v in versions] == [
        (2.3, 1.3), (1.3, 0.3), (0.3, 0.2), (0.2, 0.1), (0.1, None)]
    old = api.get(f"/tables/{table['id']}/versions/0.1")
    assert [c["name"] for c in old["columns"]] == ["order_id", "customer_id", "status", "ordered_at"] and old["description"] == "주문 헤더"
    with pytest.raises(OMError) as e:
        api.get(f"/tables/{table['id']}/versions/9.9")
    assert e.value.status == 404


def test_change_events(api, table, t0):
    # 파라미터는 eventType 별로 entityType 목록: entityCreated=table&entityUpdated=table,...
    events = [e for e in api.get("/events", entityUpdated="table", timestamp=t0)["data"] if e["entityId"] == table["id"]]
    steps = [(e["previousVersion"], e["currentVersion"], e["userName"]) for e in events]
    # 합쳐진(0.3 → 0.3) 변경도 이벤트는 따로 온다
    assert steps == [(0.1, 0.2, "ingestion-bot"), (0.2, 0.3, "admin"), (0.3, 0.3, "admin"), (0.3, 1.3, "admin"), (1.3, 2.3, "admin")]
    assert [f["name"] for f in events[2]["changeDescription"]["fieldsAdded"]] == ["tags"]
    assert {"columns", "description"} <= {f["name"] for f in events[3]["changeDescription"]["fieldsDeleted"]}
    assert json.loads(events[0]["entity"])["name"] == "orders"  # 이벤트에 엔티티 전체가 JSON 문자열로 실려 온다
    created = [e for e in api.get("/events", entityCreated="table", timestamp=t0)["data"] if e["entityId"] == table["id"]]
    assert len(created) == 1 and created[0]["previousVersion"] == 0.1 and created[0]["currentVersion"] == 0.1  # 생성 이벤트는 prev == cur
    with pytest.raises(OMError) as e:  # 대화/스레드는 이벤트 엔티티가 아니다(2.x)
        api.get("/events", entityCreated="conversation", timestamp=t0)
    assert e.value.status == 400


def test_conversations(api, link):
    conv = api.post("/conversations", {"message": "이 테이블 쓰는 사람?", "about": link})
    assert conv["resolved"] is False and conv["entityRef"]["name"] == "orders" and conv["createdBy"]["name"] == "admin"
    reply = api.post(f"/conversations/{conv['id']}/replies", {"message": "저요"})
    assert reply["conversationId"] == conv["id"] and reply["author"]["name"] == "admin"
    api.put(f"/conversations/{conv['id']}/reaction/thumbsUp")
    got = api.get(f"/conversations/{conv['id']}")
    assert got["replyCount"] == 1 and [r["reactionType"] for r in got["reactions"]] == ["thumbsUp"]
    assert [c["message"] for c in api.get("/conversations", entityLink=link)["data"]] == ["이 테이블 쓰는 사람?"]
    api.patch(f"/conversations/{conv['id']}", [{"op": "add", "path": "/resolved", "value": True}])
    assert len(api.get("/conversations", entityLink=link, resolved="false")["data"]) == 0
    assert len(api.get("/conversations", entityLink=link, resolved="true")["data"]) == 1


def test_tasks_request_and_resolve(api, registry, table, link):
    requester, ra = make_user(api, registry, "req")
    assignee, aa = make_user(api, registry, "asg")
    # 요청자(DataConsumer) 가 설명 변경 태스크를 만든다. assignees 는 사용자/팀 "이름" 문자열
    task = ra.post("/tasks", {"category": "MetadataUpdate", "type": "DescriptionUpdate", "about": link,
                              "assignees": [assignee["name"]], "payload": {"suggestion": "주문 헤더 (제안)"}})
    assert task["taskId"].startswith("TASK-") and task["status"] == "Open" and task["payload"]["fieldPath"] == "description"
    assert [a["name"] for a in task["assignees"]] == [assignee["name"]] and task["createdBy"]["name"] == requester["name"]
    with pytest.raises(OMError) as e:
        ra.post("/tasks", {"category": "MetadataUpdate", "type": "DescriptionUpdate", "about": link, "assignees": [{"id": assignee["id"], "type": "user"}]})
    assert e.value.status == 400
    assert [x["taskId"] for x in aa.get("/tasks/assigned")["data"]] == [task["taskId"]] and [x["taskId"] for x in ra.get("/tasks/created")["data"]] == [task["taskId"]]
    with pytest.raises(OMError) as e:  # 요청자는 자기 태스크를 못 닫는다 (TaskAuthorPolicy)
        ra.post(f"/tasks/{task['id']}/resolve", {"resolutionType": "Approved", "newValue": "x"})
    assert e.value.status == 403 and "rule TaskAuthorPolicy-FilerCannotResolveOwnTask" in e.value.message
    # 담당자가 resolve 하면 서버가 newValue 로 엔티티를 고친다 (payload.suggestion 은 참고용)
    aa.post(f"/tasks/{task['id']}/resolve", {"resolutionType": "Approved", "newValue": "주문 헤더 (승인됨)", "comment": "ok"})
    t = api.get(f"/tables/{table['id']}")
    assert t["description"] == "주문 헤더 (승인됨)" and t["updatedBy"] == assignee["name"]
    done = api.get(f"/tasks/{task['id']}")
    assert done["status"] == "Approved" and done["resolution"]["resolvedBy"]["name"] == assignee["name"]
    with pytest.raises(OMError) as e:
        aa.post(f"/tasks/{task['id']}/resolve", {"resolutionType": "Approved"})
    assert e.value.status == 400 and "already in status 'Approved'" in e.value.message
    # 태그 요청: newValue 는 태그 목록 JSON 문자열
    tag_task = ra.post("/tasks", {"category": "MetadataUpdate", "type": "TagUpdate", "about": link, "assignees": [assignee["name"]],
                                  "payload": {"suggestion": [LABEL]}})
    assert tag_task["payload"]["fieldPath"] == "tags"
    aa.post(f"/tasks/{tag_task['id']}/resolve", {"resolutionType": "Approved", "newValue": json.dumps([LABEL])})
    assert [x["tagFQN"] for x in api.get(f"/tables/{table['id']}", fields="tags")["tags"]] == ["PII.Sensitive"]
    # close(취소) 와 Rejected 는 엔티티를 건드리지 않는다
    t3 = ra.post("/tasks", {"category": "MetadataUpdate", "type": "DescriptionUpdate", "about": link, "assignees": [assignee["name"]], "payload": {"suggestion": "no"}})
    aa.req("POST", f"/tasks/{t3['id']}/close", params={"comment": "nope"})
    assert api.get(f"/tasks/{t3['id']}")["status"] == "Cancelled"
    t4 = ra.post("/tasks", {"category": "MetadataUpdate", "type": "DescriptionUpdate", "about": link, "assignees": [assignee["name"]], "payload": {"suggestion": "no2"}})
    aa.post(f"/tasks/{t4['id']}/resolve", {"resolutionType": "Rejected", "comment": "no"})
    assert api.get(f"/tasks/{t4['id']}")["status"] == "Rejected" and api.get(f"/tables/{table['id']}")["description"] == "주문 헤더 (승인됨)"
    # 담당자를 안 주면 엔티티 소유자(팀이면 팀원) 에게 간다
    grp = registry.add("/teams", api.post("/teams", {"name": unique("grp"), "teamType": "Group", "users": [assignee["id"]]}))
    api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/owners", "value": [{"id": grp["id"], "type": "team"}]}])
    t5 = ra.post("/tasks", {"category": "MetadataUpdate", "type": "DescriptionUpdate", "about": link, "payload": {"suggestion": "fallback"}})
    assert t5["useEntityOwnerFallback"] is True and [a["name"] for a in t5["assignees"]] == [assignee["name"]]
    aa.post(f"/tasks/{t5['id']}/resolve", {"resolutionType": "Approved", "newValue": "fallback", "comment": "done"})
    assert api.get(f"/tables/{table['id']}")["description"] == "fallback"
    assert api.get(f"/tasks/{t5['id']}")["commentCount"] == 1  # resolve 의 comment 도 댓글 하나
    api.post(f"/tasks/{t5['id']}/comments", {"message": "thanks"})
    assert api.get(f"/tasks/{t5['id']}")["commentCount"] == 2
    ids = {x["taskId"] for x in api.get("/tasks", status="Approved", limit=100)["data"]}
    assert {task["taskId"], tag_task["taskId"], t5["taskId"]} <= ids and t3["taskId"] not in ids


def test_announcements(api, registry, link):
    now = int(time.time() * 1000)
    ann = registry.add("/announcements", api.post("/announcements", {
        "description": "점검 예정", "entityLink": link, "type": "Warning", "startTime": now - 1000, "endTime": now + 3_600_000}))
    assert ann["name"].startswith("announcement-") and ann["type"] == "Warning"
    assert [a["description"] for a in api.get("/announcements", entityLink=link, active="true")["data"]] == ["점검 예정"]
    future = registry.add("/announcements", api.post("/announcements", {
        "description": "다음 주", "entityLink": link, "startTime": now + 86_400_000, "endTime": now + 2 * 86_400_000}))
    assert [a["description"] for a in api.get("/announcements", entityLink=link, active="true")["data"]] == ["점검 예정"]
    assert {a["description"] for a in api.get("/announcements", entityLink=link)["data"]} == {"점검 예정", "다음 주"}
    # 끝이 시작보다 앞서도 서버는 거부하지 않는다 (UI 에서만 검증)
    bad = registry.add("/announcements", api.post("/announcements", {"description": "bad", "entityLink": link, "startTime": now, "endTime": now - 1}))
    assert bad["endTime"] < bad["startTime"]
