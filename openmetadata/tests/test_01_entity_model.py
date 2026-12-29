"""notes/01-entity-model.md 의 증거: 엔티티 계층·FQN·Create 요청 vs 엔티티·PUT/PATCH·버전·페이지네이션·soft/hard delete, REST 와 SDK 양쪽."""
import json

import pytest

from conftest import Api, OMError, postgres_service_connection, unique

COLS = [{"name": "id", "dataType": "INT"},
        {"name": "email", "dataType": "VARCHAR", "dataLength": 200, "description": "메일"}]


@pytest.fixture(scope="module")
def tree(api, registry):
    """service → database → schema → table 을 REST 로 직접 만든다 (ingestion 없이)."""
    name = unique("model")
    svc = registry.add("/services/databaseServices", api.post(
        "/services/databaseServices",
        {"name": name, "serviceType": "Postgres", "connection": {"config": postgres_service_connection()}}))
    db = api.post("/databases", {"name": "shop", "service": name})
    sch = api.post("/databaseSchemas", {"name": "sales", "database": db["fullyQualifiedName"]})
    tbl = api.post("/tables", {"name": "orders", "databaseSchema": sch["fullyQualifiedName"], "columns": COLS})
    return {"name": name, "svc": svc, "db": db, "sch": sch, "tbl": tbl}


def test_hierarchy_and_fqn(api, tree):
    svc, db, sch, tbl = tree["svc"], tree["db"], tree["sch"], tree["tbl"]
    # FQN 은 계층을 점으로 이은 것. 열까지 이어진다
    assert db["fullyQualifiedName"] == f"{tree['name']}.shop"
    assert sch["fullyQualifiedName"] == f"{tree['name']}.shop.sales"
    assert tbl["fullyQualifiedName"] == f"{tree['name']}.shop.sales.orders"
    assert tbl["columns"][0]["fullyQualifiedName"] == f"{tree['name']}.shop.sales.orders.id"
    # 부모는 EntityReference(id/type/name/fqn) 로 들어 있다
    assert tbl["databaseSchema"]["type"] == "databaseSchema" and tbl["databaseSchema"]["id"] == sch["id"]
    assert tbl["service"]["id"] == svc["id"] and tbl["serviceType"] == "Postgres"
    # 이름에 점이 있으면 FQN 의 그 부분이 따옴표로 감싸진다
    weird = api.post("/tables", {"name": "weird.name", "databaseSchema": sch["fullyQualifiedName"], "columns": COLS})
    assert weird["fullyQualifiedName"] == f"{tree['name']}.shop.sales.\"weird.name\""
    assert weird["columns"][0]["fullyQualifiedName"] == f"{tree['name']}.shop.sales.\"weird.name\".id"
    # 따옴표가 든 FQN 으로도 조회된다
    assert api.get(f"/tables/name/{weird['fullyQualifiedName']}")["id"] == weird["id"]


def test_create_request_vs_entity(api, tree):
    tbl = tree["tbl"]
    # 요청(CreateTableRequest) 에는 없던 서버 생성 필드가 응답(Table 엔티티) 에 붙는다
    assert set(tbl) >= {"id", "fullyQualifiedName", "version", "updatedAt", "updatedBy", "href", "deleted"}
    assert tbl["version"] == 0.1 and tbl["updatedBy"] == "admin" and tbl["deleted"] is False
    assert tbl["columns"][0]["dataTypeDisplay"] == "int"  # 열에도 서버가 채운 것이 있다
    # 같은 이름으로 POST 는 409
    with pytest.raises(OMError) as e:
        api.post("/tables", {"name": "orders", "databaseSchema": tree["sch"]["fullyQualifiedName"], "columns": COLS})
    assert e.value.status == 409 and e.value.message == "Entity already exists"


def test_get_by_id_or_name_and_fields(api, tree):
    tbl = tree["tbl"]
    by_id = api.get(f"/tables/{tbl['id']}")
    by_name = api.get(f"/tables/name/{tbl['fullyQualifiedName']}")
    assert by_id["id"] == by_name["id"]
    # 기본 응답엔 columns 는 있지만 owners/tags 같은 관계 필드는 없다 → fields= 로 요청
    assert "columns" in by_id and "owners" not in by_id and "tags" not in by_id
    with_fields = api.get(f"/tables/{tbl['id']}", fields="owners,tags")
    assert with_fields["owners"] == [] and with_fields["tags"] == []
    with pytest.raises(OMError) as e:
        api.get(f"/tables/{tbl['id']}", fields="nope")
    assert e.value.status == 400 and e.value.message == "Invalid field name nope"


def test_put_is_create_or_update_and_versioning(api, tree):
    sch_fqn = tree["sch"]["fullyQualifiedName"]
    body = {"name": "orders", "databaseSchema": sch_fqn, "columns": COLS}
    same = api.put("/tables", body)
    assert same["version"] == 0.1 and "changeDescription" not in same  # 같은 내용이면 버전 그대로
    desc = api.put("/tables", {**body, "description": "주문"})
    assert desc["version"] == 0.2  # 필드 추가 = minor(+0.1)
    cd = desc["changeDescription"]
    assert cd["previousVersion"] == 0.1 and cd["fieldsAdded"] == [{"name": "description", "newValue": "주문"}]
    assert cd["changeSummary"]["description"]["changeSource"] == "Manual"
    dropped = api.put("/tables", {**body, "columns": COLS[:1], "description": "주문"})
    assert dropped["version"] == 1.2  # 열 삭제 = 하위 호환이 깨지는 major(+1.0)
    assert dropped["changeDescription"]["fieldsDeleted"][0]["name"] == "columns"
    # PUT 은 요청에 없는 필드를 지운다 (admin 이 보낸 PUT 에 description 이 없으면 설명이 사라진다)
    back = api.put("/tables", body)
    assert back.get("description") is None and [c["name"] for c in back["columns"]] == ["id", "email"]
    assert back["version"] == 1.3


def test_bot_put_cannot_erase_manual_description(api, bot_om, tree):
    """사람이 적은 설명은 bot(ingestion) 의 PUT 이 비워 두어도 유지된다 → ingestion 재실행이 설명을 지우지 않는 이유."""
    from metadata.generated.schema.api.data.createTable import CreateTableRequest
    from metadata.generated.schema.entity.data.table import Column, DataType

    tbl = api.patch(f"/tables/{tree['tbl']['id']}", [{"op": "add", "path": "/description", "value": "사람이 적음"}])
    v = tbl["version"]
    req = CreateTableRequest(name="orders", databaseSchema=tree["sch"]["fullyQualifiedName"],
                             columns=[Column(name="id", dataType=DataType.INT),
                                      Column(name="email", dataType=DataType.VARCHAR, dataLength=200, description="메일")])
    out = bot_om.create_or_update(req)
    assert out.description.root == "사람이 적음" and out.version.root == v
    # 같은 요청을 admin 이 PUT 하면 지워진다
    out = api.put("/tables", req.model_dump(mode="json", exclude_none=True))
    assert out.get("description") is None and out["version"] > v


def test_patch_is_partial_update_and_same_user_changes_consolidate(api, bot_om, tree):
    """PATCH 는 JSON Patch 로 일부만 고친다. 같은 사용자의 연속 변경은 한 버전으로 합쳐지고(consolidation),
    다른 사용자가 끼어들거나 major 변경이면 새 버전이 된다."""
    from metadata.generated.schema.entity.data.table import Table

    tbl = api.get(f"/tables/{tree['tbl']['id']}")
    # bot 이 한 번 바꿔 "직전 변경자" 를 admin 이 아니게 만든다 → 다음 admin 변경은 새 버전
    src = bot_om.get_by_id(entity=Table, entity_id=tbl["id"])
    dst = src.model_copy(deep=True)
    dst.description = "bot 이 적음"
    bot_patched = bot_om.patch(entity=Table, source=src, destination=dst)
    v = api.get(f"/tables/{tbl['id']}")["version"]
    first = api.patch(f"/tables/{tbl['id']}", [{"op": "replace", "path": "/description", "value": "주문 헤더"}])
    assert first["version"] == round(v + 0.1, 1) and first["updatedBy"] == "admin"
    assert first["changeDescription"]["fieldsUpdated"][0]["name"] == "description"
    # 같은 사용자(admin) 가 바로 이어서 고치면 버전이 그대로다(한 버전으로 합쳐진다).
    # 이번 호출만의 diff 는 incrementalChangeDescription 에 있다
    second = api.patch(f"/tables/{tbl['id']}", [{"op": "add", "path": "/columns/0/description", "value": "pk"}])
    assert second["version"] == first["version"]
    # (합쳐진 changeDescription 의 previousVersion 은 직전 버전이 아니라 현재 버전 번호로 찍힌다)
    assert second["changeDescription"]["previousVersion"] == first["version"]
    assert first["changeDescription"]["previousVersion"] == v
    # changeDescription 자체는 마지막 호출의 diff 만 담고, 누적은 changeSummary(필드별 변경자/시각) 에 남는다
    assert [f["name"] for f in second["changeDescription"]["fieldsAdded"]] == ["columns.id.description"]
    assert second["changeDescription"]["fieldsUpdated"] == []
    assert set(second["changeDescription"]["changeSummary"]) == {"description", "columns.id.description"}
    assert [f["name"] for f in second["incrementalChangeDescription"]["fieldsAdded"]] == ["columns.id.description"]
    assert second["incrementalChangeDescription"]["fieldsUpdated"] == []
    assert second["description"] == "주문 헤더" and [c["name"] for c in second["columns"]] == ["id", "email"]
    # 바뀐 게 없는 PATCH 는 아무것도 안 한다
    noop = api.patch(f"/tables/{tbl['id']}", [{"op": "replace", "path": "/description", "value": "주문 헤더"}])
    assert noop["version"] == first["version"]
    # 버전 이력에는 합쳐진 버전 하나만 남는다
    versions = api.get(f"/tables/{tbl['id']}/versions")["versions"]
    nums = [json.loads(x)["version"] if isinstance(x, str) else x["version"] for x in versions]
    assert nums.count(first["version"]) == 1 and v in nums


def test_list_pagination(api, tree):
    sch_fqn = tree["sch"]["fullyQualifiedName"]
    page1 = api.get("/tables", databaseSchema=sch_fqn, limit=1)
    assert page1["paging"]["total"] == 2 and len(page1["data"]) == 1 and "after" in page1["paging"]
    page2 = api.get("/tables", databaseSchema=sch_fqn, limit=1, after=page1["paging"]["after"])
    assert len(page2["data"]) == 1 and "after" not in page2["paging"] and "before" in page2["paging"]
    assert {page1["data"][0]["name"], page2["data"][0]["name"]} == {"orders", "weird.name"}
    # 목록 항목에도 columns 는 들어 있다 (owners/tags 같은 관계 필드만 fields 로 요청)
    assert "columns" in page1["data"][0] and "owners" not in page1["data"][0]


def test_soft_delete_restore_hard_delete(api, tree):
    tbl = tree["tbl"]
    fqn = tbl["fullyQualifiedName"]
    api.delete(f"/tables/{tbl['id']}")
    with pytest.raises(OMError) as e:
        api.get(f"/tables/name/{fqn}")
    assert e.value.status == 404 and "not found" in e.value.message
    # include=deleted 는 "삭제된 것만", include=all 은 둘 다
    deleted = api.get(f"/tables/name/{fqn}", include="deleted")
    assert deleted["deleted"] is True
    assert deleted["changeDescription"]["fieldsUpdated"][0] == {"name": "deleted", "oldValue": False, "newValue": True}
    assert api.get(f"/tables/name/{fqn}", include="all")["deleted"] is True
    assert [t["name"] for t in api.get("/tables", databaseSchema=tree["sch"]["fullyQualifiedName"])["data"]] == ["weird.name"]
    # 이름은 아직 점유돼 있어 같은 이름으로 못 만든다
    with pytest.raises(OMError) as e:
        api.post("/tables", {"name": "orders", "databaseSchema": tree["sch"]["fullyQualifiedName"], "columns": COLS})
    assert e.value.status == 409
    restored = api.put("/tables/restore", {"id": tbl["id"]})
    assert restored["deleted"] is False
    # 자식이 있는 스키마는 recursive 없이 못 지운다. recursive soft delete 는 자식도 soft delete, restore 하면 같이 돌아온다
    with pytest.raises(OMError) as e:
        api.delete(f"/databaseSchemas/{tree['sch']['id']}")
    assert e.value.status == 400 and e.value.message == "databaseSchema is not empty"
    api.delete(f"/databaseSchemas/{tree['sch']['id']}", recursive="true")
    assert api.get(f"/tables/name/{fqn}", include="deleted")["deleted"] is True
    api.put("/databaseSchemas/restore", {"id": tree["sch"]["id"]})
    assert api.get(f"/tables/name/{fqn}")["deleted"] is False
    # hard delete 는 흔적이 없다
    weird_fqn = f"{tree['name']}.shop.sales.\"weird.name\""
    api.delete(f"/tables/name/{weird_fqn}", hardDelete="true")
    with pytest.raises(OMError) as e:
        api.get(f"/tables/name/{weird_fqn}", include="all")
    assert e.value.status == 404


def test_sdk_equivalents(om, api, registry):
    from metadata.generated.schema.api.data.createDatabase import CreateDatabaseRequest
    from metadata.generated.schema.api.data.createDatabaseSchema import CreateDatabaseSchemaRequest
    from metadata.generated.schema.api.data.createTable import CreateTableRequest
    from metadata.generated.schema.api.services.createDatabaseService import CreateDatabaseServiceRequest
    from metadata.generated.schema.entity.data.table import Column, DataType, Table
    from metadata.generated.schema.entity.services.connections.database.postgresConnection import PostgresConnection
    from metadata.generated.schema.entity.services.databaseService import DatabaseConnection, DatabaseService
    from metadata.utils import fqn

    name = unique("sdk")
    svc = om.create_or_update(CreateDatabaseServiceRequest(
        name=name, serviceType="Postgres",
        connection=DatabaseConnection(config=PostgresConnection(**postgres_service_connection()))))
    registry.add("/services/databaseServices", str(svc.id.root))
    db = om.create_or_update(CreateDatabaseRequest(name="shop", service=svc.fullyQualifiedName.root))
    sch = om.create_or_update(CreateDatabaseSchemaRequest(name="sales", database=db.fullyQualifiedName.root))
    tables = [om.create_or_update(CreateTableRequest(
        name=n, databaseSchema=sch.fullyQualifiedName.root,
        columns=[Column(name="id", dataType=DataType.INT)])) for n in ("a", "b", "c")]
    assert isinstance(tables[0], Table) and tables[0].version.root == 0.1
    # FQN 유틸: 만들기/쪼개기 (따옴표 규칙 포함)
    built = fqn.build(om, Table, service_name=name, database_name="shop", schema_name="sales", table_name="a")
    assert built == tables[0].fullyQualifiedName.root
    # split 은 따옴표를 벗기지 않는다. unquote_name 으로 벗긴다
    assert fqn.split(f'{name}.shop.sales."weird.name".id') == [name, "shop", "sales", '"weird.name"', "id"]
    assert fqn.unquote_name('"weird.name"') == "weird.name"
    # 조회: fields 는 리스트. 없는 FQN 은 None (예외 아님)
    got = om.get_by_name(entity=Table, fqn=built, fields=["owners", "tags"])
    assert got.id == tables[0].id and got.owners.root == []
    assert om.get_by_name(entity=Table, fqn=built + "_nope") is None
    assert om.get_by_id(entity=Table, entity_id=tables[0].id).name.root == "a"
    # 목록: list_entities 는 한 페이지(after 커서), list_all_entities 는 generator 로 전부
    page = om.list_entities(entity=Table, params={"databaseSchema": sch.fullyQualifiedName.root}, limit=2)
    assert len(page.entities) == 2 and page.total == 3 and page.after
    assert sorted(t.name.root for t in om.list_all_entities(
        entity=Table, params={"databaseSchema": sch.fullyQualifiedName.root}, limit=2)) == ["a", "b", "c"]
    # PATCH: 원본과 바꾼 사본을 주면 SDK 가 JSON Patch 를 만든다
    src = tables[0]
    dst = src.model_copy(deep=True)
    dst.description = "SDK 로 고침"
    patched = om.patch(entity=Table, source=src, destination=dst)
    assert patched.description.root == "SDK 로 고침" and patched.version.root == 0.2
    assert api.get(f"/tables/{src.id.root}")["description"] == "SDK 로 고침"
    # 삭제: soft → get_by_name 은 None, REST include=deleted 로는 보임 → hard
    om.delete(entity=Table, entity_id=tables[1].id)
    assert om.get_by_name(entity=Table, fqn=tables[1].fullyQualifiedName.root) is None
    assert api.get(f"/tables/{tables[1].id.root}", include="deleted")["deleted"] is True
    om.delete(entity=Table, entity_id=tables[1].id, hard_delete=True)
    with pytest.raises(OMError):
        api.get(f"/tables/{tables[1].id.root}", include="all")
    ref = om.get_entity_reference(entity=Table, fqn=built)
    assert ref.type == "table" and ref.id == tables[0].id
