"""notes/03-unity-catalog.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상. 서버는 conftest.UCServer (docker)."""
import json
import logging
import os

import pytest
from databricks.sdk import WorkspaceClient, errors
from databricks.sdk.core import Config
from databricks.sdk.service.catalog import ColumnInfo, ColumnTypeName, DataSourceFormat, TableType

logging.getLogger("databricks.sdk").setLevel(logging.ERROR)

COLUMNS = [{"name": "id", "type_name": "LONG", "type_text": "bigint", "type_json": '{"name":"id","type":"long","nullable":true,"metadata":{}}', "position": 0, "nullable": True},
           {"name": "name", "type_name": "STRING", "type_text": "string", "type_json": '{"name":"name","type":"string","nullable":true,"metadata":{}}', "position": 1, "nullable": True}]


def test_sample_catalog_has_three_level_namespace_and_sibling_securables(uc):
    status, body = uc.call("GET", "/catalogs")
    assert status == 200 and [c["name"] for c in body["catalogs"]] == ["unity"]
    assert [s["full_name"] for s in uc.call("GET", "/schemas?catalog_name=unity")[1]["schemas"]] == ["unity.default"]
    tables = {t["name"]: t for t in uc.call("GET", "/tables?catalog_name=unity&schema_name=default")[1]["tables"]}
    assert set(tables) == {"marksheet", "marksheet_uniform", "numbers", "user_countries"}
    assert (tables["numbers"]["table_type"], tables["numbers"]["data_source_format"]) == ("EXTERNAL", "DELTA")
    assert tables["marksheet"]["table_type"] == "MANAGED" and "/managed/unity/default/tables/marksheet" in tables["marksheet"]["storage_location"]
    assert {v["name"] for v in uc.call("GET", "/volumes?catalog_name=unity&schema_name=default")[1]["volumes"]} == {"json_files", "txt_files"}
    assert {f["name"] for f in uc.call("GET", "/functions?catalog_name=unity&schema_name=default")[1]["functions"]} == {"lowercase", "sum"}   # 스키마 아래에 테이블·볼륨·함수가 나란히


def test_rest_create_is_metadata_only_and_managed_needs_a_storage_root(uc):
    assert uc.call("POST", "/catalogs", json={"name": "learn", "comment": "c"})[0] == 200
    status, body = uc.call("POST", "/catalogs", json={"name": "learn"})
    assert (status, body["error_code"]) == (400, "CATALOG_ALREADY_EXISTS")
    assert uc.call("POST", "/schemas", json={"name": "s1", "catalog_name": "learn"})[1]["full_name"] == "learn.s1"
    status, body = uc.call("POST", "/tables", json={"name": "t1", "catalog_name": "learn", "schema_name": "s1", "table_type": "EXTERNAL",
                                                    "data_source_format": "DELTA", "storage_location": uc.location("t1"), "columns": COLUMNS})
    assert status == 200 and body["table_id"]
    assert os.listdir(uc.data_dir) == []                                       # 외부 테이블 등록은 메타데이터만: 파일을 만들지 않는다
    status, body = uc.call("GET", "/tables/learn.s1.t1")                       # 3단계 이름으로 조회
    assert status == 200 and [c["name"] for c in body["columns"]] == ["id", "name"] and body["storage_location"] == uc.location("t1")

    status, body = uc.call("POST", "/tables", json={"name": "t2", "catalog_name": "learn", "schema_name": "s1", "table_type": "MANAGED",
                                                    "data_source_format": "DELTA", "columns": COLUMNS})
    assert status == 500 and "stagingLocation" in body["message"]              # managed 는 카탈로그/스키마 storage_root 가 있어야

    status, body = uc.call("DELETE", "/schemas/learn.s1")
    assert (status, body["error_code"], body["message"]) == (400, "FAILED_PRECONDITION", "Cannot delete schema with tables")
    status, body = uc.call("POST", "/temporary-table-credentials", json={"table_id": uc.call("GET", "/tables/learn.s1.t1")[1]["table_id"], "operation": "READ"})
    assert status == 200 and body["url"] == uc.location("t1") and body["aws_temp_credentials"] is None   # file:// 엔 자격 증명이 없다


@pytest.fixture
def w(uc, clean_env):
    return WorkspaceClient(config=Config(host=uc.host, token="unused", retry_timeout_seconds=1, http_timeout_seconds=5))   # 인증 끔 서버: 토큰 값은 무관


def test_databricks_sdk_talks_to_the_oss_server_for_catalog_apis(uc, w):
    assert [c.name for c in w.catalogs.list()] == ["learn", "unity"]
    assert [s.full_name for s in w.schemas.list("unity")] == ["unity.default"]
    assert sorted(t.name for t in w.tables.list("unity", "default")) == ["marksheet", "marksheet_uniform", "numbers", "user_countries"]
    numbers = w.tables.get("unity.default.numbers")
    assert [(c.name, c.type_name) for c in numbers.columns] == [("as_int", ColumnTypeName.INT), ("as_double", ColumnTypeName.DOUBLE)]
    assert w.schemas.create(name="s2", catalog_name="learn").full_name == "learn.s2"
    created = w.tables.create(name="t3", catalog_name="learn", schema_name="s2", table_type=TableType.EXTERNAL, data_source_format=DataSourceFormat.DELTA,
                              storage_location=uc.location("t3"),
                              columns=[ColumnInfo(name="id", type_name=ColumnTypeName.LONG, type_text="bigint", type_json=COLUMNS[0]["type_json"], position=0)])
    assert created.name == "t3" and created.full_name is None               # OSS 응답엔 full_name 이 없어 SDK 필드가 비어 있다
    assert w.tables.get("learn.s2.t3").table_id
    assert [(f.name, f.routine_definition) for f in w.functions.list("unity", "default")][0] == ("lowercase", "g = s.lower()\\nreturn g")
    with pytest.raises(errors.NotFound):
        w.current_user.me()                                                   # SCIM 같은 워크스페이스 API 는 없다


def test_sdk_delete_succeeds_but_raises_because_the_oss_body_is_not_json(uc, w):
    with pytest.raises(json.JSONDecodeError):
        w.tables.delete("learn.s2.t3")                                        # 서버가 본문으로 "200 OK" 텍스트를 보낸다
    assert [t.name for t in w.tables.list("learn", "s2")] == []               # 그래도 지워졌다
    for path in ("/tables/learn.s1.t1", "/schemas/learn.s1", "/schemas/learn.s2", "/catalogs/learn"):
        assert uc.call("DELETE", path) == (200, "200 OK")
    assert [c.name for c in w.catalogs.list()] == ["unity"]
