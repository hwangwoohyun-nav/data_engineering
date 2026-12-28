"""notes/11-blocks-variables.md 의 증거. Variable set/get/overwrite/unset/CLI/템플릿, Secret 블록, 커스텀 블록 타입/문서/참조/갱신."""
import asyncio
import json

import pytest
from conftest import api, load_flows, prefect_cli, unique
from prefect.blocks.core import Block
from prefect.blocks.system import Secret
from prefect.utilities.templating import resolve_block_document_references, resolve_variables
from prefect.variables import Variable

F = load_flows("11_blocks_variables")


def test_variables_crud_and_validation():
    """Variable.set 은 JSON 값(str/int/bool/float/None/dict/list) 을 저장하고 같은 이름은 overwrite=True 없이는 ValueError. get 은 없으면 default.
    이름은 소문자/숫자/_/- 만(255자), 값은 직렬화 5000자 이하(422). tags 가능. unset 은 True/False."""
    name = unique("var")
    v = Variable.set(name, {"crew": ["a", "b"], "n": 3}, tags=["learn"])
    assert v.name == name and v.value == {"crew": ["a", "b"], "n": 3} and v.tags == ["learn"]
    assert Variable.get(name) == {"crew": ["a", "b"], "n": 3} and Variable.get(name + "-missing", default="d") == "d"
    with pytest.raises(ValueError, match="already exists"):
        Variable.set(name, 1)
    assert Variable.set(name, 42, overwrite=True).value == 42 and Variable.get(name) == 42
    got = api("GET", f"/variables/name/{name}")
    assert got["value"] == 42 and got["tags"] == []                                        # overwrite 는 통째로 교체: tags 를 다시 안 주면 사라진다
    assert Variable.unset(name) is True and Variable.unset(name) is False and Variable.get(name) is None

    with pytest.raises(Exception, match="(422|name|pattern)"):
        Variable.set("Bad Name", 1)
    with pytest.raises(Exception, match="(422|5000|length)"):
        Variable.set(unique("big"), "x" * 5001)
    for value in ("s", 1, 1.5, True, None, [1, "a"]):
        n = unique("t")
        Variable.set(n, value)
        assert Variable.get(n) == value
        Variable.unset(n)


def test_variables_cli_and_templating():
    """prefect variable set/get/ls/inspect/unset. set 의 값은 문자열이고 JSON 처럼 보이면 파싱된다. prefect.yaml 템플릿 `{{ prefect.variables.x }}` 는
    resolve_variables(async) 가 푼다(문자열 안 삽입 가능, 없는 변수는 비어 있는 문자열)."""
    name = unique("cli")
    prefect_cli("variable", "set", name, '{"env": "dev"}', "--tag", "cli")
    assert Variable.get(name) == {"env": "dev"}
    assert prefect_cli("variable", "get", name).stdout.strip().replace("'", '"').replace(" ", "") == '{"env":"dev"}'
    assert name in prefect_cli("variable", "ls").stdout and "dev" in prefect_cli("variable", "inspect", name).stdout
    r = prefect_cli("variable", "set", name, "plain", check=False)
    assert r.returncode != 0 and "already exists" in r.stdout + r.stderr
    prefect_cli("variable", "set", name, "plain", "--overwrite")
    assert Variable.get(name) == "plain"

    tpl = {"branch": "{{ prefect.variables." + name + " }}", "path": "/repo/{{ prefect.variables." + name + " }}/x", "n": 1, "missing": "{{ prefect.variables.nope-" + name + " }}"}
    assert asyncio.run(resolve_variables(tpl)) == {"branch": "plain", "path": "/repo/plain/x", "n": 1, "missing": ""}   # async 함수
    prefect_cli("variable", "unset", name, input="y\n")
    assert Variable.get(name) is None


def test_secret_block_and_block_documents():
    """Secret 블록: save(name) 로 블록 문서가 생기고 load(name).get() 으로 값을 읽는다. API/CLI 는 값을 가린다(include_secrets=true 면 보임).
    같은 이름 save 는 overwrite=True 없이는 ValueError, 없는 이름 load 는 ValueError. Block.load('secret/<name>') 로도 된다.
    문서를 API 로 고치면 다음 load 가 새 값을 본다(재배포 없이 설정 교체). 블록 이름은 소문자/숫자/대시."""
    name = unique("secret")
    doc_id = str(Secret(value="p@ss").save(name))
    try:
        assert Secret.load(name).get() == "p@ss" and Block.load(f"secret/{name}").get() == "p@ss"
        with pytest.raises(ValueError, match="already"):
            Secret(value="x").save(name)
        with pytest.raises(ValueError, match="Unable to find"):
            Secret.load(name + "-nope")
        doc = api("GET", f"/block_documents/{doc_id}")
        assert doc["data"] == {"value": "********"} and doc["block_type_name"] == "Secret" and doc["block_type"]["slug"] == "secret"
        assert api("GET", f"/block_documents/{doc_id}?include_secrets=true")["data"] == {"value": "p@ss"}
        out = prefect_cli("block", "inspect", f"secret/{name}").stdout
        assert "********" in out and "p@ss" not in out
        assert f"secret/{name}" in prefect_cli("block", "ls").stdout

        Secret(value="rotated").save(name, overwrite=True)
        assert Secret.load(name).get() == "rotated"
        api("PATCH", f"/block_documents/{doc_id}", json={"data": {"value": "patched"}, "merge_existing_data": True})
        assert Secret.load(name).get() == "patched"
        with pytest.raises(Exception, match="(422|name|lowercase)"):
            Secret(value="x").save("Bad_Name")
    finally:
        prefect_cli("block", "delete", f"secret/{name}", input="y\n", check=False)
    assert api("GET", f"/block_documents/{doc_id}", ok=(404,))


def test_custom_block_type_schema_and_documents():
    """커스텀 블록: Block 서브클래스(pydantic). register_type_and_schema() 가 타입(slug 는 클래스명 kebab, _block_type_slug 로 바꿀 수 있음) 과
    스키마(필드 JSON 스키마, 버전은 prefect 버전) 를 등록한다. save/load 로 문서를 만들고 메서드가 붙은 인스턴스로 돌아온다.
    SecretStr/SecretDict 필드는 repr 과 API 에서 가려진다. _description 은 docstring, _code_example 은 docstring 의 코드 블록."""
    F.LearnCube.register_type_and_schema()
    F.LearnCreds.register_type_and_schema()
    bt = api("GET", "/block_types/slug/learncube")
    assert bt["name"] == "LearnCube" and bt["description"].startswith("학습용 정육면체 블록") and "LearnCube.load" in bt["code_example"]
    assert F.LearnCube.get_block_type_slug() == "learncube" and F.LearnCreds.get_block_type_slug() == "learn-credentials"
    assert api("GET", "/block_types/slug/learn-credentials")["name"] == "Learn Credentials"
    schemas = api("POST", "/block_schemas/filter", json={"block_schemas": {"block_type_id": {"any_": [bt["id"]]}}})
    mine = [x for x in schemas if x["checksum"] == F.LearnCube._calculate_schema_checksum()]   # 한 타입에 스키마 여러 버전(체크섬) 이 쌓인다
    assert len(mine) == 1 and mine[0]["fields"]["properties"]["edge_length"]["type"] == "number" and mine[0]["fields"]["required"] == ["edge_length"]
    assert mine[0]["version"] == "non-versioned"                                          # 커스텀 블록 스키마는 버전 없음 (내장은 prefect 버전)
    sec = api("POST", "/block_schemas/filter", json={"block_schemas": {"block_type_id": {"any_": [api("GET", "/block_types/slug/secret")["id"]]}}})
    assert api("GET", "/admin/version") in {x["version"] for x in sec}

    name = unique("cube")
    doc_id = str(F.LearnCube(edge_length=2.0, color="red").save(name))
    cube = F.LearnCube.load(name)
    assert isinstance(cube, F.LearnCube) and cube.get_volume() == 8.0 and cube.color == "red"
    assert cube._block_document_id and str(cube._block_document_id) == doc_id and cube._block_document_name == name

    cname = unique("creds")
    F.LearnCreds(username="u", password="pw", extras={"token": "t"}).save(cname)
    creds = F.LearnCreds.load(cname)
    assert creds.password.get_secret_value() == "pw" and creds.extras.get_secret_value() == {"token": "t"}
    assert "pw" not in repr(creds) and "t'" not in repr(creds) and "**********" in repr(creds)
    doc = api("GET", f"/block_documents/{creds._block_document_id}")
    assert doc["data"] == {"username": "u", "password": "********", "extras": {"token": "********"}, "region": None}
    assert api("GET", f"/block_documents/{creds._block_document_id}?include_secrets=true")["data"]["password"] == "pw"

    assert "learncube" in prefect_cli("block", "type", "ls").stdout
    assert f"learncube/{name}" in prefect_cli("block", "ls").stdout
    prefect_cli("block", "delete", f"learncube/{name}", input="y\n")
    prefect_cli("block", "delete", f"learn-credentials/{cname}", input="y\n")


def test_nested_block_reference_and_validate_false():
    """블록 필드로 다른 블록을 쓰면 문서 참조(block_document_references) 로 저장되고 load 때 같이 로드된다.
    타입에 필드가 늘어난 뒤 옛 문서는 load(validate=False) 로 읽어 채우고 overwrite 저장한다."""
    F.LearnWarehouse.register_type_and_schema()
    cname, wname = unique("creds"), unique("wh")
    F.LearnCreds(username="u", password="pw").save(cname)
    wh = F.LearnWarehouse(name="dw", creds=F.LearnCreds.load(cname))
    wid = str(wh.save(wname))
    doc = api("GET", f"/block_documents/{wid}")
    assert doc["data"]["name"] == "dw" and doc["data"]["creds"]["username"] == "u" and doc["data"]["creds"]["password"] == "********"
    assert doc["block_document_references"]["creds"]["block_document"]["name"] == cname
    loaded = F.LearnWarehouse.load(wname)
    assert loaded.creds.password.get_secret_value() == "pw" and loaded.creds._block_document_name == cname

    class LearnCubeV2(Block):
        _block_type_slug = "learncube"
        edge_length: float
        color: str = "white"
        material: str

    cube_name = unique("cube")
    F.LearnCube(edge_length=1.0).save(cube_name)
    LearnCubeV2.register_type_and_schema()
    with pytest.raises(Exception):
        LearnCubeV2.load(cube_name)                                                       # material 이 없어 검증 실패
    old = LearnCubeV2.load(cube_name, validate=False)
    old.material = "wood"
    old.save(cube_name, overwrite=True)
    assert LearnCubeV2.load(cube_name).material == "wood"
    for key in (f"learncube/{cube_name}", f"learnwarehouse/{wname}", f"learn-credentials/{cname}"):
        prefect_cli("block", "delete", key, input="y\n")


def test_block_register_from_file_and_protected_types(tmp_path):
    """prefect block register --file 로 파일 안의 블록 타입을 전부 등록한다. 내장 타입(secret) 은 보호되어 삭제 불가, 커스텀 타입은 삭제 가능
    (문서가 남아 있어도 같이 지워진다)."""
    (tmp_path / "myblocks.py").write_text("from prefect.blocks.core import Block\n\nclass LearnFileBlock(Block):\n    x: int = 1\n")
    out = prefect_cli("block", "register", "--file", str(tmp_path / "myblocks.py")).stdout
    assert "LearnFileBlock" in out and api("GET", "/block_types/slug/learnfileblock")["name"] == "LearnFileBlock"
    r = prefect_cli("block", "type", "delete", "secret", check=False)
    assert r.returncode != 0 and "protected" in (r.stdout + r.stderr).lower()
    assert api("GET", "/block_types/slug/secret")["is_protected"] is True
    prefect_cli("block", "type", "delete", "learnfileblock", input="y\n")
    assert api("GET", "/block_types/slug/learnfileblock", ok=(404,))


def test_block_and_variable_inside_flow_and_templating_blocks():
    """런 안에서 Variable.get/Secret.load 로 설정을 읽는다. async 플로우에선 await Variable.get. 템플릿 `{{ prefect.blocks.secret.<name> }}` 은
    resolve_block_document_references 가 값으로 바꾼다(문자열 안 삽입 가능)."""
    vname, sname = unique("v"), unique("s")
    Variable.set(vname, "from-var")
    Secret(value="from-secret").save(sname)
    try:
        assert F.learn_config(vname, sname) == {"var": "from-var", "secret": "from-secret"}
        assert F.learn_config(vname + "-nope", sname)["var"] == "fallback"
        assert asyncio.run(F.learn_config_async(vname)) == "from-var"
        tpl = {"token": "{{ prefect.blocks.secret." + sname + " }}", "url": "https://x/{{ prefect.blocks.secret." + sname + " }}/y"}
        assert asyncio.run(resolve_block_document_references(tpl)) == {"token": "from-secret", "url": "https://x/from-secret/y"}
    finally:
        Variable.unset(vname)
        Secret.load(sname).delete(sname) if hasattr(Secret, "delete") else prefect_cli("block", "delete", f"secret/{sname}", input="y\n")
