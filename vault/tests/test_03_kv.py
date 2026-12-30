"""03 KV v1/v2: 덮어쓰기 vs 버전, data/metadata/delete/undelete/destroy 경로, cas, max_versions, delete_version_after, patch, subkeys, custom_metadata, CLI."""
import json
import time

import hvac
import pytest

from conftest import raw, wait_for


@pytest.fixture(scope="module")
def v1(reg):
    return reg.mount("kv", prefix="03v1", options={"version": "1"})


@pytest.fixture(scope="module")
def v2(reg):
    return reg.mount("kv", prefix="03v2", options={"version": "2"})


def read(vault, mount, path, **kw):
    return vault.secrets.kv.v2.read_secret_version(path=path, mount_point=mount, raise_on_deleted_version=True, **kw)["data"]


def meta(vault, mount, path):
    return vault.secrets.kv.v2.read_secret_metadata(path=path, mount_point=mount)["data"]


# ---------------------------------------------------------------- v1: 덮어쓰기, 경로

def test_v1_put_overwrites_whole_value_no_history(vault, v1):
    vault.secrets.kv.v1.create_or_update_secret(path="db", secret={"user": "app", "password": "p1"}, mount_point=v1)
    vault.secrets.kv.v1.create_or_update_secret(path="db", secret={"password": "p2"}, mount_point=v1)
    assert vault.secrets.kv.v1.read_secret(path="db", mount_point=v1)["data"] == {"password": "p2"}   # user 가 사라졌다
    # v1 의 API 경로는 <mount>/<key> 그대로. 응답에 metadata 가 없다
    r = raw("GET", f"{v1}/db").json()
    assert r["data"] == {"password": "p2"} and "metadata" not in r["data"]
    # 삭제는 즉시 영구
    vault.secrets.kv.v1.delete_secret(path="db", mount_point=v1)
    assert raw("GET", f"{v1}/db").status_code == 404


# ---------------------------------------------------------------- v2: 버전, 경로

def test_v2_put_replaces_but_keeps_versions(vault, v2):
    vault.secrets.kv.v2.create_or_update_secret(path="db", secret={"user": "app", "password": "p1"}, mount_point=v2)
    r = vault.secrets.kv.v2.create_or_update_secret(path="db", secret={"password": "p2"}, mount_point=v2)
    assert r["data"]["version"] == 2
    cur = read(vault, v2, "db")
    assert cur["data"] == {"password": "p2"} and cur["metadata"]["version"] == 2      # put 은 병합이 아니다
    assert read(vault, v2, "db", version=1)["data"] == {"user": "app", "password": "p1"}
    m = meta(vault, v2, "db")
    assert m["current_version"] == 2 and set(m["versions"]) == {"1", "2"}
    assert m["oldest_version"] == 0                        # 1 이 아니라 0: max_versions 로 정리된 적이 없으면 0 이다
    assert m["max_versions"] == 0 and m["cas_required"] is False and m["delete_version_after"] == "0s"
    # API 경로: data/ (값), metadata/ (버전 목록). <mount>/db 는 없는 경로
    assert raw("GET", f"{v2}/data/db?version=1").json()["data"]["data"]["user"] == "app"
    assert raw("GET", f"{v2}/metadata/db").json()["data"]["current_version"] == 2
    r = raw("GET", f"{v2}/db")
    assert r.status_code == 404 and "Invalid path for a versioned K/V secrets engine" in r.text


def test_patch_merges_and_null_removes_key(vault, v2):
    vault.secrets.kv.v2.create_or_update_secret(path="cfg", secret={"a": "1", "b": "2"}, mount_point=v2)
    r = vault.secrets.kv.v2.patch(path="cfg", secret={"b": "20", "c": "3"}, mount_point=v2)
    assert r["data"]["version"] == 2
    assert read(vault, v2, "cfg")["data"] == {"a": "1", "b": "20", "c": "3"}
    # JSON merge patch: null 은 키 삭제
    raw("PATCH", f"{v2}/data/cfg", json={"data": {"a": None}}, headers={"Content-Type": "application/merge-patch+json"}).raise_for_status()
    assert read(vault, v2, "cfg")["data"] == {"b": "20", "c": "3"}
    # 없는 키에 patch 는 404
    with pytest.raises(hvac.exceptions.InvalidPath):
        vault.secrets.kv.v2.patch(path="nope", secret={"x": "1"}, mount_point=v2)


# ---------------------------------------------------------------- soft delete / undelete / destroy / metadata delete

def test_delete_is_soft_undelete_restores_destroy_is_permanent(vault, v2):
    for i in (1, 2, 3):
        vault.secrets.kv.v2.create_or_update_secret(path="s", secret={"v": str(i)}, mount_point=v2)
    # kv delete = 최신 버전 soft delete
    vault.secrets.kv.v2.delete_latest_version_of_secret(path="s", mount_point=v2)
    m = meta(vault, v2, "s")
    assert m["versions"]["3"]["deletion_time"] != "" and m["versions"]["3"]["destroyed"] is False
    assert m["current_version"] == 3                                         # 현재 버전은 여전히 3
    # 읽기: 404 지만 metadata 는 온다 (hvac 는 raise_on_deleted_version 에 따라 예외/None)
    r = raw("GET", f"{v2}/data/s")
    assert r.status_code == 404 and r.json()["data"]["data"] is None and r.json()["data"]["metadata"]["deletion_time"] != ""
    with pytest.raises(hvac.exceptions.InvalidPath):
        read(vault, v2, "s")
    got = vault.secrets.kv.v2.read_secret_version(path="s", mount_point=v2, raise_on_deleted_version=False)
    assert got["data"]["data"] is None
    # 옛 버전은 멀쩡히 읽힌다
    assert read(vault, v2, "s", version=2)["data"] == {"v": "2"}
    # undelete 로 복구
    vault.secrets.kv.v2.undelete_secret_versions(path="s", versions=[3], mount_point=v2)
    assert read(vault, v2, "s")["data"] == {"v": "3"}
    # 특정 버전들 soft delete
    vault.secrets.kv.v2.delete_secret_versions(path="s", versions=[1, 2], mount_point=v2)
    assert all(meta(vault, v2, "s")["versions"][v]["deletion_time"] != "" for v in ("1", "2"))
    # destroy: 데이터 영구 삭제, metadata 엔 destroyed: true 로 남는다. undelete 로도 못 살린다
    vault.secrets.kv.v2.destroy_secret_versions(path="s", versions=[1], mount_point=v2)
    m = meta(vault, v2, "s")
    assert m["versions"]["1"]["destroyed"] is True and "1" in m["versions"]
    vault.secrets.kv.v2.undelete_secret_versions(path="s", versions=[1], mount_point=v2)
    r = raw("GET", f"{v2}/data/s?version=1")
    assert r.status_code == 404 and r.json()["data"]["metadata"]["destroyed"] is True
    # metadata delete: 모든 버전과 metadata 삭제. 목록에서도 사라진다
    vault.secrets.kv.v2.delete_metadata_and_all_versions(path="s", mount_point=v2)
    assert raw("GET", f"{v2}/metadata/s").status_code == 404
    assert "s" not in (vault.secrets.kv.v2.list_secrets(path="", mount_point=v2)["data"]["keys"])


def test_delete_paths_need_their_own_policy(vault, reg, v2):
    pol = reg.policy(f'''
path "{v2}/data/p"     {{ capabilities = ["create", "update", "read", "delete"] }}
path "{v2}/undelete/p" {{ capabilities = ["update"] }}
''', prefix="03del")
    from conftest import client
    vault.secrets.kv.v2.create_or_update_secret(path="p", secret={"v": "1"}, mount_point=v2)
    c = client(token=reg.token(policies=[pol], ttl="10m")["client_token"])
    c.secrets.kv.v2.delete_latest_version_of_secret(path="p", mount_point=v2)       # DELETE data/p
    c.secrets.kv.v2.undelete_secret_versions(path="p", versions=[1], mount_point=v2)
    for fn in (lambda: c.secrets.kv.v2.delete_secret_versions(path="p", versions=[1], mount_point=v2),   # delete/p
               lambda: c.secrets.kv.v2.destroy_secret_versions(path="p", versions=[1], mount_point=v2),  # destroy/p
               lambda: c.secrets.kv.v2.read_secret_metadata(path="p", mount_point=v2),                   # metadata/p
               lambda: c.secrets.kv.v2.delete_metadata_and_all_versions(path="p", mount_point=v2)):
        with pytest.raises(hvac.exceptions.Forbidden):
            fn()


# ---------------------------------------------------------------- cas

def test_cas_check_and_set(vault, v2):
    # cas=0: 없을 때만 생성
    vault.secrets.kv.v2.create_or_update_secret(path="cas", secret={"v": "1"}, mount_point=v2, cas=0)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="check-and-set parameter did not match the current version"):
        vault.secrets.kv.v2.create_or_update_secret(path="cas", secret={"v": "x"}, mount_point=v2, cas=0)
    # cas=N: 현재 버전이 N 일 때만
    vault.secrets.kv.v2.create_or_update_secret(path="cas", secret={"v": "2"}, mount_point=v2, cas=1)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="check-and-set"):
        vault.secrets.kv.v2.create_or_update_secret(path="cas", secret={"v": "3"}, mount_point=v2, cas=1)
    assert read(vault, v2, "cas")["data"] == {"v": "2"}
    # cas_required: 키 단위 metadata 로 켜면 cas 없는 쓰기 거부
    vault.secrets.kv.v2.update_metadata(path="cas", cas_required=True, mount_point=v2)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="check-and-set parameter required for this call"):
        vault.secrets.kv.v2.create_or_update_secret(path="cas", secret={"v": "3"}, mount_point=v2)
    vault.secrets.kv.v2.create_or_update_secret(path="cas", secret={"v": "3"}, mount_point=v2, cas=2)
    # patch 는 내부적으로 현재 버전을 cas 로 쓴다 → cas_required 여도 된다
    vault.secrets.kv.v2.patch(path="cas", secret={"w": "1"}, mount_point=v2)
    assert read(vault, v2, "cas")["metadata"]["version"] == 4


def test_cas_required_at_mount_level(vault, reg):
    m = reg.mount("kv", prefix="03cas", options={"version": "2"})
    vault.secrets.kv.v2.configure(cas_required=True, max_versions=5, mount_point=m)
    cfg = vault.secrets.kv.v2.read_configuration(mount_point=m)["data"]
    assert cfg["cas_required"] is True and cfg["max_versions"] == 5
    with pytest.raises(hvac.exceptions.InvalidRequest, match="check-and-set parameter required"):
        vault.secrets.kv.v2.create_or_update_secret(path="a", secret={"v": "1"}, mount_point=m)
    vault.secrets.kv.v2.create_or_update_secret(path="a", secret={"v": "1"}, mount_point=m, cas=0)
    # 키 metadata 의 cas_required=false 로 마운트 설정을 끌 수는 없다 (마운트가 true 면 항상 요구)
    vault.secrets.kv.v2.update_metadata(path="a", cas_required=False, mount_point=m)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="check-and-set parameter required"):
        vault.secrets.kv.v2.create_or_update_secret(path="a", secret={"v": "2"}, mount_point=m)


# ---------------------------------------------------------------- max_versions, delete_version_after

def test_max_versions_drops_oldest_from_metadata(vault, v2):
    vault.secrets.kv.v2.update_metadata(path="mv", max_versions=3, mount_point=v2)
    for i in range(1, 6):
        vault.secrets.kv.v2.create_or_update_secret(path="mv", secret={"v": str(i)}, mount_point=v2)
    m = meta(vault, v2, "mv")
    assert m["current_version"] == 5 and m["oldest_version"] == 3
    assert set(m["versions"]) == {"3", "4", "5"}                   # 1, 2 는 metadata 에서도 사라졌다 (destroyed 표시가 아니라)
    r = raw("GET", f"{v2}/data/mv?version=1")
    assert r.status_code == 404 and r.json().get("data") is None   # metadata 조차 없다
    # metadata 의 max_versions 를 줄이면 다음 쓰기 때 정리된다
    vault.secrets.kv.v2.update_metadata(path="mv", max_versions=1, mount_point=v2)
    assert set(meta(vault, v2, "mv")["versions"]) == {"3", "4", "5"}      # 줄인 것만으론 안 지워진다
    vault.secrets.kv.v2.create_or_update_secret(path="mv", secret={"v": "6"}, mount_point=v2)
    assert set(meta(vault, v2, "mv")["versions"]) == {"6"}


def test_delete_version_after_soft_deletes_on_schedule(vault, v2):
    vault.secrets.kv.v2.update_metadata(path="ttl", delete_version_after="3s", mount_point=v2)
    vault.secrets.kv.v2.create_or_update_secret(path="ttl", secret={"v": "1"}, mount_point=v2)
    m = meta(vault, v2, "ttl")
    assert m["delete_version_after"] == "3s" and m["versions"]["1"]["deletion_time"] != ""   # 쓰자마자 미래 시각으로 예약
    assert read(vault, v2, "ttl")["data"] == {"v": "1"}                                      # 아직은 읽힌다
    wait_for(lambda: raw("GET", f"{v2}/data/ttl").status_code == 404, timeout=10, what="delete_version_after 만료")
    # soft delete 라 undelete 로 살릴 수 있고, destroyed 는 아니다
    assert meta(vault, v2, "ttl")["versions"]["1"]["destroyed"] is False
    vault.secrets.kv.v2.undelete_secret_versions(path="ttl", versions=[1], mount_point=v2)
    assert read(vault, v2, "ttl")["data"] == {"v": "1"}
    # 마운트 설정의 delete_version_after 와 키 설정 중 짧은 쪽이 적용된다 (문서). 여기선 키만 확인


# ---------------------------------------------------------------- subkeys, custom_metadata, CLI

def test_subkeys_and_custom_metadata(vault, v2):
    vault.secrets.kv.v2.create_or_update_secret(path="sub", secret={"user": "app", "nested": {"pw": "x", "deep": {"k": "v"}}}, mount_point=v2)
    # subkeys: 값 없이 키 구조만. 값 읽기 권한 없이 "어떤 키가 있나" 만 보여줄 때 (정책은 <mount>/subkeys/<path> 에 read)
    r = raw("GET", f"{v2}/subkeys/sub").json()["data"]
    assert r["subkeys"] == {"user": None, "nested": {"pw": None, "deep": {"k": None}}}
    assert raw("GET", f"{v2}/subkeys/sub?depth=1").json()["data"]["subkeys"] == {"user": None, "nested": None}
    # custom_metadata: 값과 별개로 metadata 에 붙는 태그. 버전과 무관
    vault.secrets.kv.v2.update_metadata(path="sub", custom_metadata={"owner": "data-eng", "rotation": "90d"}, mount_point=v2)
    assert meta(vault, v2, "sub")["custom_metadata"] == {"owner": "data-eng", "rotation": "90d"}
    assert read(vault, v2, "sub")["metadata"]["custom_metadata"] == {"owner": "data-eng", "rotation": "90d"}
    vault.secrets.kv.v2.create_or_update_secret(path="sub", secret={"user": "app2"}, mount_point=v2)
    assert read(vault, v2, "sub")["metadata"]["custom_metadata"]["owner"] == "data-eng"


def test_cli_kv_commands_rewrite_paths(vault, vault_cli, v2):
    cli = vault_cli
    cli("kv", "put", f"-mount={v2}", "cli", "a=1")
    cli("kv", "put", f"-mount={v2}", "cli", "a=2")
    cli("kv", "patch", f"-mount={v2}", "cli", "b=3")
    assert json.loads(cli("kv", "get", "-format=json", f"-mount={v2}", "cli"))["data"]["data"] == {"a": "2", "b": "3"}
    assert json.loads(cli("kv", "get", "-format=json", "-version=1", f"-mount={v2}", "cli"))["data"]["data"] == {"a": "1"}
    assert cli("kv", "get", "-field=a", f"-mount={v2}", "cli").strip() == "2"
    # rollback: 옛 버전의 데이터로 새 버전을 만든다 (버전 번호가 되돌아가지 않는다)
    out = json.loads(cli("kv", "rollback", "-format=json", "-version=1", f"-mount={v2}", "cli"))
    assert out["data"]["version"] == 4 and read(vault, v2, "cli")["data"] == {"a": "1"}
    # metadata 명령
    md = json.loads(cli("kv", "metadata", "get", "-format=json", f"-mount={v2}", "cli"))["data"]
    assert md["current_version"] == 4
    cli("kv", "metadata", "put", "-max-versions=2", "-custom-metadata=team=de", f"-mount={v2}", "cli")
    assert meta(vault, v2, "cli")["custom_metadata"] == {"team": "de"}
    # delete / undelete / destroy / metadata delete
    cli("kv", "delete", f"-mount={v2}", "cli")
    assert raw("GET", f"{v2}/data/cli").status_code == 404
    cli("kv", "undelete", "-versions=4", f"-mount={v2}", "cli")
    assert read(vault, v2, "cli")["data"] == {"a": "1"}
    cli("kv", "destroy", "-versions=3", f"-mount={v2}", "cli")
    assert meta(vault, v2, "cli")["versions"]["3"]["destroyed"] is True
    cli("kv", "metadata", "delete", f"-mount={v2}", "cli")
    assert raw("GET", f"{v2}/metadata/cli").status_code == 404
    # 옛 문법 'vault kv get <mount>/<key>' 도 되지만 -mount 가 권장
    cli("kv", "put", f"{v2}/old", "x=1")
    assert json.loads(cli("kv", "get", "-format=json", f"{v2}/old"))["data"]["data"] == {"x": "1"}


# ---------------------------------------------------------------- v1 → v2 업그레이드

def test_enable_versioning_upgrades_v1_data_to_version_1(vault, reg, vault_cli):
    m = reg.mount("kv", prefix="03up", options={"version": "1"})
    vault.secrets.kv.v1.create_or_update_secret(path="legacy", secret={"k": "v"}, mount_point=m)
    vault_cli("kv", "enable-versioning", m)
    # 업그레이드는 비동기. 끝나면 options.version 이 2 고 기존 데이터가 version 1 로 보인다
    wait_for(lambda: vault.sys.list_mounted_secrets_engines()["data"][f"{m}/"]["options"].get("version") == "2", what="v2 옵션")

    def upgraded():
        try:
            return read(vault, m, "legacy")
        except hvac.exceptions.VaultError:
            return None
    got = wait_for(upgraded, timeout=30, what="업그레이드 완료")
    assert got["data"] == {"k": "v"} and got["metadata"]["version"] == 1
    assert raw("GET", f"{m}/legacy").status_code == 404           # 이제 v1 경로는 없다
