"""notes/04-results.md 의 증거. 결과 영속화 on/off, 저장 위치/파일 이름, 직렬화기, API 에서 결과 읽기, 재시도 때 재사용."""
import base64
import json
import os
import pickle
import uuid

import pytest
from prefect.client.orchestration import get_client
from prefect.exceptions import MissingResult
from prefect.filesystems import LocalFileSystem
from prefect.settings import PREFECT_RESULTS_PERSIST_BY_DEFAULT, get_current_settings, temporary_settings
from conftest import HOME, api, flow_run, load_flows, task_runs, unique, wait_for

F = load_flows("04_results")
STORAGE = HOME / "storage"


def storage_files():
    return set(os.listdir(STORAGE)) if STORAGE.exists() else set()


def test_results_are_not_persisted_by_default():
    """기본값: 결과는 프로세스 안에만 있다. 서버의 상태 data 는 null 이고, API 로 읽은 상태의 .result() 는 MissingResult."""
    assert get_current_settings().results.persist_by_default is False
    assert str(get_current_settings().results.local_storage_path) == str(STORAGE)
    before = storage_files()
    s = F.learn_no_persist(return_state=True)
    assert s.result() == {"key": "np", "n": 1}
    assert s.data.metadata.storage_key.startswith(str(STORAGE))                 # 메타데이터엔 키가 있지만
    assert storage_files() == before                                            # 파일은 안 쓴다
    fr = flow_run(s.state_details.flow_run_id)
    assert fr["state"]["data"] is None
    with get_client(sync_client=True) as c:
        with pytest.raises(MissingResult):
            c.read_flow_run(fr["id"]).state.result()


def test_persist_result_writes_file_and_api_can_read_it():
    """persist_result=True: 결과를 PREFECT_RESULTS_LOCAL_STORAGE_PATH 에 쓰고 서버 상태 data 에 참조(storage_key/serializer) 를 남긴다.
    플로우의 영속화는 그 안의 태스크에도 기본 적용되고, 태스크의 명시적 persist_result=False 가 이긴다."""
    before = storage_files()
    s = F.learn_persist("p1", return_state=True)
    new = storage_files() - before
    assert len(new) == 2                                                        # 플로우 + plain 태스크 (never_persist 는 제외)
    fr = flow_run(s.state_details.flow_run_id)
    data = fr["state"]["data"]
    assert data["storage_key"] == s.data.metadata.storage_key and data["serializer"]["type"] == "pickle" and data["serializer"]["picklelib"] == "cloudpickle"
    assert data["expiration"] is None and data["prefect_version"] == "3.9.9" and data["storage_block_id"] is None
    raw = open(data["storage_key"], "rb").read()
    assert pickle.loads(base64.b64decode(raw)) == {"a": {"key": "p1-plain", "n": 1}, "b": {"key": "p1-never", "n": 1}}   # 파일 = base64(pickle)
    with get_client(sync_client=True) as c:
        assert c.read_flow_run(fr["id"]).state.result() == {"a": {"key": "p1-plain", "n": 1}, "b": {"key": "p1-never", "n": 1}}
    trs = {t["name"].rsplit("-", 1)[0]: t for t in task_runs(fr["id"], n=2)}
    assert trs["plain"]["state"]["data"] is not None and trs["never_persist"]["state"]["data"] is None
    assert uuid.UUID(os.path.basename(data["storage_key"]))                     # 플로우 결과 파일 이름은 uuid


def test_persist_by_default_setting():
    """PREFECT_RESULTS_PERSIST_BY_DEFAULT=true 면 모든 플로우/태스크가 영속화된다."""
    before = storage_files()
    with temporary_settings({PREFECT_RESULTS_PERSIST_BY_DEFAULT: True}):
        s = F.learn_no_persist(return_state=True)
    assert len(storage_files() - before) == 2
    assert flow_run(s.state_details.flow_run_id)["state"]["data"]["storage_key"]


def test_serializers():
    """result_serializer: pickle(기본, cloudpickle) / json / compressed/pickle / compressed/json. JSON 은 사람이 읽을 수 있고 pydantic/datetime 도 인코딩한다."""
    import datetime

    s = F.learn_json({"x": 1, "when": datetime.date(2026, 12, 28)}, return_state=True)
    data = flow_run(s.state_details.flow_run_id)["state"]["data"]
    assert data["serializer"]["type"] == "json" and data["serializer"]["object_encoder"] == "prefect.serializers.prefect_json_object_encoder"
    raw = json.loads(open(data["storage_key"]).read())
    assert raw["x"] == 1 and raw["when"] == {"__class__": "datetime.date", "data": "2026-12-28"}
    with get_client(sync_client=True) as c:
        assert c.read_flow_run(s.state_details.flow_run_id).state.result() == {"x": 1, "when": datetime.date(2026, 12, 28)}

    s = F.learn_json({1, 2}, return_state=True)                                 # set 같은 비 JSON 타입도 __class__ 태그로 인코딩한다
    assert json.loads(open(flow_run(s.state_details.flow_run_id)["state"]["data"]["storage_key"]).read()) == {"__class__": "builtins.set", "data": [1, 2]}

    s = F.learn_compressed({"big": "x" * 10000}, return_state=True)
    data = flow_run(s.state_details.flow_run_id)["state"]["data"]
    assert data["serializer"]["type"] == "compressed/pickle" and data["serializer"]["compressionlib"] == "lzma"
    assert os.path.getsize(data["storage_key"]) < 1000


def test_result_storage_block():
    """result_storage 에 저장된 filesystem 블록(문자열 참조 "local-file-system/<이름>") 을 주면 그 basepath 에 쓴다. 블록은 서버에 저장된다."""
    name = unique("results")
    base = HOME / "results" / name
    LocalFileSystem(basepath=str(base)).save(name)
    doc = api("POST", "/block_documents/filter", json={"block_documents": {"name": {"any_": [name]}}})[0]
    try:
        variant = F.learn_persist.with_options(result_storage=f"local-file-system/{name}")
        s = variant("rs", return_state=True)
        data = flow_run(s.state_details.flow_run_id)["state"]["data"]
        assert data["storage_block_id"] == doc["id"] and not data["storage_key"].startswith("/")   # 블록 기준 상대 키
        assert (base / data["storage_key"]).exists()
        assert len(os.listdir(base)) == 2                                           # 플로우 + plain 태스크
    finally:
        wait_for(lambda: api("DELETE", f"/block_documents/{doc['id']}", ok=(204, 503)) is None, what="delete block")   # 가끔 503 (SQLite 잠금)


def test_result_storage_key_loads_existing_result_without_running():
    """result_storage_key 템플릿으로 파일 이름을 정하면, 같은 키의 파일이 있을 때 태스크를 실행하지 않고 읽는다 (상태 이름 Cached)."""
    for f in STORAGE.glob("learn-hello-*"):
        f.unlink()
    assert F.learn_storage_key(["a", "b", "a"]) == ["hello a #1", "hello b #1", "hello a #1"]
    assert F.CALLS["hello-a"] == 1 and F.CALLS["hello-b"] == 1
    assert {f.name for f in STORAGE.glob("learn-hello-*")} == {"learn-hello-a.pickle", "learn-hello-b.pickle"}
    s = F.learn_storage_key(["a"], return_state=True)                           # 다음 플로우 런에서도 재사용
    assert s.result() == ["hello a #1"] and F.CALLS["hello-a"] == 1
    (tr,) = task_runs(s.state_details.flow_run_id, n=1)
    assert tr["state"]["name"] == "Cached" and tr["state"]["type"] == "COMPLETED"


def test_flow_retry_reuses_persisted_results():
    """플로우 재시도 때: 영속화된 서브플로우/태스크의 결과는 재사용되고(새 실행 없음), 비영속은 다시 돈다."""
    s = F.learn_parent_retry("r", return_state=True)
    assert s.result() == {"a": 1, "b": 2, "c": 1, "d": {"key": "r-plain", "n": 2}}
    assert F.CALLS["r-child"] == 1 and F.CALLS["r-child2"] == 2 and F.CALLS["r-task"] == 1 and F.CALLS["r-plain"] == 2
    trs = task_runs(s.state_details.flow_run_id, n=6)
    assert sorted((t["name"].rsplit("-", 1)[0], t["state"]["name"]) for t in trs) == [
        ("learn-child", "Completed"), ("learn-child-unpersisted", "Completed"),      # 서브플로우 링크 task run 은 재시도 때 재사용 (자식2 는 새 런이 돌아도 링크는 하나)
        ("persisted_task", "Cached"), ("persisted_task", "Completed"), ("plain", "Completed"), ("plain", "Completed")]


def test_failed_result_is_the_exception():
    """실패한 런의 영속화 결과는 예외 객체다. API 로 읽은 상태의 .result() 가 같은 예외를 다시 던진다."""
    s = F.learn_failed_result(return_state=True)
    assert s.is_failed()
    with get_client(sync_client=True) as c:
        st = c.read_flow_run(s.state_details.flow_run_id).state
        with pytest.raises(ValueError, match="persisted failure"):
            st.result()
        exc = st.result(raise_on_failure=False)
        assert isinstance(exc, ValueError)
        (tr,) = task_runs(s.state_details.flow_run_id, n=1)                     # 태스크 쪽도 예외가 영속화돼 있다
        tst = c.read_task_run(tr["id"]).state
        assert isinstance(tst.result(raise_on_failure=False), ValueError)
