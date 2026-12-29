"""notes/11-datastream-ism.md 의 증거: data stream(@timestamp 필수, create 만, backing index, rollover), ISM 정책(states/actions/transitions, ism_template 자동 적용, explain, job_interval 로 관찰), 수동 add/remove."""
import time
import uuid

import pytest
from opensearchpy import RequestError

from conftest import wait_for


@pytest.fixture(scope="module")
def ism_fast(osc):
    """ISM 잡은 기본 5분 간격(+jitter). 관찰을 위해 1분(최소) 으로 줄이고 끝나면 되돌린다."""
    osc.cluster.put_settings(body={"persistent": {"plugins.index_state_management.job_interval": 1, "plugins.index_state_management.jitter": 0}})
    yield
    osc.cluster.put_settings(body={"persistent": {"plugins.index_state_management.job_interval": None, "plugins.index_state_management.jitter": None}})


def test_data_stream_basics(osc):
    u = uuid.uuid4().hex[:6]
    tpl, ds = f"learn-ds-{u}", f"learn-ds-{u}-logs"
    osc.indices.put_index_template(name=tpl, body={"index_patterns": [f"learn-ds-{u}-*"], "data_stream": {}, "priority": 100,
                                                   "template": {"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"msg": {"type": "text"}}}}})
    try:
        osc.indices.create_data_stream(name=ds)
        info = osc.indices.get_data_stream(name=ds)["data_streams"][0]
        assert info["timestamp_field"] == {"name": "@timestamp"} and info["generation"] == 1 and info["template"] == tpl
        assert [i["index_name"] for i in info["indices"]] == [f".ds-{ds}-000001"]                    # backing index 이름 규칙
        with pytest.raises(RequestError) as e:                                                        # @timestamp 없으면 거부
            osc.index(index=ds, body={"msg": "no ts"})
        assert e.value.error == "mapper_parsing_exception"
        with pytest.raises(RequestError) as e:                                                        # id 지정 index(= op_type index) 는 불가: create 만
            osc.index(index=ds, id="x", body={"@timestamp": "2026-01-01", "msg": "a"})
        assert "only write ops with an op_type of create are allowed in data streams" in e.value.info["error"]["reason"]
        r = osc.index(index=ds, body={"@timestamp": "2026-01-01T00:00:00Z", "msg": "a"}, refresh=True)
        assert r["_index"] == f".ds-{ds}-000001" and r["result"] == "created"
        with pytest.raises(RequestError):                                                             # data stream 이름으로 update 도 불가 (backing index 에 직접은 가능)
            osc.update(index=ds, id=r["_id"], body={"doc": {"msg": "b"}})
        assert osc.update(index=r["_index"], id=r["_id"], body={"doc": {"msg": "b"}})["result"] == "updated"

        roll = osc.indices.rollover(alias=ds, body={"conditions": {"max_docs": 1}})
        assert roll["rolled_over"] is True and roll["new_index"] == f".ds-{ds}-000002" and roll["conditions"] == {"[max_docs: 1]": True}
        assert osc.indices.rollover(alias=ds, body={"conditions": {"max_docs": 100}})["rolled_over"] is False   # 조건 미달이면 안 함
        assert osc.indices.get_data_stream(name=ds)["data_streams"][0]["generation"] == 2
        r = osc.index(index=ds, body={"@timestamp": "2026-01-02T00:00:00Z", "msg": "c"}, refresh=True)
        assert r["_index"] == f".ds-{ds}-000002"                                                      # 쓰기는 항상 최신 backing index
        assert osc.search(index=ds, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 2   # 읽기는 전체
        assert osc.search(index=ds, body={"query": {"range": {"@timestamp": {"gte": "2026-01-02"}}}})["hits"]["total"]["value"] == 1
        st = osc.indices.data_streams_stats(name=ds)["data_streams"][0]
        assert st["backing_indices"] == 2
        assert osc.indices.get_settings(index=f".ds-{ds}-000002")[f".ds-{ds}-000002"]["settings"]["index"]["hidden"] == "true"   # backing 은 hidden
    finally:
        osc.indices.delete_data_stream(name=ds, ignore=404)                                            # data stream 삭제 = backing index 전부 삭제
        osc.indices.delete_index_template(name=tpl, ignore=404)
    assert not osc.indices.exists(index=f".ds-{ds}-000001")


def test_ism_policy_lifecycle(osc, ism_fast):
    """정책: hot(rollover 2건) → warm(replica 0 으로, 1초 뒤) → delete(5초 뒤). ism_template 으로 패턴에 맞는 새 인덱스에 자동 적용된다. 잡 주기(1분) 마다 한 단계씩 진행된다."""
    u = uuid.uuid4().hex[:6]
    pol, alias, tpl = f"learn-pol-{u}", f"learn-ism-{u}", f"learn-ism-tpl-{u}"
    policy = {"policy": {"description": "learn", "default_state": "hot", "states": [
        {"name": "hot", "actions": [{"rollover": {"min_doc_count": 2}}], "transitions": [{"state_name": "warm", "conditions": {"min_index_age": "1s"}}]},
        {"name": "warm", "actions": [{"replica_count": {"number_of_replicas": 0}}], "transitions": [{"state_name": "delete", "conditions": {"min_index_age": "5s"}}]},
        {"name": "delete", "actions": [{"delete": {}}], "transitions": []}],
        "ism_template": [{"index_patterns": [f"{alias}-*"], "priority": 100}]}}
    r = osc.http.put(f"/_plugins/_ism/policies/{pol}", body=policy)
    assert r["_id"] == pol and r["policy"]["policy"]["default_state"] == "hot"
    osc.indices.put_index_template(name=tpl, body={"index_patterns": [f"{alias}-*"], "priority": 100, "template": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 1, "plugins.index_state_management.rollover_alias": alias}}})   # rollover 대상 alias
    first = f"{alias}-000001"
    try:
        osc.indices.create(index=first, body={"aliases": {alias: {"is_write_index": True}}})
        ex = wait_for(lambda: (lambda e: e if e.get(first, {}).get("index.plugins.index_state_management.policy_id") else None)(osc.http.get(f"/_plugins/_ism/explain/{first}")),
                      timeout=10, interval=0.2, what="ism_template 로 정책 연결")                    # 연결은 비동기(수백 ms)
        assert ex[first]["index.plugins.index_state_management.policy_id"] == pol
        assert ex[first].get("state") is None and ex["total_managed_indices"] == 1                   # 아직 초기화 전 (첫 잡에서)
        ism_settings = osc.indices.get_settings(index=first)[first]["settings"]["index"]["plugins"]["index_state_management"]
        assert ism_settings == {"rollover_alias": alias}                                              # 정책 연결은 인덱스 설정(policy_id) 이 아니라 ISM 메타데이터(.opendistro-ism-config) 에 있다
        osc.index(index=alias, body={"n": 1})
        osc.index(index=alias, body={"n": 2}, refresh=True)

        def state(name):
            e = osc.http.get(f"/_plugins/_ism/explain/{name}").get(name, {})
            return (e.get("state") or {}).get("name"), (e.get("action") or {}).get("name"), (e.get("info") or {}).get("message")

        wait_for(lambda: state(first)[0] == "hot", timeout=150, interval=5, what="초기화 → hot")
        second = f"{alias}-000002"
        wait_for(lambda: osc.indices.exists(index=second), timeout=150, interval=5, what="rollover 실행")   # 조건(2건) 충족 → 새 인덱스
        assert osc.indices.get_alias(name=alias)[second]["aliases"][alias]["is_write_index"] is True
        wait_for(lambda: osc.http.get(f"/_plugins/_ism/explain/{second}").get(second, {}).get("index.plugins.index_state_management.policy_id") == pol,
                 timeout=10, interval=0.2, what="새 인덱스도 ism_template 로 자동 관리")
        wait_for(lambda: state(first)[0] == "warm", timeout=200, interval=5, what="hot → warm 전이")
        wait_for(lambda: osc.indices.get_settings(index=first)[first]["settings"]["index"]["number_of_replicas"] == "0", timeout=150, interval=5, what="replica_count 실행")
        wait_for(lambda: not osc.indices.exists(index=first), timeout=300, interval=5, what="delete 실행")
        assert osc.indices.exists(index=second)                                                       # 새 인덱스는 hot 에 남는다
        # 수동 해제/연결
        assert osc.http.post(f"/_plugins/_ism/remove/{second}")["updated_indices"] == 1
        wait_for(lambda: osc.http.get(f"/_plugins/_ism/explain/{second}")[second]["index.plugins.index_state_management.policy_id"] is None,
                 timeout=10, interval=0.2, what="remove 반영")                                      # remove 도 비동기
        assert osc.http.post(f"/_plugins/_ism/add/{second}", body={"policy_id": pol})["updated_indices"] == 1
        assert osc.http.get(f"/_plugins/_ism/policies/{pol}")["policy"]["ism_template"][0]["index_patterns"] == [f"{alias}-*"]
    finally:
        for name in (first, f"{alias}-000002", f"{alias}-000003"):
            if osc.indices.exists(index=name):
                osc.http.post(f"/_plugins/_ism/remove/{name}")
                osc.indices.delete(index=name)
        osc.indices.delete_index_template(name=tpl, ignore=404)
        osc.http.delete(f"/_plugins/_ism/policies/{pol}")
