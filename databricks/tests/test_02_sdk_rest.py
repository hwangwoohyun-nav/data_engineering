"""notes/02-sdk-rest.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상. 서버는 conftest.MockWorkspace."""
import datetime
import time

import pytest
from databricks.sdk import WorkspaceClient, errors
from databricks.sdk.core import Config
from databricks.sdk.service.compute import State

from conftest import FAST


@pytest.fixture
def ws(mock_ws):
    # retry_timeout_seconds 가 재시도 예산(초). 짧게 둬야 500 같은 케이스가 빨리 끝난다.
    client = WorkspaceClient(config=Config(host=mock_ws.host, token="t", product="learn", product_version="0.1",
                                           retry_timeout_seconds=5, http_timeout_seconds=2))
    return mock_ws, client


def test_list_is_a_lazy_generator_that_follows_next_page_token(ws):
    m, w = ws
    pages = {None: {"clusters": [{"cluster_id": "a"}, {"cluster_id": "b"}], "next_page_token": "p2"},
             "p2": {"clusters": [{"cluster_id": "c"}]}}
    m.route("GET", "/api/2.1/clusters/list", lambda r: (200, pages[r["query"].get("page_token", [None])[0]]))
    it = w.clusters.list()
    assert len(m.calls("/api/2.1/clusters/list")) == 0                      # 아직 호출 안 함
    assert [c.cluster_id for c in it] == ["a", "b", "c"]
    assert [r["query"] for r in m.calls("/api/2.1/clusters/list")] == [{}, {"page_token": ["p2"]}]   # 페이지마다 한 번


def test_every_request_carries_auth_and_a_descriptive_user_agent(ws):
    m, w = ws
    m.route("GET", "/api/2.0/preview/scim/v2/Me", {"userName": "me@example.com", "id": "1"})
    assert w.current_user.me().user_name == "me@example.com"
    h = m.requests[-1]["headers"]
    assert h["Authorization"] == "Bearer t"
    assert h["User-Agent"].startswith("learn/0.1 databricks-sdk-py/0.180.0") and " auth/pat" in h["User-Agent"]
    assert w.api_client.do("GET", "/api/2.0/preview/scim/v2/Me") == {"userName": "me@example.com", "id": "1"}   # 래퍼 없는 호출


def test_http_errors_map_to_typed_exceptions_and_4xx_is_not_retried(ws):
    m, w = ws
    m.route("GET", "/api/2.1/clusters/get", lambda r: (404, {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "Cluster nope does not exist"}))
    with pytest.raises(errors.NotFound) as e:
        w.clusters.get("nope")
    assert isinstance(e.value, errors.ResourceDoesNotExist) and e.value.error_code == "RESOURCE_DOES_NOT_EXIST"   # error_code 별 서브클래스
    m.route("POST", "/api/2.1/clusters/delete", lambda r: (400, {"error_code": "INVALID_PARAMETER_VALUE", "message": "bad"}))
    with pytest.raises(errors.BadRequest):
        w.clusters.delete("x")
    assert len(m.calls("/api/2.1/clusters/delete")) == 1                    # 4xx 는 재시도하지 않는다
    m.route("POST", "/api/2.1/clusters/delete", lambda r: (403, {"error_code": "PERMISSION_DENIED", "message": "no"}))
    with pytest.raises(errors.PermissionDenied):
        w.clusters.delete("x")


def test_429_and_503_are_retried_but_500_is_not(ws):
    m, w = ws
    n = {"calls": 0}

    def flaky(status, code, ok_after):
        def handler(r):
            n["calls"] += 1
            if n["calls"] < ok_after:
                return status, {"error_code": code, "message": "later"}
            return 200, {"cluster_id": "a", "state": "RUNNING"}
        return handler

    m.route("GET", "/api/2.1/clusters/get", flaky(429, "RESOURCE_EXHAUSTED", 3))
    t0 = time.time()
    assert w.clusters.get("a").state == State.RUNNING and n["calls"] == 3
    assert time.time() - t0 >= 1                                              # 백오프로 기다렸다
    n["calls"] = 0
    m.route("GET", "/api/2.1/clusters/get", flaky(503, "TEMPORARILY_UNAVAILABLE", 2))
    assert w.clusters.get("a").state == State.RUNNING and n["calls"] == 2
    n["calls"] = 0
    m.route("GET", "/api/2.1/clusters/get", flaky(500, "INTERNAL_ERROR", 10 ** 6))
    with pytest.raises(errors.InternalError):
        w.clusters.get("a")
    assert n["calls"] == 1                                                    # 500(INTERNAL_ERROR) 은 재시도하지 않는다


def test_create_returns_a_wait_handle_and_and_wait_polls_get_until_running(ws):
    m, w = ws
    polls = {"n": 0}

    def get(r):
        polls["n"] += 1
        return 200, {"cluster_id": "new", "state": "PENDING" if polls["n"] < 3 else "RUNNING"}

    m.route("POST", "/api/2.1/clusters/create", {"cluster_id": "new"})
    m.route("GET", "/api/2.1/clusters/get", get)
    waiter = w.clusters.create(spark_version="x", num_workers=1)
    assert type(waiter).__name__ == "Wait" and waiter.cluster_id == "new" and polls["n"] == 0   # 만들기만 하고 돌아온다
    assert m.calls("/api/2.1/clusters/create")[0]["body"] == '{"num_workers": 1, "spark_version": "x"}'
    assert waiter.result().state == State.RUNNING and polls["n"] == 3        # result() 가 get 을 폴링

    polls["n"] = 0
    assert w.clusters.create_and_wait(spark_version="x", num_workers=1).state == State.RUNNING

    m.route("GET", "/api/2.1/clusters/get", lambda r: (200, {"cluster_id": "new", "state": "ERROR", "state_message": "quota"}))
    with pytest.raises(errors.OperationFailed, match="failed to reach RUNNING, got State.ERROR: quota"):
        w.clusters.create_and_wait(spark_version="x", num_workers=1)
    m.route("GET", "/api/2.1/clusters/get", lambda r: (200, {"cluster_id": "new", "state": "PENDING"}))
    with pytest.raises(TimeoutError, match="timed out after 0:00:02"):
        w.clusters.create_and_wait(spark_version="x", num_workers=1, timeout=datetime.timedelta(seconds=2))
