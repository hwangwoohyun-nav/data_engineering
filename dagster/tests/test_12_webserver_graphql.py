"""12장: 웹서버·GraphQL·workspace — dagster-webserver 를 subprocess 로 띄워 GraphQL/REST/읽기 전용/gRPC 코드 서버를 검증한다."""
import os
import socket
import subprocess
import sys
import time

import dagster as dg
import pytest
import requests
from dagster._grpc.client import DagsterGrpcClient
from dagster._serdes import deserialize_value
from dagster_graphql import DagsterGraphQLClient, DagsterGraphQLClientError, ReloadRepositoryLocationStatus

TOPIC = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKSPACE = os.path.join(TOPIC, "workspace", "workspace.yaml")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_http(url, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(url, timeout=2).ok:
                return
        except requests.ConnectionError:
            pass
        time.sleep(0.5)
    raise TimeoutError(url)


def start_webserver(home, *extra):
    port = free_port()
    proc = subprocess.Popen([sys.executable, "-m", "dagster_webserver", "-w", WORKSPACE, "-h", "127.0.0.1", "-p", str(port), *extra],
                            stdout=open(os.path.join(home, f"web-{port}.log"), "w"), stderr=subprocess.STDOUT, cwd=TOPIC, env={**os.environ, "DAGSTER_HOME": home})
    return proc, port


@pytest.fixture(scope="module")
def web(tmp_path_factory):
    home = tmp_path_factory.mktemp("web")
    (home / "dagster.yaml").write_text("run_coordinator:\n  module: dagster._core.run_coordinator\n  class: DefaultRunCoordinator\ntelemetry:\n  enabled: false\n")   # daemon 없이 바로 launch
    proc, port = start_webserver(str(home))
    base = f"http://127.0.0.1:{port}"
    try:
        wait_http(f"{base}/server_info")
        yield {"base": base, "port": port, "home": str(home), "gql": lambda q, v=None: requests.post(f"{base}/graphql", json={"query": q, "variables": v or {}}, timeout=30).json()}
    finally:
        proc.terminate()
        proc.wait(timeout=30)


def wait_run(client, run_id, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        status = client.get_run_status(run_id)
        if status in (dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE, dg.DagsterRunStatus.CANCELED):
            return status
        time.sleep(0.5)
    raise TimeoutError(run_id)


def test_workspace_with_two_code_locations(web):
    assert requests.get(f"{web['base']}/server_info", timeout=5).json() == {"dagster_webserver_version": "1.13.35", "dagster_version": "1.13.35", "dagster_graphql_version": "1.13.35"}
    gql = web["gql"]
    assert gql("{ version }") == {"data": {"version": "1.13.35"}}
    entries = gql("{ workspaceOrError { ... on Workspace { locationEntries { name loadStatus locationOrLoadError { __typename ... on RepositoryLocation { repositories { name } } } } } } }")["data"]["workspaceOrError"]["locationEntries"]
    assert [(e["name"], e["loadStatus"], [r["name"] for r in e["locationOrLoadError"]["repositories"]]) for e in entries] == [("learn", "LOADED", ["__repository__"]), ("extra", "LOADED", ["__repository__"])]   # Definitions 는 __repository__ 하나
    nodes = gql('{ assetNodes(group: {groupName: "ch12", repositoryName: "__repository__", repositoryLocationName: "learn"}) { assetKey { path } isExecutable repository { location { name } } } }')["data"]["assetNodes"]
    assert [(n["assetKey"]["path"][0], n["isExecutable"]) for n in nodes] == [("ch12_greeting", True), ("ch12_landing", False), ("ch12_landing_daily", False), ("ch12_shout", True)]   # 외부 asset 은 isExecutable false
    assert [n["assetKey"]["path"] for n in gql('{ assetNodes(group: {groupName: "extra", repositoryName: "__repository__", repositoryLocationName: "extra"}) { assetKey { path } } }')["data"]["assetNodes"]] == [["extra_asset"]]
    assert gql("{ runsOrError { ... on Runs { results { runId } } } }") == {"data": {"runsOrError": {"results": []}}}


def test_graphql_client_submit_status_terminate_reload(web):
    client = DagsterGraphQLClient("127.0.0.1", port_number=web["port"])
    run_id = client.submit_job_execution("ch12_greet_job", repository_location_name="learn", repository_name="__repository__",
                                         run_config={"ops": {"ch12_greeting": {"config": {"name": "dagster"}}}}, tags={"who": "gql"})
    assert wait_run(client, run_id) == dg.DagsterRunStatus.SUCCESS
    run = web["gql"]("query($id: ID!) { runOrError(runId: $id) { ... on Run { status jobName tags { key value } runConfigYaml stats { ... on RunStatsSnapshot { stepsSucceeded } } } } }", {"id": run_id})["data"]["runOrError"]
    assert run == {"status": "SUCCESS", "jobName": "ch12_greet_job", "tags": [{"key": "dagster/code_location", "value": "learn"}, {"key": "who", "value": "gql"}], "runConfigYaml": "ops:\n  ch12_greeting:\n    config:\n      name: dagster\n", "stats": {"stepsSucceeded": 2}}
    assert client.submit_job_execution("extra_job")                                                     # 이름이 유일하면 location/repository 를 생략할 수 있다
    with pytest.raises(DagsterGraphQLClientError) as err:
        client.submit_job_execution("nope")
    assert err.value.args == ("JobNotFoundError", "No jobs with the name `nope` exist")
    with pytest.raises(DagsterGraphQLClientError) as err:
        client.submit_job_execution("ch12_greet_job", repository_location_name="learn", repository_name="__repository__", run_config={"ops": {"ch12_greeting": {"config": {"nam": 1}}}})
    assert err.value.args[0] == "RunConfigValidationInvalid" and err.value.args[1][0]["reason"] == "FIELD_NOT_DEFINED"   # 서버가 run_config 를 검증한다
    slow = client.submit_job_execution("ch12_slow_job", repository_location_name="learn", repository_name="__repository__")
    deadline = time.time() + 60
    while client.get_run_status(slow) != dg.DagsterRunStatus.STARTED and time.time() < deadline:
        time.sleep(0.5)
    client.terminate_run(slow)
    assert wait_run(client, slow) == dg.DagsterRunStatus.CANCELED
    with pytest.raises(DagsterGraphQLClientError, match="could not be terminated due to having status CANCELED"):
        client.terminate_run(slow)
    info = client.reload_repository_location("learn")
    assert (info.status, info.failure_type, info.message) == (ReloadRepositoryLocationStatus.SUCCESS, None, None)
    info = client.reload_repository_location("nope")
    assert (info.status, info.failure_type, info.message) == (ReloadRepositoryLocationStatus.FAILURE, "RepositoryLocationNotFound", "Location nope does not exist.")
    with dg.DagsterInstance.from_config(web["home"]) as inst:
        assert inst.get_run_by_id(run_id).remote_job_origin.location_name == "learn"                    # 같은 DAGSTER_HOME 을 보면 인스턴스 API 로도 보인다
    assert requests.get(f"{web['base']}/download_debug/{run_id}", timeout=30).headers["content-type"] == "application/gzip"   # UI 의 'Download debug file'


def test_external_asset_rest_api(web):
    base = web["base"]
    post = lambda path, body=None, **kw: requests.post(f"{base}{path}", json=body, timeout=30, **kw)
    r = post("/report_asset_materialization/", {"asset_key": "ch12_landing", "metadata": {"rows": 10, "source": "cron"}, "data_version": "v7", "description": "nightly"})
    assert (r.status_code, r.json()) == (200, {})
    assert requests.post(f"{base}/report_asset_materialization/ch12_landing_daily?partition=2026-01-02", timeout=30).status_code == 200   # key 는 경로, 나머지는 query param 도 된다
    assert post("/report_asset_materialization/", {"metadata": {"rows": 1}}).json() == {"error": "Empty asset key, must provide asset key as url path after /report_asset_materialization/ or query param asset_key."}
    assert requests.post(f"{base}/report_asset_materialization/", data="x", headers={"Content-Type": "text/plain"}, timeout=30).json() == {"error": "Unhandled content type text/plain, expect no body or application/json"}
    assert post("/report_asset_materialization/", {"asset_key": "ch12_nowhere"}).status_code == 200    # 정의에 없는 key 도 받아 준다 (UI 에는 정의 없는 asset 으로 보인다)
    assert post("/report_asset_observation/", {"asset_key": "ch12_landing", "metadata": {"size": 123}, "data_version": "v8"}).status_code == 200
    assert post("/report_asset_check/", {"asset_key": "ch12_landing", "check_name": "ch12_landing_fresh", "passed": True, "metadata": {"age_h": 1}}).status_code == 200
    asset = web["gql"]('{ assetOrError(assetKey: {path: ["ch12_landing"]}) { ... on Asset { assetMaterializations(limit: 5) { runId partition tags { key value } metadataEntries { label ... on IntMetadataEntry { intValue } ... on TextMetadataEntry { text } } } assetObservations(limit: 5) { tags { key value } } } } }')["data"]["assetOrError"]
    assert asset["assetMaterializations"] == [{"runId": "", "partition": None, "tags": [{"key": "dagster/data_version", "value": "v7"}, {"key": "dagster/data_version_is_user_provided", "value": "true"}], "metadataEntries": [{"label": "rows", "intValue": 10}, {"label": "source", "text": "cron"}]}]   # runless: runId 빈 문자열
    assert asset["assetObservations"][0]["tags"][0] == {"key": "dagster/data_version", "value": "v8"}
    assert web["gql"]('{ assetOrError(assetKey: {path: ["ch12_landing_daily"]}) { ... on Asset { assetMaterializations(limit: 5) { partition } } } }')["data"]["assetOrError"]["assetMaterializations"] == [{"partition": "2026-01-02"}]
    execs = web["gql"]('{ assetCheckExecutions(assetKey: {path: ["ch12_landing"]}, checkName: "ch12_landing_fresh", limit: 5) { status runId evaluation { severity metadataEntries { label } } } }')["data"]["assetCheckExecutions"]
    assert execs == [{"status": "SUCCEEDED", "runId": "", "evaluation": {"severity": "ERROR", "metadataEntries": [{"label": "age_h"}]}}]
    with dg.DagsterInstance.from_config(web["home"]) as inst:
        event = inst.get_latest_materialization_event(dg.AssetKey("ch12_landing")).asset_materialization
        assert (event.description, {k: v.value for k, v in event.metadata.items()}) == ("nightly", {"rows": 10, "source": "cron"})


def test_read_only_webserver_with_path_prefix(web):
    proc, port = start_webserver(web["home"], "--read-only", "-l", "/dag")
    base = f"http://127.0.0.1:{port}/dag"
    try:
        wait_http(f"{base}/server_info")
        assert requests.get(f"http://127.0.0.1:{port}/server_info", timeout=5).status_code == 404       # prefix 밖은 없다
        client = DagsterGraphQLClient("127.0.0.1", port_number=port, path_prefix="/dag")
        with pytest.raises(DagsterGraphQLClientError) as err:
            client.submit_job_execution("extra_job")
        assert err.value.args == ("UnauthorizedError", "Authorization failed")
        r = requests.post(f"{base}/report_asset_materialization/", json={"asset_key": "ch12_landing"}, timeout=30)
        assert (r.status_code, r.json()) == (401, {"error": "Not authorized to report runless asset events."})
        assert requests.post(f"{base}/graphql", json={"query": "{ runsOrError { ... on Runs { results { status } } } }"}, timeout=30).json()["data"]["runsOrError"]["results"][0]["status"] == "CANCELED"   # 조회는 된다 (같은 저장소)
    finally:
        proc.terminate()
        proc.wait(timeout=30)


def test_standalone_grpc_code_server(web):
    port = free_port()
    proc = subprocess.Popen([sys.executable, "-m", "dagster", "api", "grpc", "-f", os.path.join(TOPIC, "workspace", "extra_location.py"), "-h", "127.0.0.1", "-p", str(port), "--location-name", "extra_grpc"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, cwd=TOPIC)
    try:
        client = DagsterGrpcClient(host="127.0.0.1", port=port)
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                client.ping("x")
                break
            except Exception:
                time.sleep(0.5)
        assert client.ping("hello")["echo"] == "hello" and client.heartbeat("hb") == "hb"
        repos = deserialize_value(client.list_repositories())
        assert [(k, type(v).__name__) for k, v in repos.repository_code_pointer_dict.items()] == [("__repository__", "FileCodePointer")]
        assert repos.executable_path == sys.executable and repos.dagster_library_versions["dagster"] == "1.13.35"
        ws = os.path.join(web["home"], "grpc-workspace.yaml")
        with open(ws, "w") as f:
            f.write(f"load_from:\n  - grpc_server:\n      host: 127.0.0.1\n      port: {port}\n      location_name: extra_grpc\n")
        wport = free_port()
        wproc = subprocess.Popen([sys.executable, "-m", "dagster_webserver", "-w", ws, "-h", "127.0.0.1", "-p", str(wport)], stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, cwd=TOPIC, env={**os.environ, "DAGSTER_HOME": web["home"]})
        try:
            wait_http(f"http://127.0.0.1:{wport}/server_info")
            entries = requests.post(f"http://127.0.0.1:{wport}/graphql", json={"query": "{ workspaceOrError { ... on Workspace { locationEntries { name displayMetadata { key value } locationOrLoadError { ... on RepositoryLocation { isReloadSupported repositories { jobs { name } } } } } } } }"}, timeout=30).json()["data"]["workspaceOrError"]["locationEntries"]
            assert entries == [{"name": "extra_grpc", "displayMetadata": [{"key": "host", "value": "127.0.0.1"}, {"key": "port", "value": str(port)}], "locationOrLoadError": {"isReloadSupported": True, "repositories": [{"jobs": [{"name": "__ASSET_JOB"}, {"name": "extra_job"}]}]}}]
        finally:
            wproc.terminate()
            wproc.wait(timeout=30)
    finally:
        proc.terminate()
        proc.wait(timeout=30)
