"""notes/09-workspace.md 의 증거. 실제 워크스페이스가 `.env` 에 있을 때만 돈다 (`.env.example` 참고).
앞 장에서 로컬 대체물로 배운 것을 실 서비스에 대어 본다. 운영 워크스페이스엔 절대 돌리지 않는다.
주의: 이 레포를 만든 세션엔 워크스페이스가 없어 이 파일은 skip 상태로만 확인됐다. 통과를 본 적이 없다."""
import io
import os
import uuid
from datetime import timedelta

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs, sql, workspace
from databricks.sdk.service.compute import Environment

from conftest import workspace_configured

pytestmark = pytest.mark.skipif(not workspace_configured(), reason="DATABRICKS_HOST + 토큰/클라이언트 ID 가 .env 에 없다")

WAREHOUSE = os.environ.get("LEARN_DATABRICKS_WAREHOUSE_ID")
VOLUME = os.environ.get("LEARN_DATABRICKS_VOLUME")                 # /Volumes/<catalog>/<schema>/<volume>


@pytest.fixture(scope="module")
def w():
    return WorkspaceClient(product="learn", product_version="0.1")


def test_unified_auth_resolves_and_identifies_me(w):
    assert w.config.auth_type in ("pat", "oauth-m2m")
    me = w.current_user.me()
    assert me.user_name and me.active                             # 01장: Config 가 .env 의 DATABRICKS_* 를 읽는다
    assert w.config.host.startswith("https://") and not w.config.host.endswith("/")


@pytest.mark.skipif(not WAREHOUSE, reason="LEARN_DATABRICKS_WAREHOUSE_ID 없음")
def test_sql_statement_execution_api_returns_rows_inline(w):
    r = w.statement_execution.execute_statement(statement="SELECT 1 AS one, 'a' AS s", warehouse_id=WAREHOUSE, wait_timeout="30s")
    assert r.status.state == sql.StatementState.SUCCEEDED
    assert [c.name for c in r.manifest.schema.columns] == ["one", "s"]
    assert r.result.data_array == [["1", "a"]]                         # 기본 JSON_ARRAY 포맷은 전부 문자열

    r = w.statement_execution.execute_statement(statement="SELECT * FROM nope.nope.nope", warehouse_id=WAREHOUSE, wait_timeout="30s")
    assert r.status.state == sql.StatementState.FAILED and "TABLE_OR_VIEW_NOT_FOUND" in r.status.error.message   # 예외가 아니라 상태


@pytest.mark.skipif(not VOLUME, reason="LEARN_DATABRICKS_VOLUME 없음")
def test_files_api_round_trips_a_volume_file(w):
    path = f"{VOLUME}/learn-{uuid.uuid4().hex[:8]}.txt"
    w.files.upload(path, io.BytesIO(b"hello"), overwrite=True)
    try:
        assert w.files.download(path).contents.read() == b"hello"    # 03장의 UC OSS 엔 없는 API (Files API 는 Databricks 전용)
    finally:
        w.files.delete(path)


def test_serverless_one_time_run_executes_an_uploaded_script(w):
    me = w.current_user.me().user_name
    path = f"/Workspace/Users/{me}/learn-{uuid.uuid4().hex[:8]}.py"
    w.workspace.upload(path, b"print('hello from serverless')\n", format=workspace.ImportFormat.AUTO, overwrite=True)
    try:
        run = w.jobs.submit_and_wait(
            run_name="learn-09",
            environments=[jobs.JobEnvironment(environment_key="py", spec=Environment(client="2"))],
            tasks=[jobs.SubmitTask(task_key="t", environment_key="py", spark_python_task=jobs.SparkPythonTask(python_file=path))],
            timeout=timedelta(minutes=15),
        )
        assert run.state.result_state == jobs.RunResultState.SUCCESS   # 06장: FAILED 도 예외가 아니므로 직접 본다
        assert run.tasks[0].task_key == "t"
    finally:
        w.workspace.delete(path)
