"""notes/00-architecture-setup.md 의 증거. 서버 구성 요소, REST API, 설정 소스 우선순위, 프로필, ephemeral 모드, SQLite DB."""
import os
import sqlite3
import subprocess
import sys
import textwrap

import prefect
from conftest import API_URL, HOME, ROOT, api, flow_run, prefect_cli, unique, wait_for


def test_health_and_versions():
    """/api/version 은 REST API 버전, 패키지 버전은 /api/admin/version. 클라이언트와 서버 버전이 같다 (같은 venv 의 prefect)."""
    assert api("GET", "/health") is True
    assert api("GET", "/hello") == "👋"
    assert api("GET", "/version") == "0.8.4" != prefect.__version__
    assert api("GET", "/admin/version") == prefect.__version__ == "3.9.9"
    assert api("GET", "/nope", ok=(404,)) == {"detail": "Not Found"}


def test_server_settings_are_visible_and_secrets_masked():
    """/api/admin/settings 는 서버 프로세스의 설정 전체. prefect.toml 의 서비스 주기가 반영돼 있고 DB URL 같은 비밀은 가려진다."""
    s = api("GET", "/admin/settings")
    assert s["server"]["services"]["scheduler"]["loop_seconds"] == 5.0          # prefect.toml (기본 60)
    assert s["server"]["services"]["late_runs"]["after_seconds"] == "PT5S"      # timedelta 는 ISO 8601 duration
    assert s["server"]["database"]["connection_url"] == "**********"
    assert s["home"] == str(HOME)
    assert s["server"]["api"]["csrf_protection_enabled"] is False


def test_settings_precedence_env_over_toml_over_profile():
    """환경 변수 > prefect.toml > 프로필. `prefect config view --show-sources` 가 출처를 보여준다."""
    out = prefect_cli("config", "view", "--show-sources").stdout
    assert f"PREFECT_API_URL='{API_URL}' (from env)" in out
    assert "PREFECT_SERVER_SERVICES_SCHEDULER_LOOP_SECONDS='5' (from prefect.toml)" in out
    assert "PREFECT_PROFILE='ephemeral'" in out                                   # 기본 프로필 이름

    out = prefect_cli("config", "view", "--show-sources", env={"PREFECT_SERVER_SERVICES_SCHEDULER_LOOP_SECONDS": "7"}).stdout
    assert "PREFECT_SERVER_SERVICES_SCHEDULER_LOOP_SECONDS='7' (from env)" in out

    name = unique("profile")
    prefect_cli("profile", "create", name)
    prefect_cli("--profile", name, "config", "set", "PREFECT_SERVER_SERVICES_SCHEDULER_MIN_RUNS=9", "PREFECT_LOGGING_LEVEL=ERROR")
    try:
        out = prefect_cli("--profile", name, "config", "view", "--show-sources").stdout
        assert f"PREFECT_PROFILE='{name}'" in out
        assert "PREFECT_LOGGING_LEVEL='ERROR' (from profile)" in out
        assert "PREFECT_SERVER_SERVICES_SCHEDULER_MIN_RUNS='3' (from prefect.toml)" in out    # 프로필의 9 는 진다
        out = prefect_cli("--profile", name, "config", "view", "--show-sources", env={"PREFECT_LOGGING_LEVEL": "DEBUG"}).stdout
        assert "PREFECT_LOGGING_LEVEL='DEBUG' (from env)" in out
        assert "PREFECT_SERVER_SERVICES_SCHEDULER_MIN_RUNS='9'" in prefect_cli("profile", "inspect", name).stdout
        toml = (HOME / "profiles.toml").read_text()
        assert f'[profiles.{name}]' in toml and 'PREFECT_LOGGING_LEVEL = "ERROR"' in toml
    finally:
        prefect_cli("profile", "delete", name)
    assert name not in prefect_cli("profile", "ls").stdout


def test_settings_object_in_python():
    """설정은 pydantic Settings 트리 (`api.url`, `server.services.scheduler.loop_seconds` …). temporary_settings 로 블록 안에서만 덮어쓴다."""
    from prefect.settings import PREFECT_LOGGING_LEVEL, get_current_settings, temporary_settings

    s = get_current_settings()
    assert s.api.url == API_URL and str(s.home) == str(HOME)
    assert s.server.services.scheduler.loop_seconds == 5.0
    assert s.server.ephemeral.enabled is True                   # 기본 프로필(ephemeral) 이 켜 둔다
    assert s.logging.level == "INFO"
    with temporary_settings({PREFECT_LOGGING_LEVEL: "ERROR"}):
        assert get_current_settings().logging.level == "ERROR"
    assert get_current_settings().logging.level == "INFO"
    assert s.to_environment_variables(exclude_unset=True)["PREFECT_API_URL"] == API_URL


def _run_py(code, env, timeout=120):
    e = {k: v for k, v in os.environ.items() if not k.startswith("PREFECT_")}
    e.update(env)
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, timeout=timeout, env=e, cwd="/")


def test_ephemeral_mode_runs_a_temporary_server(tmp_path):
    """API URL 이 없으면 (기본 프로필) 클라이언트가 임시 서버를 subprocess 로 띄워 플로우를 돌리고 끝나면 내린다.
    PREFECT_SERVER_EPHEMERAL_ENABLED=false 면 오프라인으로 돌지 않고 ValueError."""
    code = """
    from prefect import flow
    @flow
    def f():
        return 1
    print("result", f())
    """
    r = _run_py(code, {"PREFECT_HOME": str(tmp_path)})
    assert r.returncode == 0, r.stderr[-1500:]
    assert "result 1" in r.stdout
    assert "Starting temporary server on http://127.0.0.1:" in r.stderr and "Stopping temporary server" in r.stderr
    assert (tmp_path / "prefect.db").exists()                                   # 임시 서버도 PREFECT_HOME 의 SQLite 를 쓴다

    r = _run_py(code, {"PREFECT_HOME": str(tmp_path), "PREFECT_SERVER_EPHEMERAL_ENABLED": "false"})
    assert r.returncode != 0
    assert "No Prefect API URL provided" in r.stderr

    r = subprocess.run([str(ROOT / ".venv/bin/prefect"), "version"], capture_output=True, text=True,
                       env={k: v for k, v in os.environ.items() if k != "PREFECT_API_URL"} | {"PREFECT_HOME": str(tmp_path)})
    assert "Server type:          ephemeral" in r.stdout
    assert "Server type:          server" in prefect_cli("version").stdout         # API URL 이 있으면 server


def test_flow_run_is_recorded_on_the_server():
    """프로세스 안에서 플로우를 호출하면 클라이언트가 flow/flow_run/상태를 서버에 기록한다. 플로우 이름은 함수 이름의 _ 를 - 로 바꾼 것."""
    from prefect import flow

    @flow
    def learn_hello_flow(x: int = 1):
        return x + 1

    state = learn_hello_flow(41, return_state=True)
    assert state.is_completed() and state.result() == 42
    fr = flow_run(state.state_details.flow_run_id)
    assert fr["state"]["type"] == "COMPLETED" and fr["parameters"] == {"x": 41}
    f = api("GET", f"/flows/{fr['flow_id']}")
    assert f["name"] == "learn-hello-flow"
    assert fr["deployment_id"] is None and fr["work_pool_name"] is None        # 배포 없이 직접 호출한 런
    assert fr["name"] in prefect_cli("flow-run", "ls", "--flow-name", "learn-hello-flow", "--state-type", "COMPLETED", "--limit", "5").stdout   # 서버를 재사용하면 다른 장의 예약 런이 앞에 올 수 있어 걸러 본다


def test_sqlite_database_layout():
    """기본 DB 는 PREFECT_HOME/prefect.db (SQLite, WAL). Alembic 으로 마이그레이션하며 서버 시작 때 자동 적용된다."""
    db = HOME / "prefect.db"
    assert db.exists()
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    tables = {r[0] for r in con.execute("select name from sqlite_master where type='table'")}
    assert {"flow", "flow_run", "task_run", "flow_run_state", "deployment", "work_pool", "work_queue",
            "block_document", "variable", "events", "automation", "artifact", "log", "alembic_version"} <= tables
    (rev,), = con.execute("select version_num from alembic_version").fetchall()
    assert len(rev) == 12
    assert con.execute("pragma journal_mode").fetchone()[0] == "wal"
    con.close()
    r = prefect_cli("server", "database", "upgrade", "-y")
    assert "already at the latest" in r.stdout or "Prefect database" in r.stdout or r.returncode == 0


def test_python_client():
    """get_client(): 비동기가 기본, sync_client=True 로 동기. hello/api_healthcheck/read_* 가 REST 를 감싼다."""
    from prefect.client.orchestration import get_client

    with get_client(sync_client=True) as c:
        assert str(c.api_url) == API_URL + "/"                 # httpx.URL, 끝에 / 가 붙는다
        assert c.hello().json() == "👋"
        assert c.api_healthcheck() is None                 # 문제가 없으면 None, 있으면 예외 객체
        flows = c.read_flows()
        assert any(f.name == "learn-hello-flow" for f in flows)

    import asyncio

    async def go():
        async with get_client() as c:
            return (await c.api_version())

    assert asyncio.run(go()) == "3.9.9"            # api_version() 은 /admin/version (서버 패키지 버전) 을 읽는다, REST API 버전(/version) 이 아니다


def test_server_services_list():
    """서버는 API 외에 백그라운드 서비스를 돌린다. 3.9 에서 `services ls` 는 메시징 consumer 서비스(이벤트 영속화, 자동화 트리거, 태스크 런 기록…) 만 보여주고,
    주기 루프(스케줄러, 늦은 실행, 취소 정리, foreman…) 는 docket 의 Perpetual 작업(`perpetual_services` 레지스트리, 기본 memory://, HA 는 Redis) 으로 돈다."""
    out = prefect_cli("server", "services", "ls").stdout
    for name in ("TaskRunRecorder", "EventPersister", "ReactiveTriggers", "Actions", "Distributor"):
        assert name in out, name
    assert "Scheduler" not in out and "MarkLateRuns" not in out

    import prefect.server.services.scheduler, prefect.server.services.late_runs, prefect.server.services.foreman  # noqa: F401  (등록)
    import prefect.server.services.cancellation_cleanup, prefect.server.services.pause_expirations  # noqa: F401
    from prefect.server.services.perpetual_services import get_perpetual_services

    modules = {c.function.__module__.rsplit(".", 1)[-1] for c in get_perpetual_services()}
    assert {"scheduler", "late_runs", "foreman", "cancellation_cleanup", "pause_expirations"} <= modules
    ephemeral = {c.function.__module__.rsplit(".", 1)[-1] for c in get_perpetual_services(ephemeral=True)}
    assert "scheduler" not in ephemeral                      # 임시 서버는 스케줄러를 돌리지 않는다 (배포가 없으니)
