"""notes/05-bundles.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.
Databricks CLI 의 bundle 명령을 conftest.MockWorkspace(워크스페이스 파일시스템 + Jobs API 흉내) 에 대고 돌린다."""
import base64
import json
import os
import subprocess
import textwrap
import urllib.parse

import pytest

DATABRICKS_YML = textwrap.dedent("""
    bundle:
      name: learn_bundle
    variables:
      catalog:
        description: target catalog
        default: dev_catalog
    resources:
      jobs:
        nightly:
          name: nightly_${bundle.target}
          schedule:
            quartz_cron_expression: "0 0 2 * * ?"
            timezone_id: UTC
          tasks:
            - task_key: run
              spark_python_task:
                python_file: ./src/job.py
                parameters: ["--catalog", "${var.catalog}"]
              new_cluster:
                spark_version: 16.4.x-scala2.12
                node_type_id: i3.xlarge
                num_workers: 1
    targets:
      dev:
        mode: development
        default: true
      prod:
        mode: production
        variables:
          catalog: prod_catalog
        workspace:
          root_path: /Shared/.bundle/${bundle.name}/${bundle.target}
""")


class BundleWorkspace:
    """validate/deploy 가 부르는 최소한의 API: SCIM Me, workspace 파일, Jobs."""

    def __init__(self, mock):
        self.mock, self.fs, self.jobs = mock, {}, {}
        mock.route("GET", "/.well-known/databricks-config", {"workspace_id": "1234567890"})
        mock.route("GET", "/api/2.0/preview/scim/v2/Me", {"userName": "me@example.com", "id": "u1", "displayName": "Me", "active": True})
        mock.route("POST", "/telemetry-ext", {})
        mock.route("GET", "/api/2.0/bundle/enrollments:check", lambda r: (404, {"error_code": "NOT_FOUND", "message": "x"}))
        mock.route("GET", "/api/2.0/workspace/get-status", self.get_status)
        mock.route("POST", "/api/2.0/workspace/mkdirs", lambda r: (self.fs.__setitem__(json.loads(r["body"])["path"], "dir"), (200, {}))[1])
        mock.route("POST", "/api/2.0/workspace/delete", {})
        mock.route("GET", "/api/2.0/workspace/export", self.export)
        mock.route_prefix("POST", "/api/2.0/workspace-files/import-file/",
                          lambda r: (self.fs.__setitem__("/" + urllib.parse.unquote(r["path"].split("/import-file/", 1)[1]), r["raw"]), (200, {}))[1])
        mock.route("POST", "/api/2.2/jobs/create", lambda r: (self.jobs.__setitem__(len(self.jobs) + 1, json.loads(r["body"])), (200, {"job_id": len(self.jobs)}))[1])
        mock.route("POST", "/api/2.2/jobs/reset", lambda r: (self.jobs.__setitem__(json.loads(r["body"])["job_id"], json.loads(r["body"])["new_settings"]), (200, {}))[1])
        mock.route("GET", "/api/2.2/jobs/get", lambda r: (200, {"job_id": int(r["query"]["job_id"][0]), "settings": self.jobs[int(r["query"]["job_id"][0])]}))
        mock.route("GET", "/api/2.2/jobs/list", {"jobs": [], "has_more": False})

    def get_status(self, r):
        path = r["query"]["path"][0]
        if path not in self.fs:
            return 404, {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "nope"}
        return 200, {"path": path, "object_type": "DIRECTORY" if self.fs[path] == "dir" else "FILE"}

    def export(self, r):
        path = r["query"]["path"][0]
        if not isinstance(self.fs.get(path), bytes):
            return 404, {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "nope"}
        if r["query"].get("direct_download") == ["true"]:
            return 200, self.fs[path]                                          # CLI 는 상태 파일을 raw 로 받는다
        return 200, {"content": base64.b64encode(self.fs[path]).decode()}

    def api_calls(self):
        return [(r["method"], r["path"]) for r in self.mock.requests if "telemetry" not in r["path"]]


@pytest.fixture
def bundle(mock_ws, cli, tmp_path, monkeypatch):
    ws = BundleWorkspace(mock_ws)
    root = tmp_path / "bundle"
    (root / "src").mkdir(parents=True)
    (root / "src" / "job.py").write_text("print('hi')\n")
    (root / "databricks.yml").write_text(DATABRICKS_YML)
    monkeypatch.setenv("DATABRICKS_HOST", mock_ws.host)
    monkeypatch.setenv("DATABRICKS_TOKEN", "t")

    def run(*args, env=None, timeout=120):
        r = subprocess.run([cli, *args], cwd=root, env={**os.environ, **(env or {})}, capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout, r.stderr

    def validate(*args, env=None):
        rc, out, err = run("bundle", "validate", "-o", "json", *args, env=env)
        assert rc == 0, err
        return json.loads(out)

    return ws, root, run, validate


def test_development_mode_rewrites_names_paths_and_schedules(bundle):
    ws, root, run, validate = bundle
    j = validate()                                                             # default: true 인 dev 타깃
    assert j["bundle"]["target"] == "dev" and j["bundle"]["mode"] == "development"
    assert j["workspace"]["root_path"] == "/Workspace/Users/me@example.com/.bundle/learn_bundle/dev"      # 사용자 홈 아래
    assert j["workspace"]["current_user"]["short_name"] == "me"
    job = j["resources"]["jobs"]["nightly"]
    assert job["name"] == "[dev me] nightly_dev" and job["tags"] == {"dev": "me"}                       # 이름 접두어 + 태그
    assert job["schedule"]["pause_status"] == "PAUSED"                                                   # 개발 중엔 스케줄 정지
    assert (job["max_concurrent_runs"], job["queue"]) == (4, {"enabled": True})
    task = job["tasks"][0]
    assert task["spark_python_task"]["python_file"] == "/Workspace/Users/me@example.com/.bundle/learn_bundle/dev/files/src/job.py"   # 로컬 경로 → 워크스페이스 경로
    assert task["spark_python_task"]["parameters"] == ["--catalog", "dev_catalog"]
    assert j["variables"]["catalog"] == {"default": "dev_catalog", "description": "target catalog", "value": "dev_catalog"}
    calls = ws.api_calls()
    assert ("GET", "/api/2.0/preview/scim/v2/Me") in calls and ("POST", "/api/2.0/workspace/mkdirs") in calls   # validate 도 사용자 조회와 디렉터리 생성을 한다


def test_production_target_keeps_names_and_warns_about_shared_root(bundle):
    ws, root, run, validate = bundle
    j = validate("-t", "prod")
    job = j["resources"]["jobs"]["nightly"]
    assert job["name"] == "nightly_prod" and job["schedule"]["pause_status"] == "UNPAUSED" and "tags" not in job
    assert j["workspace"]["root_path"] == "/Workspace/Shared/.bundle/learn_bundle/prod"
    assert job["tasks"][0]["spark_python_task"]["parameters"] == ["--catalog", "prod_catalog"]           # 타깃의 variables 가 default 를 덮는다
    rc, out, err = run("bundle", "validate", "-t", "prod")
    assert rc == 0 and "writable by all workspace users" in err                                          # /Shared 는 경고


def test_variable_precedence_flag_over_env_over_target_over_default(bundle):
    ws, root, run, validate = bundle

    def params(*args, env=None):
        return validate("-t", "prod", *args, env=env)["resources"]["jobs"]["nightly"]["tasks"][0]["spark_python_task"]["parameters"][1]

    assert params() == "prod_catalog"
    assert params(env={"BUNDLE_VAR_catalog": "env_catalog"}) == "env_catalog"
    assert params("--var", "catalog=cli_catalog", env={"BUNDLE_VAR_catalog": "env_catalog"}) == "cli_catalog"


def test_unknown_fields_are_warnings_not_errors(bundle):
    ws, root, run, validate = bundle
    (root / "databricks.yml").write_text(DATABRICKS_YML + "      bogus_field: 1\n")
    rc, out, err = run("bundle", "validate", "-t", "prod")
    assert rc == 0 and "Warning: unknown field: bogus_field" in out + err


def test_deploy_uploads_files_and_state_then_creates_the_job_and_redeploy_resets_it(bundle):
    ws, root, run, validate = bundle
    rc, out, err = run("bundle", "deploy", "-t", "dev")
    assert rc == 0, err
    assert "Created jobs.nightly" in out + err and "Resources: 1 created, 0 changed, 0 deleted, 0 unchanged" in out + err
    uploaded = [k for k, v in ws.fs.items() if isinstance(v, bytes)]
    assert "/Workspace/Users/me@example.com/.bundle/learn_bundle/dev/files/src/job.py" in uploaded                  # 소스 파일
    assert "/Workspace/Users/me@example.com/.bundle/learn_bundle/dev/state/resources.json" in uploaded              # 배포 상태도 워크스페이스에
    job = ws.jobs[1]
    assert job["name"] == "[dev me] nightly_dev" and job["deployment"] == {"kind": "BUNDLE", "metadata_file_path": "/Workspace/Users/me@example.com/.bundle/learn_bundle/dev/state/metadata.json"}
    assert (job["edit_mode"], job["format"]) == ("UI_LOCKED", "MULTI_TASK")                                     # UI 에서 못 고치게 잠근다
    calls = ws.api_calls()
    create = calls.index(("POST", "/api/2.2/jobs/create"))
    uploads = {urllib.parse.unquote(c[1].split("/import-file/", 1)[1]).rsplit("/", 1)[1]: i for i, c in enumerate(calls) if "/import-file/" in c[1]}
    assert uploads["job.py"] < create < uploads["resources.json"]               # 소스 업로드 → 잡 생성 → 상태 파일 업로드 순서

    rc, out, err = run("bundle", "summary", "-t", "dev")
    assert rc == 0 and f"URL:  {ws.mock.host}/jobs/1?w=1234567890" in out

    (root / "databricks.yml").write_text(DATABRICKS_YML.replace("num_workers: 1", "num_workers: 2"))
    ws.mock.requests.clear()
    rc, out, err = run("bundle", "deploy", "-t", "dev")
    assert rc == 0 and "Updated jobs.nightly" in out + err and "0 created, 1 changed" in out + err
    assert ("POST", "/api/2.2/jobs/reset") in ws.api_calls() and ("POST", "/api/2.2/jobs/create") not in ws.api_calls()   # 상태를 읽어 같은 잡을 갱신
    assert ws.jobs[1]["tasks"][0]["new_cluster"]["num_workers"] == 2


def test_bundle_schema_is_a_json_schema_for_databricks_yml(bundle):
    ws, root, run, validate = bundle
    rc, out, err = run("bundle", "schema")
    schema = json.loads(out)
    assert rc == 0 and "$defs" in schema and len(out) > 1_000_000 and '"jobs"' in out      # 1.4MB 짜리 JSON Schema (편집기 자동완성용)
