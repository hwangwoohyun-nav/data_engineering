"""notes/00-project-structure.md 의 증거. 프로젝트 스캐폴드, dg CLI, Definitions 로딩 규칙, 인스턴스 기본값."""
import importlib
import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import dagster as dg
from dagster._core.errors import DagsterHomeNotSetError   # 공개 API(dagster.*) 에는 없다
import pytest

from .conftest import TOPIC

DG = Path(sys.executable).parent / "dg"


def run(*args, cwd=TOPIC, check=True):
    r = subprocess.run([str(a) for a in args], cwd=cwd, capture_output=True, text=True,
                       env={**os.environ, "DAGSTER_TELEMETRY_ENABLED": "false"})
    assert not check or r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    return r


# ---- 1. create-dagster project 가 만드는 구조 ----
@pytest.fixture(scope="module")
def scaffolded(tmp_path_factory):
    root = tmp_path_factory.mktemp("proj") / "my_proj"
    run(Path(sys.executable).parent / "create-dagster", "project", root, "--no-uv-sync")
    return root


def test_create_dagster_scaffolds_src_layout_with_defs_folder(scaffolded):
    files = sorted(p.relative_to(scaffolded).as_posix() for p in scaffolded.rglob("*") if p.is_file())
    assert files == [".dg/telemetry.yaml", ".gitignore", "README.md", "pyproject.toml",
                     "src/my_proj/__init__.py", "src/my_proj/definitions.py", "src/my_proj/defs/__init__.py",
                     "tests/__init__.py"]
    toml = (scaffolded / "pyproject.toml").read_text()
    assert '[tool.dg]\ndirectory_type = "project"' in toml
    assert 'root_module = "my_proj"' in toml
    assert "dagster==1.13.35" in toml
    assert "load_from_defs_folder(path_within_project=Path(__file__).parent)" in (scaffolded / "src/my_proj/definitions.py").read_text()


def test_dg_scaffold_defs_needs_py_suffix_and_writes_under_defs(scaffolded):
    r = run(DG, "scaffold", "defs", "dagster.asset", "my_first_asset", cwd=scaffolded, check=False)
    assert r.returncode != 0 and "Expected a path ending in `.py`" in r.stderr

    run(DG, "scaffold", "defs", "dagster.asset", "my_first_asset.py", cwd=scaffolded)
    run(DG, "scaffold", "defs", "dagster.schedule", "nested/daily.py", cwd=scaffolded)
    asset_src = (scaffolded / "src/my_proj/defs/my_first_asset.py").read_text()
    assert "@dg.asset\ndef my_first_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult: ..." in asset_src
    sched_src = (scaffolded / "src/my_proj/defs/nested/daily.py").read_text()
    assert '@dg.schedule(cron_schedule="@daily", target="*")' in sched_src
    assert "dg.RunRequest | dg.SkipReason" in sched_src


def test_dg_list_defs_fails_without_project_venv(scaffolded):
    """dg 는 프로젝트의 .venv 로 코드를 로드한다. 다른 venv 의 dg 로 돌리면 패키지를 못 찾는다."""
    r = run(DG, "list", "defs", cwd=scaffolded, check=False)
    assert r.returncode != 0 and "No module named 'my_proj'" in r.stderr + r.stdout


# ---- 2. 이 프로젝트의 dg CLI ----
def test_dg_list_defs_json_shows_every_section():
    r = run(DG, "list", "defs", "--json")
    d = json.loads(r.stdout)
    assert set(d) == {"assets", "asset_checks", "jobs", "resources", "schedules", "sensors"}
    assets = {a["asset_key"]: a for a in d["assets"] if a["group_name"] == "ch00"}
    assert assets["hello_world"]["dependency_keys"] == []
    assert assets["hello_length"]["dependency_keys"] == ["hello_world"]
    assert assets["hello_length"]["asset_key_parts"] == ["hello_length"]
    assert {"name": "hello_job"} in d["jobs"]
    assert {"name": "hello_job_schedule", "cron_schedule": "0 9 * * *"} in d["schedules"]   # 이름을 안 주면 <job>_schedule
    assert {"name": "hello_sensor"} in d["sensors"]
    assert {"name": "greeter", "type": "learn_dagster.defs.00_project.hello.Greeter"} in d["resources"]


def test_dg_check_defs_and_dagster_definitions_validate_pass():
    r = run(DG, "check", "defs")
    assert "All definitions loaded successfully." in r.stdout
    r = run(Path(sys.executable).parent / "dagster", "definitions", "validate", "-m", "learn_dagster.definitions")
    assert "All code locations passed validation." in r.stdout + r.stderr


# ---- 3. Definitions 객체와 로딩 규칙 ----
def test_definitions_entry_point_is_a_plain_callable():
    from learn_dagster.definitions import defs

    D = defs()
    assert isinstance(D, dg.Definitions)
    keys = {k.to_user_string() for k in D.resolve_all_asset_keys()}
    assert {"hello_world", "hello_length"} <= keys
    assert D.get_job_def("hello_job").name == "hello_job"
    assert D.get_schedule_def("hello_job_schedule").cron_schedule == "0 9 * * *"
    assert D.get_sensor_def("hello_sensor").name == "hello_sensor"
    assert "greeter" in D.resources
    assert D.get_repository_def().name == "__repository__"      # Definitions 는 이름 없는 단일 repository 로 감싸진다


@pytest.fixture
def tmp_project(tmp_path):
    """defs/ 안에 모듈을 직접 써 넣어 로딩 규칙을 보는 최소 dg 프로젝트."""
    (tmp_path / "pyproject.toml").write_text('[project]\nname="tmpproj"\nversion="0"\n[tool.dg]\ndirectory_type="project"\n[tool.dg.project]\nroot_module="tmpproj"\n')
    pkg = tmp_path / "src" / "tmpproj"
    (pkg / "defs").mkdir(parents=True)
    (pkg / "__init__.py").write_text("")
    (pkg / "defs" / "__init__.py").write_text("")
    sys.path.insert(0, str(tmp_path / "src"))
    yield pkg
    sys.path.remove(str(tmp_path / "src"))
    for name in [m for m in sys.modules if m.startswith("tmpproj")]:
        del sys.modules[name]


BOTH = textwrap.dedent('''
    import dagster as dg
    @dg.asset
    def top_level(): return 1
    @dg.definitions
    def d():
        @dg.asset
        def inner(): return 2
        return dg.Definitions(assets=[inner])
''')


def test_defs_folder_uses_only_the_definitions_function_when_a_module_has_one(tmp_project):
    (tmp_project / "defs" / "both.py").write_text(BOTH)
    (tmp_project / "defs" / "plain.py").write_text("import dagster as dg\n@dg.asset\ndef plain(): return 1\n")
    D = dg.load_from_defs_folder(path_within_project=tmp_project)
    assert sorted(k.to_user_string() for k in D.resolve_all_asset_keys()) == ["inner", "plain"]   # top_level 은 무시


def test_load_definitions_from_module_does_the_opposite(tmp_project):
    (tmp_project / "defs" / "both.py").write_text(BOTH)
    importlib.invalidate_caches()
    D = dg.load_definitions_from_module(importlib.import_module("tmpproj.defs.both"))
    assert [k.to_user_string() for k in D.resolve_all_asset_keys()] == ["top_level"]            # @definitions 는 무시


def test_import_error_in_any_defs_module_fails_the_whole_code_location(tmp_project):
    (tmp_project / "defs" / "ok.py").write_text("import dagster as dg\n@dg.asset\ndef ok(): return 1\n")
    (tmp_project / "defs" / "broken.py").write_text('raise RuntimeError("boom")\n')
    with pytest.raises(RuntimeError, match="boom"):
        dg.load_from_defs_folder(path_within_project=tmp_project)


def test_duplicate_asset_key_is_rejected_at_validation():
    @dg.asset
    def x():
        return 1

    def another():
        @dg.asset
        def x():
            return 2
        return x

    with pytest.raises(dg.DagsterInvalidDefinitionError, match=r"Duplicate asset key: AssetKey\(\['x'\]\)"):
        dg.Definitions.validate_loadable(dg.Definitions(assets=[x, another()]))


# ---- 4. 인스턴스 ----
def test_instance_get_needs_dagster_home_but_ephemeral_and_local_temp_do_not(tmp_path):
    with pytest.raises(DagsterHomeNotSetError):
        dg.DagsterInstance.get()

    eph = dg.DagsterInstance.ephemeral()
    assert eph.is_ephemeral
    assert type(eph.run_storage).__name__ == "InMemoryRunStorage"
    assert type(eph.event_log_storage).__name__ == "InMemoryEventLogStorage"
    assert type(eph.run_launcher).__name__ == "SyncInMemoryRunLauncher"

    with dg.DagsterInstance.local_temp(str(tmp_path)) as inst:
        assert not inst.is_ephemeral
        assert type(inst.run_storage).__name__ == "SqliteRunStorage"
        assert type(inst.event_log_storage).__name__ == "SqliteEventLogStorage"
        assert type(inst.run_launcher).__name__ == "DefaultRunLauncher"
        assert type(inst.run_coordinator).__name__ == "QueuedRunCoordinator"      # 기본값이 큐 방식이다 (데몬이 꺼내 실행)
        files = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file())
        assert files == ["history/runs.db", "history/runs/index.db", "schedules/schedules.db"]


def test_dagster_home_with_empty_dagster_yaml_gives_same_defaults(tmp_path, monkeypatch):
    (tmp_path / "dagster.yaml").write_text("")
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    with dg.DagsterInstance.get() as inst:
        assert inst.root_directory == str(tmp_path)
        assert type(inst.run_coordinator).__name__ == "QueuedRunCoordinator"
        assert type(inst.run_storage).__name__ == "SqliteRunStorage"
