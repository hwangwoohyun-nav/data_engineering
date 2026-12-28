"""15장: Components — YAML(defs.yaml) 로 정의를 조립하는 체계. 커스텀 컴포넌트 등록, 내장 컴포넌트, 템플릿 변수/UDF,
후처리(post_processing), 파이썬 인스턴스, 테스트 샌드박스, dg CLI."""
import json
import os
import shutil
import subprocess

import dagster as dg
import pytest
from dagster.components.testing import create_defs_folder_sandbox

from .conftest import DEFS, TOPIC

CH15 = DEFS / "15_components"
SHELL_TYPE = "learn_dagster.components.shell_command.ShellCommand"


def dg_cli(*args, cwd=TOPIC):
    return subprocess.run(["uv", "run", "dg", *args], capture_output=True, text=True, cwd=cwd)


@pytest.fixture(scope="module")
def tree():
    os.environ["CH15_SHELL"] = "bash"
    try:
        yield dg.ComponentTree.for_project(TOPIC)
    finally:
        os.environ.pop("CH15_SHELL", None)


@pytest.fixture(scope="module")
def defs(tree):
    return tree.build_defs_at_path("15_components")


def ch15_specs(defs):
    return {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs() if s.key.to_user_string().startswith("ch15")}


def test_custom_component_is_registered():
    from learn_dagster.components.shell_command import ShellCommand

    out = dg_cli("list", "components", "--json")
    assert out.returncode == 0 and SHELL_TYPE in out.stdout                                                   # registry_modules 로 등록됨
    assert sorted(ShellCommand.model().model_fields) == ["asset_specs", "script_path", "shell"]                # Resolvable 이 만든 YAML 스키마
    assert ShellCommand.get_spec().owners == ["team:learn"] and ShellCommand.get_spec().tags == ["shell", "script"]
    inspect = dg_cli("utils", "inspect-component", SHELL_TYPE)
    assert inspect.returncode == 0 and '"script_path"' in inspect.stdout and "AssetSpecKwargsModel" in inspect.stdout

    out = dg_cli("check", "yaml")
    assert out.returncode == 0 and "All component YAML validated successfully." in out.stdout


def test_yaml_instances_load_through_component_tree(tree):
    from learn_dagster.components.shell_command import ShellCommand

    composite = tree.load_component("15_components/shell")
    shells = composite.components                                                                              # 한 defs.yaml 에 --- 로 나뉜 인스턴스 2개
    assert [type(c) for c in shells] == [ShellCommand, ShellCommand]
    assert [(c.script_path, c.shell) for c in shells] == [("count.sh", "sh"), ("words.sh", "bash")]            # 기본값 / {{ env.CH15_SHELL }}
    assert [s.key.to_user_string() for c in shells for s in c.asset_specs] == ["ch15_shell_count", "ch15_shell_words"]
    assert isinstance(shells[0].asset_specs[0], dg.AssetSpec) and shells[0].asset_specs[0].group_name == "ch15"

    fn = tree.load_component("15_components/fn")
    assert isinstance(fn, dg.FunctionComponent) and fn.execution.fn.__name__ == "summarize"
    assert type(tree.load_component("15_components")).__name__ == "DefsFolderComponent"                       # 폴더 자체도 컴포넌트
    assert "15_components" in tree.to_string_representation()


def test_env_template_without_default_fails_validation():
    from learn_dagster.components.shell_command import ShellCommand

    with create_defs_folder_sandbox() as sandbox:
        path = sandbox.scaffold_component(component_cls=ShellCommand, defs_path="sh", defs_yaml_contents={
            "type": SHELL_TYPE, "attributes": {"script_path": "run.sh", "shell": "{{ env.CH15_NOPE }}", "asset_specs": [{"key": "a"}]}})
        with pytest.raises(Exception, match="sh") as exc:
            with sandbox.load_component_and_build_defs(defs_path=path):
                pass
        assert "Input should be a valid string" in str(exc.value.__cause__)                                     # 없는 env 는 None 이지 "" 가 아니다
        assert "input_value=None" in str(exc.value.__cause__)


def test_build_and_materialize_all_components(defs):
    assert sorted(k.to_user_string() for k in defs.resolve_asset_graph().get_all_asset_keys()) == [
        "ch15_fn_summary", "ch15_inline_fast", "ch15_inline_slow", "ch15_py_tally", "ch15_script_table", "ch15_shell_count", "ch15_shell_words",
    ]
    assets = {defs.get_assets_def(k) for k in ["ch15_shell_count", "ch15_shell_words", "ch15_script_table", "ch15_fn_summary", "ch15_py_tally", "ch15_inline_fast"]}
    with dg.DagsterInstance.ephemeral() as instance:
        result = dg.materialize(list(assets), instance=instance)
    assert result.success
    meta = {e.asset_key.to_user_string(): {k: v.value for k, v in e.materialization.metadata.items()} for e in result.get_asset_materialization_events()}
    assert meta["ch15_shell_count"]["stdout"] == "1" and meta["ch15_shell_words"]["stdout"] == "5"            # 커스텀 컴포넌트가 sh/bash 로 실행
    assert meta["ch15_script_table"]["rows"] == 7                                                               # PythonScriptComponent = pipes 서브프로세스
    assert meta["ch15_fn_summary"]["summary"] == "ch15_fn_summary ok" and meta["ch15_py_tally"]["n"] == 3
    assert [(c.check_name, c.passed) for c in result.get_asset_check_evaluations()] == [("ch15_script_table_rows", True)]


def test_post_processing_and_lineage_metadata(defs):
    specs = ch15_specs(defs)
    assert all(s.tags["chapter"] == "15" for s in specs.values())                                              # 폴더 defs.yaml 의 후처리가 전부에 적용
    assert {k for k, s in specs.items() if s.kinds} == {"ch15_shell_count"}                                    # target: key:... 선택자
    assert specs["ch15_shell_count"].kinds == {"shell"}
    assert {s.metadata["dagster/component_origin"].value for s in specs.values()} == {"DefsFolderComponent"}
    refs = {k: [(r.file_path.replace(str(TOPIC) + "/", ""), r.line_number) for r in s.metadata["dagster/code_references"].value.code_references] for k, s in specs.items()}
    assert refs["ch15_shell_words"] == [("src/learn_dagster/defs/15_components/shell/defs.yaml", 10), ("src/learn_dagster/defs/15_components/defs.yaml", 2)]
    assert refs["ch15_py_tally"] == [("src/learn_dagster/defs/15_components/defs.yaml", 2)]                   # 파이썬 인스턴스는 yaml 줄 번호가 없다


def test_template_vars_and_udf(defs):
    spec = ch15_specs(defs)["ch15_fn_summary"]                                                                 # key = "{{ table_prefix }}_fn_summary"
    assert spec.tags == {"classification": "internal", "retention_days": "180", "chapter": "15"}              # UDF 가 돌려준 dict 가 tags 로
    assert spec.metadata["loaded_from"] == "fn"                                                                # context.path.name (YAML 값은 raw 그대로)
    assert {d.asset_key.to_user_string() for d in spec.deps} == {"ch15_script_table"}

    with create_defs_folder_sandbox() as sandbox:
        yaml = {"type": "dagster.FunctionComponent", "template_vars_module": ".template_vars",
                "attributes": {"execution": {"fn": ".fn.fns.summarize"}, "assets": [{"key": "{{ undefined_var }}_x"}]}}
        path = sandbox.scaffold_component(component_cls=dg.FunctionComponent, defs_path="fn", defs_yaml_contents=yaml)
        for f in ("fns.py", "template_vars.py"):
            shutil.copy(CH15 / "fn" / f, path / f)
        with sandbox.load_component_and_build_defs(defs_path=path) as (_, d):
            assert [k.to_user_string() for k in d.resolve_asset_graph().get_all_asset_keys()] == ["_x"]         # 없는 템플릿 변수는 조용히 빈 문자열

        yaml["attributes"]["execution"]["fn"] = ".fns.summarize"                                                # 컴포넌트 폴더 기준이 아니다
        yaml["attributes"]["assets"] = [{"key": "y"}]
        path = sandbox.scaffold_component(component_cls=dg.FunctionComponent, defs_path="fn2", defs_yaml_contents=yaml)
        for f in ("fns.py", "template_vars.py"):
            shutil.copy(CH15 / "fn" / f, path / f)
        with pytest.raises(Exception, match="fn2") as exc:
            with sandbox.load_component_and_build_defs(defs_path=path):
                pass
        assert "No resolver matched" in str(exc.value.__cause__)


def test_python_instances_and_inline_component(tree, defs):
    assert type(tree.load_component("15_components/pyfn")).__name__ == "DefsFolderComponent"                   # 폴더가 아니라 파일을 가리켜야
    component = tree.load_component("15_components/pyfn/component.py")
    assert isinstance(component, dg.FunctionComponent) and [s.key.to_user_string() for s in component.assets] == ["ch15_py_tally"]

    assert type(tree.load_component("15_components/inline/component.py")).__name__ == "PythonFileComponent"
    assert sorted((s.name, s.cron_schedule) for s in defs.schedules) == [("ch15_inline_fast_schedule", "*/10 * * * *"), ("ch15_inline_slow_schedule", "0 3 * * *")]

    with create_defs_folder_sandbox() as sandbox:
        sandbox.scaffold_component(component_cls=dg.FunctionComponent, defs_path="inline", defs_yaml_contents={
            "type": "learn_dagster.defs.15_components.inline.asset_with_schedule.AssetWithSchedule", "attributes": {"asset_key": ["z"], "cron_schedule": "@daily"}})
        out = dg_cli("check", "yaml", cwd=sandbox.project_root)
        assert out.returncode == 1 and "Invalid component type name" in out.stdout + out.stderr                 # 숫자로 시작하는 모듈은 type 에 못 쓴다


def test_sandbox_scaffold_and_validation():
    from learn_dagster.components.shell_command import ShellCommand

    with create_defs_folder_sandbox() as sandbox:
        path = sandbox.scaffold_component(component_cls=ShellCommand, defs_path="my_shell")
        assert (path / "defs.yaml").read_text() == f"type: {SHELL_TYPE}\n\nattributes: {{}}\n"
        out = dg_cli("check", "yaml", cwd=sandbox.project_root)
        assert out.returncode == 1 and "'asset_specs' is a required property" in out.stdout                     # 뼈대 그대로는 스키마 위반
        shutil.rmtree(path)

        path = sandbox.scaffold_component(component_cls=ShellCommand, defs_path="hello", defs_yaml_contents={
            "type": SHELL_TYPE, "attributes": {"script_path": "run.sh", "asset_specs": [{"key": "hello"}]}})
        (path / "run.sh").write_text("echo hi\n")
        with sandbox.load_component_and_build_defs(defs_path=path) as (component, d):
            assert isinstance(component, ShellCommand)
            event = dg.materialize([d.get_assets_def("hello")]).get_asset_materialization_events()[0]
            assert event.materialization.metadata["stdout"].value == "hi"

        bad = sandbox.scaffold_component(component_cls=ShellCommand, defs_path="bad", defs_yaml_contents={
            "type": SHELL_TYPE, "attributes": {"script_path": "run.sh", "asset_specs": [{"key": "x"}], "bogus": 1}})
        with pytest.raises(Exception, match="bad") as exc:
            with sandbox.load_component_and_build_defs(defs_path=bad):
                pass
        assert "Extra inputs are not permitted" in str(exc.value.__cause__) and "bad/defs.yaml:4" in str(exc.value.__cause__)

        shutil.rmtree(bad)
        missing = sandbox.scaffold_component(component_cls=ShellCommand, defs_path="missing", defs_yaml_contents={"type": SHELL_TYPE, "attributes": {"asset_specs": [{"key": "x"}]}})
        out = dg_cli("check", "yaml", cwd=sandbox.project_root)
        assert out.returncode == 1 and "'script_path' is a required property" in out.stdout                     # 로드 전에 스키마만으로 잡힌다
        shutil.rmtree(missing)

        out = dg_cli("scaffold", "defs", SHELL_TYPE, "via_cli", cwd=sandbox.project_root)
        via = sandbox.defs_folder_path / "via_cli"
        assert out.returncode == 0 and (via / "defs.yaml").read_text() == f"type: {SHELL_TYPE}\n\nattributes: {{}}\n"
        (via / "defs.yaml").write_text(f"type: {SHELL_TYPE}\nattributes:\n  script_path: run.sh\n  asset_specs:\n    - key: via\n")
        assert dg_cli("check", "yaml", cwd=sandbox.project_root).returncode == 0


def test_dg_list_defs_json():
    out = dg_cli("list", "defs", "--json", "--path", str(CH15))
    assert out.returncode == 0, out.stderr
    listed = json.loads(out.stdout)
    assets = {a["asset_key"]: a for a in listed["assets"]}
    assert set(assets) == {"ch15_fn_summary", "ch15_inline_fast", "ch15_inline_slow", "ch15_py_tally", "ch15_script_table", "ch15_shell_count", "ch15_shell_words"}
    assert assets["ch15_shell_count"]["kinds"] == ["shell"] and {"key": "chapter", "value": "15"} in assets["ch15_fn_summary"]["tags"]
    assert {c["name"] for c in listed["asset_checks"]} == {"ch15_script_table_rows"}
    assert {s["name"] for s in listed["schedules"]} == {"ch15_inline_fast_schedule", "ch15_inline_slow_schedule"}
