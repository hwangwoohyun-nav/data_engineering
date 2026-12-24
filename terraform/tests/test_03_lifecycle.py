"""notes/03-lifecycle.md 의 증거: 의존성 그래프, create_before_destroy, ignore_changes,
replace_triggered_by, -replace, prevent_destroy(+override 파일), destroy = false."""
from pathlib import Path

from conftest import apply, changes, destroy, init, plan_json, state_list, tf

CONFIG = "03-lifecycle"


def rc(plan):
    return {r["address"]: r for r in plan["resource_changes"]}


def test_graph_shows_explicit_and_implicit_edges(workdir):
    init(workdir)
    mermaid = tf("graph", "-format=mermaid", cwd=workdir).stdout
    assert mermaid.startswith("flowchart LR")
    assert "terraform_data.second --> terraform_data.first" in mermaid     # depends_on (명시)
    assert "local_file.plain --> terraform_data.second" in mermaid         # 값 참조 (암묵)
    assert "local_file.cbd -->" not in mermaid                             # 아무도 참조 안 함 → 간선 없음
    dot = tf("graph", cwd=workdir).stdout
    assert dot.startswith("digraph G") and '"terraform_data.second" -> "terraform_data.first"' in dot


def test_apply_order_follows_dependencies(workdir):
    r = apply(workdir)
    lines = [l for l in r.stdout.splitlines() if ": Creation complete" in l]
    done = [l.split(":")[0] for l in lines]
    assert done.index("terraform_data.first") < done.index("terraform_data.second") < done.index("local_file.plain")
    assert len(state_list(workdir)) == 9


def test_create_before_destroy_reverses_replace_order(workdir):
    plan = plan_json(workdir, "-var", "content=v2")
    ch = changes(plan)
    assert ch["local_file.plain"] == ["delete", "create"]                 # 기본: 지우고 만든다
    assert ch["local_file.cbd"] == ["create", "delete"]                   # CBD: 만들고 지운다
    assert "local_file.ignored" not in ch                                 # ignore_changes = [content]
    r = apply(workdir, "-var", "content=v2")
    log = r.stdout
    # CBD 에서 옛 객체는 "deposed" 로 표시된 뒤 새 객체 생성 후에 지워진다
    assert log.index("local_file.cbd: Creating...") < log.index("local_file.cbd (deposed object")
    assert "local_file.cbd (deposed object" in log and "Destroying..." in log.split("local_file.cbd (deposed object", 1)[1]
    assert log.index("local_file.plain: Destroying...") < log.index("local_file.plain: Creating...")
    assert (workdir / "out/ignored.txt").read_text() == "v1"             # 그대로


def test_ignore_changes_cannot_save_an_object_the_provider_reports_gone(workdir):
    """local 프로바이더는 파일 내용(체크섬)이 state 와 다르면 '사라진 객체' 로 보고한다.
    ignore_changes 는 state↔설정 차이만 무시하므로 refresh 가 없앤 객체는 다시 create 된다."""
    (workdir / "out/ignored.txt").write_text("edited outside")
    plan = plan_json(workdir, "-var", "content=v2")
    assert changes(plan) == {"local_file.ignored": ["create"]}
    assert rc(plan)["local_file.ignored"]["change"]["before"] is None
    apply(workdir, "-var", "content=v2")
    assert (workdir / "out/ignored.txt").read_text() == "v2"             # 다시 만들 때는 현재 설정값으로
    assert "local_file.ignored" not in changes(plan_json(workdir, "-var", "content=v3"))   # 이후 변경은 무시


def test_replace_triggered_by_and_replace_flag(workdir):
    plan = plan_json(workdir, "-var", "content=v2", "-var", "trigger=t2")
    ch = changes(plan)
    assert ch["terraform_data.trigger"] == ["update"]                     # input 만 바뀜
    assert ch["local_file.triggered"] == ["delete", "create"]             # 트리거로 replace
    assert rc(plan)["local_file.triggered"]["action_reason"] == "replace_by_triggers"
    apply(workdir, "-var", "content=v2", "-var", "trigger=t2")
    # 설정 변화가 없어도 -replace 로 강제
    plan = plan_json(workdir, "-var", "content=v2", "-var", "trigger=t2", "-replace=local_file.plain")
    assert changes(plan) == {"local_file.plain": ["delete", "create"]}
    assert rc(plan)["local_file.plain"]["action_reason"] == "replace_by_request"


def test_prevent_destroy_blocks_destroy_until_overridden(workdir):
    r = destroy(workdir, "-var", "content=v2", "-var", "trigger=t2", check=False)
    assert r.returncode == 1 and "Instance cannot be destroyed" in r.stderr
    assert (workdir / "out/protected.txt").exists()
    assert len(state_list(workdir)) == 9                                   # plan 단계에서 막혀 아무것도 안 지움
    # 설정 자체를 고치지 않고 override 파일로 lifecycle 인자만 덮어쓴다
    (workdir / "unlock_override.tf").write_text(
        'resource "local_file" "protected" {\n  lifecycle {\n    prevent_destroy = false\n  }\n}\n')
    plan = plan_json(workdir, "-destroy", "-var", "content=v2", "-var", "trigger=t2")
    ch = changes(plan)
    assert ch["local_file.protected"] == ["delete"]
    assert ch["local_file.kept"] == ["forget"]                             # destroy = false → state 에서만 뺀다
    r = destroy(workdir, "-var", "content=v2", "-var", "trigger=t2")
    assert "Destroy complete!" in r.stdout
    assert state_list(workdir) == []
    assert not (workdir / "out/protected.txt").exists()
    assert (workdir / "out/kept.txt").read_text() == "left behind"        # 파일은 남는다
    assert not (workdir / "out/plain.txt").exists()
