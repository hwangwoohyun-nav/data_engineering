"""notes/04-expressions.md 의 증거: count vs for_each, for/splat/조건식, dynamic 블록, templatefile, console."""
import zipfile

from conftest import apply, changes, init, outputs, plan_json, state_list, tf

CONFIG = "04-expressions"


def console(workdir, expr: str) -> str:
    r = tf("console", "-no-color", cwd=workdir, input=expr + "\n", check=False)
    return (r.stdout + r.stderr).strip()


def test_apply_count_for_each_dynamic_template(workdir):
    init(workdir)
    apply(workdir)
    out = outputs(workdir)
    assert out["replicas"] == 1
    assert out["upper"] == {"a": "A", "b": "B", "c": "C"}
    assert [f.rsplit("/", 1)[1] for f in out["count_files"]] == ["count-a.txt", "count-b.txt", "count-c.txt"]
    assert sorted(f.rsplit("/", 1)[1] for f in out["each_files"]) == ["each-a.txt", "each-b.txt", "each-c.txt"]
    assert out["tags_json"] == '{"env":"dev","team":"data"}'          # jsonencode 는 키를 정렬한다
    # 주소: count 는 [0], for_each 는 ["a"]
    addrs = state_list(workdir)
    assert 'local_file.by_count[0]' in addrs and 'local_file.by_each["a"]' in addrs
    # dynamic 블록 → zip 안에 map 원소 수만큼 파일
    with zipfile.ZipFile(workdir / "out/bundle.zip") as z:
        assert sorted(z.namelist()) == ["x.txt", "y.txt"]
    assert (workdir / "out/rendered.txt").read_text() == "# env=dev\nhost-0 a\nhost-1 b\nhost-2 c\n"


def test_removing_middle_element_count_shifts_for_each_does_not(workdir):
    plan = plan_json(workdir, "-var", 'names=["a","c"]')
    ch = changes(plan)
    assert ch["local_file.by_count[1]"] == ["delete", "create"]          # b 자리에 c 가 들어가 교체
    assert ch["local_file.by_count[2]"] == ["delete"]
    assert ch['local_file.by_each["b"]'] == ["delete"]                   # 키로 식별 → b 만
    assert "local_file.by_count[0]" not in ch and 'local_file.by_each["a"]' not in ch
    assert ch["local_file.rendered"] == ["delete", "create"]            # 템플릿 결과도 바뀜
    assert sum(1 for a in ch.values() if a == ["delete"]) == 2


def test_conditional_and_for_expressions_via_console(workdir):
    assert console(workdir, "local.replicas") == "1"
    assert console(workdir, '{ for k, v in local.upper : k => lower(v) }["a"]') == '"a"'
    assert console(workdir, '[for n in var.names : n if n != "b"]').replace(" ", "").replace("\n", "") == '["a","c",]'
    assert console(workdir, 'var.env == "prod" ? "many" : "one"') == '"one"'
    assert console(workdir, "local_file.by_count[*].content").replace(" ", "").replace("\n", "") == '["a","b","c",]'
    assert console(workdir, "values(local_file.by_each)[*].content").replace(" ", "").replace("\n", "") == '["a","b","c",]'


def test_splat_on_for_each_resource_is_not_a_map_error(workdir):
    # [*] 는 map 을 "원소 하나짜리 list" 로 감싸므로 .filename 이 없는 object 에 접근하는 꼴이 된다
    msg = console(workdir, "local_file.by_each[*].filename")
    assert "Unsupported attribute" in msg and 'does not have an attribute named "filename"' in msg


def test_functions_try_can_convert_format(workdir):
    assert console(workdir, 'try(local.upper["zz"], "default")') == '"default"'
    assert console(workdir, 'can(regex("^a", "abc"))') == "true"
    assert console(workdir, 'format("%03d", 7)') == '"007"'
    assert console(workdir, 'convert("3", number)') == "3"              # 1.15 convert: 느슨한 변환도 된다
    assert console(workdir, "convert(3, string)") == '"3"'
    assert "a number is required" in console(workdir, 'convert("x", number)')
    assert console(workdir, "tonumber(\"3\")") == "3"
    assert "undeclared resource" in console(workdir, "output.tags_json")   # 출력값은 console 에서 참조 못 한다


def test_console_piped_mode_prints_only_last_line(workdir):
    r = tf("console", "-no-color", cwd=workdir, input="1 + 1\n2 + 2\n3 + 3\n")
    assert r.stdout == "6\n"                                             # 줄마다 평가하지만 마지막 결과만 출력
    r = tf("console", "-no-color", cwd=workdir, input='1 + 1\nnonsense.ref\n2 + 2\n', check=False)
    assert r.returncode == 1 and r.stdout == ""                          # 한 줄이라도 오류면 아무것도 안 나온다
    assert "Reference to undeclared resource" in r.stderr
    r = tf("console", "-no-color", cwd=workdir, input='upper(\n"a"\n)\n', check=False)
    assert "Missing expression" in r.stderr                              # 한 표현식을 여러 줄로 나눌 수 없다
