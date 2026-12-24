"""notes/06-mapping.md 의 증거."""
import pytest
from airflow.models import DagBag

from conftest import DAGS


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


def run(bag, dag_id, run_conf=None):
    dagrun = bag.get_dag(dag_id).test(run_conf=run_conf or {})
    tis = {}
    for ti in dagrun.get_task_instances():
        tis.setdefault(ti.task_id, {})[ti.map_index] = ti
    return dagrun, tis


def xcom(ti):
    return ti.xcom_pull(task_ids=ti.task_id, map_indexes=ti.map_index)


def test_expand_creates_one_task_instance_per_element_at_runtime(bag):
    dagrun, tis = run(bag, "fan_out_fan_in")
    assert dagrun.state == "success"
    assert sorted(tis["size_of"]) == [0, 1, 2]                            # list_files 가 3개를 돌려줬으니 3개
    assert [xcom(tis["size_of"][i]) for i in range(3)] == [10, 11, 12]     # len("data/" + name)
    assert tis["list_files"].keys() == {-1} and tis["total"].keys() == {-1}   # 매핑 안 된 태스크의 map_index 는 -1
    assert xcom(tis["total"][-1]) == 33                                    # fan-in: 결과 리스트가 한 태스크로


def test_mapping_length_follows_runtime_data(bag):
    dagrun, tis = run(bag, "fan_out_fan_in", {"files": ["x.csv"]})
    assert dagrun.state == "success"
    assert list(tis["size_of"]) == [0]                                     # 같은 DAG 파일, 이번엔 1개
    assert xcom(tis["total"][-1]) == 10


def test_map_index_template_names_each_instance(bag):
    _, tis = run(bag, "fan_out_fan_in")
    assert [tis["size_of"][i].rendered_map_index for i in range(3)] == ["a.csv", "bb.csv", "ccc.csv"]


def test_empty_list_skips_the_mapped_task_and_its_downstream(bag):
    dagrun, tis = run(bag, "fan_out_fan_in", {"files": []})
    assert dagrun.state == "success"                                       # skipped 는 실패가 아니다
    assert list(tis["size_of"]) == [-1] and tis["size_of"][-1].state == "skipped"   # 인스턴스 0개 → 자리표시 하나가 skipped
    assert tis["total"][-1].state == "skipped"                             # 기본 규칙 downstream 도 skipped
    assert tis["total_available"][-1].state == "success"                   # all_done 은 돈다
    assert xcom(tis["total_available"][-1]) == 0


def test_one_failed_instance_does_not_stop_the_others(bag):
    dagrun, tis = run(bag, "fan_out_fan_in", {"fail_on": "bb.csv"})
    assert dagrun.state == "failed"
    states = {tis["size_of"][i].rendered_map_index: tis["size_of"][i].state for i in range(3)}
    assert states == {"a.csv": "success", "bb.csv": "failed", "ccc.csv": "success"}   # 독립적으로 돈다
    assert tis["total"][-1].state == "upstream_failed"                     # 기본 규칙: 하나라도 실패하면
    assert tis["total_available"][-1].state == "success"
    assert xcom(tis["total_available"][-1]) == 22                          # 10 + 12, 실패한 것은 None 으로 와서 제외


def test_expand_kwargs_and_mapping_over_mapped_output(bag):
    dagrun, tis = run(bag, "expand_kwargs_and_chain")
    assert dagrun.state == "success"
    assert [xcom(tis["multiply"][i]) for i in range(3)] == [10, 20, 300]  # dict 하나가 인스턴스 하나
    assert [xcom(tis["add_one"][i]) for i in range(3)] == [11, 21, 301]   # 매핑된 출력 위에 다시 expand: 길이가 따라간다
    assert xcom(tis["collect"][-1]) == [11, 21, 301]
