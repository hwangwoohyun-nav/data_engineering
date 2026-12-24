"""notes/11-cdf.md 의 증거. CDF 를 켜면 DML 커밋마다 _change_data/ 에 변경 행(전/후 이미지)이 남고 load_cdf 로 버전 범위의 변경만 읽는다."""
import json

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError

from conftest import plain_strings


def cdf(path, **kw) -> list[dict]:
    rows = plain_strings(pa.table(DeltaTable(path).load_cdf(**kw).read_all())).to_pylist()
    return sorted([(r["_commit_version"], r["_change_type"], r["id"], r["v"]) for r in rows])


@pytest.fixture
def table(tmp_path):
    """v0 insert 1,2,3 → v1 append 4 → v2 update id=2 → v3 delete id=1 → v4 merge(update 3, insert 5) → v5 optimize."""
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [1, 2, 3], "v": ["a", "b", "c"]}), configuration={"delta.enableChangeDataFeed": "true"})
    write_deltalake(t, pa.table({"id": [4], "v": ["d"]}), mode="append")
    DeltaTable(t).update(new_values={"v": "B"}, predicate="id = 2")
    DeltaTable(t).delete("id = 1")
    (DeltaTable(t).merge(pa.table({"id": [3, 5], "v": ["C", "e"]}), "t.id = s.id", source_alias="s", target_alias="t")
     .when_matched_update_all().when_not_matched_insert_all().execute())
    DeltaTable(t).optimize.compact()
    return t


def test_cdf_lists_every_row_change_with_pre_and_post_images(table):
    assert DeltaTable(table).protocol().min_writer_version == 4                # CDF 는 writer 4 요구
    assert cdf(table, starting_version=0) == [
        (0, "insert", 1, "a"), (0, "insert", 2, "b"), (0, "insert", 3, "c"),
        (1, "insert", 4, "d"),
        (2, "update_postimage", 2, "B"), (2, "update_preimage", 2, "b"),
        (3, "delete", 1, "a"),
        (4, "insert", 5, "e"), (4, "update_postimage", 3, "C"), (4, "update_preimage", 3, "c")]
    assert [c for c in cdf(table) if c[0] == 5] == []                        # OPTIMIZE(dataChange=false) 는 변경이 아니다


def test_cdf_can_be_read_for_a_version_range(table):
    assert len(cdf(table, starting_version=2)) == 6
    assert cdf(table, starting_version=2, ending_version=3) == [(2, "update_postimage", 2, "B"), (2, "update_preimage", 2, "b"), (3, "delete", 1, "a")]
    assert cdf(table, starting_version=3, predicate="id = 1") == [(3, "delete", 1, "a")]
    assert pa.table(DeltaTable(table).load_cdf(starting_version=0).read_all()).column_names == ["id", "v", "_change_type", "_commit_version", "_commit_timestamp"]


def test_dml_commits_write_a_cdc_file_but_appends_do_not(table):
    def actions(v):
        return [json.loads(l) for l in (table / "_delta_log" / f"{v:020d}.json").read_text().splitlines()]
    assert [next(iter(a)) for a in actions(2)] == ["commitInfo", "add", "remove", "cdc"]   # UPDATE: 전/후 이미지를 _change_data 에
    assert [a["cdc"]["path"].startswith("_change_data/") for a in actions(2) if "cdc" in a] == [True]
    assert "cdc" not in {next(iter(a)) for a in actions(1)}                   # append 의 insert 는 add 파일 자체가 변경분 → cdc 파일 없음
    assert len(list((table / "_change_data").glob("*.parquet"))) == 3         # update, delete, merge 가 하나씩


def test_cdf_needs_the_property_from_the_version_you_start_at(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [1], "v": ["a"]}))                      # CDF 없이 시작
    DeltaTable(t).alter.set_table_properties({"delta.enableChangeDataFeed": "true"})   # v1 에서 켠다
    write_deltalake(t, pa.table({"id": [2], "v": ["b"]}), mode="append")      # v2
    with pytest.raises(DeltaError, match="version: 0 that does not have change data enabled"):
        DeltaTable(t).load_cdf(starting_version=0).read_all()
    assert cdf(t, starting_version=1) == [(2, "insert", 2, "b")]              # 켠 뒤의 변경만, 과거는 재구성하지 않는다


def test_incremental_consumer_pattern(table):
    """소비자는 '마지막으로 본 버전' 만 기억하면 된다."""
    seen = 1                                                                 # 지난번에 v1 까지 처리했다고 치자
    changes = cdf(table, starting_version=seen + 1)
    assert {c[0] for c in changes} == {2, 3, 4}
    latest = {}
    for _, kind, id_, v in sorted(changes):                                   # 같은 키는 마지막 변경이 이긴다
        if kind == "delete":
            latest[id_] = None
        elif kind in ("insert", "update_postimage"):
            latest[id_] = v
    assert latest == {1: None, 2: "B", 3: "C", 5: "e"}
    assert DeltaTable(table).version() == 5                                   # 다음번 seen = 5
