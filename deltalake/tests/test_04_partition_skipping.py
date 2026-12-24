"""notes/04-partition-skipping.md 의 증거. 파티션(디렉터리 + partitionValues)과 파일 통계(add.stats)가 읽을 파일 수를 줄인다."""
import json

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError

CITIES = pa.table({"id": [1, 2, 3, 4, 5, 6], "city": ["seoul", "seoul", "busan", "busan", "jeju", "jeju"],
                   "day": ["d1", "d2", "d1", "d2", "d1", "d2"]})


def log_actions(path, version=0):
    return [json.loads(l) for l in (path / "_delta_log" / f"{version:020d}.json").read_text().splitlines()]


@pytest.fixture
def by_city(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, CITIES, partition_by=["city"])
    return t


@pytest.fixture
def ranges(tmp_path):
    """파티션 없이 id 범위가 겹치지 않는 파일 3개: 0..9, 100..109, 200..209."""
    t = tmp_path / "r"
    for lo in (0, 100, 200):
        write_deltalake(t, pa.table({"id": list(range(lo, lo + 10))}), mode="append")
    return t


def test_partition_column_becomes_a_directory_and_leaves_the_parquet(by_city):
    dirs = sorted(p.name for p in by_city.iterdir() if p.is_dir() and p.name != "_delta_log")
    assert dirs == ["city=busan", "city=jeju", "city=seoul"]                 # Hive 스타일 경로
    [f] = list((by_city / "city=seoul").glob("*.parquet"))
    assert pq.read_schema(f).names == ["id", "day"]                          # 파티션 열은 parquet 안에 없다
    adds = [a["add"] for a in log_actions(by_city) if "add" in a]
    assert sorted(a["partitionValues"]["city"] for a in adds) == ["busan", "jeju", "seoul"]   # 값은 로그에
    assert all("city" not in json.loads(a["stats"])["minValues"] for a in adds)             # stats 에도 없다
    assert [a["metaData"]["partitionColumns"] for a in log_actions(by_city) if "metaData" in a] == [["city"]]


def test_partition_filter_touches_only_matching_files(by_city):
    dt = DeltaTable(by_city)
    assert dt.partitions() == [{"city": "seoul"}, {"city": "busan"}, {"city": "jeju"}] or len(dt.partitions()) == 3
    assert [u.rsplit("/", 2)[-2] for u in dt.file_uris(partition_filters=[("city", "=", "seoul")])] == ["city=seoul"]
    assert dt.to_pyarrow_table(filters=[("city", "=", "seoul")], engine="datafusion").num_rows == 2
    got = dt.to_pyarrow_table(filters="city = 'seoul' and day = 'd2'", engine="datafusion")
    assert got.column("id").to_pylist() == [2]                               # 문자열 SQL 조건도 된다
    with pytest.raises(ValueError, match="`partitions` is deprecated"):
        dt.to_pyarrow_table(partitions=[("city", "=", "seoul")], engine="datafusion")   # 옛 인자는 datafusion 에서 거부


def test_file_stats_let_the_reader_skip_whole_files_without_partitions(ranges):
    dt = DeltaTable(ranges)
    adds = pa.table(dt.get_add_actions(flatten=True)).to_pydict()
    assert sorted(zip(adds["min.id"], adds["max.id"])) == [(0, 9), (100, 109), (200, 209)]   # 파일별 min/max
    assert len(dt.file_uris(file_pruning_predicate="id >= 205")) == 1       # 3개 중 1개만 연다
    assert len(dt.file_uris(file_pruning_predicate="id >= 100")) == 2
    assert len(dt.file_uris(file_pruning_predicate="id < 0")) == 0          # 아예 안 연다
    ds = dt.to_pyarrow_dataset()
    assert len(list(ds.get_fragments())) == 3
    assert len(list(ds.get_fragments(filter=pc.field("id") >= 205))) == 1   # pyarrow dataset 도 같은 통계를 쓴다
    assert ds.to_table(filter=pc.field("id") >= 205).column("id").to_pylist() == list(range(205, 210))


def test_too_many_partitions_means_too_many_small_files(tmp_path):
    t = tmp_path / "p"
    write_deltalake(t, pa.table({"id": list(range(1000)), "key": [str(i) for i in range(1000)]}), partition_by=["key"])
    assert len(DeltaTable(t).file_uris()) == 1000                           # 행 1,000개 → 파일 1,000개
    assert (t / "_delta_log" / "00000000000000000000.json").stat().st_size > 300_000   # 로그도 380KB


def test_partition_values_are_strings_in_the_log_but_typed_when_read(tmp_path):
    t = tmp_path / "y"
    write_deltalake(t, pa.table({"id": [1, 2], "year": [2025, 2026]}), partition_by=["year"])
    assert sorted(a["add"]["partitionValues"]["year"] for a in log_actions(t) if "add" in a) == ["2025", "2026"]
    assert DeltaTable(t).to_pyarrow_table(engine="datafusion").schema.field("year").type == pa.int64()


def test_append_follows_the_table_partitioning(tmp_path):
    t = tmp_path / "y"
    write_deltalake(t, pa.table({"id": [1, 2], "year": [2025, 2026]}), partition_by=["year"])
    write_deltalake(t, pa.table({"id": [3], "year": [2027]}), mode="append")   # partition_by 를 다시 줄 필요 없다
    assert sorted(p["year"] for p in DeltaTable(t).partitions()) == ["2025", "2026", "2027"]
    with pytest.raises(DeltaError, match="does not match table partitioning"):
        write_deltalake(t, pa.table({"id": [4], "year": [2027]}), mode="append", partition_by=["id"])
