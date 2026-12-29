"""notes/12-datasets.md 의 증거: 여러 파일/디렉터리를 하나의 데이터셋으로 쓰고 읽을 때 파일 안팎에 무엇이 있는가."""
import os
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from conftest import pfile

N = 10_000


@pytest.fixture(scope="module")
def t() -> pa.Table:
    rng = np.random.default_rng(0)
    return pa.table({"year": rng.choice([2020, 2021, 2022], N), "region": rng.choice(["kr", "us"], N),
                     "v": rng.random(N), "id": np.arange(N)})


@pytest.fixture(scope="module")
def hive(t, tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("ds") / "hive"
    ds.write_dataset(t, root, format="parquet", partitioning=["year", "region"], partitioning_flavor="hive")
    return root


def rel(root: Path, paths) -> list[str]:
    return sorted(os.path.relpath(p, root) for p in paths)


def test_hive_layout_and_partition_columns_are_not_in_files(t, hive):
    files = rel(hive, (p for p in hive.rglob("*.parquet")))
    assert files == sorted(f"year={y}/region={r}/part-0.parquet" for y in (2020, 2021, 2022) for r in ("kr", "us"))
    one = hive / "year=2020" / "region=kr" / "part-0.parquet"
    assert pfile(one.read_bytes()).schema_arrow.names == ["v", "id"]                    # 파티션 열은 디렉터리 이름에만 있다
    assert pq.read_metadata(one).num_rows == t.filter((pc.field("year") == 2020) & (pc.field("region") == "kr")).num_rows
    d = ds.dataset(hive, format="parquet", partitioning="hive")
    assert d.schema.names == ["v", "id", "year", "region"]                                # 읽을 때 뒤에 붙는다
    assert d.schema.field("year").type == pa.int32()                                      # 'year=2020' 에서 추론 (int32)
    assert pq.read_table(hive).num_rows == N and pq.read_table(hive).column_names == ["v", "id", "year", "region"]   # read_table 도 hive 기본


def test_partition_filter_prunes_files_without_opening_them(t, hive):
    d = ds.dataset(hive, format="parquet", partitioning="hive")
    assert str(next(d.get_fragments()).partition_expression) == '((year == 2020) and (region == "kr"))'
    assert rel(hive, (f.path for f in d.get_fragments(filter=pc.field("year") == 2021))) == \
        ["year=2021/region=kr/part-0.parquet", "year=2021/region=us/part-0.parquet"]
    assert d.count_rows(filter=pc.field("year") == 2021) == t.filter(pc.field("year") == 2021).num_rows

    class Counting(pafs.FileSystemHandler):
        def __init__(self):
            self.base, self.opened = pafs.LocalFileSystem(), []

        def get_type_name(self):
            return "counting"

        def get_file_info(self, paths):
            return self.base.get_file_info(paths)

        def get_file_info_selector(self, sel):
            return self.base.get_file_info(sel)

        def open_input_file(self, path):
            self.opened.append(path)
            return self.base.open_input_file(path)

        def open_input_stream(self, path):
            self.opened.append(path)
            return self.base.open_input_stream(path)

        def normalize_path(self, p):
            return p

        def __eq__(self, o):
            return self is o

        def __ne__(self, o):
            return self is not o

        def create_dir(self, p, recursive):
            self.base.create_dir(p, recursive=recursive)

        def delete_dir(self, p):
            self.base.delete_dir(p)

        def delete_dir_contents(self, p, missing_dir_ok=False):
            self.base.delete_dir_contents(p, missing_dir_ok=missing_dir_ok)

        def delete_root_dir_contents(self):
            pass

        def delete_file(self, p):
            self.base.delete_file(p)

        def move(self, a, b):
            self.base.move(a, b)

        def copy_file(self, a, b):
            self.base.copy_file(a, b)

        def open_output_stream(self, p, metadata):
            return self.base.open_output_stream(p, metadata=metadata)

        def open_append_stream(self, p, metadata):
            return self.base.open_append_stream(p, metadata=metadata)

    h = Counting()
    d = ds.dataset(str(hive), filesystem=pafs.PyFileSystem(h), partitioning="hive")   # 비로컬 FS 엔 문자열 경로
    assert rel(hive, h.opened) == ["year=2020/region=kr/part-0.parquet"]                 # dataset() 은 스키마를 보려고 첫 파일만 연다
    h.opened.clear()
    assert d.to_table(filter=pc.field("year") == 2021).num_rows == t.filter(pc.field("year") == 2021).num_rows
    assert rel(hive, h.opened) == ["year=2021/region=kr/part-0.parquet", "year=2021/region=us/part-0.parquet"]   # 나머지 4 개는 열지도 않는다


def test_partition_type_control_and_directory_flavor(t, hive, tmp_path):
    typed = ds.partitioning(pa.schema([("year", pa.int16()), ("region", pa.string())]), flavor="hive")
    assert ds.dataset(hive, partitioning=typed).schema.field("year").type == pa.int16()
    disc = ds.dataset(hive, partitioning=ds.HivePartitioning.discover(infer_dictionary=True))
    assert disc.schema.field("region").type == pa.dictionary(pa.int32(), pa.string())
    root = tmp_path / "dir"
    ds.write_dataset(t, root, format="parquet", partitioning=ds.partitioning(pa.schema([("year", pa.int64())])))
    assert sorted(os.listdir(root)) == ["2020", "2021", "2022"]                           # directory flavor: 'key=' 없이 값만
    assert ds.dataset(root).schema.names == ["region", "v", "id"]                         # 선언 없이 읽으면 year 가 그냥 사라진다
    assert ds.dataset(root, partitioning=ds.partitioning(pa.schema([("year", pa.int64())]))).schema.names == ["region", "v", "id", "year"]


def test_existing_data_behavior(t, tmp_path):
    root = tmp_path / "x"
    kw = dict(format="parquet", partitioning=["year"], partitioning_flavor="hive")
    ds.write_dataset(t, root, **kw)
    with pytest.raises(pa.ArrowInvalid, match="directory is not empty and existing_data_behavior is"):
        ds.write_dataset(t, root, **kw)                                                   # 기본 'error'
    ds.write_dataset(t.slice(0, 10), root, existing_data_behavior="overwrite_or_ignore", basename_template="extra-{i}.parquet", **kw)
    assert sorted(os.listdir(root / "year=2020")) == ["extra-0.parquet", "part-0.parquet"]   # 이름이 다르면 공존 (같으면 덮어씀)
    ds.write_dataset(t.slice(0, 10), root, existing_data_behavior="delete_matching", **kw)
    assert sorted(os.listdir(root / "year=2020")) == ["part-0.parquet"]                   # 쓰는 파티션 디렉터리를 비우고 쓴다
    assert ds.dataset(root, partitioning="hive").count_rows() == 10


def test_max_rows_per_file_and_group(t, tmp_path):
    root = tmp_path / "split"
    ds.write_dataset(t, root, format="parquet", max_rows_per_file=3000, max_rows_per_group=1000, basename_template="chunk-{i}.parquet")
    files = sorted(os.listdir(root))
    assert files == ["chunk-0.parquet", "chunk-1.parquet", "chunk-2.parquet", "chunk-3.parquet"]
    assert [pq.read_metadata(root / f).num_row_groups for f in files] == [3, 3, 3, 1]
    with pytest.raises(pa.ArrowInvalid, match="max_rows_per_group must be less than or equal to max_rows_per_file"):
        ds.write_dataset(t, tmp_path / "bad", format="parquet", max_rows_per_file=3000)
    with pytest.raises(pa.ArrowInvalid, match="exceeds the maximum of 1024"):
        ds.write_dataset(pa.table({"k": list(range(2000)), "v": list(range(2000))}), tmp_path / "many", format="parquet",
                         partitioning=["k"], partitioning_flavor="hive")                 # max_partitions 기본 1024


def test_schema_evolution_across_files(tmp_path):
    evo = tmp_path / "evo"
    evo.mkdir()
    pq.write_table(pa.table({"id": [1, 2], "a": [1.0, 2.0]}), evo / "1.parquet")
    pq.write_table(pa.table({"id": [3, 4], "a": [3.0, 4.0], "b": ["x", "y"]}), evo / "2.parquet")
    d = ds.dataset(evo)
    assert d.schema.names == ["id", "a"]                                                  # 첫 파일의 스키마가 데이터셋 스키마: 2.parquet 의 b 는 버려진다
    assert pq.ParquetDataset(evo).schema.names == ["id", "a"]
    unified = pa.unify_schemas([pq.read_schema(evo / f) for f in ("1.parquet", "2.parquet")])
    assert ds.dataset(evo, schema=unified).to_table().column("b").to_pylist() == [None, None, "x", "y"]   # 없는 열은 null 로 채운다
    pq.write_table(pa.table({"id": ["5"], "a": [5.0]}), evo / "3.parquet")
    assert ds.dataset(evo).to_table().column("id").to_pylist() == [1, 2, 3, 4, 5]        # 타입이 달라도 캐스팅이 되면 조용히 맞춘다 (string "5" → int64)
    pq.write_table(pa.table({"id": ["x"], "a": [6.0]}), evo / "4.parquet")
    with pytest.raises(pa.ArrowInvalid, match="Failed to parse string: 'x' as a scalar of type int64"):
        ds.dataset(evo).to_table()                                                        # 캐스팅이 안 되는 값에서야 실패
    (evo / "_SUCCESS").write_text("")
    (evo / ".crc").write_text("junk")
    assert len(list(ds.dataset(evo).get_fragments())) == 4                               # '_'/'.' 로 시작하는 파일은 무시 (ignore_prefixes)


def test_metadata_summary_file(t, tmp_path):
    root = tmp_path / "meta"
    collected = []
    ds.write_dataset(t, root, format="parquet", partitioning=["year"], partitioning_flavor="hive",
                     max_rows_per_file=4000, max_rows_per_group=4000, file_visitor=lambda f: collected.append(f.metadata))
    assert sorted(m.row_group(0).column(0).file_path for m in collected) == [f"year={y}/part-0.parquet" for y in (2020, 2021, 2022)]   # visitor 가 상대 경로를 채워 준다 (호출 순서는 비결정)
    pq.write_metadata(collected[0].schema.to_arrow_schema(), root / "_metadata", metadata_collector=collected)   # 파티션 열 없는 파일 스키마여야 한다
    mm = pq.read_metadata(root / "_metadata")
    assert (mm.num_row_groups, mm.num_rows, mm.schema.names) == (3, N, ["region", "v", "id"])
    assert (root / "_metadata").stat().st_size < 2000                                     # 모든 파일의 footer 를 합친 작은 파일
    d = ds.parquet_dataset(root / "_metadata", partitioning="hive")                      # 디렉터리 listing 없이 fragment + row group 통계
    assert d.count_rows() == N and d.schema.names == ["region", "v", "id", "year"]
    assert set(next(d.get_fragments()).row_groups[0].statistics) == {"region", "v", "id"}
    assert len(list(ds.dataset(root, partitioning="hive").get_fragments())) == 3          # 일반 dataset 은 _metadata 를 무시(목록에서 제외) 하고 파일을 센다
    assert len(pq.ParquetDataset(root).files) == 3
    legacy = []
    pq.write_to_dataset(t, tmp_path / "w2d", partition_cols=["year"], metadata_collector=legacy)
    paths = sorted(m.row_group(0).column(0).file_path for m in legacy)
    assert len(paths) == 3 and paths[0].startswith("year=2020/") and paths[0].endswith("-0.parquet")   # 옛 API 는 uuid 파일 이름 (순서는 비결정)
