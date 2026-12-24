"""06. 통계, data skipping, 정렬 — manifest 의 열 bound 만으로 파일을 건너뛴다."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DoubleType, LongType, NestedField, StringType

from conftest import files, rows, table_dir

SCHEMA = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()))


def n_planned(t, flt: str) -> int:
    return len(list(t.scan(row_filter=flt).plan_files()))


@pytest.fixture
def ranged(catalog):
    """id 범위가 겹치지 않는 파일 5개: [0,100), [100,200), ... [400,500)."""
    t = catalog.create_table("db.r", schema=SCHEMA)
    for k in range(5):
        t.append(rows(100, start=k * 100))
    assert len(files(table_dir(t), ".parquet")) == 5
    return t


def test_bounds_skip_files_without_partitions(ranged):
    t = ranged
    assert n_planned(t, "id >= 350") == 2 and n_planned(t, "id = 150") == 1 and n_planned(t, "id > 1000") == 0
    assert n_planned(t, "id >= 350 and name = 'n420'") == 1               # and 는 두 조건의 교집합으로 좁힌다
    assert n_planned(t, "id < 100 or id >= 400") == 2
    assert n_planned(t, "name = 'n150'") == 2                              # 문자열 bound 는 사전순: 'n0'..'n99' 와 'n100'..'n199' 둘 다 'n150' 을 품는다
    assert n_planned(t, "name = 'n250'") == 2                              # 'n200'..'n299' 와 'n0'..'n99' ('n250' < 'n99' 이므로)
    assert n_planned(t, "name = 'n5'") == 1                                # 'n0'..'n99' 만 ('n5' > 'n499')
    assert t.scan("id >= 350").count() == 150


def test_interleaved_files_cannot_be_skipped(catalog):
    t = catalog.create_table("db.i", schema=SCHEMA)
    for k in range(5):
        t.append(rows(100, start=k))                                       # 파일마다 [k, k+100): 거의 전부 겹친다
    assert n_planned(t, "id = 50") == 5                                    # bound 가 겹치면 전부 열어야 한다
    assert t.scan("id = 50").count() == 5


def test_manifest_metrics_per_file(ranged):
    f = sorted(ranged.inspect.files().to_pylist(), key=lambda r: r["file_path"])
    m = [r["readable_metrics"] for r in f]
    assert sorted((x["id"]["lower_bound"], x["id"]["upper_bound"]) for x in m) == [(0, 99), (100, 199), (200, 299), (300, 399), (400, 499)]
    assert all(x["id"]["null_value_count"] == 0 and x["id"]["value_count"] == 100 for x in m)
    assert all(r["sort_order_id"] in (None, 0) for r in f)


def test_metrics_mode_none_disables_skipping(catalog):
    t = catalog.create_table("db.m", schema=SCHEMA, properties={"write.metadata.metrics.default": "none"})
    for k in range(3):
        t.append(rows(100, start=k * 100))
    f = t.inspect.files().to_pylist()
    assert all(r["lower_bounds"] == [] and r["value_counts"] == [] for r in f)       # 통계 자체가 없다 (빈 map)
    assert n_planned(t, "id >= 250") == 3                                  # 못 건너뛴다
    assert t.scan("id >= 250").count() == 50                               # 결과는 맞다
    with t.transaction() as tx:
        tx.set_properties({"write.metadata.metrics.default": "counts"})
    before = {r["file_path"] for r in t.inspect.files().to_pylist()}
    t.append(rows(100, start=300))
    [newest] = [r for r in t.inspect.files().to_pylist() if r["file_path"] not in before]   # 파일 이름은 uuid 라 정렬로 최신을 못 찾는다
    assert newest["value_counts"] != [] and newest["lower_bounds"] == []             # counts 만, bound 없음
    assert n_planned(t, "id >= 350") == 4


def test_truncate_metrics_for_strings(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA, properties={"write.metadata.metrics.default": "truncate(2)"})
    t.append(rows(100))                                                    # name n0..n99
    [m] = [r["readable_metrics"] for r in t.inspect.files().to_pylist()]
    assert (m["name"]["lower_bound"], m["name"]["upper_bound"]) == ("n0", "n:")   # 상한은 잘라낸 뒤 마지막 문자를 +1 ('9'→':') 해서 안전하게 키운다
    assert (m["id"]["lower_bound"], m["id"]["upper_bound"]) == (0, 99)            # 숫자는 자를 게 없다


def test_null_and_nan_counts(catalog):
    s = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()), NestedField(3, "x", DoubleType()))
    t = catalog.create_table("db.n", schema=s)
    sch = pa.schema([pa.field("id", pa.int64(), nullable=False), ("name", pa.string()), ("x", pa.float64())])
    t.append(pa.table({"id": [0, 1], "name": ["a", "b"], "x": [1.0, 2.0]}, schema=sch))
    t.append(pa.table({"id": [2, 3], "name": [None, None], "x": [float("nan"), 3.0]}, schema=sch))
    assert n_planned(t, "name is null") == 1 and n_planned(t, "name is not null") == 1
    assert n_planned(t, "x is nan") == 2                                   # NaN 수는 기록되지 않아 못 거른다
    m = [r["readable_metrics"] for r in t.inspect.files().to_pylist()]
    assert sorted((x["name"]["null_value_count"], x["x"]["nan_value_count"]) for x in m) == [(0, None), (2, None)]
    assert sorted((x["x"]["lower_bound"], x["x"]["upper_bound"]) for x in m) == [(1.0, 2.0), (3.0, 3.0)]   # bound 는 NaN 을 뺀다


def test_sort_order_is_metadata_only_in_pyiceberg(catalog):
    t = catalog.create_table("db.s", schema=SCHEMA)
    with t.update_sort_order() as u:
        u.asc("id", IdentityTransform())
    assert t.sort_order().order_id == 1 and [f.direction.value for f in t.sort_order().fields] == ["asc"]
    shuffled = pa.table({"id": [5, 1, 4, 2, 3], "name": ["e", "a", "d", "b", "c"]},
                        schema=pa.schema([pa.field("id", pa.int64(), nullable=False), ("name", pa.string())]))
    t.append(shuffled)
    [p] = files(table_dir(t), ".parquet")
    assert pq.read_table(p).column("id").to_pylist() == [5, 1, 4, 2, 3]   # 쓸 때 정렬하지 않는다
    [f] = t.inspect.files().to_pylist()
    assert f["sort_order_id"] in (None, 0)                                 # 이 파일이 그 순서로 정렬됐다고 표시하지도 않는다
