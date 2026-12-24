"""04. 파티셔닝과 hidden partitioning — 파티션 값은 transform(원본 열) 로 유도되고 데이터에 저장되지 않는다."""
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, DayTransform, HourTransform, IdentityTransform, MonthTransform, TruncateTransform, YearTransform
from pyiceberg.types import LongType, NestedField, StringType, TimestampType

from conftest import files, table_dir

SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "ts", TimestampType(), required=True),
    NestedField(3, "city", StringType()),
)
ARROW = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("ts", pa.timestamp("us"), nullable=False), pa.field("city", pa.string())])


def events(n_per_day: int = 2, days=(1, 2, 3)) -> pa.Table:
    recs = [(d * 100 + i, datetime(2026, 1, d, i, 0), ["seoul", "busan"][i % 2]) for d in days for i in range(n_per_day)]
    return pa.table({"id": [r[0] for r in recs], "ts": [r[1] for r in recs], "city": [r[2] for r in recs]}, schema=ARROW)


def make(catalog, *fields: PartitionField, name="db.ev"):
    return catalog.create_table(name, schema=SCHEMA, partition_spec=PartitionSpec(*fields))


def planned(t, flt: str):
    return sorted(task.file.file_path.split("/data/")[1] for task in t.scan(row_filter=flt).plan_files())


def test_day_partition_layout_and_hidden_column(catalog):
    t = make(catalog, PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day"))
    t.append(events())
    parquet = files(table_dir(t), ".parquet")
    assert [p.parent.name for p in parquet] == ["ts_day=2026-01-01", "ts_day=2026-01-02", "ts_day=2026-01-03"]   # append 한 번 = 파티션당 파일 하나
    assert pq.read_schema(parquet[0]).names == ["id", "ts", "city"]       # 파티션 열은 데이터에 없다
    assert t.scan().to_arrow().column_names == ["id", "ts", "city"]       # 읽을 때도 안 보인다
    assert t.spec().fields[0].name == "ts_day" and t.spec().spec_id == 0


def test_filter_on_source_column_prunes_partitions(catalog):
    t = make(catalog, PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day"))
    t.append(events())
    assert planned(t, "ts >= '2026-01-02T00:00:00'") == ["ts_day=2026-01-02/" + files(table_dir(t), ".parquet")[1].name, "ts_day=2026-01-03/" + files(table_dir(t), ".parquet")[2].name]
    assert len(planned(t, "ts >= '2026-01-02T00:00:00'")) == 2
    assert len(planned(t, "ts = '2026-01-02T01:00:00'")) == 1
    assert len(planned(t, "ts < '2026-01-01T00:00:00'")) == 0
    assert len(planned(t, "city = 'seoul'")) == 3                          # 파티션과 무관한 필터는 전부 읽는다 (통계는 06장)
    assert t.scan("ts >= '2026-01-02T00:00:00'").count() == 4
    with pytest.raises(ValueError, match="Could not find field with name ts_day"):   # 파티션 열 이름으로는 필터 못 한다
        t.scan("ts_day = '2026-01-02'").to_arrow()


def test_bucket_truncate_identity(catalog):
    t = make(catalog,
             PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="city"),
             PartitionField(source_id=1, field_id=1001, transform=BucketTransform(4), name="id_bucket"))
    t.append(events(n_per_day=4))
    dirs = sorted({str(p.relative_to(table_dir(t) / "data").parent) for p in files(table_dir(t), ".parquet")})
    assert all(d.startswith(("city=seoul/id_bucket=", "city=busan/id_bucket=")) for d in dirs)   # 스펙 순서대로 중첩
    assert 2 < len(dirs) <= 8
    assert len(planned(t, "city = 'seoul'")) == len([d for d in dirs if d.startswith("city=seoul")])
    assert len(planned(t, "id = 101")) <= 2                                # bucket(id) 도 등호 필터면 한 버킷만 (city 별로 하나씩)
    t2 = make(catalog, PartitionField(source_id=3, field_id=1000, transform=TruncateTransform(3), name="city_trunc"), name="db.tr")
    t2.append(events())
    assert sorted({p.parent.name for p in files(table_dir(t2), ".parquet")}) == ["city_trunc=bus", "city_trunc=seo"]


def test_time_transforms_naming(catalog):
    for tr, name, expect in [(YearTransform(), "ts_year", "ts_year=2026"), (MonthTransform(), "ts_month", "ts_month=2026-01"),
                             (HourTransform(), "ts_hour", "ts_hour=2026-01-01-00")]:
        t = make(catalog, PartitionField(source_id=2, field_id=1000, transform=tr, name=name), name=f"db.{name}")
        t.append(events(n_per_day=1, days=(1,)))
        assert [p.parent.name for p in files(table_dir(t), ".parquet")] == [expect]


def test_manifest_entry_stores_transformed_partition_value(catalog):
    t = make(catalog, PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day"))
    t.append(events())
    [m] = t.current_snapshot().manifests(t.io)
    parts = sorted(e.data_file.partition[0] for e in m.fetch_manifest_entry(t.io))   # Record 는 위치로 접근
    assert parts == [20454, 20455, 20456]                                   # day 는 epoch 일 수 (2026-01-01 = 20454)
    assert m.partitions[0].contains_null is False
    rows = t.inspect.partitions().to_pylist()
    assert sorted(r["partition"]["ts_day"].isoformat() for r in rows) == ["2026-01-01", "2026-01-02", "2026-01-03"]
    assert {r["record_count"] for r in rows} == {2}


def test_unpartitioned_append_is_one_file_per_commit(catalog):
    t = catalog.create_table("db.plain", schema=SCHEMA)
    t.append(events())
    assert len(files(table_dir(t), ".parquet")) == 1 and files(table_dir(t), ".parquet")[0].parent.name == "data"
