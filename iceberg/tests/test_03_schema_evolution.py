"""03. 스키마 진화와 열 ID — parquet 은 그대로 두고 metadata.json 의 schemas 만 늘어난다."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.exceptions import ValidationError
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, FloatType, IntegerType, LongType, NestedField, StringType

from conftest import files, rows, sorted_rows, table_dir

SCHEMA = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()))


@pytest.fixture
def t(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(2))
    return t


def test_rename_does_not_rewrite_parquet(t):
    [p0] = files(table_dir(t), ".parquet")
    with t.update_schema() as u:
        u.rename_column("name", "nick")
    assert files(table_dir(t), ".parquet") == [p0]                     # 데이터 파일 그대로
    assert pq.read_schema(p0).names == ["id", "name"]                   # parquet 안 이름은 옛 이름
    assert t.scan().to_arrow().column_names == ["id", "nick"]           # 읽을 땐 새 이름
    assert sorted_rows(t.scan().to_arrow()) == [{"id": 0, "nick": "n0"}, {"id": 1, "nick": "n1"}]
    assert [s.schema_id for s in t.schemas().values()] == [0, 1] and t.schema().schema_id == 1
    assert t.schema().find_field("nick").field_id == 2                  # ID 는 그대로 2
    assert t.current_snapshot().summary.operation.value == "append"     # 스키마 변경은 스냅샷을 만들지 않는다
    assert len(t.snapshots()) == 1


def test_parquet_carries_field_ids(t):
    [p0] = files(table_dir(t), ".parquet")
    sch = pq.read_schema(p0)
    assert {f.name: f.metadata[b"PARQUET:field_id"] for f in sch} == {"id": b"1", "name": b"2"}


def test_add_column_old_files_read_null(t):
    with t.update_schema() as u:
        u.add_column("age", IntegerType())
    assert t.schema().find_field("age").field_id == 3 and not t.schema().find_field("age").required
    assert sorted_rows(t.scan().to_arrow()) == [{"id": 0, "name": "n0", "age": None}, {"id": 1, "name": "n1", "age": None}]
    t.append(rows(1, start=2, age=pa.array([30], pa.int32())))          # int64 로 주면 "optional int ≠ optional long" 거부
    assert [r["age"] for r in sorted_rows(t.scan().to_arrow())] == [None, None, 30]
    with pytest.raises(ValueError, match="cannot add required column"):   # required 열 추가는 기본적으로 불가 (빈 테이블도)
        with t.update_schema() as u:
            u.add_column("must", IntegerType(), required=True)
    with t.update_schema(allow_incompatible_changes=True) as u:          # 명시적으로 허용하면 된다 (옛 파일은 null 이 되므로 위험)
        u.add_column("must", IntegerType(), required=True)
    assert t.schema().find_field("must").required


def test_required_add_refused_even_on_empty_table(catalog):
    t = catalog.create_table("db.empty", schema=SCHEMA)
    with pytest.raises(ValueError, match="cannot add required column"):
        with t.update_schema() as u:
            u.add_column("must", IntegerType(), required=True)


def test_drop_and_readd_gets_new_id_so_old_data_is_gone(t):
    with t.update_schema() as u:
        u.delete_column("name")
    assert t.scan().to_arrow().column_names == ["id"]
    [p0] = files(table_dir(t), ".parquet")
    assert "name" in pq.read_schema(p0).names                           # parquet 에는 여전히 있다
    with t.update_schema() as u:
        u.add_column("name", StringType())
    assert t.schema().find_field("name").field_id == 3                  # 2 가 아니라 새 ID
    assert [r["name"] for r in sorted_rows(t.scan().to_arrow())] == [None, None]   # ID 2 의 옛 데이터는 되살아나지 않는다


def test_type_promotion_rules(catalog):
    s = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "i", IntegerType()), NestedField(3, "f", FloatType()))
    t = catalog.create_table("db.p", schema=s)
    t.append(pa.table({"id": [0], "i": [7], "f": [1.5]}, schema=pa.schema([pa.field("id", pa.int64(), nullable=False), ("i", pa.int32()), ("f", pa.float32())])))
    with t.update_schema() as u:
        u.update_column("i", LongType())
        u.update_column("f", DoubleType())
    assert sorted_rows(t.scan().to_arrow()) == [{"id": 0, "i": 7, "f": 1.5}]
    assert t.scan().to_arrow().schema.field("i").type == pa.int64()      # 옛 int32 parquet 을 long 으로 읽는다
    for col, typ in [("i", IntegerType()), ("f", FloatType()), ("i", StringType())]:
        with pytest.raises(ValidationError):
            with t.update_schema() as u:
                u.update_column(col, typ)
    with pytest.raises(ValueError, match="Cannot change column nullability"):   # optional → required 도 불가
        with t.update_schema() as u:
            u.update_column("i", required=True)
    with t.update_schema() as u:                                         # required → optional 은 가능
        u.make_column_optional("id")
    assert not t.schema().find_field("id").required


def test_move_columns_and_union_by_name(t):
    with t.update_schema() as u:
        u.move_first("name")
    assert t.scan().to_arrow().column_names == ["name", "id"]
    new = pa.schema([pa.field("id", pa.int64(), nullable=False), ("name", pa.string()), ("age", pa.int32()), ("city", pa.string())])
    with t.update_schema() as u:
        u.union_by_name(new)                                             # 없는 열만 추가, 있는 열은 그대로
    assert [f.name for f in t.schema().fields] == ["name", "id", "age", "city"]
    assert [f.field_id for f in t.schema().fields] == [2, 1, 3, 4]


def test_append_schema_compatibility(t):
    with pytest.raises(ValueError, match="contains more columns: extra"):   # 테이블에 없는 열
        t.append(rows(1, start=5, extra=["x"]))
    only_id = pa.table({"id": [9]}, schema=pa.schema([pa.field("id", pa.int64(), nullable=False)]))
    t.append(only_id)                                                    # optional 열은 빠져도 된다 → null
    assert sorted_rows(t.scan().to_arrow())[-1] == {"id": 9, "name": None}
