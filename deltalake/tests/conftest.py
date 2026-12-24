"""공용 헬퍼. datafusion 엔진은 문자열을 string_view 로 돌려주는데 pyarrow 27 의 sort_by/take 가 그 타입을 못 다룬다 (01장 함정)."""
import pyarrow as pa
from deltalake import DeltaTable


def plain_strings(tbl: pa.Table) -> pa.Table:
    return tbl.cast(pa.schema([(f.name, pa.string() if pa.types.is_string_view(f.type) else f.type) for f in tbl.schema]))


def read(path_or_dt, sort: str | None = "id", **kw) -> pa.Table:
    dt = path_or_dt if isinstance(path_or_dt, DeltaTable) else DeltaTable(path_or_dt)
    tbl = plain_strings(dt.to_pyarrow_table(engine="datafusion", **kw))
    return tbl.sort_by(sort) if sort else tbl
