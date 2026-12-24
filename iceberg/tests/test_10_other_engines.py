"""10. 다른 엔진에서 읽기 — 포맷이 열려 있으니 카탈로그 없이도, pyiceberg 없이도 읽는다."""
import duckdb
import polars as pl
import pytest
from pyiceberg.table import StaticTable

from conftest import files, rows, sorted_rows, table_dir
from test_02_snapshots import SCHEMA


@pytest.fixture
def t(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(3))
    t.append(rows(3, start=3))
    return t


@pytest.fixture(scope="module")
def duck():
    con = duckdb.connect()
    try:
        con.execute("INSTALL iceberg; LOAD iceberg;")
    except duckdb.Error as e:                                              # 확장을 못 받으면(오프라인) 이 모듈만 skip
        pytest.skip(f"duckdb iceberg extension unavailable: {e}")
    return con


def test_static_table_needs_only_metadata_json(t):
    t.delete("id = 0")
    s = StaticTable.from_metadata(t.metadata_location)                    # 카탈로그 없음
    assert [r["id"] for r in sorted_rows(s.scan().to_arrow())] == [1, 2, 3, 4, 5]
    assert len(s.snapshots()) == 3 and s.current_snapshot().snapshot_id == t.current_snapshot().snapshot_id
    assert [r["id"] for r in sorted_rows(s.scan(snapshot_id=s.snapshots()[1].snapshot_id).to_arrow())] == [0, 1, 2, 3, 4, 5]
    with pytest.raises(Exception):                                         # 커밋할 카탈로그가 없다
        s.append(rows(1, start=9))


def test_pyiceberg_conversions(t):
    assert t.scan().to_pandas().sort_values("id")["name"].tolist() == [f"n{i}" for i in range(6)]
    df = t.scan("id >= 4").to_polars()
    assert isinstance(df, pl.DataFrame) and df.sort("id")["id"].to_list() == [4, 5]
    con = t.scan().to_duckdb("tbl")                                        # arrow 로 메모리에 올려 duckdb 뷰로
    assert con.execute("select count(*), max(id) from tbl").fetchone() == (6, 5)
    batches = list(t.scan().to_arrow_batch_reader())
    assert sum(b.num_rows for b in batches) == 6


def test_polars_scan_iceberg_is_lazy_with_pushdown(t):
    lf = pl.scan_iceberg(t)                                                # pyiceberg Table 을 그대로 받는다
    assert isinstance(lf, pl.LazyFrame)
    out = lf.filter(pl.col("id") >= 4).select("name").collect()
    assert out["name"].to_list() == ["n4", "n5"]
    assert lf.select(pl.len()).collect().item() == 6
    s1 = t.snapshots()[0].snapshot_id
    assert pl.scan_iceberg(t, snapshot_id=s1).collect().height == 3        # 타임 트래블
    assert pl.scan_iceberg(t.metadata_location).collect().height == 6      # metadata.json 경로로도


def test_duckdb_reads_metadata_json_but_not_directory(t, duck):
    [got] = duck.execute(f"select count(*) from iceberg_scan('{t.metadata_location}')").fetchone()
    assert got == 6
    rows_ = duck.execute(f"select id, name from iceberg_scan('{t.metadata_location}') where id >= 4 order by id").fetchall()
    assert rows_ == [(4, "n4"), (5, "n5")]
    snaps = duck.execute(f"select count(*) from iceberg_snapshots('{t.metadata_location}')").fetchone()[0]
    assert snaps == 2
    assert not (table_dir(t) / "metadata" / "version-hint.text").exists()   # pyiceberg 는 version-hint 를 안 쓴다
    with pytest.raises(duckdb.Error):                                       # 디렉터리만 주면 어느 metadata.json 인지 모른다
        duck.execute(f"select count(*) from iceberg_scan('{table_dir(t)}')").fetchone()


def test_duckdb_sees_delete_rewrite_and_old_snapshot(t, duck):
    t.delete("id = 0")
    assert duck.execute(f"select count(*) from iceberg_scan('{t.metadata_location}')").fetchone()[0] == 5
    old = t.snapshots()[1].snapshot_id
    assert duck.execute(f"select count(*) from iceberg_scan('{t.metadata_location}', snapshot_from_id={old})").fetchone()[0] == 6


def test_incremental_append_scan(t):
    s1, s2 = [s.snapshot_id for s in t.snapshots()]
    inc = t.incremental_append_scan(from_snapshot_id_exclusive=s1, to_snapshot_id_inclusive=s2)
    assert [r["id"] for r in sorted_rows(inc.to_arrow())] == [3, 4, 5]    # s1 이후에 append 된 행만
    t.append(rows(2, start=10))
    s3 = t.current_snapshot().snapshot_id
    assert [r["id"] for r in sorted_rows(t.incremental_append_scan(from_snapshot_id_exclusive=s1).to_arrow())] == [3, 4, 5, 10, 11]
    t.delete("id = 10")                                                    # overwrite 스냅샷(파일 재작성)이 범위에 끼면
    assert t.incremental_append_scan(from_snapshot_id_exclusive=s3).to_arrow().num_rows == 0   # 조용히 무시한다 (재작성된 파일을 '추가' 로 세지 않는다)
    assert [r["id"] for r in sorted_rows(t.incremental_append_scan(from_snapshot_id_exclusive=s1).to_arrow())] == [3, 4, 5, 10, 11]   # 10 은 나중에 지워졌어도 append 됐던 행이라 포함
    t.append(rows(1, start=20))
    assert [r["id"] for r in sorted_rows(t.incremental_append_scan(from_snapshot_id_exclusive=s3).to_arrow())] == [20]
