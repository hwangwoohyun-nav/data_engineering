"""notes/05-files.md 의 증거. CSV sniffer 와 오류 행, parquet 메타데이터·row group/열 프루닝·bytes_scanned, glob/hive 파티션 프루닝, COPY TO 옵션, JSON/VARIANT."""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest

from conftest import one, operators, profile, q


def scan(prof) -> dict:
    node, = operators(prof, "TABLE_SCAN")
    return node


@pytest.fixture
def csv(tmp_path: Path) -> Path:
    p = tmp_path / "a.csv"
    p.write_text('id;name;born;score\n1;ann;2020-01-02;1.5\n2;bob;2021-03-04;2\n3;"c;d";2022-05-06;x\n4;eve;not-a-date;4\n')
    return p


@pytest.fixture
def parquet(con, tmp_path: Path) -> Path:
    p = tmp_path / "p.parquet"
    con.execute(f"""copy (select i, (random() * 1e6)::bigint as r, 'c' || (i % 4) as k, md5(i::varchar) as s from range(1000000) r(i))
                    to '{p}' (format parquet, row_group_size 100000, compression zstd, kv_metadata {{'owner': 'learn'}})""")
    return p


def test_csv_sniffer_and_rejects(con, csv):
    """sniff_csv 가 구분자/따옴표/헤더/타입을 추론한다. 한 값이라도 안 맞으면 그 열은 VARCHAR 로 물러선다.
    types= 로 강제하면 안 맞는 행이 오류 → ignore_errors + store_rejects 로 건너뛰고 reject_errors 테이블에 남긴다."""
    (delim, quote, _esc, nl, _comment, skip, header, cols, *_, prompt), = q(con, f"select * from sniff_csv('{csv}')")
    assert (delim, quote, nl, skip, header) == (";", '"', "\\n", 0, True)
    assert [(c["name"], c["type"]) for c in cols] == [("id", "BIGINT"), ("name", "VARCHAR"), ("born", "VARCHAR"), ("score", "VARCHAR")]
    assert prompt.startswith("FROM read_csv(") and "delim=';'" in prompt
    assert q(con, f"select * from read_csv('{csv}')")[2] == (3, "c;d", "2022-05-06", "x")          # 따옴표 안의 구분자

    with pytest.raises(duckdb.ConversionException, match='Could not convert string "x" to \'DOUBLE\''):
        con.execute(f"select * from read_csv('{csv}', types={{'score': 'DOUBLE'}})").fetchall()
    con.execute(f"create table ok as select * from read_csv('{csv}', types={{'score': 'DOUBLE', 'born': 'DATE'}}, ignore_errors=true, store_rejects=true)")
    assert q(con, "select * from ok") == [(1, "ann", dt.date(2020, 1, 2), 1.5), (2, "bob", dt.date(2021, 3, 4), 2.0)]
    rej = q(con, "select line, column_name, error_type, csv_line from reject_errors order by line")
    assert rej == [(4, "score", "CAST", '3;"c;d";2022-05-06;x'), (5, "born", "CAST", "4;eve;not-a-date;4")]
    assert q(con, "select file_path, delimiter, has_header from reject_scans") == [(str(csv), ";", True)]
    assert q(con, f"select * from read_csv('{csv}', all_varchar=true) limit 1") == [("1", "ann", "2020-01-02", "1.5")]


def test_parquet_metadata_functions(con, parquet):
    """parquet_file_metadata/parquet_metadata/parquet_schema/parquet_kv_metadata 로 footer 를 SQL 로 본다 (parquet-arrow 주제의 Thrift 디코더와 같은 정보)."""
    (_, created_by, num_rows, num_row_groups, fmt_version, *_), = q(con, f"select * from parquet_file_metadata('{parquet}')")
    assert created_by.startswith("DuckDB version v2.0.1") and (num_rows, num_row_groups, fmt_version) == (1_000_000, 10, 1)
    rg0 = q(con, f"select path_in_schema, type, num_values, stats_min_value, stats_max_value, compression, encodings from parquet_metadata('{parquet}') where row_group_id = 0 order by column_id")
    assert rg0[0] == ("i", "INT64", 100_352, "0", "100351", "ZSTD", "PLAIN")        # row group 은 2048 의 배수(49 벡터) 로 잘린다
    assert rg0[2][:2] == ("k", "BYTE_ARRAY") and rg0[2][6] == "PLAIN_DICTIONARY"
    assert q(con, f"select key, value from parquet_kv_metadata('{parquet}')") == [(b"owner", b"learn")]
    assert q(con, f"select name, type, converted_type, logical_type from parquet_schema('{parquet}') where name = 'i'") == [("i", "INT64", "INT_64", None)]
    meta = pq.ParquetFile(parquet).metadata
    assert (meta.num_rows, meta.num_row_groups, meta.row_group(0).num_rows) == (1_000_000, 10, 100_352)


def test_parquet_row_group_and_column_pruning(con, parquet):
    """parquet row group 통계로 10 개 중 1 개만 읽고, 필요한 열의 chunk 만 읽는다. 2.0 의 bytes_scanned 가 열 chunk 바이트를 센다."""
    p = profile(con, f"select count(*) from read_parquet('{parquet}') where i between 250000 and 250100")
    s = scan(p)
    assert (s["row_groups_scanned"], s["total_row_groups_to_scan"], s["intermediate_rows"]) == (1, 10, 101)
    assert s["extra_info"]["Filters"] == "((i >= 250000) AND (i <= 250100))" and s["extra_info"]["Total Files Read"] == "1"
    assert s["bytes_scanned"] == p["query"]["total_bytes_scanned"] < 200_000             # i 열 chunk 하나
    assert p["io"]["total_bytes_read"] < 300_000                                           # footer + 그 chunk

    b_i = profile(con, f"select sum(i) from read_parquet('{parquet}')")["query"]["total_bytes_scanned"]
    b_s = profile(con, f"select count(*) from read_parquet('{parquet}') where s like 'ab%'")["query"]["total_bytes_scanned"]
    b_all = profile(con, f"select count(*) from read_parquet('{parquet}') where s like 'ab%' and r > 0 and k = 'c1'")["query"]["total_bytes_scanned"]
    assert b_i < 1_200_000 and b_s > 15_000_000 and b_all > b_s                          # 열 하나 ≈ 1 MB, md5 열 ≈ 18 MB
    # 난수 열은 통계로 못 거른다
    assert scan(profile(con, f"select count(*) from read_parquet('{parquet}') where r between 250000 and 250100"))["row_groups_scanned"] == 10


def test_hive_partitioned_write_and_file_pruning(con, tmp_path: Path):
    """COPY TO (PARTITION_BY) 는 k=../y=../data_0.parquet 디렉터리를 만들고 파티션 열은 파일 안에 없다.
    ** glob 으로 읽으면 경로에서 열을 복원하고 파티션 필터는 파일 자체를 안 연다 (File Filters, Scanning Files n/4)."""
    out = tmp_path / "part"
    con.execute(f"copy (select i, 'c' || (i % 4) as k, i % 2 as y from range(1000) r(i)) to '{out}' (format parquet, partition_by (k, y))")
    files = sorted(str(x.relative_to(out)) for x in out.rglob("*.parquet"))
    assert files == ["k=c0/y=0/data_0.parquet", "k=c1/y=1/data_0.parquet", "k=c2/y=0/data_0.parquet", "k=c3/y=1/data_0.parquet"]
    assert pq.read_schema(out / "k=c0/y=0/data_0.parquet").names == ["i"]
    assert [r[:2] for r in q(con, f"describe select * from read_parquet('{out}/**/*.parquet')")] == [("i", "BIGINT"), ("k", "VARCHAR"), ("y", "BIGINT")]

    s = scan(profile(con, f"select count(*) from read_parquet('{out}/**/*.parquet') where k = 'c1' and y = 1"))
    assert s["extra_info"]["File Filters"] == "(k = 'c1')(y = 1)" and s["extra_info"]["Scanning Files"] == "1/4"
    assert s["extra_info"]["Total Files Read"] == "1" and s["intermediate_rows"] == 250
    s = scan(profile(con, f"select count(*) from read_parquet('{out}/**/*.parquet') where k = 'c1' and y = 0"))
    assert s["extra_info"]["Scanning Files"] == "0/4" and s["bytes_scanned"] == 0        # 없는 조합: 파일을 하나도 안 연다
    assert q(con, f"select filename[-23:], count(*) from read_parquet('{out}/**/*.parquet', filename=true) group by 1 order by 1 limit 1") == [("k=c0/y=0/data_0.parquet", 250)]
    con.execute(f"copy (select i, 'c' || (i % 4) as k, i % 2 as y from range(1000) r(i)) to '{out}2' (format parquet, partition_by (k, y), write_partition_columns true)")
    assert pq.read_schema(out.parent / "part2" / "k=c0/y=0/data_0.parquet").names == ["i", "k", "y"]


def test_glob_union_by_name(con, tmp_path: Path):
    """스키마가 다른 파일들: 기본은 첫 파일 스키마로 위치 맞춤이라 실패하고, union_by_name=true 면 이름으로 합치고 빈 곳은 NULL."""
    con.execute(f"copy (select 1 as a, 'x' as b) to '{tmp_path}/f1.parquet'")
    con.execute(f"copy (select 2 as a, 3.5 as c) to '{tmp_path}/f2.parquet'")
    with pytest.raises(duckdb.InvalidInputException, match="schema mismatch"):
        con.execute(f"select * from read_parquet('{tmp_path}/f*.parquet')").fetchall()
    assert q(con, f"select * from read_parquet('{tmp_path}/f*.parquet', union_by_name=true) order by a") == [(1, "x", None), (2, None, 3.5)]


def test_json_auto_schema_and_variant(con, tmp_path: Path):
    """read_json 은 중첩을 STRUCT/LIST 로 추론한다(없는 키는 NULL). 2.0 VARIANT 는 스키마 없는 값 타입: variant_typeof 로 모양을 본다."""
    js = tmp_path / "a.json"
    js.write_text('{"id":1,"tags":["a","b"],"meta":{"x":1}}\n{"id":2,"tags":[],"meta":{"x":2,"y":"z"}}\n')
    assert [r[:2] for r in q(con, f"describe select * from read_json('{js}')")] == [("id", "BIGINT"), ("tags", "VARCHAR[]"), ("meta", "STRUCT(x BIGINT, y VARCHAR)")]
    assert q(con, f"select * from read_json('{js}')") == [(1, ["a", "b"], {"x": 1, "y": None}), (2, [], {"x": 2, "y": "z"})]
    assert one(con, f"select typeof(j) from read_json('{js}', format='newline_delimited', records=false) t(j)") == "STRUCT(id BIGINT, tags VARCHAR[], meta STRUCT(x BIGINT, y VARCHAR))"
    assert q(con, """select variant_typeof(v), v from (select '{"a": [1, "x", null]}'::json::variant v)""") == [("OBJECT(a)", {"a": [1, "x", None]})]
    assert q(con, "select variant_typeof(v) from (values (1::variant), ('s'::variant), ([1,2]::variant), (null::variant)) t(v)") == [('INT32',), ('VARCHAR',), ('ARRAY(2)',), ('VARIANT_NULL',)]
