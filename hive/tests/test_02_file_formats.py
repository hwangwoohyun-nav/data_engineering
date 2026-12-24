"""notes/02-file-formats.md 의 증거. 같은 행을 TEXTFILE/ORC/PARQUET/CSV SerDe/JSON 으로 저장하면 디스크에 무엇이 남는지."""
import json

import pyarrow.orc as orc
import pyarrow.parquet as pq
import pytest
from impala.error import Error as ImpalaError

from conftest import describe_formatted, run, table_files

ROWS = [(1, "a", 1.5), (2, None, 2.5), (3, "c,d", None)]


def test_textfile_default_delimiter_is_ctrl_a_and_null_is_backslash_n(conn):
    run(conn, "CREATE TABLE t_text (id INT, name STRING, v DOUBLE)")
    run(conn, "INSERT INTO t_text VALUES (1, 'a', 1.5), (2, NULL, 2.5), (3, 'c,d', NULL)")
    info = describe_formatted(conn, "t_text")
    assert info["InputFormat:"] == "org.apache.hadoop.mapred.TextInputFormat"
    assert info["storage_params"] == {"serialization.format": "1"}       # 구분자를 안 주면 \x01 (= chr(1))
    (f,) = table_files(conn, "t_text")
    assert f.read_bytes() == b"1\x01a\x011.5\n2\x01\\N\x012.5\n3\x01c,d\x01\\N\n"
    assert run(conn, "SELECT * FROM t_text ORDER BY id") == ROWS


def test_delimited_text_with_comma(conn):
    run(conn, "CREATE TABLE t_csv_like (id INT, name STRING, v DOUBLE) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS ''")
    run(conn, "INSERT INTO t_csv_like SELECT * FROM t_text")
    (f,) = table_files(conn, "t_csv_like")
    assert f.read_text() == "1,a,1.5\n2,,2.5\n3,c,d,\n"                 # 값 안의 콤마는 그대로 써진다 (quote 없음)
    assert run(conn, "SELECT * FROM t_csv_like WHERE id = 3") == [(3, "c", None)]   # 그래서 읽을 때 'c,d' 가 잘린다


def test_orc_file_is_readable_by_pyarrow(conn):
    run(conn, "CREATE TABLE t_orc (id INT, name STRING, v DOUBLE) STORED AS ORC")
    run(conn, "INSERT INTO t_orc SELECT * FROM t_text")
    info = describe_formatted(conn, "t_orc")
    assert info["InputFormat:"] == "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"
    assert info["SerDe Library:"] == "org.apache.hadoop.hive.ql.io.orc.OrcSerde"
    (f,) = table_files(conn, "t_orc")
    of = orc.ORCFile(f)
    assert of.schema.names == ["id", "name", "v"]
    assert of.compression == "ZLIB"                                      # orc.compress 기본
    assert sorted(of.read().to_pylist(), key=lambda r: r["id"]) == [dict(zip(["id", "name", "v"], r)) for r in ROWS]


def test_parquet_file_is_readable_by_pyarrow(conn):
    run(conn, "CREATE TABLE t_parquet (id INT, name STRING, v DOUBLE) STORED AS PARQUET")
    run(conn, "INSERT INTO t_parquet SELECT * FROM t_text")
    info = describe_formatted(conn, "t_parquet")
    assert info["InputFormat:"] == "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    (f,) = table_files(conn, "t_parquet")
    pf = pq.ParquetFile(f)
    assert pf.schema_arrow.names == ["id", "name", "v"]
    assert pf.metadata.row_group(0).column(0).compression == "UNCOMPRESSED"   # Hive 의 parquet.compression 기본값
    assert pf.metadata.created_by.startswith("parquet-mr")
    assert sorted(pf.read().to_pylist(), key=lambda r: r["id"]) == [dict(zip(["id", "name", "v"], r)) for r in ROWS]


def test_columnar_formats_are_smaller_for_repetitive_data(conn):
    run(conn, "CREATE TABLE big_text (id INT, k STRING)")
    run(conn, "INSERT INTO big_text SELECT pos, 'constant-string' FROM (SELECT posexplode(split(space(19999), ' ')) AS (pos, x)) s")   # sequence() 는 없다
    run(conn, "CREATE TABLE big_orc STORED AS ORC AS SELECT * FROM big_text")
    run(conn, "CREATE TABLE big_parquet STORED AS PARQUET AS SELECT * FROM big_text")
    size = {t: sum(f.stat().st_size for f in table_files(conn, t)) for t in ("big_text", "big_orc", "big_parquet")}
    assert size["big_orc"] < size["big_parquet"] < size["big_text"], size
    assert size["big_text"] > 300_000 and size["big_orc"] < 50_000


def test_open_csv_serde_turns_every_column_into_string(conn):
    """OpenCSVSerde 는 quote/escape 를 처리하지만 모든 열을 string 으로 다룬다. DESCRIBE 는 선언한 타입을 보여 주지만 결과 열은 STRING 이다."""
    run(conn, """CREATE TABLE t_csv (id INT, name STRING, v DOUBLE)
                 ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
                 WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"') STORED AS TEXTFILE""")
    info = describe_formatted(conn, "t_csv")
    assert info["columns"] == [("id", "int"), ("name", "string"), ("v", "double")]   # 메타스토어에는 선언대로
    run(conn, "INSERT INTO t_csv SELECT * FROM t_text")
    (f,) = table_files(conn, "t_csv")
    assert f.read_text() == '"1","a","1.5"\n"2",,"2.5"\n"3","c,d",\n'           # 모든 값을 quote 로 감싼다, NULL 은 빈 칸
    cur = conn._learn_cursor
    cur.execute("SELECT * FROM t_csv WHERE id = '3'")
    assert [d[1] for d in cur.description] == ["STRING", "STRING", "STRING"]      # 쿼리 결과는 전부 STRING
    assert cur.fetchall() == [("3", "c,d", "")]                                    # NULL 이 빈 문자열이 된다
    assert run(conn, "SELECT id + 1, typeof(id) FROM t_csv WHERE id = '3'") == [(4.0, "string")]   # string + int → double


def test_json_serde_writes_one_object_per_line(conn):
    run(conn, "CREATE TABLE t_json (id INT, name STRING, tags ARRAY<STRING>, attrs MAP<STRING, INT>) STORED AS JSONFILE")
    info = describe_formatted(conn, "t_json")
    assert info["SerDe Library:"] == "org.apache.hadoop.hive.serde2.JsonSerDe"
    run(conn, "INSERT INTO t_json SELECT 1, 'a', array('x', 'y'), map('k', 1)")
    (f,) = table_files(conn, "t_json")
    assert json.loads(f.read_text()) == {"id": 1, "name": "a", "tags": ["x", "y"], "attrs": {"k": 1}}
    assert run(conn, "SELECT tags[1], attrs['k'] FROM t_json") == [("y", 1)]


def test_json_serde_reads_hand_written_file_and_ignores_unknown_keys(conn, staging):
    (staging / "people.json").write_text('{"id": 7, "name": "z", "extra": true}\n{"id": 8}\n')
    from conftest import hs2_path
    run(conn, f"LOAD DATA LOCAL INPATH '{hs2_path('people.json')}' INTO TABLE t_json")
    assert run(conn, "SELECT id, name, tags FROM t_json WHERE id >= 7 ORDER BY id") == [(7, "z", None), (8, None, None)]


def test_text_output_compression_adds_codec_suffix(conn):
    run(conn, "SET hive.exec.compress.output=true")
    run(conn, "CREATE TABLE t_text_gz (id INT, name STRING)")
    run(conn, "INSERT INTO t_text_gz SELECT id, name FROM t_text")
    (f,) = table_files(conn, "t_text_gz")
    assert f.name.endswith(".deflate")                                    # 기본 codec 은 DefaultCodec(zlib)
    assert run(conn, "SELECT count(*) FROM t_text_gz") == [(3,)]          # 확장자로 codec 을 알아내 읽는다


def test_alter_fileformat_changes_metadata_only(conn):
    """ALTER TABLE ... SET FILEFORMAT 은 기존 파일을 바꾸지 않는다. 텍스트 파일을 ORC 로 읽으려다 실패하고, ORC 에서 되돌리는 것은 막혀 있다."""
    run(conn, "CREATE TABLE t_switch (id INT)")
    run(conn, "INSERT INTO t_switch VALUES (1)")
    run(conn, "ALTER TABLE t_switch SET FILEFORMAT ORC")
    assert describe_formatted(conn, "t_switch")["SerDe Library:"] == "org.apache.hadoop.hive.ql.io.orc.OrcSerde"
    with pytest.raises(ImpalaError):
        run(conn, "SELECT * FROM t_switch")
    with pytest.raises(ImpalaError, match=r"Changing file format \(from ORC\) is not supported"):
        run(conn, "ALTER TABLE t_switch SET FILEFORMAT TEXTFILE")
    run(conn, "INSERT INTO t_switch VALUES (2)")                         # 새 파일은 ORC 로 써진다 → 디렉터리에 두 포맷이 섞인다
    assert {f.suffix for f in table_files(conn, "t_switch")} == {""}
    assert len(table_files(conn, "t_switch")) == 2
