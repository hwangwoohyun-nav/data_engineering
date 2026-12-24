"""notes/04-stages-copy.md 의 증거. PUT 의 압축/업로드는 진짜 커넥터가 하므로 fakesnow 서버(server_cur)에 붙는다."""
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from snowflake.connector.errors import ProgrammingError
from snowflake.connector.pandas_tools import write_pandas


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    d = tmp_path_factory.mktemp("stage-files")
    (d / "a.csv").write_text("id,name\n1,x\n2,y\n")
    (d / "b.csv").write_text("id,name\n3,z\n")
    (d / "bad.csv").write_text("id,name\nnope,q\n4,w\n")
    (d / "c.json").write_text('{"id": 5, "name": "j", "tags": ["a", "b"]}\n{"id": 6, "name": "k", "tags": []}\n')
    pq.write_table(pa.table({"id": [7, 8], "name": ["p", "q"]}), d / "d.parquet")
    return d


@pytest.fixture(scope="module", autouse=True)
def stage(server_cur):
    server_cur.execute("create stage st")
    server_cur.execute("create table t (id int, name varchar)")


def listing(cur, stage):
    return {row[0].split("/", 1)[-1]: row[1] for row in cur.execute(f"list {stage}").fetchall()}   # name -> size


def test_put_gzips_by_default_and_list_shows_the_staged_name(server_cur, files):
    src, target, src_size, target_size, src_comp, target_comp, status, msg = \
        server_cur.execute(f"put file://{files / 'a.csv'} @st").fetchone()
    assert (src, target, src_comp, target_comp, status) == ("a.csv", "a.csv.gz", "NONE", "GZIP", "UPLOADED")
    assert src_size == 16 and target_size > src_size          # 커넥터가 로컬에서 gzip 한다 (작은 파일은 오히려 커진다)
    server_cur.execute(f"put file://{files / 'b.csv'} @st auto_compress=false")
    assert listing(server_cur, "@st") == {"a.csv.gz": target_size, "b.csv": 12}


def test_copy_into_reports_per_file_and_remembers_loaded_files(server_cur):
    rows = server_cur.execute("copy into t from @st file_format=(type=csv skip_header=1)").fetchall()
    assert [(r[0], r[1], r[2], r[3]) for r in rows] == [("st/a.csv.gz", "LOADED", 2, 2), ("st/b.csv", "LOADED", 1, 1)]   # file, status, rows_parsed, rows_loaded
    assert server_cur.execute("select * from t order by id").fetchall() == [(1, "x"), (2, "y"), (3, "z")]
    # 같은 스테이지를 다시 COPY 하면 로드 이력 때문에 아무것도 안 읽는다 → 멱등
    assert server_cur.execute("copy into t from @st file_format=(type=csv skip_header=1)").fetchall() == [("Copy executed with 0 files processed.",)]
    assert server_cur.execute("select count(*) from t").fetchone() == (3,)
    # FORCE=TRUE 는 이력을 무시하고 다시 읽어 중복을 만든다
    server_cur.execute("copy into t from @st file_format=(type=csv skip_header=1) force=true")
    assert server_cur.execute("select count(*) from t").fetchone() == (6,)
    history = server_cur.execute("select file_name, status, row_count from information_schema.load_history where table_name = 'T'").fetchall()
    assert len(history) == 4 and {h[1] for h in history} == {"LOADED"}


def test_named_file_format_is_a_schema_object(server_cur, files):
    server_cur.execute("create file format csv_hdr type=csv skip_header=1 field_optionally_enclosed_by='\"'")
    row = [r for r in server_cur.execute("show file formats").fetchall() if r[1] == "CSV_HDR"][0]
    assert row[4] == "CSV" and '"SKIP_HEADER": 1' in row[7]
    server_cur.execute("create table t2 like t")
    server_cur.execute(f"put file://{files / 'b.csv'} @st/fmt/")
    rows = server_cur.execute("copy into t2 from @st/fmt/ file_format=(format_name='csv_hdr')").fetchall()
    assert rows[0][1] == "LOADED" and server_cur.execute("select * from t2").fetchall() == [(3, "z")]


def test_table_stage_exists_without_create(server_cur, files):
    server_cur.execute("create table t3 like t")
    server_cur.execute(f"put file://{files / 'a.csv'} @%t3")               # @%table 은 만들 필요가 없다
    assert set(listing(server_cur, "@%t3")) == {"a.csv.gz"}
    assert "T3" not in {r[1] for r in server_cur.execute("show stages").fetchall()}   # SHOW STAGES 에는 안 나온다
    server_cur.execute("copy into t3 from @%t3 file_format=(type=csv skip_header=1)")
    assert server_cur.execute("select count(*) from t3").fetchone() == (2,)


def test_copy_is_atomic_per_statement_by_default(server_cur, files):
    server_cur.execute("create table t4 like t")
    server_cur.execute(f"put file://{files / 'bad.csv'} @%t4")
    with pytest.raises(ProgrammingError, match="nope"):                     # ON_ERROR 기본 ABORT_STATEMENT: 한 행이 나쁘면 문장 전체 실패
        server_cur.execute("copy into t4 from @%t4 file_format=(type=csv skip_header=1)")
    assert server_cur.execute("select count(*) from t4").fetchone() == (0,)   # 좋은 행(4,w)도 안 들어갔다


def test_json_lands_in_a_variant_column(server_cur, files):
    server_cur.execute("create table j (v variant)")
    server_cur.execute(f"put file://{files / 'c.json'} @st/json/")
    rows = server_cur.execute("copy into j from @st/json/ file_format=(type=json)").fetchall()
    assert rows[0][1:4] == ("LOADED", 2, 2)                                  # 줄(NDJSON) 하나가 행 하나
    assert server_cur.execute("select v:id::int, v:name::string, v:tags[0]::string from j order by 1").fetchall() == [(5, "j", "a"), (6, "k", None)]


def test_parquet_matches_columns_by_name_and_copy_can_transform(server_cur, files):
    server_cur.execute("create table p (id int, name varchar)")
    server_cur.execute(f"put file://{files / 'd.parquet'} @st/pq/")
    assert listing(server_cur, "@st")["pq/d.parquet"] == (files / "d.parquet").stat().st_size   # parquet 은 이미 압축 포맷이라 gzip 안 함
    server_cur.execute("copy into p from @st/pq/ file_format=(type=parquet) match_by_column_name=case_insensitive")
    assert server_cur.execute("select * from p order by id").fetchall() == [(7, "p"), (8, "q")]
    # 변환 로드: 스테이지 파일을 $1 (VARIANT) 로 읽어 SELECT 로 모양을 바꾼다
    server_cur.execute("copy into p from (select $1:id + 100, upper($1:name) from @st/pq/) file_format=(type=parquet) force=true")
    assert server_cur.execute("select * from p where id > 100 order by id").fetchall() == [(107, "P"), (108, "Q")]


def test_write_pandas_is_put_plus_copy(server_conn):
    # fakesnow 서버는 write_pandas 가 보내는 COPY 까지는 못 받지만, 그 전까지 커넥터가 보내는 문장으로 흐름을 본다
    server_conn.cursor().execute("create table wp (id int, name varchar)")
    sent = []
    real_cursor = server_conn.cursor

    class Recording:
        def __init__(self):
            self._c = real_cursor()
        def execute(self, sql, *a, **k):
            sent.append(sql)
            return self._c.execute(sql, *a, **k)
        def _upload(self, local_file_name, stage_location, options, **k):   # 4.x 커넥터는 PUT 문장 대신 전용 업로드 API 를 부른다
            sent.append(f"UPLOAD {local_file_name} {stage_location} {options}")
            return self._c._upload(local_file_name, stage_location, options, **k)
        def __getattr__(self, name):
            return getattr(self._c, name)
        def __enter__(self):
            return self
        def __exit__(self, *exc):
            self._c.close()

    server_conn.cursor = lambda *a, **k: Recording()
    try:
        with pytest.raises(ProgrammingError):
            write_pandas(server_conn, pd.DataFrame({"ID": [1], "NAME": ["p"]}), "WP")
    finally:
        del server_conn.cursor
    kinds = [s.split()[0].upper() for s in sent]
    assert kinds[:3] == ["CREATE", "UPLOAD", "COPY"]                            # 임시 스테이지 → (PUT 에 해당하는) 업로드 → COPY INTO
    assert sent[0].startswith("CREATE TEMP STAGE") and "FILE_FORMAT=(TYPE=PARQUET" in sent[0]
    assert sent[1].startswith("UPLOAD 'file://") and '@"SNOWPARK_TEMP_STAGE_' in sent[1] and "'source_compression': 'auto_detect'" in sent[1]
    assert sent[2].startswith("COPY INTO identifier(?)") and 'FROM (SELECT $1:"ID",$1:"NAME" FROM' in sent[2]   # 변환 로드 + 서버측 바인딩(?)
    assert "FILE_FORMAT=(TYPE=PARQUET" in sent[2] and "PURGE=TRUE" in sent[2]   # 로드 뒤 스테이지 파일을 지운다
