"""notes/13-python.md 의 증거. SQLAlchemy `starrocks` dialect(테이블 옵션·반영), pandas read_sql/to_sql 과 Stream Load, Arrow Flight SQL(ADBC) 로 열 지향 결과 받기."""
import time
import warnings

import pytest
import sqlalchemy as sa
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, inspect, text

from conftest import HOST, HTTP, PASSWORD, PORT, USER, rows, scalar, sql, stream_load

FLIGHT_URI = "grpc://127.0.0.1:19408"   # FE arrow_flight_port (conf/fe.conf, docker-compose.yml)
BIG = "SELECT generate_series AS id, cast(generate_series AS DOUBLE) / 7 AS d, concat('s', generate_series) AS s FROM TABLE(generate_series(1, 500000))"


@pytest.fixture(scope="module")
def engine(db):
    eng = create_engine(f"starrocks://{USER}:{PASSWORD}@{HOST}:{PORT}/{db}")
    yield eng
    eng.dispose()


@pytest.fixture(scope="module")
def flight(db):
    adbc_driver_manager = pytest.importorskip("adbc_driver_manager")
    flight_sql = pytest.importorskip("adbc_driver_flightsql.dbapi")
    try:
        conn = flight_sql.connect(uri=FLIGHT_URI, db_kwargs={adbc_driver_manager.DatabaseOptions.USERNAME.value: USER,
                                                             adbc_driver_manager.DatabaseOptions.PASSWORD.value: PASSWORD})
        cur = conn.cursor()
        cur.execute(f"USE {db}")
    except Exception as e:
        pytest.skip(f"Arrow Flight SQL {FLIGHT_URI} 에 못 붙음 ({e}). conf/fe.conf 의 arrow_flight_port 와 포트 매핑 확인")
    yield cur
    cur.close()
    conn.close()


def test_sqlalchemy_dialect_creates_and_reflects_starrocks_table_options(conn, db, engine):
    import starrocks
    assert engine.dialect.name == "starrocks" and engine.dialect.driver == "pymysql"          # MySQL 프로토콜 위의 dialect
    assert starrocks.__version__ == "1.3.5"
    md = MetaData()
    t = Table("sa_users", md, Column("id", Integer, primary_key=True), Column("name", String(20)), Column("score", sa.Float),
              starrocks_primary_key="id", starrocks_distributed_by="HASH(id)", starrocks_properties=(("replication_num", "1"),))
    md.create_all(engine)
    ddl = sql(conn, "SHOW CREATE TABLE sa_users")[0][1]
    assert "PRIMARY KEY(`id`)" in ddl and "DISTRIBUTED BY HASH(`id`)" in ddl and '"replication_num" = "1"' in ddl
    with engine.begin() as c:
        c.execute(t.insert(), [{"id": 1, "name": "ann", "score": 1.5}, {"id": 2, "name": "bob", "score": 2.5}])
        assert c.execute(sa.select(t).order_by(t.c.id)).all() == [(1, "ann", 1.5), (2, "bob", 2.5)]
    insp = inspect(engine)
    assert "sa_users" in insp.get_table_names()
    assert [(c["name"], str(c["type"]), c["nullable"]) for c in insp.get_columns("sa_users")] == [("id", "INTEGER", False), ("name", "VARCHAR(20)", True), ("score", "FLOAT", True)]
    assert insp.get_pk_constraint("sa_users")["constrained_columns"] == ["id"]
    opts = insp.get_table_options("sa_users")                                                   # StarRocks 고유 옵션까지 반영된다
    assert opts["starrocks_primary_key"] == "id" and opts["starrocks_distributed_by"] == "HASH(`id`)" and opts["starrocks_engine"] == "OLAP"
    assert opts["starrocks_properties"]["replication_num"] == "1"


def test_pandas_read_sql_and_bulk_load_paths(conn, db, engine):
    pd = pytest.importorskip("pandas")
    df = pd.read_sql("SELECT * FROM sa_users ORDER BY id", engine)
    assert len(df) == 2 and str(df.dtypes["id"]) == "int64" and str(df.dtypes["score"]) == "float64"   # MySQL 프로토콜은 텍스트라 pandas 가 다시 타입을 정한다
    n = 20000
    big = pd.DataFrame({"id": range(100, 100 + n), "name": [f"n{i}" for i in range(n)], "score": [i / 10 for i in range(n)]})
    t0 = time.monotonic()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        big.to_sql("sa_users", engine, if_exists="append", index=False, method="multi", chunksize=5000)    # 다중 행 INSERT 문 4 개
    t_sql = time.monotonic() - t0
    assert scalar(conn, "SELECT count(*) FROM sa_users") == 2 + n
    big["id"] += n
    t0 = time.monotonic()
    r = stream_load(db, "sa_users", big.to_csv(index=False, header=False).encode(), column_separator=",")
    t_sl = time.monotonic() - t0
    assert r["Status"] == "Success" and r["NumberLoadedRows"] == n
    assert scalar(conn, "SELECT count(*) FROM sa_users") == 2 + 2 * n
    assert t_sl < t_sql                                                                        # 대량 적재는 CSV 한 덩어리를 Stream Load 로


def test_arrow_flight_sql_returns_typed_arrow_tables(conn, db, flight):
    import pyarrow as pa
    flight.execute("SELECT * FROM sa_users ORDER BY id LIMIT 2")
    tbl = flight.fetchallarrow()
    assert isinstance(tbl, pa.Table) and tbl.num_rows == 2
    assert [(f.name, str(f.type), f.nullable) for f in tbl.schema] == [("id", "int32", False), ("name", "string", True), ("score", "float", True)]   # 서버 타입 그대로 (int32/float32)
    flight.execute("CREATE TABLE fl (id INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)")   # DDL/DML 도 된다
    flight.execute("INSERT INTO fl VALUES (1), (2)")
    flight.execute("SELECT sum(id) AS s FROM fl")
    assert flight.fetchallarrow().to_pylist() == [{"s": 3}]
    flight.execute("SELECT @@arrow_flight_proxy_enabled AS p")
    assert flight.fetchallarrow().to_pylist() == [{"p": True}]                                 # 기본은 FE 가 BE 결과를 중계 (BE 포트가 안 열려 있어도 됨)


def test_arrow_flight_is_faster_than_mysql_protocol_for_wide_results(conn, db, engine, flight):
    pd = pytest.importorskip("pandas")
    t0 = time.monotonic()
    flight.execute(BIG)
    arrow = flight.fetchallarrow()
    t_flight = time.monotonic() - t0
    t0 = time.monotonic()
    mysql = sql(conn, BIG)
    t_mysql = time.monotonic() - t0
    t0 = time.monotonic()
    df = pd.read_sql(BIG, engine)
    t_pandas = time.monotonic() - t0
    assert arrow.num_rows == len(mysql) == len(df) == 500000
    assert str(arrow.schema.field("d").type) == "double" and arrow.column("s")[0].as_py() == "s1"
    assert t_flight < t_mysql and t_flight < t_pandas                                          # 열 지향 전송: 행 단위 텍스트 디코딩이 없다
    assert str(arrow.to_pandas().dtypes["id"]) == "int32" and str(df.dtypes["id"]) == "int64"   # Arrow → pandas 는 서버 타입(int32) 유지, MySQL 경로는 텍스트에서 int64 로 추정
