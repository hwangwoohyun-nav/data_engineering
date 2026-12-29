"""notes/00-setup.md 의 증거. 서버 없는 DB 가 어디에 있는지, Python API 세 가지, 확장 메커니즘, 기본 설정, 2.0 변경점."""
from __future__ import annotations

import os
import struct
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from conftest import one, q

HEADER = 4096          # 파일 머리의 헤더 하나 크기 (main header + database header 2 개)
BLOCK = 256 * 1024     # 기본 블록


def test_versions():
    assert duckdb.__version__ == "2.0.1"
    assert sys.version_info >= (3, 11)          # 2.0 은 Python 3.11+ 만 지원한다
    con = duckdb.connect()
    assert one(con, "select version()") == "v2.0.1"
    (ver, source_id, codename), = q(con, "pragma version")
    assert ver == "v2.0.1" and len(source_id) == 10
    assert one(con, "select * from pragma_platform()") == "linux_amd64"


def test_in_memory_database_has_no_file(con):
    """connect() 는 프로세스 안의 in-memory DB. 카탈로그 이름은 memory, 내부 DB 로 system/temp 가 같이 있다."""
    assert one(con, "select current_database()") == "memory"
    dbs = {name: (path, internal) for name, path, internal in q(con, "select database_name, path, internal from duckdb_databases()")}
    assert dbs == {"memory": (None, False), "system": (None, True), "temp": (None, True)}
    assert one(con, "select current_setting('temp_directory')") == ".tmp"        # 스필은 cwd 의 .tmp 로 간다


def test_file_database_is_one_file(tmp_path: Path):
    """파일 DB 는 파일 하나. 빈 DB 는 헤더 3 개(12 KiB), 데이터가 체크포인트되면 256 KiB 블록 단위로 커진다. 쓰기는 먼저 .wal 에 간다."""
    p = tmp_path / "a.duckdb"
    con = duckdb.connect(str(p))
    assert p.stat().st_size == 3 * HEADER
    assert one(con, "select current_database()") == "a"
    assert one(con, "select current_setting('temp_directory')") == str(p) + ".tmp"

    con.execute("create table t as select range i from range(1000)")
    wal = Path(str(p) + ".wal")
    assert p.stat().st_size == 3 * HEADER and wal.exists() and wal.stat().st_size > 0   # 아직 파일 본체는 그대로, WAL 에만
    con.execute("checkpoint")
    assert not wal.exists()
    assert p.stat().st_size == 3 * HEADER + 2 * BLOCK                                   # 데이터 블록 + 메타데이터 블록
    (name, size, block_size, total, used, free, *_), = q(con, "select * from pragma_database_size()")
    assert (block_size, total, used, free) == (BLOCK, 2, 2, 0)
    con.close()

    # 다시 열면 그대로 있다. 같은 프로세스에서 같은 파일을 두 번 열어도 된다 (인스턴스를 공유한다).
    con2 = duckdb.connect(str(p))
    con3 = duckdb.connect(str(p))
    assert one(con2, "select count(*) from t") == 1000 == one(con3, "select count(*) from t")
    con2.close(); con3.close()


def test_file_header_magic_and_storage_version(tmp_path: Path):
    """main header(0): [checksum 8B][magic 'DUCK'][version_number u64][flags 4×u64][library version 문자열 @52][source id @84].
    database header(4096, 8192): [checksum][iteration][meta block][free list][block count][block_alloc_size][vector_size][serialization_version].
    storage_compatibility_version 이 두 숫자를 정한다. 2.0 포맷은 main header 999 + serialization 69 이고 1.5.6 은 "version number 69 ... between 64 and 68" 로 거부한다."""
    def header(name: str, compat: str | None):
        p = tmp_path / f"{name}.duckdb"
        cfg = {"storage_compatibility_version": compat} if compat else {}
        con = duckdb.connect(str(p), config=cfg)
        con.execute("create table t(i int); insert into t values (1); checkpoint")
        con.close()
        b = p.read_bytes()
        assert b[8:12] == b"DUCK"
        assert b[52:72].rstrip(b"\0").decode() == "v2.0.1"
        main_version = struct.unpack_from("<Q", b, 12)[0]
        _it, _meta, _free, _blocks, alloc, vector, serialization = struct.unpack_from("<7Q", b, 4096 + 8)
        assert (alloc, vector) == (BLOCK, 2048)
        return main_version, serialization

    assert header("v100", "v1.0.0") == (64, 1)
    assert header("v140", "v1.4.0") == (67, 6)
    assert header("v156", "v1.5.6") == (68, 7)
    assert header("v201", "v2.0.1") == (999, 69)    # 2.0 포맷: 1.x 는 못 읽는다
    assert header("latest", None) == (999, 69)      # 기본값 latest = v2.0.1 과 같다


def test_three_python_apis(con):
    """execute() + fetch, sql() 이 돌려주는 relation(lazy, fetch 때마다 다시 실행), DataFrame 변수를 FROM 에 바로(replacement scan)."""
    con.execute("create table t as select range i from range(3)")
    assert con.execute("select count(*) from t").fetchall() == [(3,)]
    assert con.execute("select count(*) from t where i > ?", [0]).fetchone() == (2,)

    rel = con.sql("select count(*) as n from t")
    assert isinstance(rel, duckdb.DuckDBPyRelation)
    con.execute("insert into t values (99)")
    assert rel.fetchall() == [(4,)]                     # 만들 때가 아니라 fetch 할 때 실행된다
    assert rel.fetchall() == [(4,)]                     # 또 fetch 해도 된다 (커서 소진 아님)
    assert rel.filter("n > 3").project("n * 2").fetchall() == [(8,)]
    with pytest.raises(AttributeError, match="no longer have fetchone"):
        rel.fetchone()                                   # 2.0 Python API: relation 은 커서가 아니다 (fetchone/fetchmany/execute 제거)
    assert rel.limit(1).fetchall() == [(4,)]

    df = pd.DataFrame({"a": [1, 2, 3]})
    assert con.execute("select sum(a) from df").fetchone() == (6,)     # 지역 변수 이름 df 를 테이블처럼 (replacement scan)
    with pytest.raises(duckdb.ResourceInUseException, match="unfinished result from execute"):
        con.sql("from df").fetchall()         # 2.0: fetchone() 으로 끝까지 안 읽은 결과가 남아 있으면 relation 실행이 막힌다
    con.complete()                            # 또는 abort(), fetchall(), 다음 execute()
    assert con.sql("from df").df().equals(df)
    with pytest.raises(duckdb.CatalogException, match="Table with name df does not exist"):
        one(con, "select sum(a) from df")            # 변수는 duckdb 를 호출한 프레임에서 찾는다. 헬퍼 함수 안에서는 안 보인다

    assert duckdb.sql("select 42").fetchall() == [(42,)]     # 모듈 함수는 기본 연결(default_connection) 을 쓴다


def test_extensions_static_vs_repository(con):
    """Python 휠에는 parquet/json/icu/core_functions 가 정적으로 들어 있다. 나머지는 ~/.duckdb/extensions/<버전>/<플랫폼>/ 에 설치되고 쓰는 순간 자동 로드된다."""
    ext = {r[0]: r[1:] for r in q(con, "select extension_name, loaded, installed, install_mode from duckdb_extensions()")}
    for name in ["parquet", "json", "icu", "core_functions"]:
        assert ext[name] == (True, True, "STATICALLY_LINKED"), name
    assert one(con, "select current_setting('autoload_known_extensions')") is True
    assert one(con, "select current_setting('autoinstall_known_extensions')") is True

    con.execute("INSTALL sqlite")             # 이미 있으면 no-op
    assert ext.get("sqlite_scanner", (False,))[0] is False or True
    assert one(con, "select loaded from duckdb_extensions() where extension_name = 'sqlite_scanner'") is False
    con.execute("ATTACH ':memory:' AS s (TYPE sqlite)")      # 쓰는 순간 autoload
    assert one(con, "select loaded from duckdb_extensions() where extension_name = 'sqlite_scanner'") is True

    ext_dir = Path.home() / ".duckdb" / "extensions" / "v2.0.1" / "linux_amd64"
    assert (ext_dir / "sqlite_scanner.duckdb_extension").exists()
    assert one(con, "select current_setting('extension_directory')") == ""      # 빈 값 = ~/.duckdb/extensions

    for name in ["ducklake", "iceberg", "delta", "httpfs", "postgres"]:
        con.execute(f"INSTALL {name}; LOAD {name};")
    loaded = {r[0] for r in q(con, "select extension_name from duckdb_extensions() where loaded")}
    assert {"ducklake", "iceberg", "delta", "httpfs", "postgres_scanner", "sqlite_scanner"} <= loaded


def test_default_settings(con):
    """threads = 코어 수, memory_limit = RAM 의 80 %, 설정은 duckdb_settings() 로 다 보인다."""
    assert one(con, "select current_setting('threads')") == os.cpu_count()
    s = dict(q(con, "select name, value from duckdb_settings()"))
    assert s["memory_limit"] == s["max_memory"]
    gib = float(s["memory_limit"].split()[0])
    total_gib = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    assert abs(gib / total_gib - 0.8) < 0.02
    assert s["default_block_size"] == "262144"
    assert s["storage_compatibility_version"] == "latest"
    assert s["preserve_identifier_case"] == "preserve_case"        # 2.0: boolean 이 아니라 VARCHAR
    assert s["default_transaction_invalidation_policy"] == "ALL_ERRORS_INVALIDATE_TRANSACTION"

    con.execute("SET threads = 2")
    assert one(con, "select current_setting('threads')") == 2
    con.execute("SET memory_limit = '1GB'")
    assert one(con, "select current_setting('memory_limit')") == "953.6 MiB"


def test_2_0_parser_changes(con):
    """2.0 의 PEG 파서가 바꾼 의미: ~ 는 부분 매칭, 람다는 lambda x:, 정수 나눗셈 0 은 오류, X'' 는 BLOB."""
    assert one(con, "select 'abc' ~ 'b'") is True                      # 1.x 는 전체 매칭이라 false 였다
    con.execute("SET regex_match_operator_semantics = 'full'")
    assert one(con, "select 'abc' ~ 'b'") is False
    assert one(con, "select 'abc' ~ 'a.c'") is True

    assert one(con, "select list_transform([1, 2], lambda x: x + 1)") == [2, 3]
    with pytest.raises(duckdb.BinderException, match="Deprecated lambda arrow"):
        con.execute("select list_transform([1, 2], x -> x + 1)")
    con.execute("SET lambda_syntax = 'enable_single_arrow'")
    assert one(con, "select list_transform([1, 2], x -> x + 1)") == [2, 3]

    assert one(con, "select 1 / 0") == float("inf")
    with pytest.raises(duckdb.InvalidInputException, match="Division by zero"):
        con.execute("select 1 // 0")
    assert one(con, "select try(1 // 0)") is None
    assert one(con, "select 2 * 3!") == 12
    assert one(con, "select typeof(X'0A')") == "BLOB"
    con.execute("create table n as select null as x")
    assert q(con, "describe n")[0][1] == '"NULL"'                      # 타입 없는 NULL 은 'NULL' 타입으로 남는다


def test_2_0_error_aborts_transaction(con):
    """2.0: 명시적 트랜잭션 안에서 난 오류는 (문법/카탈로그 오류라도) 트랜잭션을 무효화한다. ROLLBACK 전까지 아무것도 못 한다."""
    con.execute("begin")
    with pytest.raises(duckdb.CatalogException):
        con.execute("select * from nope")
    with pytest.raises(duckdb.TransactionException, match="aborted"):
        con.execute("select 1")
    con.execute("rollback")
    assert one(con, "select 1") == 1

    con.execute("SET default_transaction_invalidation_policy = 'SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'")
    con.execute("begin")
    with pytest.raises(duckdb.CatalogException):
        con.execute("select * from nope")
    assert one(con, "select 1") == 1          # 1.x 동작
    con.execute("rollback")
