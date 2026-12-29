"""공용 픽스처/헬퍼. 서버 없음: 장마다 새 in-memory 연결을 쓰고 파일은 pytest tmp_path 에 만든다.
09/14장의 PostgreSQL 만 docker (`docker compose up -d --wait`) 가 필요하고 없으면 skip 한다."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

ROOT = Path(__file__).resolve().parent.parent
PG_PORT = int(os.environ.get("LEARN_DUCKLAKE_PG_PORT", "15470"))


def _load_env() -> dict[str, str]:
    env: dict[str, str] = {}
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


def pg_dsn_or_none() -> str | None:
    """PostgreSQL 컨테이너가 떠 있으면 psycopg/duckdb 가 공용으로 쓰는 DSN, 아니면 None."""
    pw = os.environ.get("LEARN_DUCKLAKE_PG_PASSWORD") or _load_env().get("LEARN_DUCKLAKE_PG_PASSWORD")
    if not pw:
        return None
    dsn = f"host=127.0.0.1 port={PG_PORT} user=postgres password={pw} dbname=ducklake"
    try:
        import psycopg

        with psycopg.connect(dsn, connect_timeout=2):
            return dsn
    except Exception:
        return None


@pytest.fixture(scope="session")
def pg_dsn() -> str:
    dsn = pg_dsn_or_none()
    if dsn is None:
        pytest.skip("PostgreSQL 컨테이너가 없다 (`cp .env.example .env && docker compose up -d --wait`)")
    return dsn


@pytest.fixture
def con():
    """장마다 새 in-memory DuckDB. 설정 변경이 다른 테스트로 새지 않는다."""
    c = duckdb.connect()
    yield c
    c.close()


def rows(n: int, start: int = 0, **extra) -> pa.Table:
    """id(int64, start..start+n-1)/name(string) + extra 열을 가진 arrow 테이블."""
    ids = list(range(start, start + n))
    return pa.table({"id": ids, "name": [f"n{i}" for i in ids], **extra})


def q(con: duckdb.DuckDBPyConnection, sql: str, *params) -> list[tuple]:
    return con.execute(sql, params or None).fetchall()


def one(con: duckdb.DuckDBPyConnection, sql: str, *params):
    """첫 행 첫 열. fetchone() 이 아니라 fetchall() 로 결과를 끝까지 소비한다 (2.0: 미완 결과가 남으면 다음 sql() 이 ResourceInUse)."""
    return con.execute(sql, params or None).fetchall()[0][0]


def explain(con: duckdb.DuckDBPyConnection, sql: str) -> str:
    """물리 계획(EXPLAIN) 문자열."""
    return con.execute("EXPLAIN " + sql).fetchone()[1]


def profile(con: duckdb.DuckDBPyConnection, sql: str) -> dict:
    """EXPLAIN ANALYZE 를 JSON 으로 받아 dict 로 돌려준다. 결과는 끝까지 소비한다."""
    con.execute("PRAGMA enable_profiling='json'")
    con.execute("PRAGMA profiling_output=''")
    try:
        r = con.execute("EXPLAIN ANALYZE " + sql).fetchone()
        return json.loads(r[1])
    finally:
        con.execute("PRAGMA disable_profiling")


def walk(node: dict):
    """프로파일 트리를 전위 순회로 평탄화."""
    yield node
    for ch in node.get("children", []):
        yield from walk(ch)


def operators(prof: dict, type_substr: str | None = None) -> list[dict]:
    """2.0 프로파일 JSON: 최상위 'operator' 리스트 아래 트리. 노드 키는 type/name/timing/intermediate_rows/extra_info/children."""
    roots = prof["operator"] if "operator" in prof else [prof]
    ops = [n for r in roots for n in walk(r) if "type" in n]
    if type_substr:
        ops = [n for n in ops if type_substr in n["type"]]
    return ops


def elapsed(fn, repeat: int = 1) -> float:
    """fn 을 repeat 번 돌린 최소 시간(초)."""
    best = float("inf")
    for _ in range(repeat):
        t0 = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - t0)
    return best


def files_under(path: Path, suffix: str | None = None) -> list[Path]:
    out = [p for p in sorted(path.rglob("*")) if p.is_file()]
    if suffix:
        out = [p for p in out if p.suffix == suffix]
    return out


def ducklake_attach(con: duckdb.DuckDBPyConnection, tmp_path: Path, name: str = "lake",
                    catalog: str | None = None, **options) -> tuple[Path, Path]:
    """DuckLake 를 붙인다. catalog 가 None 이면 DuckDB 파일 카탈로그. (catalog 경로, 데이터 경로) 반환."""
    data = tmp_path / f"{name}_data"
    cat = tmp_path / f"{name}.ducklake" if catalog is None else Path(catalog)
    opts = {"DATA_PATH": f"'{data}/'", **options}
    opt_sql = ", ".join(f"{k} {v}" for k, v in opts.items())
    target = f"ducklake:{cat}" if catalog is None else f"ducklake:{catalog}"
    con.execute("INSTALL ducklake; LOAD ducklake;")
    con.execute(f"ATTACH '{target}' AS {name} ({opt_sql})")
    return cat, data


ICEBERG_REST = "http://127.0.0.1:18189"
ICEBERG_WAREHOUSE = Path(__file__).resolve().parent.parent / ".duckdb-ducklake" / "iceberg-wh"


def iceberg_rest_or_none() -> str | None:
    """scripts/up.sh 가 띄운 Iceberg REST 카탈로그(인증 없음). 없으면 None."""
    import urllib.request
    try:
        with urllib.request.urlopen(ICEBERG_REST + "/v1/config", timeout=2) as r:
            return ICEBERG_REST if r.status == 200 else None
    except Exception:
        return None


@pytest.fixture(scope="session")
def iceberg_rest() -> str:
    uri = iceberg_rest_or_none()
    if uri is None:
        pytest.skip("Iceberg REST 카탈로그(127.0.0.1:18189) 가 없다: scripts/up.sh")
    return uri


def iceberg_attach(con, uri: str, name: str = "ice"):
    """DuckDB 에 REST 카탈로그를 붙인다 (TYPE iceberg, 인증 없음)."""
    con.execute("INSTALL iceberg; LOAD iceberg")
    con.execute(f"ATTACH 'warehouse' AS {name} (TYPE iceberg, URI '{uri}', AUTHORIZATION_TYPE 'none')")
