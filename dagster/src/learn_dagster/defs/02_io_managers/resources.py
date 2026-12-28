"""02장 리소스. dg dev 에선 .dagster/ 아래 파일을 쓴다. 테스트는 tmp_path 로 바꿔 끼운다."""
from pathlib import Path

import dagster as dg
from dagster_duckdb import DuckDBResource
from dagster_duckdb_pandas import DuckDBPandasIOManager

LOCAL = Path(__file__).resolve().parents[4] / ".dagster" / "ch02"


def resources_for(base: Path) -> dict:
    db = str(base / "learn.duckdb")
    return {
        "json_io": __import__("learn_dagster.defs.02_io_managers.io_managers", fromlist=["JsonFileIOManager"]).JsonFileIOManager(base_dir=str(base / "json")),
        "duckdb_io": DuckDBPandasIOManager(database=db),        # schema= 를 주면 key_prefix 보다 우선한다 (02장 노트)
        "duckdb": DuckDBResource(database=db),
    }


@dg.definitions
def resources():
    return dg.Definitions(resources=resources_for(LOCAL))
