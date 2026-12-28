"""02장. IO manager: 반환값을 어디에/어떻게 저장하고 하류가 어떻게 읽는지를 asset 코드 밖으로 뺀다.
- 기본: FilesystemIOManager(pickle). 테스트용: InMemoryIOManager.
- DuckDBPandasIOManager: DataFrame ↔ DuckDB 테이블 (key_prefix/metadata["schema"] 가 스키마).
- 커스텀: ConfigurableIOManager 의 handle_output/load_input.
- IO manager 를 안 쓰는 길: DuckDBResource 로 직접 SQL, 하류는 deps.
"""
import json
from pathlib import Path

import dagster as dg
import pandas as pd
from dagster_duckdb import DuckDBResource


class JsonFileIOManager(dg.ConfigurableIOManager):
    """asset key 경로(또는 정의 메타데이터 table_name) 아래 JSON 파일 하나. 호출 기록을 남겨 테스트가 본다."""
    base_dir: str

    def _path(self, context) -> Path:
        name = context.definition_metadata.get("table_name") or "/".join(context.asset_key.path)
        return Path(self.base_dir) / f"{name}.json"

    def handle_output(self, context: dg.OutputContext, obj):
        p = self._path(context)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(obj))
        # output_metadata 에는 asset 이 add_output_metadata 로 남긴 값이 MetadataValue 로 들어온다 (json 으로 쓰려면 .value)
        context.add_output_metadata({"json_path": str(p), "runtime_meta_seen": {k: v.value for k, v in context.output_metadata.items()}})

    def load_input(self, context: dg.InputContext):
        up = context.upstream_output
        p = self._path(up)
        context.add_input_metadata({"loaded_from": str(p), "downstream_in_meta": dict(context.definition_metadata),
                                    "upstream_def_meta": dict(up.definition_metadata)})
        return json.loads(p.read_text())


# ---- 기본 IO manager 경로 (반환값) ----
@dg.asset(group_name="ch02")
def ch02_numbers() -> list[int]:
    return [1, 2, 3]


@dg.asset(group_name="ch02")
def ch02_doubled(ch02_numbers: list[int]) -> list[int]:
    return [n * 2 for n in ch02_numbers]


# ---- 커스텀 IO manager 를 asset 별로 지정 (io_manager_key) ----
@dg.asset(group_name="ch02", io_manager_key="json_io", metadata={"table_name": "events_v2"})
def ch02_events(context: dg.AssetExecutionContext) -> list[dict]:
    context.add_output_metadata({"rows": 2})
    return [{"id": 1}, {"id": 2}]


@dg.asset(group_name="ch02", io_manager_key="json_io", ins={"ch02_events": dg.AssetIn(metadata={"want": "ids"})})
def ch02_event_ids(ch02_events: list[dict]) -> list[int]:
    return [e["id"] for e in ch02_events]


# ---- DuckDB IO manager: DataFrame 이 테이블이 된다 ----
@dg.asset(group_name="ch02", io_manager_key="duckdb_io", key_prefix=["ch02"])
def raw_sales() -> pd.DataFrame:
    return pd.DataFrame({"id": [1, 2, 3], "owner": ["a", "b", "a"], "amount": [10.0, None, 5.0]})


@dg.asset(group_name="ch02", io_manager_key="duckdb_io", key_prefix=["ch02"], ins={"raw_sales": dg.AssetIn(key_prefix=["ch02"])})
def clean_sales(raw_sales: pd.DataFrame) -> pd.DataFrame:
    return raw_sales.fillna({"amount": 0.0})


@dg.asset(group_name="ch02", io_manager_key="duckdb_io", metadata={"schema": "ch02_reports"},
          ins={"clean_sales": dg.AssetIn(key_prefix=["ch02"], metadata={"columns": ["owner", "amount"]})})
def sales_summary(clean_sales: pd.DataFrame) -> pd.DataFrame:
    """ins metadata columns 로 필요한 열만 읽고, metadata schema 로 저장 스키마를 바꾼다."""
    return clean_sales.groupby("owner", as_index=False)["amount"].sum()


# ---- IO manager 없이: 리소스로 직접 SQL, 하류는 deps ----
@dg.asset(group_name="ch02", key_prefix=["ch02"], deps=[clean_sales])
def sales_by_sql(duckdb: DuckDBResource) -> dg.MaterializeResult:
    """deps 가 없으면 clean_sales 보다 먼저 돌 수 있고, 그때 DuckDB 는 없는 테이블 이름을 파이썬 변수 clean_sales(AssetsDefinition) 로
    바꿔치기(replacement scan) 하려다 InvalidInputException 을 낸다."""
    with duckdb.get_connection() as conn:
        conn.execute("CREATE OR REPLACE TABLE ch02.sales_by_sql AS SELECT owner, count(*) AS n FROM ch02.clean_sales GROUP BY owner")
        n = conn.execute("SELECT count(*) FROM ch02.sales_by_sql").fetchone()[0]
    return dg.MaterializeResult(metadata={"dagster/row_count": n})


@dg.asset(group_name="ch02", deps=[sales_by_sql])
def ch02_sql_check(duckdb: DuckDBResource) -> int:
    with duckdb.get_connection() as conn:
        return conn.execute("SELECT sum(n) FROM ch02.sales_by_sql").fetchone()[0]
