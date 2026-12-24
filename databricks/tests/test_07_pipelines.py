"""notes/07-pipelines.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.
Spark 4 OSS 의 Declarative Pipelines(`spark-pipelines` CLI, `pyspark.pipelines`) 로 Lakeflow 파이프라인의 동작을 로컬에서 재현한다."""
import json
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import pyarrow.parquet as pq
import pytest

CLI = Path(sys.executable).parent / "spark-pipelines"

DEFINITIONS = textwrap.dedent("""
    from pyspark import pipelines as dp
    from pyspark.sql.functions import count

    dp.create_streaming_table("events", schema="id INT, v STRING")        # 스트리밍 테이블: 흐름(flow)이 append 한다

    @dp.append_flow(target="events", name="from_landing")
    def from_landing():
        return spark.readStream.format("json").schema("id INT, v STRING").load("LANDING")

    @dp.materialized_view
    def landing_now():                                                      # MV: 매 실행 소스에서 다시 계산
        return spark.read.format("json").schema("id INT, v STRING").load("LANDING").agg(count("*").alias("n"))

    @dp.temporary_view
    def big_events():
        return spark.read.table("events").where("id >= 3")

    @dp.materialized_view
    def totals():
        return spark.read.table("big_events").agg(count("*").alias("n"))
""")

SQL = "CREATE MATERIALIZED VIEW totals_sql AS SELECT count(*) AS n FROM events\n"


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    root = tmp_path_factory.mktemp("sdp")
    landing = root / "landing"
    landing.mkdir()
    (root / "transformations").mkdir()
    (root / "transformations" / "defs.py").write_text(DEFINITIONS.replace("LANDING", str(landing)))
    (root / "transformations" / "totals.sql").write_text(SQL)
    (root / "spark-pipeline.yml").write_text(textwrap.dedent(f"""
        name: learn
        storage: file://{root}/pipeline-storage
        libraries:
          - glob:
              include: transformations/**
    """))
    (root / "conf").mkdir()
    # 실행마다 새 Spark 세션이라 테이블 메타데이터를 Derby metastore_db(cwd) 에 남겨야 다음 run 이 이어진다.
    # static conf 는 spec 의 configuration 으로 못 주므로(CANNOT_MODIFY_STATIC_CONFIG) spark-defaults.conf 로 준다.
    (root / "conf" / "spark-defaults.conf").write_text(f"spark.sql.catalogImplementation hive\nspark.sql.warehouse.dir file://{root}/spark-warehouse\nspark.ui.enabled false\n")
    return root


def write_events(project, name, rows):
    (project / "landing" / name).write_text("\n".join(json.dumps(r) for r in rows) + "\n")


def run_pipeline(project, *args):
    env = {**os.environ, "PATH": f"{CLI.parent}:{os.environ['PATH']}", "PYSPARK_PYTHON": sys.executable, "SPARK_CONF_DIR": str(project / "conf")}
    r = subprocess.run([str(CLI), *args], cwd=project, env=env, capture_output=True, text=True, timeout=600)
    assert r.returncode == 0, (r.stdout + r.stderr)[-3000:]
    return r.stdout + r.stderr


def flow_events(log):
    return re.findall(r"Flow spark_catalog\.default\.(\w+) (is \w+|has \w+)\.", log)


def table(project, name):
    return pq.read_table(project / "spark-warehouse" / name).to_pylist()


def test_dry_run_builds_the_graph_without_materializing(project):
    write_events(project, "a.json", [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}])
    log = run_pipeline(project, "dry-run")
    assert "Run is COMPLETED" in log and flow_events(log) == []
    assert not [p for p in (project / "spark-warehouse").glob("*")]                            # 디렉터리만 생기고 테이블은 없다


def test_run_executes_flows_in_dependency_order_and_materializes_tables(project):
    log = run_pipeline(project, "run")
    completed = [name for name, state in flow_events(log) if state == "has COMPLETED"]
    assert set(completed) == {"from_landing", "landing_now", "totals", "totals_sql"}      # flow 이름: MV 는 테이블 이름, 스트리밍 테이블은 append_flow 의 name. temporary_view 는 flow 가 아니다
    assert completed.index("from_landing") < completed.index("totals") and completed.index("from_landing") < completed.index("totals_sql")
    assert sorted(table(project, "events"), key=lambda r: r["id"]) == [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]
    assert table(project, "totals") == [{"n": 0}] and table(project, "totals_sql") == [{"n": 2}] and table(project, "landing_now") == [{"n": 2}]
    assert not (project / "spark-warehouse" / "big_events").exists()                        # 임시 뷰는 저장되지 않는다
    assert any("checkpoint" in str(p) for p in (project / "pipeline-storage").rglob("*"))    # 스트리밍 테이블의 체크포인트


def test_streaming_table_is_incremental_and_materialized_view_is_recomputed(project):
    write_events(project, "b.json", [{"id": 3, "v": "c"}, {"id": 4, "v": "d"}])
    run_pipeline(project, "run")
    assert [r["id"] for r in sorted(table(project, "events"), key=lambda r: r["id"])] == [1, 2, 3, 4]   # 새 파일만 읽어 append
    assert table(project, "totals") == [{"n": 2}] and table(project, "landing_now") == [{"n": 4}]

    (project / "landing" / "a.json").unlink()                                                  # 소스에서 과거 파일이 사라지면
    run_pipeline(project, "run")
    assert [r["id"] for r in sorted(table(project, "events"), key=lambda r: r["id"])] == [1, 2, 3, 4]   # 스트리밍 테이블은 이미 받은 행을 지킨다
    assert table(project, "landing_now") == [{"n": 2}]                                         # MV 는 소스 그대로 다시 계산


def test_refresh_selects_flows_and_full_refresh_replays_the_source(project):
    log = run_pipeline(project, "run", "--refresh", "totals_sql")
    assert {name for name, _ in flow_events(log)} == {"totals_sql"}                            # 고른 데이터셋만 갱신
    log = run_pipeline(project, "run", "--full-refresh-all")
    assert "from_landing" in {name for name, _ in flow_events(log)}
    assert [r["id"] for r in sorted(table(project, "events"), key=lambda r: r["id"])] == [3, 4]   # 체크포인트를 버리고 남은 소스만 다시 읽는다
    assert table(project, "totals_sql") == [{"n": 2}]
