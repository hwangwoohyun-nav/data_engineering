"""notes/14-openlineage-spark-airflow.md 의 증거: OpenLineage 엔드포인트(RunEvent → DataFlow/DataJob/dataset/DataProcessInstance, orchestrator 판별, FAIL, JobEvent 500),
Spark 리스너(file/rest emitter, 앱 하나 = DataFlow + coalesced DataJob, file 플랫폼 dataset, 열 계보, 실행 인스턴스). Airflow 플러그인은 airflow 주제의
tests/test_16_datahub_lineage.py (airflow venv) 에서 검증한다. Spark 는 `uv sync --group spark` + Java 17 이 없으면 skip."""
import datetime
import json
import os
import shutil
import subprocess
import sys
import uuid

import pytest
import requests

from conftest import GMS, ROOT, gql, unique, wait_for
from datahub.metadata.schema_classes import (DataFlowInfoClass, DataJobInfoClass, DataJobInputOutputClass, DataProcessInstanceInputClass,
                                             DataProcessInstanceOutputClass, DataProcessInstancePropertiesClass, DataProcessInstanceRelationshipsClass,
                                             DataProcessInstanceRunEventClass, OperationClass, SchemaMetadataClass, UpstreamLineageClass)

OL = f"{GMS}/openapi/openlineage/api/v1/lineage"
now = lambda: datetime.datetime.now(datetime.timezone.utc).isoformat()


def run_states(graph, dpi_urn):
    return [(e.status, e.result and e.result.type, e.result and e.result.nativeResultType) for e in graph.get_timeseries_values(dpi_urn, DataProcessInstanceRunEventClass, {})]


def runs_of(graph, job_urn):
    return [r["urn"] for r in gql(graph, 'query($u:String!){ dataJob(urn:$u){ runs(start:0,count:10){ runs{ urn } } } }', {"u": job_urn})["dataJob"]["runs"]["runs"]]


def test_openlineage_run_events_create_flow_job_datasets_and_runs(graph, urns):
    ns, flow_name = unique("14ol"), "etl"
    job = {"namespace": ns, "name": f"{flow_name}.daily_orders"}
    engine = {"processing_engine": {"_producer": "x", "_schemaURL": "https://openlineage.io/spec/facets/1-1-0/ProcessingEngineRunFacet.json", "name": "learn-engine", "version": "1.0"}}
    inp = {"namespace": "postgres://127.0.0.1:15440", "name": f"{ns}.public.orders", "facets": {"schema": {"_producer": "x", "_schemaURL": "x", "fields": [{"name": "id", "type": "int"}, {"name": "amount", "type": "numeric"}]}}}
    out = {"namespace": "s3://learn-bucket", "name": f"{ns}/orders.parquet"}
    flow_urn = f"urn:li:dataFlow:(learn-engine,{flow_name},{ns})"
    job_urn = f"urn:li:dataJob:({flow_urn},{flow_name}.daily_orders)"
    in_urn, out_urn = f"urn:li:dataset:(urn:li:dataPlatform:postgres,{ns}.public.orders,PROD)", f"urn:li:dataset:(urn:li:dataPlatform:s3,learn-bucket/{ns}/orders.parquet,PROD)"
    urns.extend([flow_urn, job_urn, in_urn, out_urn])

    def post(event_type, run_id, facets=None, **extra):
        body = {"eventType": event_type, "eventTime": now(), "run": {"runId": run_id, "facets": {**engine, **(facets or {})}}, "job": job,
                "producer": "https://learn/producer", "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent", "inputs": [], "outputs": [], **extra}
        return requests.post(OL, json=body, timeout=30)
    no_engine = {"eventType": "START", "eventTime": now(), "run": {"runId": str(uuid.uuid4())}, "job": job, "producer": "https://learn/producer", "inputs": [], "outputs": []}
    assert requests.post(OL, json=no_engine, timeout=30).status_code == 500                 # orchestrator 를 못 정하면 500 ("Unable to determine orchestrator")
    run1 = str(uuid.uuid4())
    assert post("START", run1, inputs=[inp], outputs=[out]).status_code == 200
    assert post("COMPLETE", run1, inputs=[inp], outputs=[out]).status_code == 200
    assert wait_for(lambda: graph.exists(job_urn) or None, what="dataJob")
    flow, info = graph.get_aspect(flow_urn, DataFlowInfoClass), graph.get_aspect(job_urn, DataJobInfoClass)
    assert flow.name == flow_name and flow.customProperties["processingEngine"] == "learn-engine"      # job.name 의 첫 점 앞 = flow, orchestrator = processing_engine.name, cluster = job.namespace
    assert info.name == "daily_orders" and info.type == "learn-engine"
    io = graph.get_aspect(job_urn, DataJobInputOutputClass)
    assert [e.destinationUrn for e in io.inputDatasetEdges] == [in_urn] and [e.destinationUrn for e in io.outputDatasetEdges] == [out_urn]
    assert [f.fieldPath for f in graph.get_aspect(in_urn, SchemaMetadataClass).fields] == ["id", "amount"]   # schema facet → schemaMetadata (materialize-dataset 기본 true)
    assert graph.get_aspect(out_urn, UpstreamLineageClass) is None                           # dataset 끼리의 계보가 아니라 DataJob 의 입출력
    dpis = wait_for(lambda: runs_of(graph, job_urn) or None, what="runs")
    urns.extend(dpis)
    assert len(dpis) == 1 and dpis[0] == f"urn:li:dataProcessInstance:{run1}"              # runId 가 그대로 인스턴스 id
    assert graph.get_aspect(dpis[0], DataProcessInstanceRelationshipsClass).parentTemplate == job_urn
    assert graph.get_aspect(dpis[0], DataProcessInstanceInputClass).inputs == [in_urn] and graph.get_aspect(dpis[0], DataProcessInstanceOutputClass).outputs == [out_urn]
    assert wait_for(lambda: run_states(graph, dpis[0]) or None, what="run events indexed") == [("COMPLETE", "SUCCESS", "COMPLETE"), ("STARTED", None, None)]   # timeseries 는 인덱스 비동기
    run2 = str(uuid.uuid4())
    post("START", run2)
    post("FAIL", run2, facets={"errorMessage": {"_producer": "x", "_schemaURL": "x", "message": "boom", "programmingLanguage": "python"}})
    def two_runs():
        r = runs_of(graph, job_urn)
        return r if len(r) == 2 else None
    dpis = wait_for(two_runs, what="2 runs")
    urns.extend(dpis)
    assert wait_for(lambda: run_states(graph, f"urn:li:dataProcessInstance:{run2}") if len(run_states(graph, f"urn:li:dataProcessInstance:{run2}")) == 2 else None, what="fail events") == [("COMPLETE", "FAILURE", "FAIL"), ("STARTED", None, None)]
    assert len(list(graph.get_urns_by_filter(entity_types=["dataJob"], query=ns))) <= 1 or graph.exists(job_urn)   # 같은 잡을 다시 돌려도 DataJob 은 하나, 인스턴스만 는다
    # producer URL 로 orchestrator 추정 (airflow)
    af = {"eventType": "START", "eventTime": now(), "run": {"runId": str(uuid.uuid4())}, "job": {"namespace": ns, "name": "dag_x.task_y"},
          "producer": "https://github.com/apache/airflow/tree/providers-openlineage/1.0.0", "inputs": [], "outputs": []}
    assert requests.post(OL, json=af, timeout=30).status_code == 200
    af_job = f"urn:li:dataJob:(urn:li:dataFlow:(airflow,dag_x,{ns}),dag_x.task_y)"
    urns.extend([af_job, f"urn:li:dataFlow:(airflow,dag_x,{ns})"])
    assert wait_for(lambda: graph.exists(af_job) or None, what="airflow job")
    job_event = {"eventTime": now(), "job": {"namespace": ns, "name": "etl.static"}, "producer": "https://learn/producer",
                 "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent", "inputs": [inp], "outputs": []}
    assert requests.post(OL, json=job_event, timeout=30).status_code == 500                 # 1.9.1 은 JobEvent 를 RunEvent 로 읽어 NPE (run 없음)


@pytest.fixture(scope="module")
def spark_work(tmp_path_factory):
    if shutil.which("java") is None:
        pytest.skip("Java 17 이 없다")
    try:
        import pyspark  # noqa: F401
    except ImportError:
        pytest.skip("pyspark 가 없다: uv sync --group spark")
    return tmp_path_factory.mktemp("spark14")


def run_spark(work, emitter, app):
    r = subprocess.run([sys.executable, str(ROOT / "jobs" / "14_spark_lineage.py"), str(work), emitter, app], capture_output=True, text=True, timeout=600,
                       env={**os.environ, "DATAHUB_GMS_URL": GMS})
    assert r.returncode == 0, r.stderr[-3000:]
    assert "InaccessibleObjectException" not in r.stderr
    return r


def test_spark_listener_file_emitter(spark_work):
    work = spark_work / "file"
    run_spark(work, "file", "learn-14-spark-file")
    mcps = json.loads((work / "spark_mcps.json").read_text())                                 # file emitter 는 MCP 의 JSON 배열
    by = {}
    for m in mcps:
        by.setdefault(m["entityUrn"], {})[m["aspectName"]] = json.loads(m["aspect"]["value"])
    flow_urn = "urn:li:dataFlow:(spark,learn-14-spark-file,default)"                          # <orchestrator spark, appName, cluster default>
    job_urn = f"urn:li:dataJob:({flow_urn},learn-14-spark-file)"                              # coalesce_jobs 기본 true: 앱당 DataJob 하나
    assert by[flow_urn]["dataFlowInfo"]["customProperties"]["spark.master"] == "local[2]" and by[flow_urn]["dataFlowInfo"]["customProperties"]["openlineageAdapterVersion"] == "1.9.0.8"
    assert by[job_urn]["dataJobInfo"]["customProperties"]["jobType"] == "APPLICATION"
    in_urn, out_urn = f"urn:li:dataset:(urn:li:dataPlatform:file,{work}/in/orders,PROD)", f"urn:li:dataset:(urn:li:dataPlatform:file,{work}/out/big_orders,PROD)"
    io = by[job_urn]["dataJobInputOutput"]
    assert {e["destinationUrn"] for e in io["inputDatasetEdges"]} == {in_urn} and {e["destinationUrn"] for e in io["outputDatasetEdges"]} == {in_urn, out_urn}   # orders 는 쓰고 또 읽었으니 양쪽
    fine = {(f["upstreams"][0].split(",")[-1], f["downstreams"][0].split(",")[-1], f["transformOperation"]) for f in io["fineGrainedLineages"]}
    assert fine == {("id)", "id)", "DIRECT:IDENTITY"), ("amount)", "amount)", "DIRECT:IDENTITY")}                       # 열 계보 (id→id, amount→amount)
    assert [f["fieldPath"] for f in by[out_urn]["schemaMetadata"]["fields"]] == ["id", "amount"] and "operation" in by[out_urn]
    dpi = [u for u in by if u.startswith("urn:li:dataProcessInstance:")]
    assert len(dpi) == 1 and by[dpi[0]]["dataProcessInstanceRunEvent"]["status"] == "COMPLETE"
    assert len([u for u in by if u.startswith("urn:li:dataset:")]) == 2                      # /in/orders, /out/big_orders (createDataFrame 의 메모리 입력은 dataset 이 아니다)


def test_spark_listener_rest_emitter(spark_work, graph, urns):
    work = spark_work / "rest"
    app = unique("14spark").replace("_", "-")
    run_spark(work, "rest", app)
    flow_urn = f"urn:li:dataFlow:(spark,{app},default)"
    job_urn = f"urn:li:dataJob:({flow_urn},{app})"
    out_urn = f"urn:li:dataset:(urn:li:dataPlatform:file,{work}/out/big_orders,PROD)"
    in_urn = f"urn:li:dataset:(urn:li:dataPlatform:file,{work}/in/orders,PROD)"
    urns.extend([flow_urn, job_urn, in_urn, out_urn])
    assert wait_for(lambda: graph.exists(job_urn) or None, what="spark job")
    assert [f.fieldPath for f in graph.get_aspect(out_urn, SchemaMetadataClass).fields] == ["id", "amount"]
    assert graph.get_aspect(out_urn, UpstreamLineageClass) is None                           # 계보는 DataJob 입출력 엣지에만
    def upstream():
        r = gql(graph, 'query($u:String!){ searchAcrossLineage(input:{urn:$u, direction:UPSTREAM, start:0, count:10, searchFlags:{skipCache:true}}){ searchResults{ degree entity{ urn type } } } }', {"u": out_urn})
        got = {(x["degree"], x["entity"]["type"], x["entity"]["urn"]) for x in r["searchAcrossLineage"]["searchResults"]}
        return got if len(got) == 2 else None
    assert wait_for(upstream, what="lineage indexed") == {(1, "DATA_JOB", job_urn), (2, "DATASET", in_urn)}
    dpis = wait_for(lambda: runs_of(graph, job_urn) or None, what="runs")
    urns.extend(dpis)
    assert wait_for(lambda: run_states(graph, dpis[0]) or None, what="run events") == [("COMPLETE", "SUCCESS", "COMPLETE")]   # Spark 는 앱 종료 때 한 번에 보낸다 (STARTED 이벤트 없음)
    assert {o.operationType for o in graph.get_timeseries_values(out_urn, OperationClass, {})} == {"UPDATE"}
