"""datahub/notes/14-openlineage-spark-airflow.md 의 Airflow 부분 증거: DataHub 플러그인 리스너가 dag.test() 실행을 DataFlow/DataJob/DataProcessInstance 로 보낸다.
DataHub GMS(127.0.0.1:17080) 가 없으면 skip. airflow venv 로 실행한다: cd airflow && uv run pytest tests/test_16_datahub_lineage.py"""
import json
import os
import socket
import time

import pytest
import requests

from conftest import DAGS

GMS = os.environ.get("DATAHUB_GMS_URL", "http://127.0.0.1:17080")
CLUSTER = "test"                                                                    # [datahub] cluster = DataFlow 의 cluster 이자 Airflow Asset 의 env (fabric 값이어야 한다)


def gms_up():
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", 17080)) == 0


def gql(query, variables=None):
    r = requests.post(f"{GMS}/api/graphql", json={"query": query, "variables": variables or {}}, timeout=60)
    r.raise_for_status()
    return r.json()["data"]


def aspect(urn, name):
    r = requests.get(f"{GMS}/openapi/v3/entity/{urn.split(':')[2]}/{requests.utils.quote(urn, safe='')}/{name}", timeout=30)
    return r.json().get("value") if r.status_code == 200 else None


@pytest.fixture(scope="module")
def plugin_env():
    if not gms_up():
        pytest.skip("DataHub GMS(17080) 가 없다")
    os.environ.update({"AIRFLOW__DATAHUB__CLUSTER": CLUSTER, "AIRFLOW__DATAHUB__EMIT_MODE": "SYNC_WAIT", "DATAHUB_AIRFLOW_PLUGIN_RUN_IN_THREAD": "false",
                       "AIRFLOW_CONN_DATAHUB_REST_DEFAULT": json.dumps({"conn_type": "datahub-rest", "host": GMS})})
    yield
    for urn in (f"urn:li:dataFlow:(airflow,datahub_lineage,{CLUSTER})", *[f"urn:li:dataJob:(urn:li:dataFlow:(airflow,datahub_lineage,{CLUSTER}),{t})" for t in ("extract", "report")],
                "urn:li:dataset:(urn:li:dataPlatform:postgres,learn14.shop.public.orders,PROD)", "urn:li:dataset:(urn:li:dataPlatform:s3,learn-bucket/daily/orders.parquet,PROD)",
                f"urn:li:dataset:(urn:li:dataPlatform:s3,learn-bucket/daily/orders.parquet,{CLUSTER.upper()})", "urn:li:dataset:(urn:li:dataPlatform:learn,daily_summary,PROD)",
                f"urn:li:dataset:(urn:li:dataPlatform:airflow,report_asset,{CLUSTER.upper()})"):
        requests.delete(f"{GMS}/entities?action=delete", json={"urn": urn}, timeout=30) if False else requests.post(f"{GMS}/entities?action=delete", json={"urn": urn}, timeout=30)


def test_plugin_emits_flow_jobs_lineage_and_runs(plugin_env):
    from airflow.models import DagBag
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    run = bag.get_dag("datahub_lineage").test()
    assert run.state == "success"
    time.sleep(3)
    flow = f"urn:li:dataFlow:(airflow,datahub_lineage,{CLUSTER})"                          # urn:li:dataFlow:(airflow,<dag_id>,<cluster>)
    info = aspect(flow, "dataFlowInfo")
    assert info["name"] == "datahub_lineage" and info["customProperties"]["schedule"] == "0 0 * * *" and info["description"] == "학습용 DAG"
    assert {o["owner"] for o in aspect(flow, "ownership")["owners"]} == {"urn:li:corpuser:airflow", "urn:li:corpuser:learn-team"}   # DAG owner + task owner (capture_ownership_info)
    assert {t["tag"] for t in aspect(flow, "globalTags")["tags"]} == {"urn:li:tag:learn", "urn:li:tag:datahub"}                    # DAG tags (capture_tags_info)
    extract = f"urn:li:dataJob:({flow},extract)"
    jinfo = aspect(extract, "dataJobInfo")
    assert jinfo["type"] == {"string": "COMMAND"} and jinfo["externalUrl"].endswith("/dags/datahub_lineage/tasks/extract") and "inlets" in jinfo["customProperties"]
    io = aspect(extract, "dataJobInputOutput")
    assert io["inputDatasets"] == ["urn:li:dataset:(urn:li:dataPlatform:postgres,learn14.shop.public.orders,PROD)"]                 # Dataset(platform, name, env, platform_instance)
    assert set(io["outputDatasets"]) == {"urn:li:dataset:(urn:li:dataPlatform:s3,learn-bucket/daily/orders.parquet,PROD)", "urn:li:dataset:(urn:li:dataPlatform:learn,daily_summary,PROD)"}   # Urn(...) 그대로
    report = f"urn:li:dataJob:({flow},report)"
    rio = aspect(report, "dataJobInputOutput")
    assert rio["inputDatasets"] == [f"urn:li:dataset:(urn:li:dataPlatform:s3,learn-bucket/daily/orders.parquet,{CLUSTER.upper()})"]   # Airflow Asset: s3:// → s3, env = cluster (platform_instance 없음)
    assert rio["outputDatasets"] == [f"urn:li:dataset:(urn:li:dataPlatform:airflow,report_asset,{CLUSTER.upper()})"]                   # 스킴 없는 Asset → airflow 플랫폼
    assert rio["inputDatajobs"] == [extract]                                                                                           # 태스크 의존성 → DataJob 계보
    for ds in ("urn:li:dataset:(urn:li:dataPlatform:s3,learn-bucket/daily/orders.parquet,PROD)", "urn:li:dataset:(urn:li:dataPlatform:learn,daily_summary,PROD)"):
        r = requests.get(f"{GMS}/openapi/v3/entity/dataset/{requests.utils.quote(ds, safe='')}", timeout=30)
        assert r.status_code == 200 and set(r.json()) >= {"datasetKey", "browsePathsV2", "dataPlatformInstance", "operation"} and "status" not in r.json()   # materialize_iolets: key + operation 만 (status 없음)
    for job in (extract, report):
        for _ in range(60):                                                                 # 실행 이벤트(timeseries) 는 인덱스가 비동기
            runs = gql('query($u:String!){ dataJob(urn:$u){ runs(start:0,count:5){ runs{ urn properties{ name customProperties{ key value } } state(startTimeMillis:0,endTimeMillis:9999999999999,limit:3){ status result{ resultType } } } } } }', {"u": job})["dataJob"]["runs"]["runs"]
            if runs and len(runs[0]["state"]) == 2:
                break
            time.sleep(0.5)
        assert runs and runs[0]["properties"]["name"].startswith(f"datahub_lineage_{job.split(',')[-1][:-1]}_manual__")
        assert {c["key"]: c["value"] for c in runs[0]["properties"]["customProperties"]}["orchestrator"] == "airflow"
        assert [(s["status"], s["result"] and s["result"]["resultType"]) for s in runs[0]["state"]] == [("COMPLETE", "SUCCESS"), ("STARTED", None)]   # capture_executions
