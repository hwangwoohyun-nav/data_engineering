"""notes/12-custom-properties-assets.md 의 증거: 커스텀 속성(/metadata/types) 과 테이블이 아닌 자산(Topic/Pipeline/Dashboard/Container/MlModel/API)."""
import ast
import json
import socket
import time
import uuid

import pytest
import requests

from conftest import ES_URL, OMError, run_workflow, unique, wait_for, workflow_config

KAFKA = "127.0.0.1:19092"
SCHEMA_REGISTRY = "http://127.0.0.1:18081"


def jsonpatch(api, path, ops):
    return api.req("PATCH", path, data=json.dumps(ops), headers={"Content-Type": "application/json-patch+json"}).json()


# ---------------------------------------------------------------- 커스텀 속성
PROPS = {"learn_team": ("string", None), "learn_sla_days": ("integer", None), "learn_review_date": ("date-cp", {"config": "yyyy-MM-dd"}),
         "learn_tier": ("enum", {"config": {"values": ["gold", "silver", "bronze"], "multiSelect": False}}), "learn_runbook": ("markdown", None)}


@pytest.fixture(scope="module")
def table_type(api):
    """table 타입에 커스텀 속성을 붙이고 끝나면 PATCH 로 떼어 낸다 (타입 자체를 DELETE 하면 안 된다: 00장 부트스트랩 엔티티)."""
    tt = api.get("/metadata/types/name/table")
    field_types = {t["name"]: t for t in api.get("/metadata/types", category="field", limit=100)["data"]}
    for name, (ptype, cfg) in PROPS.items():
        body = {"name": name, "description": f"learn {ptype}", "propertyType": {"id": field_types[ptype]["id"], "type": "type"}}
        if cfg:
            body["customPropertyConfig"] = cfg
        api.put(f"/metadata/types/{tt['id']}", body)
    yield tt
    current = api.get("/metadata/types/name/table", fields="customProperties")["customProperties"]
    idx = sorted((i for i, p in enumerate(current) if p["name"] in PROPS), reverse=True)
    jsonpatch(api, f"/metadata/types/{tt['id']}", [{"op": "remove", "path": f"/customProperties/{i}"} for i in idx])
    assert not {p["name"] for p in api.get("/metadata/types/name/table/customProperties")} & set(PROPS)


def test_custom_property_types(api, table_type):
    field_types = {t["name"] for t in api.get("/metadata/types", category="field", limit=100)["data"]}
    assert {"string", "integer", "number", "markdown", "enum", "date-cp", "dateTime-cp", "time-cp", "timestamp", "duration", "email", "hyperlink-cp",
            "entityReference", "entityReferenceList", "sqlQuery", "table-cp", "timeInterval"} <= field_types
    assert table_type["category"] == "entity"
    props = {p["name"]: p for p in api.get("/metadata/types/name/table/customProperties")}
    assert set(PROPS) <= set(props)
    assert props["learn_tier"]["propertyType"]["name"] == "enum"
    assert props["learn_tier"]["customPropertyConfig"]["config"] == {"values": ["bronze", "gold", "silver"], "multiSelect": False}  # 값은 정렬되어 저장
    assert props["learn_review_date"]["customPropertyConfig"] == {"config": "yyyy-MM-dd"}


def test_extension_values_and_validation(api, table_type, shop_service):
    t = api.get(f"/tables/name/{shop_service['name']}.shop.sales.orders")
    value = {"learn_team": "data-eng", "learn_sla_days": 3, "learn_review_date": "2026-12-29", "learn_tier": ["gold"], "learn_runbook": "# run\n- step"}
    jsonpatch(api, f"/tables/{t['id']}", [{"op": "add", "path": "/extension", "value": value}])
    assert api.get(f"/tables/{t['id']}", fields="extension")["extension"] == value
    assert api.get(f"/tables/{t['id']}").get("extension") is None  # fields=extension 을 줘야 온다
    for bad, msg in [({"learn_sla_days": "three"}, "string found, integer expected"), ({"learn_tier": ["platinum"]}, "not supported for property learn_tier"),
                     ({"learn_tier": "gold"}, "string found, array expected"), ({"learn_tier": ["gold", "silver"]}, "Only one value allowed for non-multiSelect"),
                     ({"learn_review_date": "29/12/2026"}, "not as per defined format yyyy-MM-dd"), ({"learn_unknown": "x"}, "Unknown custom field learn_unknown")]:
        with pytest.raises(OMError) as e:
            jsonpatch(api, f"/tables/{t['id']}", [{"op": "add", "path": "/extension", "value": bad}])
        assert e.value.status == 400 and msg in e.value.message
    assert api.get(f"/tables/{t['id']}", fields="extension")["extension"] == value
    versions = api.get(f"/tables/{t['id']}/versions")["versions"]
    assert json.loads(versions[0])["changeDescription"]["fieldsAdded"][0]["name"] == "extension"  # 버전으로 남는다
    # 생성 요청에도 extension 을 넣을 수 있다
    schema = api.get(f"/databaseSchemas/name/{shop_service['name']}.shop.sales")
    t2 = api.put("/tables", {"name": unique("ext"), "databaseSchema": schema["fullyQualifiedName"], "columns": [{"name": "id", "dataType": "INT"}], "extension": {"learn_sla_days": 5}})
    assert api.get(f"/tables/{t2['id']}", fields="extension")["extension"] == {"learn_sla_days": 5}


def test_extension_is_stored_but_not_searchable(api, table_type, shop_service):
    fqn = f"{shop_service['name']}.shop.sales.orders"
    mapping = requests.get(f"{ES_URL}/table_search_index/_mapping").json()
    props = list(mapping.values())[0]["mappings"]["properties"]
    assert props["extension"] == {"type": "object", "enabled": False}  # 저장만 하고 색인하지 않는다
    hit = wait_for(lambda: api.get("/search/query", q=f'fullyQualifiedName:"{fqn}"', index="table_search_index")["hits"]["hits"] or None, timeout=30, what="index")
    assert hit[0]["_source"]["extension"]["learn_team"] == "data-eng"  # _source 에는 있다
    for q in ['extension.learn_team:"data-eng"', "extension.learn_sla_days:3", "data-eng"]:
        assert api.get("/search/query", q=q, index="table_search_index")["hits"]["total"]["value"] == 0


# ---------------------------------------------------------------- Kafka 토픽
def _port_open(host, port):
    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def kafka():
    if not (_port_open("127.0.0.1", 19092) and _port_open("127.0.0.1", 18081)):
        pytest.skip("kafka 주제의 브로커/Schema Registry(127.0.0.1:19092/18081) 가 없다")
    ck = pytest.importorskip("confluent_kafka", reason="uv sync --group kafka 가 필요하다")
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    admin = AdminClient({"bootstrap.servers": KAFKA})
    avro_topic, plain_topic = f"learn-om-{uuid.uuid4().hex[:8]}-avro", f"learn-om-{uuid.uuid4().hex[:8]}-plain"
    for f in admin.create_topics([NewTopic(avro_topic, num_partitions=3, replication_factor=1, config={"cleanup.policy": "compact"}),
                                  NewTopic(plain_topic, num_partitions=1, replication_factor=1)]).values():
        f.result(timeout=30)
    schema = {"type": "record", "name": "OrderEvent", "fields": [{"name": "order_id", "type": "int"}, {"name": "status", "type": "string"}, {"name": "amount", "type": "double"}]}
    serializer = AvroSerializer(SchemaRegistryClient({"url": SCHEMA_REGISTRY}), json.dumps(schema))  # 첫 직렬화 때 <topic>-value subject 로 등록
    producer = ck.Producer({"bootstrap.servers": KAFKA})
    for i in range(5):
        producer.produce(avro_topic, key=str(i).encode(), value=serializer({"order_id": i, "status": "paid", "amount": 10.5 * i}, SerializationContext(avro_topic, MessageField.VALUE)))
        producer.produce(plain_topic, value=json.dumps({"n": i}).encode())
    producer.flush(10)
    yield {"avro": avro_topic, "plain": plain_topic, "schema": schema}
    admin.delete_topics([avro_topic, plain_topic])
    requests.delete(f"{SCHEMA_REGISTRY}/subjects/{avro_topic}-value")
    requests.delete(f"{SCHEMA_REGISTRY}/subjects/{avro_topic}-value?permanent=true")


def test_kafka_topics(api, kafka, ingestion_token, registry):
    from metadata.workflow.metadata import MetadataWorkflow

    service = unique("msg")
    cfg = {"source": {"type": "kafka", "serviceName": service, "serviceConnection": {"config": {"type": "Kafka", "bootstrapServers": KAFKA, "schemaRegistryURL": SCHEMA_REGISTRY}},
                      "sourceConfig": {"config": {"type": "MessagingMetadata", "generateSampleData": True, "topicFilterPattern": {"includes": [kafka["avro"], kafka["plain"]]}}}},
           "sink": {"type": "metadata-rest", "config": {}}, "workflowConfig": workflow_config(ingestion_token)}
    wf = run_workflow(MetadataWorkflow, cfg)
    registry.add("/services/messagingServices", api.get(f"/services/messagingServices/name/{service}"))
    status = wf.source.get_status()
    assert len(status.records) == 3 and len(status.failures) == 0  # 서비스 + 토픽 2
    assert any("not found" in str(w) for w in status.warnings)  # 스키마 없는 토픽은 경고만
    assert {"__consumer_offsets": "Topic Filtered Out"} in status.filtered
    avro = api.get(f"/topics/name/{service}.{kafka['avro']}", fields="*")
    assert (avro["partitions"], avro["replicationFactor"], avro["cleanupPolicies"]) == (3, 1, ["compact"])
    assert avro["messageSchema"]["schemaType"] == "Avro" and json.loads(avro["messageSchema"]["schemaText"]) == kafka["schema"]
    record = avro["messageSchema"]["schemaFields"][0]
    assert record["dataType"] == "RECORD" and [(f["name"], f["dataType"]) for f in record["children"]] == [("order_id", "INT"), ("status", "STRING"), ("amount", "DOUBLE")]
    assert record["children"][1]["fullyQualifiedName"] == f"{service}.{kafka['avro']}.OrderEvent.status"
    plain = api.get(f"/topics/name/{service}.{kafka['plain']}", fields="*")
    assert plain["messageSchema"] == {"schemaText": "", "schemaType": "Other", "schemaFields": []} and plain["cleanupPolicies"] == ["delete"]
    assert api.get(f"/topics/name/{service}.{kafka['avro']}/columns")["data"][0]["name"] == "OrderEvent"
    assert api.get(f"/topics/{avro['id']}/sampleData").get("sampleData") is None  # 첫 실행: 토픽이 저장되기 전에 샘플 단계가 돈다
    wf = run_workflow(MetadataWorkflow, cfg)
    assert len(wf.source.get_status().records) == 4  # 토픽 2 + 샘플 2
    messages = api.get(f"/topics/{plain['id']}/sampleData")["sampleData"]["messages"]
    assert [json.loads(m) for m in messages] == [{"n": i} for i in range(5)]
    avro_msgs = api.get(f"/topics/{avro['id']}/sampleData")["sampleData"]["messages"]
    assert avro_msgs[0].startswith("{'order_id': ")  # Avro 는 JSON 이 아니라 파이썬 dict 문자열 (파티션 3개라 순서는 섞인다)
    assert {ast.literal_eval(m)["order_id"] for m in avro_msgs} == set(range(5)) and ast.literal_eval(avro_msgs[0])["status"] == "paid"
    # 스키마 필드에도 태그가 붙는다
    jsonpatch(api, f"/topics/{avro['id']}", [{"op": "add", "path": "/messageSchema/schemaFields/0/children/1/tags",
                                              "value": [{"tagFQN": "PII.Sensitive", "source": "Classification", "labelType": "Manual", "state": "Confirmed"}]}])
    assert api.get(f"/topics/{avro['id']}", fields="tags")["messageSchema"]["schemaFields"][0]["children"][1]["tags"][0]["tagFQN"] == "PII.Sensitive"
    assert wait_for(lambda: api.get("/search/query", q=f'fullyQualifiedName:"{service}.{kafka["avro"]}"', index="topic_search_index")["hits"]["total"]["value"] or None, timeout=30, what="topic index") == 1
    assert [h["_source"]["name"] for h in api.get("/search/query", q=kafka["avro"], index="topic_search_index")["hits"]["hits"]] == [kafka["avro"]]  # 4 토큰 중 3 이상이 맞아야 걸린다
    prefix = kafka["avro"].rsplit("-", 1)[0]  # learn-om-<uuid>
    assert wait_for(lambda: api.get("/search/query", q=prefix, index="topic_search_index")["hits"]["total"]["value"] == 2 or None, timeout=30, what="both topics indexed")  # 하이픈 이름은 토큰이 나뉘어 learn-om-*-plain 도 걸린다


# ---------------------------------------------------------------- Pipeline / Dashboard / Container / MlModel / API
@pytest.fixture(scope="module")
def tables(api, shop_service):
    return api.get(f"/tables/name/{shop_service['name']}.shop.sales.customers"), api.get(f"/tables/name/{shop_service['name']}.shop.sales.orders")


def custom_service(api, registry, path, name, stype):
    return registry.add(path, api.put(path, {"name": unique(name), "serviceType": stype, "connection": {"config": {"type": stype, "sourcePythonClass": "learn.Source"}}}))


@pytest.fixture(scope="module")
def pipeline(api, registry):
    svc = custom_service(api, registry, "/services/pipelineServices", "pipe", "CustomPipeline")
    return api.put("/pipelines", {"name": "daily_orders", "service": svc["fullyQualifiedName"], "description": "주문 집계", "scheduleInterval": "0 2 * * *", "sourceUrl": "http://airflow.local/dag",
                                  "tasks": [{"name": "extract", "taskType": "PythonOperator", "downstreamTasks": ["load"]}, {"name": "load", "taskType": "PostgresOperator"}]})


def test_pipeline_status_and_lineage(api, pipeline, tables):
    customers, orders = tables
    fqn = pipeline["fullyQualifiedName"]
    assert [t["fullyQualifiedName"] for t in pipeline["tasks"]] == [f"{fqn}.extract", f"{fqn}.load"] and pipeline["tasks"][0]["downstreamTasks"] == ["load"]
    ts = int(time.time() * 1000)
    api.put(f"/pipelines/{fqn}/status", {"executionId": "run-1", "executionStatus": "Successful", "timestamp": ts, "startTime": ts - 5000, "endTime": ts,
                                         "taskStatus": [{"name": "extract", "executionStatus": "Successful", "inputs": [{"datasetFQN": customers["fullyQualifiedName"], "rowCount": 30}]},
                                                        {"name": "load", "executionStatus": "Successful", "outputs": [{"datasetFQN": orders["fullyQualifiedName"], "rowCount": 120, "mode": "overwrite"}]}]})
    api.put(f"/pipelines/{fqn}/status", {"executionId": "run-2", "executionStatus": "Failed", "timestamp": ts + 1000,
                                         "taskStatus": [{"name": "extract", "executionStatus": "Successful"}, {"name": "load", "executionStatus": "Failed", "logLink": "http://airflow.local/log"}]})
    with pytest.raises(OMError) as e:  # 1.x 의 pipelineState/runId 는 2.x 에 없다, 태스크 이름은 검증된다
        api.put(f"/pipelines/{fqn}/status", {"executionId": "run-3", "executionStatus": "Successful", "timestamp": ts + 2000, "taskStatus": [{"name": "nope", "executionStatus": "Successful"}]})
    assert e.value.status == 400 and "Invalid task name nope" in e.value.message
    with pytest.raises(OMError) as e:
        api.put(f"/pipelines/{fqn}/status", {"runId": "run-3", "pipelineState": "success", "timestamp": ts + 2000})
    assert e.value.status == 400
    runs = api.get(f"/pipelines/{fqn}/status", startTs=ts - 6000, endTs=ts + 5000)["data"]
    assert [(r["executionId"], r["executionStatus"]) for r in runs] == [("run-2", "Failed"), ("run-1", "Successful")]  # 최신순
    assert runs[1]["timestamp"] == ts and runs[1]["taskStatus"][1]["outputs"][0]["rowCount"] == 120
    # startTime 이 있으면 시계열 키는 timestamp 가 아니라 startTime 이다: ts-1 부터 조회하면 run-1(startTime ts-5000) 이 빠진다
    assert [r["executionId"] for r in api.get(f"/pipelines/{fqn}/status", startTs=ts - 1, endTs=ts + 5000)["data"]] == ["run-2"]
    latest = api.get(f"/pipelines/{pipeline['id']}", fields="pipelineStatus")["pipelineStatus"]
    assert latest["executionId"] == "run-2" and latest["taskStatus"][1]["logLink"] == "http://airflow.local/log"
    summary = next(s for s in api.get("/pipelines/summary")["data"] if s["pipelineFqn"] == fqn)
    assert summary["lastRunStatus"] == "Failed" and summary["scheduleInterval"] == "0 2 * * *"
    trend = api.get("/pipelines/executionTrend", startTs=ts - 6000, endTs=ts + 5000)
    assert trend["totalSuccessful"] >= 1 and trend["totalFailed"] >= 1
    api.delete(f"/pipelines/{fqn}/status/{ts + 1000}")
    assert [r["executionId"] for r in api.get(f"/pipelines/{fqn}/status", startTs=ts - 6000, endTs=ts + 5000)["data"]] == ["run-1"]
    # 테이블 → 테이블 계보에 파이프라인을 얹는다
    api.put("/lineage", {"edge": {"fromEntity": {"id": customers["id"], "type": "table"}, "toEntity": {"id": orders["id"], "type": "table"},
                                  "lineageDetails": {"pipeline": {"id": pipeline["id"], "type": "pipeline"}, "source": "PipelineLineage"}}})
    lin = api.get("/lineage/getLineage", fqn=orders["fullyQualifiedName"], type="table", upstreamDepth=1, downstreamDepth=0)
    assert set(lin) == {"nodes", "upstreamEdges", "downstreamEdges"}
    edge = next(e for e in lin["upstreamEdges"].values() if e["fromEntity"]["fullyQualifiedName"] == customers["fullyQualifiedName"])
    assert edge["pipeline"]["fullyQualifiedName"] == fqn and edge["source"] == "PipelineLineage" and edge["pipelineEntityType"] == "pipeline"
    assert {n["entity"]["entityType"] for n in lin["nodes"].values()} == {"table"}  # 파이프라인은 노드가 아니라 엣지의 속성
    assert api.get(f"/pipelines/name/{fqn}/observability")["tableObservabilityData"] == []


@pytest.fixture(scope="module")
def dashboard(api, registry, tables):
    _, orders = tables
    svc = custom_service(api, registry, "/services/dashboardServices", "dash", "CustomDashboard")
    dm = api.put("/dashboard/datamodels", {"name": "orders_model", "service": svc["fullyQualifiedName"], "dataModelType": "SupersetDataModel", "sql": "select * from sales.orders",
                                           "columns": [{"name": "order_id", "dataType": "INT"}, {"name": "total", "dataType": "DOUBLE"}]})
    chart = api.put("/charts", {"name": "orders_by_day", "service": svc["fullyQualifiedName"], "chartType": "Line", "sourceUrl": "http://superset.local/chart/1"})
    dash = api.put("/dashboards", {"name": "sales_overview", "service": svc["fullyQualifiedName"], "project": "Sales", "charts": [chart["fullyQualifiedName"]], "dataModels": [dm["fullyQualifiedName"]]})
    api.put("/lineage", {"edge": {"fromEntity": {"id": orders["id"], "type": "table"}, "toEntity": {"id": dm["id"], "type": "dashboardDataModel"},
                                  "lineageDetails": {"columnsLineage": [{"fromColumns": [f"{orders['fullyQualifiedName']}.order_id"], "toColumn": f"{dm['fullyQualifiedName']}.order_id"}]}}})
    api.put("/lineage", {"edge": {"fromEntity": {"id": dm["id"], "type": "dashboardDataModel"}, "toEntity": {"id": dash["id"], "type": "dashboard"}}})
    return {"service": svc, "datamodel": dm, "chart": chart, "dashboard": dash}


def test_dashboard_chart_datamodel_lineage(api, dashboard, tables, pipeline):
    customers, orders = tables
    dash, chart, dm = dashboard["dashboard"], dashboard["chart"], dashboard["datamodel"]
    assert dash["fullyQualifiedName"] == f"{dashboard['service']['name']}.sales_overview"  # 대시보드/차트/모델은 서비스 바로 아래 (프로젝트는 속성)
    assert [c["name"] for c in dash["charts"]] == ["orders_by_day"] and [m["type"] for m in dash["dataModels"]] == ["dashboardDataModel"]
    assert [d["name"] for d in api.get(f"/charts/{chart['id']}", fields="dashboards")["dashboards"]] == ["sales_overview"]  # 역참조
    assert dm["columns"][0]["fullyQualifiedName"] == f"{dm['fullyQualifiedName']}.order_id"
    lin = api.get("/lineage/getLineage", fqn=dash["fullyQualifiedName"], type="dashboard", upstreamDepth=3, downstreamDepth=0)
    depth = {(n["entity"]["entityType"], n["entity"]["name"]): n["nodeDepth"] for n in lin["nodes"].values()}
    assert depth == {("dashboard", "sales_overview"): 0, ("dashboardDataModel", "orders_model"): -1, ("table", "orders"): -2, ("table", "customers"): -3}  # 파이프라인 엣지까지 이어진다
    col_edge = next(e for e in lin["upstreamEdges"].values() if e["toEntity"]["fullyQualifiedName"] == dm["fullyQualifiedName"])
    assert col_edge["columns"][0]["toColumn"] == f"{dm['fullyQualifiedName']}.order_id"


def test_storage_container_hierarchy(api, registry):
    svc = registry.add("/services/storageServices", api.put("/services/storageServices", {"name": unique("s3"), "serviceType": "S3", "connection": {"config": {
        "type": "S3", "awsConfig": {"awsRegion": "us-east-1", "awsAccessKeyId": "learn", "awsSecretAccessKey": "learn-secret", "endPointURL": "http://rustfs:9000"}}}}))
    root = api.put("/containers", {"name": "lake", "service": svc["fullyQualifiedName"], "prefix": "/", "fullPath": "s3://lake"})
    child = api.put("/containers", {"name": "orders", "service": svc["fullyQualifiedName"], "parent": {"id": root["id"], "type": "container"}, "prefix": "/orders",
                                    "fileFormats": ["parquet"], "numberOfObjects": 12, "size": 1048576,
                                    "dataModel": {"isPartitioned": True, "columns": [{"name": "order_id", "dataType": "INT"}, {"name": "dt", "dataType": "DATE"}]}})
    assert child["fullyQualifiedName"] == f"{svc['name']}.lake.orders" and child["parent"]["name"] == "lake" and child.get("fullPath") is None
    assert child["dataModel"]["isPartitioned"] is True and child["dataModel"]["columns"][1]["fullyQualifiedName"] == f"{child['fullyQualifiedName']}.dt"
    assert [c["name"] for c in api.get(f"/containers/name/{root['fullyQualifiedName']}/children")["data"]] == ["orders"]
    assert [a["name"] for a in api.get(f"/containers/name/{child['fullyQualifiedName']}/ancestors")] == ["lake"]
    with pytest.raises(OMError) as e:
        api.get(f"/containers/{root['id']}", fields="children")
    assert e.value.status == 400 and "Invalid field name children" in e.value.message
    assert {c["name"] for c in api.get(f"/containers/name/{child['fullyQualifiedName']}/columns")["data"]} == {"order_id", "dt"}
    api.put(f"/containers/{child['id']}/sampleData", {"columns": ["order_id", "dt"], "rows": [[1, "2026-01-01"]]})
    assert api.get(f"/containers/{child['id']}/sampleData")["sampleData"] == {"columns": ["order_id", "dt"], "rows": [[1, "2026-01-01"]]}


def test_mlmodel_and_api(api, registry, tables, dashboard, shop_service):
    customers, orders = tables
    svc = custom_service(api, registry, "/services/mlmodelServices", "ml", "CustomMlModel")
    body = {"name": "churn", "service": svc["fullyQualifiedName"], "algorithm": "xgboost", "target": "churned", "server": "http://ml.local/churn",
            "mlHyperParameters": [{"name": "max_depth", "value": "6"}], "mlStore": {"storage": "s3://models/churn", "imageRepository": "ecr/churn"},
            "mlFeatures": [{"name": "order_count", "dataType": "numerical", "featureSources": [{"name": "status", "dataType": "string", "dataSource": {"id": orders["id"], "type": "table"}}]},
                           {"name": "country", "dataType": "categorical", "featureSources": [{"name": "country", "dataType": "string", "dataSource": {"id": customers["id"], "type": "table"}}]}]}
    with pytest.raises(OMError) as e:  # dashboard 는 EntityReference 가 아니라 FQN 문자열
        api.put("/mlmodels", {**body, "dashboard": {"id": dashboard["dashboard"]["id"], "type": "dashboard"}})
    assert e.value.status == 400
    ml = api.put("/mlmodels", {**body, "dashboard": dashboard["dashboard"]["fullyQualifiedName"]})
    assert ml["dashboard"]["name"] == "sales_overview" and ml["mlFeatures"][0]["fullyQualifiedName"] == f"{ml['fullyQualifiedName']}.order_count"
    assert ml["mlFeatures"][0]["featureSources"][0]["dataSource"]["id"] == orders["id"]
    lin = api.get("/lineage/getLineage", fqn=ml["fullyQualifiedName"], type="mlmodel", upstreamDepth=1, downstreamDepth=1)
    assert {(n["entity"]["entityType"], n["entity"]["name"]) for n in lin["nodes"].values()} == {("mlmodel", "churn"), ("table", "orders"), ("table", "customers")}
    into_model = lambda lin: [e for e in lin["upstreamEdges"].values() if e["toEntity"]["fullyQualifiedName"] == ml["fullyQualifiedName"]]  # 엣지는 한 홉 더 온다(07장)
    assert len(into_model(lin)) == 2 and lin["downstreamEdges"] == {}  # featureSources.dataSource 가 테이블→모델 계보가 된다 (dashboard 는 아님)
    # 생성 때만 만든다: 나중에 featureSource 를 더해도 엣지가 늘지 않는다
    body["mlFeatures"].append({"name": "stock", "dataType": "numerical", "featureSources": [{"name": "qty", "dataType": "integer", "dataSource": {"id": api.get(f"/tables/name/{shop_service['name']}.shop.inventory.stock")["id"], "type": "table"}}]})
    assert api.put("/mlmodels", {**body, "dashboard": dashboard["dashboard"]["fullyQualifiedName"]})["version"] == 0.2
    assert len(into_model(api.get("/lineage/getLineage", fqn=ml["fullyQualifiedName"], type="mlmodel", upstreamDepth=1, downstreamDepth=0))) == 2
    asv = registry.add("/services/apiServices", api.put("/services/apiServices", {"name": unique("api"), "serviceType": "Rest", "connection": {"config": {
        "type": "Rest", "openAPISchemaConnection": {"type": "OpenAPISchemaURL", "openAPISchemaURL": "http://api.local/openapi.json"}}}}))
    col = api.put("/apiCollections", {"name": "orders_api", "service": asv["fullyQualifiedName"], "endpointURL": "http://api.local/orders"})
    with pytest.raises(OMError) as e:  # endpointURL 은 uri 형식: {id} 는 400
        api.put("/apiEndpoints", {"name": "get_order", "apiCollection": col["fullyQualifiedName"], "endpointURL": "http://api.local/orders/{id}", "requestMethod": "GET"})
    assert e.value.status == 400
    ep = api.put("/apiEndpoints", {"name": "get_order", "apiCollection": col["fullyQualifiedName"], "endpointURL": "http://api.local/orders/1", "requestMethod": "GET",
                                   "requestSchema": {"schemaType": "JSON", "schemaFields": [{"name": "id", "dataType": "INT"}]},
                                   "responseSchema": {"schemaType": "JSON", "schemaFields": [{"name": "order", "dataType": "RECORD", "children": [{"name": "order_id", "dataType": "INT"}, {"name": "status", "dataType": "STRING"}]}]}})
    assert ep["fullyQualifiedName"] == f"{col['fullyQualifiedName']}.get_order"
    assert ep["responseSchema"]["schemaFields"][0]["children"][0]["fullyQualifiedName"] == f"{ep['fullyQualifiedName']}.responseSchema.order.order_id"
    assert [e["name"] for e in api.get(f"/apiCollections/{col['id']}", fields="apiEndpoints")["apiEndpoints"]] == ["get_order"]
    names = " OR ".join([svc["name"], asv["name"], dashboard["service"]["name"]])
    found = wait_for(lambda: (lambda hits: hits if len(hits) >= 6 else None)(api.get("/search/query", q=f"service.name:({names})", index="all", size=50)["hits"]["hits"]), timeout=30, what="index")
    assert {h["_source"]["entityType"] for h in found} == {"mlmodel", "apiCollection", "apiEndpoint", "dashboard", "chart", "dashboardDataModel"}
