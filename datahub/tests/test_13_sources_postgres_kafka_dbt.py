"""notes/13-sources-postgres-kafka-dbt.md 의 증거: postgres 소스(컨테이너 Database/Schema, FK 는 schemaMetadata.foreignKeys, 뷰 계보 + query 엔터티, 프로파일),
kafka 소스(Schema Registry Avro key/value → schemaMetadata, 스키마 없는 토픽), dbt 소스(write_semantics PATCH 는 datahub_api 필수, dbt/target 두 엔터티와
GMS SiblingAssociationHook 의 siblings, 계보 체인, dbt test → assertion + 실행 결과, 모델 실행 → dataProcessInstance).
postgres 주제 서버(127.0.0.1:15440) / kafka 주제 브로커(19092 + Schema Registry 18081) / dbt 주제 프로젝트가 없으면 해당 테스트만 skip."""
import collections
import json
import os
import shutil
import socket
import subprocess

import pytest
import requests

from conftest import GMS, ROOT, gql, unique, wait_for
from datahub.ingestion.graph.client import DataHubGraph, DatahubClientConfig
from datahub.ingestion.run.pipeline import Pipeline
from datahub.metadata.schema_classes import SiblingsClass, SubTypesClass, UpstreamLineageClass

PG_PORT, KAFKA_BOOT, SR = 15440, "127.0.0.1:19092", "http://127.0.0.1:18081"
DBT_TOPIC = ROOT.parent / "dbt"


def port_open(port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) == 0


def run_to_file(recipe, path):
    p = Pipeline.create({**recipe, "sink": {"type": "file", "config": {"filename": str(path)}}})
    p.run()
    p.raise_from_status()
    mcps = json.load(open(path))
    by = collections.defaultdict(dict)
    for m in mcps:
        by[m["entityUrn"]][m["aspectName"]] = m["aspect"]["json"]
    return p.source.get_report().as_obj(), mcps, by


# ---------- postgres ----------
@pytest.fixture(scope="module")
def pg_db():
    pw = os.environ.get("LEARN_PG_PASSWORD")
    if not pw:
        env = ROOT.parent / "postgres" / ".env"
        pw = next((l.split("=", 1)[1].strip() for l in env.read_text().splitlines() if l.startswith("LEARN_PG_PASSWORD=")), None) if env.exists() else None
    if not pw or not port_open(PG_PORT):
        pytest.skip("postgres 주제 서버(15440) 가 없다")
    import psycopg2
    db = unique("13pg")
    def run(dbname, sql):
        c = psycopg2.connect(host="127.0.0.1", port=PG_PORT, user="postgres", password=pw, dbname=dbname)
        c.autocommit = True
        with c.cursor() as cur:
            cur.execute(sql)
        c.close()
    run("postgres", f"create database {db}")
    run(db, """create schema shop;
               create table shop.customers(id int primary key, name text not null);
               create table shop.orders(id int primary key, customer_id int references shop.customers(id), amount numeric(10,2));
               insert into shop.customers values (1,'a'),(2,'b'); insert into shop.orders values (1,1,10.5),(2,2,20);
               create view shop.big_orders as select o.id, c.name, o.amount from shop.orders o join shop.customers c on c.id=o.customer_id where o.amount > 15;
               comment on table shop.orders is 'orders table'; comment on column shop.orders.amount is 'in USD';""")
    yield {"db": db, "password": pw}
    run("postgres", f"drop database {db} with (force)")


def test_postgres_source_schema_fk_view_lineage_profile(pg_db, tmp_path):
    db = pg_db["db"]
    rep, mcps, by = run_to_file({"source": {"type": "postgres", "config": {
        "host_port": f"127.0.0.1:{PG_PORT}", "username": "postgres", "password": pg_db["password"], "database": db,
        "schema_pattern": {"allow": ["shop"]}, "include_views": True, "include_view_lineage": True,
        "profiling": {"enabled": True, "profile_table_level_only": False}, "platform_instance": "learn13"}}}, tmp_path / "pg.json")
    assert rep["failures"] == [] and collections.Counter(m["entityType"] for m in mcps) == {"dataset": 27, "container": 11, "query": 4}
    orders = by[f"urn:li:dataset:(urn:li:dataPlatform:postgres,learn13.{db}.shop.orders,PROD)"]
    assert orders["subTypes"] == {"typeNames": ["Table"]} and orders["datasetProperties"]["description"] == "orders table"
    fields = {f["fieldPath"]: (f["nativeDataType"], f.get("description")) for f in orders["schemaMetadata"]["fields"]}
    assert fields == {"id": ("INTEGER", None), "customer_id": ("INTEGER", None), "amount": ("NUMERIC(10, 2)", "in USD")}
    fk = orders["schemaMetadata"]["foreignKeys"]
    assert len(fk) == 1 and fk[0]["name"] == "orders_customer_id_fkey" and fk[0]["foreignFields"][0].endswith("shop.customers,PROD),id)")
    assert orders["schemaMetadata"].get("primaryKeys") is None and "upstreamLineage" not in orders        # FK 는 schema 의 제약이지 계보가 아니다
    assert orders["datasetProfile"]["rowCount"] == 2 and orders["datasetProfile"]["columnCount"] == 3
    assert {f["fieldPath"]: f["uniqueCount"] for f in orders["datasetProfile"]["fieldProfiles"]}["id"] == 2
    view = by[f"urn:li:dataset:(urn:li:dataPlatform:postgres,learn13.{db}.shop.big_orders,PROD)"]
    assert view["subTypes"] == {"typeNames": ["View"]} and view["viewProperties"]["viewLanguage"] == "SQL" and "JOIN shop.customers" in view["viewProperties"]["viewLogic"]
    ups = {u["dataset"].split(".")[-1]: u for u in view["upstreamLineage"]["upstreams"]}
    assert set(ups) == {"orders,PROD)", "customers,PROD)"} and all(u["type"] == "VIEW" and u["query"].startswith("urn:li:query:view_") for u in ups.values())   # 뷰 계보 + query 엔터티
    assert "querySubjects" in by[ups["orders,PROD)"]["query"]]
    schema_c = by[orders["container"]["container"]]
    db_c = by[schema_c["container"]["container"]]
    assert schema_c["subTypes"] == {"typeNames": ["Schema"]} and db_c["subTypes"] == {"typeNames": ["Database"]} and db_c["containerProperties"]["name"] == db
    path = [p["id"] for p in orders["browsePathsV2"]["path"]]
    assert path == ["urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,learn13)", schema_c["container"]["container"], orders["container"]["container"]]   # 인스턴스 → DB → 스키마


# ---------- kafka ----------
@pytest.fixture(scope="module")
def kafka_topics():
    if not (port_open(19092) and port_open(18081)):
        pytest.skip("kafka 주제 브로커/Schema Registry 가 없다")
    from confluent_kafka.admin import AdminClient, NewTopic
    adm = AdminClient({"bootstrap.servers": KAFKA_BOOT})
    t = unique("13kafka").replace("_", "-")
    t2 = f"{t}-noschema"
    for f in adm.create_topics([NewTopic(t, num_partitions=2, replication_factor=1), NewTopic(t2, num_partitions=1, replication_factor=1)]).values():
        f.result(timeout=20)
    value = {"type": "record", "name": "Order", "namespace": "learn", "doc": "an order",
             "fields": [{"name": "id", "type": "int", "doc": "order id"}, {"name": "amount", "type": "double"},
                        {"name": "customer", "type": {"type": "record", "name": "Customer", "fields": [{"name": "name", "type": "string"}, {"name": "tags", "type": {"type": "array", "items": "string"}}]}}]}
    key = {"type": "record", "name": "Key", "fields": [{"name": "id", "type": "int"}]}
    H = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    for sub, sch in ((f"{t}-value", value), (f"{t}-key", key)):
        assert requests.post(f"{SR}/subjects/{sub}/versions", json={"schema": json.dumps(sch)}, headers=H, timeout=20).status_code == 200
    yield t, t2
    for f in adm.delete_topics([t, t2]).values():
        f.result(timeout=20)
    for sub in (f"{t}-value", f"{t}-key"):
        requests.delete(f"{SR}/subjects/{sub}", timeout=20)
        requests.delete(f"{SR}/subjects/{sub}?permanent=true", timeout=20)


def test_kafka_source_schema_registry(kafka_topics, tmp_path):
    t, t2 = kafka_topics
    rep, mcps, by = run_to_file({"source": {"type": "kafka", "config": {"connection": {"bootstrap": KAFKA_BOOT, "schema_registry_url": SR},
                                                                        "topic_patterns": {"allow": [f"^{t}.*"]}, "platform_instance": "learn13"}}}, tmp_path / "kafka.json")
    assert rep["failures"] == [] and "_schemas" in rep["filtered"] and "__consumer_offsets" in rep["filtered"]
    assert [w["title"] for w in rep["warnings"]] == ["Unable to find a matching subject name for the topic in the schema registry"]
    topic = by[f"urn:li:dataset:(urn:li:dataPlatform:kafka,learn13.{t},PROD)"]
    assert topic["subTypes"] == {"typeNames": ["Topic"]} and topic["datasetProperties"]["customProperties"]["Partitions"] == "2" and topic["datasetProperties"]["customProperties"]["Schema Name"] == f"{t}-value"
    sm = topic["schemaMetadata"]
    assert list(sm["platformSchema"]) == ["com.linkedin.schema.KafkaSchema"] and json.loads(sm["platformSchema"]["com.linkedin.schema.KafkaSchema"]["documentSchema"])["name"] == "Order"
    paths = {f["fieldPath"]: f.get("description") for f in sm["fields"]}
    assert paths["[version=2.0].[key=True].[type=Key].[type=int].id"] is None                      # key 스키마는 [key=True] 접두사
    assert paths["[version=2.0].[type=Order].[type=int].id"] == "order id"
    assert "[version=2.0].[type=Order].[type=Customer].customer.[type=array].[type=string].tags" in paths   # 중첩 레코드/배열은 경로로 펼친다
    assert "schemaMetadata" not in by[f"urn:li:dataset:(urn:li:dataPlatform:kafka,learn13.{t2},PROD)"]    # 스키마 없는 토픽은 속성만
    assert [p["id"] for p in topic["browsePathsV2"]["path"]][1:] == ["prod", "kafka"]


# ---------- dbt ----------
@pytest.fixture(scope="module")
def dbt_artifacts(tmp_path_factory):
    """dbt 주제 프로젝트를 임시 DuckDB/target 으로 build → docs generate → build 해 manifest/catalog/run_results 를 만든다 (dbt 주제의 파일은 건드리지 않는다)."""
    if not (DBT_TOPIC / "project" / "dbt_project.yml").exists() or not shutil.which("uv"):
        pytest.skip("dbt 주제 프로젝트가 없다")
    tmp = tmp_path_factory.mktemp("dbt13")
    env = {**os.environ, "LEARN_DBT_DB": str(tmp / "learn.duckdb")}
    base = ["uv", "run", "dbt"]
    args = ["--project-dir", "project", "--profiles-dir", "project", "--target-path", str(tmp / "target"), "--log-path", str(tmp / "logs")]
    for cmd in (["build"], ["docs", "generate"], ["build"]):                   # docs generate 가 run_results 를 덮어쓰므로 build 를 한 번 더
        r = subprocess.run([*base, *cmd, *args], cwd=DBT_TOPIC, env=env, capture_output=True, text=True, timeout=600)
        assert (tmp / "target" / "manifest.json").exists(), r.stdout[-2000:]
    rr = json.load(open(tmp / "target" / "run_results.json"))
    assert rr["args"]["which"] == "build"
    return tmp / "target"


def dbt_recipe(target, inst):
    return {"source": {"type": "dbt", "config": {"manifest_path": str(target / "manifest.json"), "catalog_path": str(target / "catalog.json"),
                                                 "run_results_paths": [str(target / "run_results.json")], "target_platform": "duckdb", "env": "PROD",
                                                 "convert_urns_to_lowercase": True, "platform_instance": inst}}}


def test_dbt_source_patch_semantics_needs_graph(dbt_artifacts, tmp_path):
    with pytest.raises(Exception, match="write_semantics=PATCH requires a graph"):
        run_to_file(dbt_recipe(dbt_artifacts, "x"), tmp_path / "dbt.json")
    rep, mcps, by = run_to_file({**dbt_recipe(dbt_artifacts, "x"), "datahub_api": {"server": GMS}}, tmp_path / "dbt.json")
    assert rep["failures"] == []
    assert "siblings" not in collections.Counter(m["aspectName"] for m in mcps)                         # 소스는 siblings 를 안 낸다 (GMS 훅이 만든다)
    dbt_urns = {m["entityUrn"] for m in mcps if ",x.learn.main." in m["entityUrn"]}
    assert len(dbt_urns) >= 30 and all(":dbt," in u for u in dbt_urns)


def test_dbt_source_entities_in_gms(dbt_artifacts, graph, tmp_path, urns):
    inst = unique("13dbt")
    rep, mcps, by = run_to_file({**dbt_recipe(dbt_artifacts, inst), "datahub_api": {"server": GMS}}, tmp_path / "dbt-file.json")
    urns.extend(sorted({m["entityUrn"] for m in mcps}))                                                  # 끝나면 전부 hard delete
    p = Pipeline.create({**dbt_recipe(dbt_artifacts, inst), "sink": {"type": "datahub-rest", "config": {"server": GMS, "mode": "SYNC"}}})
    p.run()
    p.raise_from_status()
    dbt = lambda n: f"urn:li:dataset:(urn:li:dataPlatform:dbt,{inst}.learn.main.{n},PROD)"
    duck = lambda n: f"urn:li:dataset:(urn:li:dataPlatform:duckdb,learn.main.{n},PROD)"
    assert graph.exists(dbt("stg_customers")) and graph.exists(duck("stg_customers"))                      # 모델 하나 = 엔터티 둘 (dbt + target platform)
    assert graph.get_aspect(dbt("stg_customers"), SubTypesClass).typeNames == ["Model"] and graph.get_aspect(duck("stg_customers"), SubTypesClass) is None
    def siblings():
        a, b = graph.get_aspect(dbt("stg_customers"), SiblingsClass), graph.get_aspect(duck("stg_customers"), SiblingsClass)
        return (a, b) if a and b else None
    a, b = wait_for(siblings, what="SiblingAssociationHook")                                            # GMS 의 MCL 훅이 양쪽에 siblings 를 쓴다
    assert a.primary is True and a.siblings == [duck("stg_customers")] and b.primary is False and b.siblings == [dbt("stg_customers")]
    assert [u.dataset for u in graph.get_aspect(dbt("stg_customers"), UpstreamLineageClass).upstreams] == [duck("raw_customers")]     # ref() → target 테이블
    assert [u.dataset for u in graph.get_aspect(duck("stg_customers"), UpstreamLineageClass).upstreams] == [dbt("stg_customers")]      # target ← dbt 모델
    def chain():
        r = gql(graph, 'query($u:String!){ searchAcrossLineage(input:{urn:$u, direction:UPSTREAM, start:0, count:20, searchFlags:{skipCache:true}}){ searchResults{ degree entity{ urn } } } }', {"u": duck("stg_customers")})
        got = {(x["degree"], x["entity"]["urn"]) for x in r["searchAcrossLineage"]["searchResults"]}
        return got if len(got) == 3 else None
    assert wait_for(chain, what="lineage indexed") == {(1, dbt("stg_customers")), (2, duck("raw_customers")), (3, dbt("raw_customers"))}   # target ← dbt 모델 ← target seed ← dbt seed
    def types():
        return collections.Counter(tuple((graph.get_aspect(u, SubTypesClass) or SubTypesClass(typeNames=[])).typeNames) for u in graph.get_urns_by_filter(platform="dbt", platform_instance=inst))
    expected = {("Model",): 34, ("Seed",): 3, ("Snapshot",): 3, ("Source",): 2, ("Dashboard",): 1}       # seed/snapshot/source/exposure 도 dbt 엔터티
    assert wait_for(lambda: types() == expected or None, what="dbt entity types indexed"), types()
    AQ = 'query($u:String!){ dataset(urn:$u){ assertions(start:0,count:20){ total assertions{ info{ type customProperties{ key value } } runEvents(status:COMPLETE, limit:5){ runEvents{ result{ type nativeResults{ key value } } } } } } health{ type status } } }'
    def with_events():
        x = gql(graph, AQ, {"u": dbt("orders")})
        return x if x["dataset"]["assertions"]["total"] == 7 and all(y["runEvents"]["runEvents"] for y in x["dataset"]["assertions"]["assertions"]) else None   # 실행 이벤트 인덱스는 비동기
    r = wait_for(with_events, what="assertion run events indexed")
    a = r["dataset"]["assertions"]
    assert a["total"] == 7 and all(x["info"]["type"] == "CUSTOM" for x in a["assertions"])
    ids = sorted({c["value"] for x in a["assertions"] for c in x["info"]["customProperties"] if c["key"] == "dbt_unique_id"})
    assert any(i.startswith("test.learn_dbt.unique_orders_order_id") for i in ids) and any(i.startswith("test.learn_dbt.relationships_orders_customer") for i in ids)
    assert {e["result"]["type"] for x in a["assertions"] for e in x["runEvents"]["runEvents"]} == {"SUCCESS"}
    assert {"type": "ASSERTIONS", "status": "PASS"} in r["dataset"]["health"]
    assert gql(graph, 'query($u:String!){ dataset(urn:$u){ assertions(start:0,count:20){ total } } }', {"u": duck("orders")})["dataset"]["assertions"]["total"] == 0   # 단정은 dbt 엔터티에 붙는다
    r = gql(graph, 'query($u:String!){ dataset(urn:$u){ runs(start:0,count:3,direction:OUTGOING){ total runs{ urn state(startTimeMillis:0, endTimeMillis:9999999999999, limit:2){ status result{ resultType } } } } } }', {"u": dbt("orders")})
    runs = r["dataset"]["runs"]
    assert runs["total"] == 1 and runs["runs"][0]["urn"].startswith("urn:li:dataProcessInstance:") and [(s["status"], s["result"] and s["result"]["resultType"]) for s in runs["runs"][0]["state"]] == [("COMPLETE", "SUCCESS"), ("STARTED", None)]
    urns.append(runs["runs"][0]["urn"])
