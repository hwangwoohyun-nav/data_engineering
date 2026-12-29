"""notes/06-lineage.md 의 증거: upstreamLineage/fineGrainedLineages, PATCH, 그래프 엣지, searchAcrossLineage, SDK lineage, DataJob 경유, SQL 파서, CLI."""
import os
import subprocess

import pytest
import requests

from conftest import GMS, ROOT, SEARCH, gql, unique, wait_for, wait_indexed
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (DataJobInputOutputClass, DatasetLineageTypeClass, DatasetPropertiesClass,
                                             FineGrainedLineageClass, FineGrainedLineageDownstreamTypeClass,
                                             FineGrainedLineageUpstreamTypeClass, QueryPropertiesClass, QuerySubjectsClass,
                                             UpstreamClass, UpstreamLineageClass)
from datahub.sdk import DataFlow, DataJob, Dataset
from datahub.specific.dataset import DatasetPatchBuilder
from datahub.sql_parsing.sqlglot_lineage import create_lineage_sql_parsed_result

LINEAGE_Q = """query($u: String!, $d: LineageDirection!, $skip: Boolean) {
  searchAcrossLineage(input: {urn: $u, direction: $d, query: "*", start: 0, count: 50, searchFlags: {skipCache: $skip}}) {
    total searchResults { entity { urn type } degree paths { path { urn } } } } }"""


def lineage(graph, urn, direction, skip_cache=True):
    """searchAcrossLineage. GMS 가 결과를 하루 동안 캐시하므로 계보를 바꾼 뒤엔 skipCache 가 필요하다 (test_lineage_search_cache)."""
    return gql(graph, LINEAGE_Q, {"u": urn, "d": direction, "skip": skip_cache})["searchAcrossLineage"]


def field(dataset_urn, column):
    return f"urn:li:schemaField:({dataset_urn},{column})"


def short(urn):
    return urn.split(".")[-1].split(",")[0]


@pytest.fixture(scope="module")
def chain(client, graph, urns):
    """raw → stg → mart 세 dataset (mysql 플랫폼: SQL 파서가 dialect 를 안다). 계보는 테스트가 붙인다."""
    db = unique("06")
    names = {n: f"urn:li:dataset:(urn:li:dataPlatform:mysql,{db}.{n},PROD)" for n in ("raw", "stg", "mart", "report")}
    for n, u in names.items():
        client.entities.upsert(Dataset(platform="mysql", name=f"{db}.{n}", schema=[("id", "int"), ("amount", "decimal"), ("total", "decimal")]))
        urns.append(u)
        wait_indexed(graph, u)
    return db, names


def test_upstream_lineage_aspect_and_graph_edges(graph, emitter, chain):
    db, n = chain
    raw, stg = n["raw"], n["stg"]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=stg, aspect=UpstreamLineageClass(
        upstreams=[UpstreamClass(dataset=raw, type=DatasetLineageTypeClass.TRANSFORMED)],
        fineGrainedLineages=[FineGrainedLineageClass(
            upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET, upstreams=[field(raw, "amount")],
            downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD, downstreams=[field(stg, "amount")], transformOperation="SUM")])))
    # 계보는 하류(stg) 의 upstreamLineage aspect 하나에 들어가고, 그래프 인덱스엔 DownstreamOf 엣지로 풀린다 (열 수준은 schemaField urn 엣지)
    def edges():
        hits = requests.post(f"{SEARCH}/graph_service_v1/_search", json={"query": {"term": {"source.urn": stg}}}, timeout=10).json()["hits"]["hits"]
        return sorted((h["_source"]["relationshipType"], h["_source"]["destination"]["urn"]) for h in hits)
    wait_for(lambda: len(edges()) == 2, what="DownstreamOf edges")
    assert edges() == [("DownstreamOf", raw), ("DownstreamOf", field(raw, "amount"))]


def test_patch_add_upstream_keeps_existing(graph, emitter, chain):
    db, n = chain
    stg, mart = n["stg"], n["mart"]
    for mcp in DatasetPatchBuilder(mart).add_upstream_lineage(UpstreamClass(dataset=stg, type=DatasetLineageTypeClass.TRANSFORMED)).build():
        emitter.emit(mcp)
    assert [u.dataset for u in graph.get_aspect(mart, UpstreamLineageClass).upstreams] == [stg]
    for mcp in DatasetPatchBuilder(mart).add_upstream_lineage(UpstreamClass(dataset=n["raw"], type=DatasetLineageTypeClass.COPY)).build():
        emitter.emit(mcp)
    assert sorted(u.dataset for u in graph.get_aspect(mart, UpstreamLineageClass).upstreams) == sorted([stg, n["raw"]])   # PATCH 는 덧붙인다
    for mcp in DatasetPatchBuilder(mart).remove_upstream_lineage(n["raw"]).build():
        emitter.emit(mcp)
    assert [u.dataset for u in graph.get_aspect(mart, UpstreamLineageClass).upstreams] == [stg]


def test_search_across_lineage_degrees_and_paths(graph, chain):
    db, n = chain
    r = wait_for(lambda: (x := lineage(graph, n["raw"], "DOWNSTREAM")) and x["total"] == 2 and x, what="2 downstream")
    assert {(short(s["entity"]["urn"]), s["degree"]) for s in r["searchResults"]} == {("stg", 1), ("mart", 2)}
    paths = {tuple(short(p["urn"]) for p in s["paths"][0]["path"]) for s in r["searchResults"]}
    assert paths == {("raw", "stg"), ("raw", "stg", "mart")}            # 경로까지 돌려준다
    r = lineage(graph, n["mart"], "UPSTREAM")
    assert {(short(s["entity"]["urn"]), s["degree"]) for s in r["searchResults"]} == {("stg", 1), ("raw", 2)}
    # 엔터티 자체의 lineage 필드는 1홉
    r = gql(graph, 'query($u: String!) { dataset(urn: $u) { lineage(input: {direction: UPSTREAM, start: 0, count: 10}) { total relationships { degree entity { urn } } } } }', {"u": n["mart"]})
    assert [(x["degree"], short(x["entity"]["urn"])) for x in r["dataset"]["lineage"]["relationships"]] == [(1, "stg")]


def test_sdk_get_lineage_and_column_lineage(client, graph, chain):
    db, n = chain
    res = client.lineage.get_lineage(source_urn=n["mart"], direction="upstream", max_hops=3)
    assert sorted((short(str(x.urn)), x.hops, x.type) for x in res) == [("raw", 2, "DATASET"), ("stg", 1, "DATASET")]
    assert [short(str(x.urn)) for x in client.lineage.get_lineage(source_urn=n["mart"], direction="upstream", max_hops=1)] == ["stg"]
    # 열 수준: transform 헬퍼가 fineGrainedLineages 와 query 엔터티를 함께 만든다
    client.lineage.add_dataset_transform_lineage(upstream=n["stg"], downstream=n["mart"], column_lineage={"total": ["amount"]},
                                                 transformation_text=f"INSERT INTO {db}.mart SELECT sum(amount) total FROM {db}.stg")
    ul = graph.get_aspect(n["mart"], UpstreamLineageClass)
    assert [(u.dataset, u.type) for u in ul.upstreams] == [(n["stg"], "TRANSFORMED")]
    assert [(f.upstreams, f.downstreams) for f in ul.fineGrainedLineages] == [([field(n["stg"], "amount")], [field(n["mart"], "total")])]
    query_urn = ul.upstreams[0].query
    assert query_urn.startswith("urn:li:query:") and ul.fineGrainedLineages[0].query == query_urn
    assert "sum(amount)" in graph.get_aspect(query_urn, QueryPropertiesClass).statement.value
    assert sorted(s.entity for s in graph.get_aspect(query_urn, QuerySubjectsClass).subjects) == sorted([n["stg"], n["mart"], field(n["stg"], "amount"), field(n["mart"], "total")])
    res = wait_for(lambda: (x := client.lineage.get_lineage(source_urn=field(n["raw"], "amount"), direction="downstream", max_hops=3)) and len(x) == 2 and x, what="column lineage")
    assert sorted((short(str(x.urn)), x.hops) for x in res) == [("mart", 2), ("stg", 1)]   # raw.amount → stg.amount → mart.total


def test_copy_lineage_auto_matches_columns_by_name(client, graph, chain):
    db, n = chain
    client.lineage.add_dataset_copy_lineage(upstream=n["raw"], downstream=n["report"], column_lineage="auto_fuzzy")
    ul = graph.get_aspect(n["report"], UpstreamLineageClass)
    assert [(u.dataset, u.type) for u in ul.upstreams] == [(n["raw"], "COPY")]
    assert sorted((f.upstreams[0], f.downstreams[0]) for f in ul.fineGrainedLineages) == sorted(
        (field(n["raw"], c), field(n["report"], c)) for c in ("id", "amount", "total"))   # 스키마에서 이름이 같은 열끼리


def test_sql_parser_infers_table_and_column_lineage(graph, client, chain):
    db, n = chain
    sql = f"INSERT INTO {db}.mart SELECT id, amount * 2 AS total FROM {db}.stg"
    res = create_lineage_sql_parsed_result(query=sql, default_db=None, platform="mysql", platform_instance=None, env="PROD", graph=graph)
    assert res.debug_info.error is None and res.query_type.value == "INSERT"
    assert res.in_tables == [n["stg"]] and res.out_tables == [n["mart"]]
    cols = {cl.downstream.column: ([u.column for u in cl.upstreams], cl.logic.is_direct_copy) for cl in res.column_lineage}
    assert cols == {"id": (["id"], True), "total": (["amount"], False)}     # 스키마를 graph 에서 읽어 열 계보까지
    res = create_lineage_sql_parsed_result(query=sql, default_db=None, platform="learn", platform_instance=None, env="PROD", graph=graph)
    assert "Unknown dialect" in str(res.debug_info.error) and res.in_tables == []   # 플랫폼이 sqlglot dialect 여야 한다
    assert client.lineage.infer_lineage_from_sql(query_text=sql, platform="mysql", env="PROD") is None
    ul = graph.get_aspect(n["mart"], UpstreamLineageClass)
    assert [u.dataset for u in ul.upstreams] == [n["stg"]]                      # 같은 상류는 합쳐지고
    assert sorted(f.downstreams[0] for f in ul.fineGrainedLineages) == sorted([field(n["mart"], "id"), field(n["mart"], "total"), field(n["mart"], "total")])
    assert len({f.query for f in ul.fineGrainedLineages}) == 2                  # 열 계보는 query 마다 덧붙는다 (total 이 두 번)


def test_datajob_lineage_goes_through_the_job(client, graph, chain, urns):
    db, n = chain
    flow = DataFlow(platform="airflow", name=f"{db}_flow", env="PROD")
    job = DataJob(name="t1", flow=flow)
    client.entities.upsert(flow)
    client.entities.upsert(job)
    urns.extend([str(job.urn), str(flow.urn)])
    client.lineage.add_datajob_lineage(datajob=job.urn, upstreams=[n["mart"]], downstreams=[n["report"]])
    io = graph.get_aspect(str(job.urn), DataJobInputOutputClass)
    assert io.inputDatasets == [] and [e.destinationUrn for e in io.inputDatasetEdges] == [n["mart"]]   # 요즘은 *Edges 필드에 쓴다
    assert [e.destinationUrn for e in io.outputDatasetEdges] == [n["report"]]
    r = wait_for(lambda: (x := lineage(graph, n["mart"], "DOWNSTREAM")) and x["total"] == 2 and x, what="job lineage")
    got = {(s["entity"]["type"], s["degree"], tuple(p["urn"].split(":")[2] for p in s["paths"][0]["path"])) for s in r["searchResults"]}
    assert got == {("DATA_JOB", 1, ("dataset", "dataJob")), ("DATASET", 2, ("dataset", "dataJob", "dataset"))}   # job 이 한 홉을 차지한다
    got = sorted((x.type, x.hops) for x in client.lineage.get_lineage(source_urn=n["report"], direction="upstream", max_hops=2))
    assert got == [("DATASET", 1), ("DATASET", 2), ("DATA_JOB", 1)]      # raw(copy, 1홉) + job(1홉) + mart(job 너머 2홉)


def test_cli_lineage(chain):
    db, n = chain
    env = {**os.environ, "DATAHUB_GMS_URL": GMS}
    out = subprocess.run(["uv", "run", "datahub", "lineage", "--urn", n["mart"], "--direction", "upstream", "--hops", "3"],
                         capture_output=True, text=True, cwd=ROOT, env=env, check=True).stdout
    assert "Upstream lineage: 2 entities" in out
    rows = [line.split() for line in out.splitlines() if line.startswith(("1 ", "2 "))]
    assert [(r[0], r[1], r[2], r[3]) for r in rows] == [("1", "DATASET", "mysql", f"{db}.stg"), ("2", "DATASET", "mysql", f"{db}.raw")]


def test_lineage_search_cache(graph, emitter, chain, urns):
    """searchAcrossLineage 는 (urn, 방향, 질의) 별로 하루(cache.search.lineage.ttlSeconds) 캐시된다 → 계보를 바꿔도 옛 결과."""
    db, n = chain
    a, b, c = (f"urn:li:dataset:(urn:li:dataPlatform:mysql,{db}.cache_{x},PROD)" for x in "abc")
    for u in (a, b, c):   # 결과에 나오려면 상대 엔터티가 검색 인덱스에 있어야 한다
        urns.append(u)
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="cache")))
        wait_indexed(graph, u)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=a, aspect=UpstreamLineageClass(upstreams=[UpstreamClass(dataset=b, type=DatasetLineageTypeClass.COPY)])))
    wait_for(lambda: lineage(graph, a, "UPSTREAM")["total"] == 1, what="first edge")
    assert [short(s["entity"]["urn"]) for s in lineage(graph, a, "UPSTREAM", skip_cache=False)["searchResults"]] == ["cache_b"]   # 캐시에 들어간다
    for mcp in DatasetPatchBuilder(a).add_upstream_lineage(UpstreamClass(dataset=c, type=DatasetLineageTypeClass.COPY)).build():
        emitter.emit(mcp)
    fresh = wait_for(lambda: (x := lineage(graph, a, "UPSTREAM")) and x["total"] == 2 and x, what="fresh lineage")
    assert sorted(short(s["entity"]["urn"]) for s in fresh["searchResults"]) == ["cache_b", "cache_c"]
    assert [short(s["entity"]["urn"]) for s in lineage(graph, a, "UPSTREAM", skip_cache=False)["searchResults"]] == ["cache_b"]   # 여전히 옛 결과
    from datahub.sdk import DataHubClient
    assert sorted(short(str(x.urn)) for x in DataHubClient(graph=graph).lineage.get_lineage(source_urn=a, direction="upstream")) == ["cache_b", "cache_c"]   # scroll 기반 SDK 는 캐시 없음


def test_remove_lineage(graph, emitter, chain):
    db, n = chain
    for mcp in DatasetPatchBuilder(n["mart"]).remove_upstream_lineage(n["stg"]).build():
        emitter.emit(mcp)
    ul = graph.get_aspect(n["mart"], UpstreamLineageClass)
    assert ul.upstreams == [] and len(ul.fineGrainedLineages) == 3     # PATCH remove 는 테이블 항목만 지우고 열 계보는 남긴다
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=n["mart"], aspect=UpstreamLineageClass(upstreams=[])))   # 통째로 비운다
    assert graph.get_aspect(n["mart"], UpstreamLineageClass).fineGrainedLineages is None
    wait_for(lambda: gql(graph, 'query($u: String!) { dataset(urn: $u) { lineage(input: {direction: UPSTREAM, start: 0, count: 10}) { total } } }', {"u": n["mart"]})["dataset"]["lineage"]["total"] == 0,
             what="graph edges removed")
