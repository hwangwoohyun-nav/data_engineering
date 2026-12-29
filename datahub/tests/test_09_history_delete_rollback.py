"""notes/09-history-delete-rollback.md 의 증거: aspect 버전 이력과 timeline, soft/hard delete 의 의미, undo, 참조 정리, 매달린 참조, 인제스천 run 롤백."""
import time

import pymysql
import pytest
import requests

from conftest import GMS, MYSQL, SEARCH, cli, dataset_urn, gql, openapi, search_urns, unique, wait_for, wait_indexed
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.filters import RemovedStatusFilter
from datahub.metadata.schema_classes import (DatasetPropertiesClass, GlobalTagsClass, NumberTypeClass, OtherSchemaClass, OwnerClass,
                                             OwnershipClass, SchemaFieldClass, SchemaFieldDataTypeClass, SchemaMetadataClass, StatusClass,
                                             StringTypeClass, SystemMetadataClass, TagAssociationClass, UpstreamClass, UpstreamLineageClass)


def schema(*fields):
    return SchemaMetadataClass(schemaName="s", platform="urn:li:dataPlatform:learn", version=0, hash="", platformSchema=OtherSchemaClass(rawSchema=""),
                               fields=[SchemaFieldClass(fieldPath=f, type=SchemaFieldDataTypeClass(NumberTypeClass() if f == "id" else StringTypeClass()), nativeDataType=f) for f in fields])


def db_rows(urn):
    with pymysql.connect(**MYSQL) as conn, conn.cursor() as cur:
        cur.execute("SELECT aspect, version FROM metadata_aspect_v2 WHERE urn = %s ORDER BY aspect, version", (urn,))
        return cur.fetchall()


@pytest.fixture(scope="module")
def ds(graph, emitter, urns):
    p = unique("09")
    u = dataset_urn(f"{p}_ds")
    urns.append(u)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="v1")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="v2")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=OwnershipClass(owners=[OwnerClass(owner="urn:li:corpuser:datahub", type="DATAOWNER")])))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=schema("id")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=schema("id", "email")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=schema("email")))
    wait_indexed(graph, u)
    return p, u


def test_aspect_versions(ds):
    p, u = ds
    assert [r for r in db_rows(u) if r[0] in ("datasetProperties", "schemaMetadata")] == [("datasetProperties", 0), ("datasetProperties", 1), ("schemaMetadata", 0), ("schemaMetadata", 1), ("schemaMetadata", 2)]
    enc = requests.utils.quote(u, safe="")
    assert [openapi("GET", f"/v3/entity/dataset/{enc}/datasetProperties", params={"version": v}).json()["value"]["description"] for v in (0, 1, 2)] == ["v2", "v1", "v2"]   # 0=최신, 1=가장 오래된 것, 없는 버전은 최신
    assert openapi("GET", f"/v3/entity/dataset/{enc}/datasetProperties", params={"version": -1}).status_code == 404


def test_timeline_semantic_versions(ds):
    p, u = ds
    r = requests.get(f"{GMS}/openapi/timeline/v1/{requests.utils.quote(u, safe='')}", params={"categories": "TECHNICAL_SCHEMA", "start": 0, "end": int(time.time() * 1000) + 60_000}, timeout=30).json()
    assert [(t["semVer"], t["semVerChange"], [(e["operation"], e["parameters"]["fieldPath"]) for e in t["changeEvents"]]) for t in r] == [
        ("0.0.0-computed", "MINOR", [("ADD", "id")]), ("0.1.0-computed", "MINOR", [("ADD", "email")]), ("1.0.0-computed", "MAJOR", [("REMOVE", "id")])]   # 열 추가 MINOR, 삭제 MAJOR
    out = cli("timeline", "--urn", u, "--category", "technical_schema").stdout
    assert "0.1.0-computed" in out and "REMOVE TECHNICAL_SCHEMA" in out and "backwards incompatible" in out
    assert cli("timeline", "--urn", u, "--category", "technical_schema", "--start", "10minutesago", check=False).returncode == 1   # 도움말의 shorthand 는 1.9.0.8 에서 깨져 있다
    doc = cli("timeline", "--urn", u, "--category", "documentation").stdout
    assert "ADD DOCUMENTATION" in doc and "MODIFY DOCUMENTATION" in doc and "from 'v1' to 'v2'" in doc


def test_soft_delete_hides_but_keeps(graph, emitter, ds):
    p, u = ds
    out = cli("delete", "--urn", u, "--soft", "-f").stdout
    assert "Soft deleted 1 entities" in out
    assert graph.exists(u) is True and graph.get_aspect(u, StatusClass).removed is True
    assert graph.get_aspect(u, DatasetPropertiesClass).description == "v2"        # aspect 는 그대로
    wait_indexed(graph, u, present=False)                                         # 검색에선 빠진다
    assert u in list(graph.get_urns_by_filter(extraFilters=[{"field": "urn", "values": [u], "condition": "EQUAL"}], status=RemovedStatusFilter.ONLY_SOFT_DELETED))
    r = gql(graph, "query($u: String!) { dataset(urn: $u) { exists status { removed } properties { description } } }", {"u": u})["dataset"]
    assert r == {"exists": True, "status": {"removed": True}, "properties": {"description": "v2"}}   # GraphQL 로 직접 조회는 된다
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="v3")))
    time.sleep(2)
    assert graph.get_aspect(u, StatusClass).removed is True and u not in search_urns(graph, urn=u)   # 다른 aspect 를 다시 써도 살아나지 않는다
    assert cli("delete", "undo-by-filter", "--urn", u, "-f").returncode == 0
    assert graph.get_aspect(u, StatusClass).removed is False
    wait_indexed(graph, u)


def test_delete_references(graph, emitter, ds, urns):
    p, u = ds
    down = dataset_urn(f"{p}_down")
    urns.append(down)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=down, aspect=UpstreamLineageClass(upstreams=[UpstreamClass(dataset=u, type="TRANSFORMED")])))
    wait_for(lambda: "Found 1 references" in cli("delete", "references", "--urn", u, "--dry-run").stdout, what="reference found")
    r = cli("delete", "references", "--urn", u, "-f")
    assert "Deleted 1 references" in r.stderr and "DownstreamOf" in r.stdout and "upstreamLineage" in r.stdout   # 요약은 로그(stderr) 로
    assert graph.get_aspect(down, UpstreamLineageClass).upstreams == []           # 가리키던 쪽의 aspect 가 고쳐진다
    assert graph.exists(u) is True                                                # 엔터티 자체는 남는다


def test_aspect_delete_only_timeseries_in_cli(graph, ds):
    p, u = ds
    r = cli("delete", "--urn", u, "--aspect", "ownership", "--hard", "-f", check=False)
    assert r.returncode == 2 and "only supported for timeseries aspects" in r.stderr
    assert graph.get_aspect(u, OwnershipClass) is not None
    assert openapi("DELETE", f"/v3/entity/dataset/{requests.utils.quote(u, safe='')}/ownership").status_code == 200   # OpenAPI v3 는 된다 (02장)
    assert graph.get_aspect(u, OwnershipClass) is None


def test_hard_delete_leaves_dangling_references(graph, emitter, ds, urns):
    p, u = ds
    down = dataset_urn(f"{p}_down")
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=down, aspect=UpstreamLineageClass(upstreams=[UpstreamClass(dataset=u, type="TRANSFORMED")])))
    def edges():
        return requests.post(f"{SEARCH}/graph_service_v1/_search", json={"query": {"term": {"destination.urn": u}}}, timeout=10).json()["hits"]["total"]["value"]
    wait_for(lambda: edges() == 1, what="edge")
    out = cli("delete", "--urn", u, "--hard", "-f").stdout
    assert "Hard deleted 1 entities" in out
    assert db_rows(u) == () and graph.exists(u) is False
    wait_indexed(graph, u, present=False)
    assert [x.dataset for x in graph.get_aspect(down, UpstreamLineageClass).upstreams] == [u]   # 남은 쪽 aspect 는 손대지 않는다 (매달린 참조)
    wait_for(lambda: edges() == 0, what="incoming edges removed")                # 그래프 인덱스의 들어오는 엣지는 지워진다
    r = gql(graph, "query($u: String!) { dataset(urn: $u) { lineage(input: {direction: UPSTREAM, start: 0, count: 10}) { total relationships { entity { urn } } } } }", {"u": down})["dataset"]["lineage"]
    assert r["relationships"] == []                                               # 그래서 계보 조회엔 안 나오지만 aspect 를 다시 쓰면 엣지가 되살아난다


def test_rollback_ingestion_run(graph, emitter, urns):
    p = unique("09r")
    old, new = dataset_urn(f"{p}_old"), dataset_urn(f"{p}_new")
    tag = f"urn:li:tag:{p}"                                                       # 모듈 고유 태그 (이미 있는 태그면 run1 의 key 행이 안 생겨 수가 달라진다)
    urns.extend([old, new, tag])
    run0, run1 = f"{p}-run0", f"{p}-run1"
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=old, aspect=DatasetPropertiesClass(description="before"), systemMetadata=SystemMetadataClass(runId=run0)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=old, aspect=OwnershipClass(owners=[OwnerClass(owner="urn:li:corpuser:datahub", type="DATAOWNER")]), systemMetadata=SystemMetadataClass(runId=run0)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=old, aspect=DatasetPropertiesClass(description="after"), systemMetadata=SystemMetadataClass(runId=run1)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=old, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag=tag)]), systemMetadata=SystemMetadataClass(runId=run1)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=new, aspect=DatasetPropertiesClass(description="new"), systemMetadata=SystemMetadataClass(runId=run1)))
    wait_indexed(graph, new)
    rows = [l for l in cli("ingest", "list-runs", "0", "100").stdout.splitlines() if l.startswith("| ") and "runId" not in l]
    assert 1 <= len(rows) <= 10                                                                # 행 수 상위 10개 run 만 집계한 뒤 시각순: 작은 run 은 안 보인다 (pageSize 100 이어도)
    show = cli("ingest", "show", "--run-id", run1).stdout
    assert show.count(new) == 4 and show.count(old) == 2
    dry = cli("ingest", "rollback", "--run-id", run1, "--dry-run").stdout
    assert graph.get_aspect(old, DatasetPropertiesClass).description == "after"   # dry-run 은 바꾸지 않는다
    assert cli("ingest", "rollback", "--run-id", run1, "-f").returncode == 0
    wait_for(lambda: graph.get_aspect(old, DatasetPropertiesClass).description == "before", what="reverted")
    assert graph.get_aspect(old, GlobalTagsClass) is None                         # run1 이 새로 만든 aspect 는 지워지고
    assert graph.get_aspect(old, OwnershipClass) is not None                      # 다른 run 의 aspect 는 그대로
    assert graph.exists(new) is True and graph.get_aspect(new, StatusClass).removed is True   # run1 이 만든 엔터티는 soft delete (key 만 남는다)
    assert [r[0] for r in db_rows(new)] == ["datasetKey", "status"]
    assert [r for r in db_rows(old) if r[0] == "datasetProperties"] == [("datasetProperties", 0)]   # 이전 버전이 0 으로 승격, run1 행은 삭제
    assert new not in cli("ingest", "show", "--run-id", run1, check=False).stdout           # run1 의 행이 남지 않았다
    assert "rolled back 0 aspects" in cli("ingest", "rollback", "--run-id", run1, "-f").stdout   # 멱등
