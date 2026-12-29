"""notes/03-python-sdk.md 의 증거: SDK v2 엔터티 객체가 만드는 MCP, upsert/update/create/get/delete, resolve, search, 컨테이너·DataJob."""
import pytest

from conftest import unique, wait_indexed
from datahub.emitter.mcp_builder import DatabaseKey, SchemaKey
from datahub.errors import ItemNotFoundError, SdkUsageError
from datahub.metadata.schema_classes import (DatasetPropertiesClass, EditableDatasetPropertiesClass, NumberTypeClass,
                                             SchemaMetadataClass, StringTypeClass)
from datahub.metadata.urns import CorpUserUrn, TagUrn
from datahub.sdk import Container, DataFlow, DataJob, Dataset
from datahub.sdk._attribution import KnownAttribution, change_default_attribution
from datahub.sdk.search_filters import FilterDsl as F
from datahub.utilities.urns.error import InvalidUrnError


@pytest.fixture(scope="module")
def ds(client, graph, urns):
    d = Dataset(platform="learn", name=unique("03"), description="sdk ds", subtype="Table", custom_properties={"k": "v"},
                schema=[("id", "bigint"), ("email", "string", "mail addr")],
                tags=[TagUrn("pii"), "urn:li:tag:gold"], owners=[CorpUserUrn("datahub")])
    urns.append(str(d.urn))
    client.entities.upsert(d)
    return d


def test_dataset_object_emits_one_mcp_per_aspect(ds, graph):
    assert str(ds.urn).startswith("urn:li:dataset:(urn:li:dataPlatform:learn,learn_03_")
    assert sorted(m.aspectName for m in ds.as_mcps()) == sorted(
        ["dataPlatformInstance", "schemaMetadata", "editableDatasetProperties", "datasetProperties", "subTypes", "ownership", "globalTags"])
    assert all(m.changeType == "UPSERT" for m in ds.as_mcps())
    # description= 은 (SDK 기본 attribution 에서) editableDatasetProperties 로 간다. datasetProperties.description 은 비어 있다
    assert graph.get_aspect(str(ds.urn), EditableDatasetPropertiesClass).description == "sdk ds"
    assert graph.get_aspect(str(ds.urn), DatasetPropertiesClass).description is None
    assert graph.get_aspect(str(ds.urn), DatasetPropertiesClass).customProperties == {"k": "v"}
    sm = graph.get_aspect(str(ds.urn), SchemaMetadataClass)
    assert [(f.fieldPath, f.nativeDataType, type(f.type.type), f.description) for f in sm.fields] == [
        ("id", "bigint", NumberTypeClass, None), ("email", "string", StringTypeClass, "mail addr")]


def test_get_returns_typed_entity(ds, client):
    got = client.entities.get(ds.urn)
    assert isinstance(got, Dataset) and got.description == "sdk ds" and got.subtype == "Table"
    assert [str(t.tag) for t in got.tags] == ["urn:li:tag:pii", "urn:li:tag:gold"]
    assert [(str(o.owner), o.type) for o in got.owners] == [("urn:li:corpuser:datahub", "TECHNICAL_OWNER")]
    assert [(f.field_path, f.native_type, f.description) for f in got.schema] == [("id", "bigint", None), ("email", "string", "mail addr")]


def test_input_parsing():
    with pytest.raises(InvalidUrnError, match="Urns should start with 'urn:li:'"):
        Dataset(platform="learn", name="x", tags=["pii"])          # 태그는 urn 또는 TagUrn 만
    d = Dataset(platform="learn", name="x", owners=["datahub"])     # 소유자는 사용자 이름만 줘도 corpuser urn 으로
    assert [(str(o.owner), o.type) for o in d.owners] == [("urn:li:corpuser:datahub", "TECHNICAL_OWNER")]


def test_partial_upsert_keeps_other_aspects(ds, client, graph):
    partial = Dataset(platform="learn", name=ds.urn.name, description="only desc")
    assert sorted(m.aspectName for m in partial.as_mcps()) == ["dataPlatformInstance", "editableDatasetProperties"]
    client.entities.upsert(partial)
    got = client.entities.get(ds.urn)
    assert got.description == "only desc"
    assert [str(t.tag) for t in got.tags] == ["urn:li:tag:pii", "urn:li:tag:gold"] and len(got.schema) == 2   # 안 넣은 aspect 는 그대로


def test_ingestion_attribution_writes_dataset_properties(ds, client, graph):
    with change_default_attribution(KnownAttribution.INGESTION):
        ingested = Dataset(platform="learn", name=ds.urn.name, description="ingested desc")
        assert [m.aspectName for m in ingested.as_mcps()] == ["dataPlatformInstance", "datasetProperties"]
        client.entities.upsert(ingested)
    assert graph.get_aspect(str(ds.urn), DatasetPropertiesClass).description == "ingested desc"
    assert graph.get_aspect(str(ds.urn), EditableDatasetPropertiesClass).description == "only desc"   # 01장과 같은 분리


def test_update_re_emits_every_aspect(ds, client):
    got = client.entities.get(ds.urn)
    got.set_description("updated"); got.add_tag("urn:li:tag:extra")
    assert len(got.as_mcps()) >= 8   # 읽어 온 모든 aspect 를 UPSERT 로 다시 보낸다 (바뀐 것만이 아니다)
    client.entities.update(got)
    again = client.entities.get(ds.urn)
    assert again.description == "updated"
    assert [str(t.tag) for t in again.tags] == ["urn:li:tag:pii", "urn:li:tag:gold", "urn:li:tag:extra"]


def test_create_requires_absence(ds, client):
    with pytest.raises(SdkUsageError, match="already exists. Use client.entities.upsert"):
        client.entities.create(Dataset(platform="learn", name=ds.urn.name, description="dup"))


def test_resolve_user_by_display_name(client):
    assert str(client.resolve.user(name="DataHub")) == "urn:li:corpuser:datahub"   # displayName/fullName 으로 찾는다
    with pytest.raises(ItemNotFoundError, match="User with name datahub not found"):
        client.resolve.user(name="datahub")                                          # username 은 안 된다
    with pytest.raises(ItemNotFoundError):
        client.resolve.term(name="no-such-term")


def test_search_with_filter_dsl(ds, client, graph):
    wait_indexed(graph, str(ds.urn))
    found = [str(u) for u in client.search.get_urns(filter=F.and_(F.tag("urn:li:tag:pii"), F.platform("learn"), F.entity_type("dataset")))]
    assert str(ds.urn) in found
    assert str(ds.urn) not in [str(u) for u in client.search.get_urns(filter=F.and_(F.tag("urn:li:tag:nope"), F.platform("learn")))]


def test_containers_and_browse_path(client, graph, urns):
    dbkey = DatabaseKey(platform="learn", database=unique("03db"))
    schkey = SchemaKey(platform="learn", database=dbkey.database, schema="public")
    db = Container(dbkey, display_name="learn db", subtype="Database")
    sch = Container(schkey, display_name="public", subtype="Schema")
    table = Dataset(platform="learn", name=unique("03t"), parent_container=schkey, description="in container")
    urns.extend([str(table.urn), str(sch.urn), str(db.urn)])
    assert str(db.urn).startswith("urn:li:container:") and sch.parent_container == db.urn   # SchemaKey 가 부모를 안다
    assert sorted(m.aspectName for m in db.as_mcps()) == ["browsePathsV2", "containerProperties", "dataPlatformInstance", "subTypes"]
    for e in (db, sch, table):
        client.entities.upsert(e)
    raw = graph.get_entity_raw(str(table.urn), ["browsePathsV2", "container"])["aspects"]
    assert raw["container"]["value"] == {"container": str(sch.urn)}
    assert [p["urn"] for p in raw["browsePathsV2"]["value"]["path"]] == [str(db.urn), str(sch.urn)]   # 01장의 Default 대신 컨테이너 경로
    assert client.entities.get(table.urn).parent_container == sch.urn
    wait_indexed(graph, str(table.urn))
    assert str(table.urn) in [str(u) for u in client.search.get_urns(filter=F.container([sch.urn]))]


def test_dataflow_and_datajob(ds, client, graph, urns):
    flow = DataFlow(platform="airflow", name=unique("03flow"), description="flow")
    job = DataJob(name="task1", flow=flow, inlets=[ds.urn], outlets=[])
    urns.extend([str(job.urn), str(flow.urn)])
    assert str(flow.urn) == f"urn:li:dataFlow:(airflow,{flow.name},PROD)"
    assert str(job.urn) == f"urn:li:dataJob:({flow.urn},task1)"
    client.entities.upsert(flow); client.entities.upsert(job)
    got = client.entities.get(job.urn)
    assert [str(u) for u in got.inlets] == [str(ds.urn)] and got.outlets == []
    assert sorted(graph.get_entity_raw(str(job.urn))["aspects"]) == ["browsePathsV2", "dataJobInfo", "dataJobInputOutput", "dataJobKey", "dataPlatformInstance"]


def test_delete(client, graph, urns):
    d = Dataset(platform="learn", name=unique("03del"), description="bye")
    client.entities.upsert(d)
    client.entities.delete(d.urn, hard=True)
    assert graph.exists(str(d.urn)) is False
    with pytest.raises(SdkUsageError, match="does not exist"):
        client.entities.delete(d.urn, hard=True)           # check_exists=True 기본
    with pytest.raises(ItemNotFoundError):
        client.entities.get(d.urn)
