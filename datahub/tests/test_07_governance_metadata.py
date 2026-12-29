"""notes/07-governance-metadata.md 의 증거: 소유자/소유 유형, 태그(엔터티·열), 용어집 계층·관련 용어, 도메인, deprecation/링크/customProperties,
structured properties(정의·검증·검색), Data Product, 거버넌스 메타데이터의 검색 필터와 그래프 관계, UI 뮤테이션의 검증."""
import pytest
import requests

from conftest import SEARCH, dataset_urn, gql, ui_gql, unique, wait_for, wait_indexed
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (AuditStampClass, DataProductAssociationClass, DataProductPropertiesClass,
                                             DatasetPropertiesClass, DeprecationClass, DomainPropertiesClass, DomainsClass,
                                             EditableSchemaMetadataClass, GlobalTagsClass, GlossaryNodeInfoClass,
                                             GlossaryRelatedTermsClass, GlossaryTermAssociationClass, GlossaryTermInfoClass,
                                             GlossaryTermsClass, InstitutionalMemoryClass, InstitutionalMemoryMetadataClass,
                                             OwnerClass, OwnershipClass, OwnershipTypeClass, OwnershipTypeInfoClass,
                                             PropertyValueClass, StructuredPropertiesClass, StructuredPropertyDefinitionClass,
                                             StructuredPropertyValueAssignmentClass, TagAssociationClass, TagPropertiesClass)
from datahub.sdk import Container, Dataset
from datahub.sdk.container import ContainerKey
from datahub.specific.dataset import DatasetPatchBuilder

STAMP = AuditStampClass(time=0, actor="urn:li:corpuser:datahub")
REL_Q = """query($u: String!, $t: [String!]!, $d: RelationshipDirection!) {
  entity(urn: $u) { relationships(input: {types: $t, direction: $d}) { total relationships { type entity { urn } } } } }"""
FILTER_Q = 'query($f: [AndFilterInput!]) { searchAcrossEntities(input: {query: "*", types: [DATASET], orFilters: $f, count: 10}) { total searchResults { entity { urn } } } }'


def related(graph, urn, rel_type, direction):
    return wait_for(lambda: (r := gql(graph, REL_Q, {"u": urn, "t": [rel_type], "d": direction})["entity"]["relationships"])["total"]
                    and sorted(x["entity"]["urn"] for x in r["relationships"]), what=f"{rel_type} {direction} of {urn}")


def filtered(graph, field, values, condition="EQUAL"):
    r = gql(graph, FILTER_Q, {"f": [{"and": [{"field": field, "values": values, "condition": condition}]}]})["searchAcrossEntities"]
    return sorted(s["entity"]["urn"] for s in r["searchResults"])


@pytest.fixture(scope="module")
def ctx(client, graph, emitter, urns):
    """dataset 하나와 그에 붙일 거버넌스 엔터티들의 urn. 엔터티는 각 테스트가 만든다."""
    p = unique("07")
    u = dataset_urn(f"{p}_ds")
    client.entities.upsert(Dataset(platform="learn", name=f"{p}_ds", schema=[("id", "int"), ("email", "string")]))
    wait_indexed(graph, u)
    names = dict(p=p, ds=u, tag=f"urn:li:tag:{p}_pii", term=f"urn:li:glossaryTerm:{p}_email", term2=f"urn:li:glossaryTerm:{p}_contact",
                 node=f"urn:li:glossaryNode:{p}_node", domain=f"urn:li:domain:{p}_finance", sub=f"urn:li:domain:{p}_ap",
                 otype=f"urn:li:ownershipType:{p}_steward", sp=f"urn:li:structuredProperty:{p}.retention_days", dp=f"urn:li:dataProduct:{p}_dp")
    urns.extend(v for k, v in names.items() if k != "p")
    return names


def test_tag_association_does_not_create_the_tag(graph, emitter, ctx):
    u, tag = ctx["ds"], ctx["tag"]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag=tag)])))
    assert graph.exists(tag) is False                                   # REST 는 없는 태그 urn 도 붙여 준다 (참조만)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=tag, aspect=TagPropertiesClass(name=f"{ctx['p']}_pii", description="개인정보", colorHex="#ff0000")))
    assert sorted(graph.get_entity_raw(tag)["aspects"]) == ["tagKey", "tagProperties"]
    assert related(graph, tag, "TaggedWith", "INCOMING") == [u]
    # 열 태그는 editableSchemaMetadata 에 (schemaMetadata 는 인제스천 소유)
    for mcp in DatasetPatchBuilder(u).for_field("email").add_tag(TagAssociationClass(tag=tag)).parent().build():
        emitter.emit(mcp)
    info = graph.get_aspect(u, EditableSchemaMetadataClass).editableSchemaFieldInfo
    assert [(f.fieldPath, [t.tag for t in f.globalTags.tags]) for f in info] == [("email", [tag])]
    wait_for(lambda: filtered(graph, "fieldTags", [tag]) == [u], what="fieldTags filter")
    assert filtered(graph, "tags", [tag]) == [u]


def test_ui_mutation_validates_tag_exists(ui, graph, ctx):
    u = ctx["ds"]
    r = ui_gql(ui, "mutation($u: String!, $t: String!) { addTag(input: {tagUrn: $t, resourceUrn: $u}) }", {"u": u, "t": f"urn:li:tag:{ctx['p']}_nope"})
    assert r["errors"][0]["extensions"]["code"] == 400 and "does not exist" in r["errors"][0]["message"]   # UI/GraphQL 뮤테이션은 존재를 검사한다
    r = ui_gql(ui, "mutation($u: String!, $t: String!) { addTag(input: {tagUrn: $t, resourceUrn: $u, subResourceType: DATASET_FIELD, subResource: \"id\"}) }",
               {"u": u, "t": ctx["tag"]})
    assert r["data"]["addTag"] is True
    info = graph.get_aspect(u, EditableSchemaMetadataClass).editableSchemaFieldInfo
    assert sorted(f.fieldPath for f in info) == ["email", "id"]


def test_glossary_hierarchy_and_related_terms(graph, emitter, ctx):
    u, term, term2, node = ctx["ds"], ctx["term"], ctx["term2"], ctx["node"]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=node, aspect=GlossaryNodeInfoClass(name="PII Terms", definition="개인정보 용어")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=term, aspect=GlossaryTermInfoClass(name="Email", definition="이메일 주소", termSource="INTERNAL", parentNode=node)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=term2, aspect=GlossaryTermInfoClass(name="Contact", definition="연락처", termSource="INTERNAL")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=term, aspect=GlossaryRelatedTermsClass(isRelatedTerms=[term2])))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlossaryTermsClass(terms=[GlossaryTermAssociationClass(urn=term)], auditStamp=STAMP)))
    assert related(graph, node, "IsPartOf", "INCOMING") == [term]        # parentNode → IsPartOf
    assert related(graph, term, "IsA", "OUTGOING") == [term2]            # isRelatedTerms → IsA (hasRelatedTerms 는 HasA)
    assert related(graph, term, "TermedWith", "INCOMING") == [u]
    r = gql(graph, "query($u: String!) { glossaryTerm(urn: $u) { name hierarchicalName parentNodes { nodes { urn } } properties { definition termSource } } }", {"u": term})["glossaryTerm"]
    assert r["parentNodes"]["nodes"] == [{"urn": node}] and r["properties"]["definition"] == "이메일 주소"
    assert r["name"] == f"{ctx['p']}_email" and r["hierarchicalName"] == f"{ctx['p']}_email"   # name 은 urn 의 id, 표시 이름은 properties.name
    wait_for(lambda: filtered(graph, "glossaryTerms", [term]) == [u], what="glossaryTerms filter")


def test_ownership_types(graph, emitter, ctx):
    u, ot = ctx["ds"], ctx["otype"]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=ot, aspect=OwnershipTypeInfoClass(name="Steward", description="데이터 스튜어드", created=STAMP, lastModified=STAMP)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=OwnershipClass(owners=[OwnerClass(owner="urn:li:corpuser:datahub", type=OwnershipTypeClass.TECHNICAL_OWNER)])))
    for mcp in DatasetPatchBuilder(u).add_owner(OwnerClass(owner="urn:li:corpuser:datahub", type=OwnershipTypeClass.CUSTOM, typeUrn=ot)).build():
        emitter.emit(mcp)
    owners = graph.get_aspect(u, OwnershipClass).owners
    assert [(o.type, o.typeUrn) for o in owners] == [("TECHNICAL_OWNER", None), ("CUSTOM", ot)]   # 같은 사람이라도 유형이 다르면 둘
    for mcp in DatasetPatchBuilder(u).add_owner(OwnerClass(owner="urn:li:corpuser:datahub", type=OwnershipTypeClass.TECHNICAL_OWNER)).build():
        emitter.emit(mcp)
    assert len(graph.get_aspect(u, OwnershipClass).owners) == 2          # 같은 (owner, type) 은 중복되지 않는다
    r = gql(graph, "query($u: String!) { dataset(urn: $u) { ownership { owners { type ownershipType { urn info { name } } } } } }", {"u": u})
    # GraphQL 은 내장 유형도 ownershipType 엔터티(urn:li:ownershipType:__system__technical_owner) 로 풀어 준다
    assert [(o["type"], o["ownershipType"]["urn"], o["ownershipType"]["info"]["name"]) for o in r["dataset"]["ownership"]["owners"]] == [
        ("TECHNICAL_OWNER", "urn:li:ownershipType:__system__technical_owner", "Technical Owner"), ("CUSTOM", ot, "Steward")]
    wait_for(lambda: filtered(graph, "owners", ["urn:li:corpuser:datahub"]) and u in filtered(graph, "owners", ["urn:li:corpuser:datahub"]), what="owners filter")


def test_domains(graph, emitter, ctx):
    u, dom, sub = ctx["ds"], ctx["domain"], ctx["sub"]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=dom, aspect=DomainPropertiesClass(name="Finance", description="재무")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=sub, aspect=DomainPropertiesClass(name="AP", parentDomain=dom)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DomainsClass(domains=[dom])))
    assert related(graph, dom, "IsPartOf", "INCOMING") == [sub]          # 하위 도메인
    assert related(graph, dom, "AssociatedWith", "INCOMING") == [u]
    wait_for(lambda: filtered(graph, "domains", [dom]) == [u], what="domains filter")
    r = gql(graph, 'query($u: String!) { domain(urn: $u) { properties { name } entities(input: {query: "*", start: 0, count: 10}) { total } children: relationships(input: {types: ["IsPartOf"], direction: INCOMING}) { total } } }', {"u": dom})["domain"]
    assert r["entities"]["total"] == 1 and r["children"]["total"] == 1
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DomainsClass(domains=[dom, sub])))   # REST 는 둘도 받는다 (UI 는 하나만)
    assert graph.get_aspect(u, DomainsClass).domains == [dom, sub]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DomainsClass(domains=[dom])))


def test_deprecation_links_custom_properties(graph, emitter, ctx):
    u = ctx["ds"]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DeprecationClass(deprecated=True, note="v2 를 쓰세요", actor="urn:li:corpuser:datahub", decommissionTime=1800000000000)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=InstitutionalMemoryClass(elements=[InstitutionalMemoryMetadataClass(url="https://example.com/runbook", description="runbook", createStamp=STAMP)])))
    for mcp in DatasetPatchBuilder(u).add_custom_property("tier", "gold").add_custom_property("team", "data").build():
        emitter.emit(mcp)
    assert graph.get_aspect(u, DatasetPropertiesClass).customProperties == {"tier": "gold", "team": "data"}   # PATCH 라 기존 속성에 더해진다
    r = gql(graph, "query($u: String!) { dataset(urn: $u) { deprecation { deprecated note decommissionTime } institutionalMemory { elements { url description } } properties { customProperties { key value } } } }", {"u": u})["dataset"]
    assert r["deprecation"] == {"deprecated": True, "note": "v2 를 쓰세요", "decommissionTime": 1800000000000}
    assert r["institutionalMemory"]["elements"] == [{"url": "https://example.com/runbook", "description": "runbook"}]
    wait_for(lambda: u in filtered(graph, "deprecated", ["true"]), what="deprecated filter")
    assert filtered(graph, "customProperties", ["tier=gold"]) == [u]    # customProperties 는 "키=값" 문자열로 색인된다


def test_structured_properties(graph, emitter, client, ctx, urns):
    u, sp, p = ctx["ds"], ctx["sp"], ctx["p"]
    qn = f"{p}.retention_days"
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=sp, aspect=StructuredPropertyDefinitionClass(
        qualifiedName=qn, displayName="Retention Days", valueType="urn:li:dataType:datahub.number", cardinality="SINGLE",
        entityTypes=["urn:li:entityType:datahub.dataset"], allowedValues=[PropertyValueClass(value=30.0), PropertyValueClass(value=90.0)])))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=StructuredPropertiesClass(properties=[StructuredPropertyValueAssignmentClass(propertyUrn=sp, values=[90.0])])))
    assert [(x.propertyUrn, x.values) for x in graph.get_aspect(u, StructuredPropertiesClass).properties] == [(sp, [90.0])]
    for bad in ([45.0], ["90"], [30.0, 90.0]):     # 허용값 밖, 타입 불일치, SINGLE 에 둘
        with pytest.raises(Exception, match="Failed to validate MCP"):
            emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=StructuredPropertiesClass(properties=[StructuredPropertyValueAssignmentClass(propertyUrn=sp, values=bad)])))
    with pytest.raises(Exception, match="Failed to validate MCP"):       # 정의의 valueType 은 바꿀 수 없다
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=sp, aspect=StructuredPropertyDefinitionClass(qualifiedName=qn, valueType="urn:li:dataType:datahub.string", cardinality="SINGLE", entityTypes=["urn:li:entityType:datahub.dataset"])))
    with pytest.raises(Exception, match="Failed to validate MCP"):       # 정의되지 않은 property 는 거부
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=StructuredPropertiesClass(properties=[StructuredPropertyValueAssignmentClass(propertyUrn=f"urn:li:structuredProperty:{p}.nope", values=[1.0])])))
    cont = Container(ContainerKey(platform="learn", database=f"{p}_db"), display_name="db")   # entityTypes=[dataset] 인데 container 에 붙이면?
    client.entities.upsert(cont)
    urns.append(str(cont.urn))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=str(cont.urn), aspect=StructuredPropertiesClass(properties=[StructuredPropertyValueAssignmentClass(propertyUrn=sp, values=[90.0])])))
    assert graph.get_aspect(str(cont.urn), StructuredPropertiesClass).properties[0].values == [90.0]   # 쓰기에서 entityTypes 는 검사하지 않는다 (UI 표시용)
    wait_for(lambda: filtered(graph, f"structuredProperties.{qn}", ["90"]) == [u], what="structured property filter")
    assert filtered(graph, f"structuredProperties.{qn}", ["50"], "GREATER_THAN") == [u]       # 숫자 범위 필터
    assert filtered(graph, f"structuredProperties.{qn}", ["100"], "GREATER_THAN") == []
    doc = requests.get(f"{SEARCH}/datasetindex_v2/_search", params={"q": f'urn:"{u}"'}, timeout=10).json()["hits"]["hits"][0]["_source"]
    assert doc[f"structuredProperties.{qn.replace('.', '_')}"] == [90.0] or doc.get(f"structuredProperties.{qn}") == [90.0]
    r = gql(graph, "query($u: String!) { dataset(urn: $u) { structuredProperties { properties { structuredProperty { definition { displayName } } values { ... on NumberValue { numberValue } } } } } }", {"u": u})
    assert r["dataset"]["structuredProperties"]["properties"] == [{"structuredProperty": {"definition": {"displayName": "Retention Days"}}, "values": [{"numberValue": 90.0}]}]


def test_data_product(graph, emitter, ui, ctx):
    u, dp, dom = ctx["ds"], ctx["dp"], ctx["domain"]
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=dp, aspect=DataProductPropertiesClass(name="Finance DP", description="재무 데이터 프로덕트",
                                                                                                 assets=[DataProductAssociationClass(destinationUrn=u, sourceUrn=dp)])))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=dp, aspect=DomainsClass(domains=[dom])))
    wait_indexed(graph, dp)
    assert related(graph, dp, "DataProductContains", "OUTGOING") == [u]   # 자산 목록은 데이터 프로덕트 쪽 aspect 에 있다
    wait_for(lambda: filtered(graph, "dataProduct", [dp]) == [u], what="dataProduct filter")   # 인덱스 필드는 단수 dataProduct
    r = gql(graph, 'query($u: String!) { dataProduct(urn: $u) { properties { name numAssets } domain { domain { urn } } entities(input: {query: "*", start: 0, count: 10}) { total searchResults { entity { urn } } } } }', {"u": dp})["dataProduct"]
    assert r["properties"] == {"name": "Finance DP", "numAssets": 1} and r["domain"]["domain"]["urn"] == dom
    assert [s["entity"]["urn"] for s in r["entities"]["searchResults"]] == [u]
    r = ui_gql(ui, "mutation($u: String!) { batchSetDataProduct(input: {dataProductUrn: null, resourceUrns: [$u]}) }", {"u": u})
    assert r["data"]["batchSetDataProduct"] is True
    assert graph.get_aspect(dp, DataProductPropertiesClass).assets == []
