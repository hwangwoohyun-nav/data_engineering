"""notes/08-data-quality.md 의 증거: datasetProfile/operation timeseries 조회, assertion 엔터티 + assertionRunEvent 와 health,
incident(REST 와 GraphQL 뮤테이션), 품질 신호의 검색 인덱스 필드."""
import time

import pytest
import requests

from conftest import GMS, SEARCH, dataset_urn, gql, ui_gql, unique, wait_for, wait_indexed
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (AssertionInfoClass, AssertionResultClass, AssertionResultTypeClass, AssertionRunEventClass,
                                             AssertionRunStatusClass, AssertionStdAggregationClass, AssertionStdOperatorClass,
                                             AssertionStdParameterClass, AssertionStdParametersClass, AssertionStdParameterTypeClass,
                                             AssertionTypeClass, AuditStampClass, DataPlatformInstanceClass, DatasetAssertionInfoClass,
                                             DatasetAssertionScopeClass, DatasetFieldProfileClass, DatasetProfileClass,
                                             FreshnessAssertionInfoClass, FreshnessAssertionScheduleClass, FreshnessAssertionScheduleTypeClass,
                                             FreshnessAssertionTypeClass, FixedIntervalScheduleClass, CalendarIntervalClass,
                                             IncidentInfoClass, IncidentSourceClass, IncidentSourceTypeClass, IncidentStateClass,
                                             IncidentStatusClass, IncidentTypeClass, OperationClass, OperationTypeClass)
from datahub.sdk import Dataset

NOW = int(time.time() * 1000)
HOUR = 3600 * 1000


@pytest.fixture(scope="module")
def ds(client, graph, urns):
    p = unique("08")
    u = dataset_urn(f"{p}_ds")
    client.entities.upsert(Dataset(platform="learn", name=f"{p}_ds", schema=[("id", "int"), ("amount", "decimal")]))
    urns.append(u)
    wait_indexed(graph, u)
    return p, u


def test_profile_history_is_timeseries(graph, emitter, ds):
    p, u = ds
    for i, (rows, t) in enumerate([(100, NOW - 2 * HOUR), (150, NOW - HOUR), (120, NOW)]):
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetProfileClass(
            timestampMillis=t, rowCount=rows, columnCount=2,
            fieldProfiles=[DatasetFieldProfileClass(fieldPath="amount", nullCount=i, uniqueCount=rows - 1, min="1", max="99", mean="50")])))
    with pytest.raises(TypeError, match="timeseries"):
        graph.get_aspect(u, DatasetProfileClass)                    # versioned 용 getter 로는 못 읽는다
    wait_for(lambda: len(graph.get_timeseries_values(u, DatasetProfileClass, filter={}, limit=10)) == 3, what="3 profiles")
    assert graph.get_latest_timeseries_value(u, DatasetProfileClass, filter_criteria_map={}).rowCount == 120
    assert [x.rowCount for x in graph.get_timeseries_values(u, DatasetProfileClass, filter={}, limit=10)] == [120, 150, 100]   # 최신순
    r = gql(graph, "query($u: String!, $s: Long) { dataset(urn: $u) { datasetProfiles(limit: 10, startTimeMillis: $s) { timestampMillis rowCount fieldProfiles { fieldPath nullCount } } } }",
            {"u": u, "s": NOW - HOUR - 60_000})["dataset"]["datasetProfiles"]
    assert [x["rowCount"] for x in r] == [120, 150] and r[0]["fieldProfiles"] == [{"fieldPath": "amount", "nullCount": 2}]   # 시간 범위 필터
    r = requests.post(f"{GMS}/aspects?action=getTimeseriesAspectValues", json={"urn": u, "entity": "dataset", "aspect": "datasetProfile", "limit": 10}, timeout=30)
    assert len(r.json()["value"]["values"]) == 3                     # rest.li 원시 API
    assert f"dataset_datasetprofileaspect_v1" in requests.get(f"{SEARCH}/_cat/indices?h=index", timeout=10).text   # 저장소는 OpenSearch 전용 인덱스
    doc = wait_for(lambda: (d := requests.get(f"{SEARCH}/datasetindex_v2/_search", params={"q": f'urn:"{u}"'}, timeout=10).json()["hits"]["hits"][0]["_source"]) and d.get("rowCount") == 120 and d, what="rowCount indexed")
    assert doc["hasRowCount"] is True                                # 최신 프로파일의 rowCount 가 검색 문서로
    assert u in search_rows_gt(graph, 110) and u not in search_rows_gt(graph, 130)


def search_rows_gt(graph, n):
    r = gql(graph, 'query($f: [AndFilterInput!]) { searchAcrossEntities(input: {query: "*", types: [DATASET], orFilters: $f, count: 50}) { searchResults { entity { urn } } } }',
            {"f": [{"and": [{"field": "rowCount", "values": [str(n)], "condition": "GREATER_THAN"}]}]})
    return [s["entity"]["urn"] for s in r["searchAcrossEntities"]["searchResults"]]


def test_operation_reports_last_update(graph, emitter, ds):
    p, u = ds
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=OperationClass(
        timestampMillis=NOW, lastUpdatedTimestamp=NOW - 1000, operationType=OperationTypeClass.INSERT, actor="urn:li:corpuser:datahub", numAffectedRows=5)))
    r = wait_for(lambda: gql(graph, "query($u: String!) { dataset(urn: $u) { operations(limit: 5) { operationType numAffectedRows lastUpdatedTimestamp } } }", {"u": u})["dataset"]["operations"], what="operation")
    assert r == [{"operationType": "INSERT", "numAffectedRows": 5, "lastUpdatedTimestamp": NOW - 1000}]
    doc = wait_for(lambda: (d := requests.get(f"{SEARCH}/datasetindex_v2/_search", params={"q": f'urn:"{u}"'}, timeout=10).json()["hits"]["hits"][0]["_source"]) and "lastOperationTime" in d and d, what="lastOperationTime")
    assert doc["lastOperationTime"] == NOW - 1000                     # 검색 문서엔 lastUpdatedTimestamp 가 들어간다 (timestampMillis 아님)


def test_assertion_and_run_events_drive_health(graph, emitter, ds, urns):
    p, u = ds
    a = f"urn:li:assertion:{p}_rowcount"
    fresh = f"urn:li:assertion:{p}_fresh"
    urns.extend([a, fresh])
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=a, aspect=AssertionInfoClass(
        type=AssertionTypeClass.DATASET, description="행 수 > 100", customProperties={"suite": "basic"},
        datasetAssertion=DatasetAssertionInfoClass(dataset=u, scope=DatasetAssertionScopeClass.DATASET_ROWS, operator=AssertionStdOperatorClass.GREATER_THAN,
                                                   aggregation=AssertionStdAggregationClass.ROW_COUNT, nativeType="row_count_gt", nativeParameters={"threshold": "100"},
                                                   parameters=AssertionStdParametersClass(value=AssertionStdParameterClass(value="100", type=AssertionStdParameterTypeClass.NUMBER))))))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=a, aspect=DataPlatformInstanceClass(platform="urn:li:dataPlatform:great-expectations")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=fresh, aspect=AssertionInfoClass(
        type=AssertionTypeClass.FRESHNESS,
        freshnessAssertion=FreshnessAssertionInfoClass(type=FreshnessAssertionTypeClass.DATASET_CHANGE, entity=u,
                                                       schedule=FreshnessAssertionScheduleClass(type=FreshnessAssertionScheduleTypeClass.FIXED_INTERVAL,
                                                                                                fixedInterval=FixedIntervalScheduleClass(unit=CalendarIntervalClass.HOUR, multiple=6))))))
    for i, (t, res) in enumerate([(NOW - HOUR, AssertionResultTypeClass.SUCCESS), (NOW, AssertionResultTypeClass.FAILURE)]):
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=a, aspect=AssertionRunEventClass(
            timestampMillis=t, assertionUrn=a, asserteeUrn=u, runId=f"run-{i}", status=AssertionRunStatusClass.COMPLETE,
            result=AssertionResultClass(type=res, actualAggValue=120, nativeResults={"observed": "120"}))))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=fresh, aspect=AssertionRunEventClass(
        timestampMillis=NOW, assertionUrn=fresh, asserteeUrn=u, runId="f-0", status=AssertionRunStatusClass.COMPLETE, result=AssertionResultClass(type=AssertionResultTypeClass.SUCCESS))))
    Q = """query($u: String!) { dataset(urn: $u) {
      assertions(start: 0, count: 10) { total assertions { urn info { type description datasetAssertion { scope operator aggregation parameters { value { value type } } }
        freshnessAssertion { type schedule { type fixedInterval { unit multiple } } } }
        runEvents(status: COMPLETE, limit: 5) { total failed succeeded runEvents { timestampMillis runId result { type actualAggValue } } } } }
      health { type status message causes } } }"""
    def linked():
        x = gql(graph, Q, {"u": u})["dataset"]
        return x if x["assertions"]["total"] == 2 and all(y["runEvents"]["total"] > 0 for y in x["assertions"]["assertions"]) else None   # 실행 이벤트(timeseries) 인덱스도 비동기
    r = wait_for(linked, what="2 assertions linked with run events")
    by = {x["urn"]: x for x in r["assertions"]["assertions"]}
    assert by[a]["info"]["datasetAssertion"] == {"scope": "DATASET_ROWS", "operator": "GREATER_THAN", "aggregation": "ROW_COUNT", "parameters": {"value": {"value": "100", "type": "NUMBER"}}}
    assert by[fresh]["info"]["freshnessAssertion"] == {"type": "DATASET_CHANGE", "schedule": {"type": "FIXED_INTERVAL", "fixedInterval": {"unit": "HOUR", "multiple": 6}}}
    ev = by[a]["runEvents"]
    assert (ev["total"], ev["failed"], ev["succeeded"]) == (2, 1, 1) and [e["result"]["type"] for e in ev["runEvents"]] == ["FAILURE", "SUCCESS"]   # 최신순, timeseries
    assert {h["type"]: (h["status"], h["causes"]) for h in r["health"]} == {"INCIDENTS": ("PASS", None), "ASSERTIONS": ("FAIL", [a])}   # 최근 결과가 실패인 것만 cause
    assert [x.urn for x in graph.get_related_entities(a, ["Asserts"], graph.RelationshipDirection.OUTGOING)] == [u]
    assert gql(graph, "query($u: String!) { dataset(urn: $u) { incidents(start: 0, count: 10) { total } } }", {"u": u})["dataset"]["incidents"]["total"] == 0   # 실패해도 incident 는 자동 생성되지 않는다
    assert search_failing(graph) == []                                 # OSS 1.9.1 의 검색 인덱스엔 assertion 요약 필드가 없다
    doc = requests.get(f"{SEARCH}/datasetindex_v2/_search", params={"q": f'urn:"{u}"'}, timeout=10).json()["hits"]["hits"][0]["_source"]
    assert not [k for k in doc if "ssertion" in k]


def search_failing(graph):
    r = gql(graph, 'query($f: [AndFilterInput!]) { searchAcrossEntities(input: {query: "*", types: [DATASET], orFilters: $f, count: 50}) { searchResults { entity { urn } } } }',
            {"f": [{"and": [{"field": "hasFailingAssertions", "values": ["true"]}]}]})
    return [s["entity"]["urn"] for s in r["searchAcrossEntities"]["searchResults"]]


def test_incidents(graph, emitter, ui, ds, urns):
    p, u = ds
    a = f"urn:li:assertion:{p}_rowcount"
    inc = f"urn:li:incident:{p}_inc"
    urns.append(inc)
    stamp = AuditStampClass(time=NOW, actor="urn:li:corpuser:datahub")
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=inc, aspect=IncidentInfoClass(
        type=IncidentTypeClass.OPERATIONAL, title="rows dropped", description="row count below threshold", entities=[u], priority=1, created=stamp,
        status=IncidentStatusClass(state=IncidentStateClass.ACTIVE, lastUpdated=stamp), source=IncidentSourceClass(type=IncidentSourceTypeClass.ASSERTION_FAILURE, sourceUrn=a))))
    Q = "query($u: String!) { dataset(urn: $u) { incidents(start: 0, count: 10) { total incidents { urn title incidentType status { state } source { type source { urn } } priority } } health { type status causes } } }"
    r = wait_for(lambda: (x := gql(graph, Q, {"u": u})["dataset"]) and x["incidents"]["total"] == 1 and x, what="incident linked")
    assert r["incidents"]["incidents"] == [{"urn": inc, "title": "rows dropped", "incidentType": "OPERATIONAL", "status": {"state": "ACTIVE"}, "source": {"type": "ASSERTION_FAILURE", "source": {"urn": a}}, "priority": "HIGH"}]   # aspect 의 1 → GraphQL enum HIGH
    assert {h["type"]: h["status"] for h in r["health"]} == {"INCIDENTS": "FAIL", "ASSERTIONS": "FAIL"}
    doc = wait_for(lambda: (d := requests.get(f"{SEARCH}/datasetindex_v2/_search", params={"q": f'urn:"{u}"'}, timeout=10).json()["hits"]["hits"][0]["_source"]) and d.get("hasActiveIncidents") and d, what="incident indexed")
    assert doc["activeIncidents"] == [inc] and doc["numActiveIncidents"] == 1 and doc["activeIncidentTypes"] == ["OPERATIONAL"]   # 검색 문서로 비정규화
    r = gql(graph, 'query($f: [AndFilterInput!]) { searchAcrossEntities(input: {query: "*", types: [DATASET], orFilters: $f, count: 50}) { searchResults { entity { urn } } } }',
            {"f": [{"and": [{"field": "hasActiveIncidents", "values": ["true"]}]}]})
    assert u in [s["entity"]["urn"] for s in r["searchAcrossEntities"]["searchResults"]]
    # UI 뮤테이션: raiseIncident 는 uuid urn 을 만들고 updateIncidentStatus 로 해결한다
    r = ui_gql(ui, 'mutation($u: String!) { raiseIncident(input: {type: OPERATIONAL, title: "ui incident", description: "d", resourceUrn: $u, priority: HIGH}) }', {"u": u})
    inc2 = r["data"]["raiseIncident"]
    urns.append(inc2)
    assert inc2.startswith("urn:li:incident:") and graph.get_aspect(inc2, IncidentInfoClass).priority == 1       # HIGH → 1
    assert ui_gql(ui, 'mutation($i: String!) { updateIncidentStatus(urn: $i, input: {state: RESOLVED, message: "fixed"}) }', {"i": inc2})["data"]["updateIncidentStatus"] is True
    info = graph.get_aspect(inc2, IncidentInfoClass)
    assert (info.status.state, info.status.message) == ("RESOLVED", "fixed")
    wait_for(lambda: requests.get(f"{SEARCH}/datasetindex_v2/_search", params={"q": f'urn:"{u}"'}, timeout=10).json()["hits"]["hits"][0]["_source"].get("resolvedIncidents") == [inc2], what="resolved indexed")
