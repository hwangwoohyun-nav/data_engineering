"""notes/10-transformers-custom.md 의 증거: 커스텀 소스(경로 type)·트랜스포머 체인(file 싱크 출력), PATCH/OVERWRITE semantics(GMS 상태와 병합),
EndOfStream 제어 레코드, dry-run/preview/test-source-connection/check plugins, 커스텀 소스의 stateful ingestion."""
import collections
import json
import os
import sys

import pytest

from conftest import GMS, ROOT, cli, dataset_urn, unique, wait_for
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.run.pipeline import Pipeline
from datahub.metadata.schema_classes import GlobalTagsClass, OwnerClass, OwnershipClass, StatusClass, TagAssociationClass

PLUGINS = str(ROOT / "plugins")
RECIPE = ROOT / "recipes" / "10-transformers" / "custom.yml"
if PLUGINS not in sys.path:
    sys.path.insert(0, PLUGINS)          # recipe 의 `type: learn_plugins.…` 가 import 되도록 (CLI 는 PYTHONPATH 로)

SUMMARY = "urn:li:dataset:(urn:li:dataPlatform:learn,learn-10-custom_summary,PROD)"


def run(recipe):
    p = Pipeline.create(recipe)
    p.run()
    p.raise_from_status()
    return p


def rest_sink():
    return {"type": "datahub-rest", "config": {"server": GMS, "mode": "SYNC"}}


@pytest.fixture(scope="module")
def chain_output(tmp_path_factory, urns):
    import yaml
    out = tmp_path_factory.mktemp("10") / "out.json"
    recipe = yaml.safe_load(RECIPE.read_text().replace("${LEARN_OUT}", str(out)).replace("${DATAHUB_GMS_URL}", GMS))
    p = run(recipe)
    urns.extend([SUMMARY, "urn:li:tag:from_source", "urn:li:tag:from_transformer"])
    return p, json.load(open(out))


def test_custom_source_and_transformer_chain(chain_output):
    p, mcps = chain_output
    rep = p.source.get_report().as_obj()
    assert rep["tables_emitted"] == ["orders", "customers"] and rep["events_produced"] == 7      # 소스가 낸 것: 2×(props, tags) + 상태 처리기
    by = collections.defaultdict(dict)
    for m in mcps:
        by[m["entityUrn"]][m["aspectName"]] = m["aspect"]["json"]
    orders, customers = by[dataset_urn("orders")], by[dataset_urn("customers")]
    assert sorted(orders) == ["browsePaths", "datasetProperties", "domains", "globalTags", "ownership", "status"]
    assert orders["globalTags"]["tags"] == [{"tag": "urn:li:tag:from_source"}, {"tag": "urn:li:tag:from_transformer"}]   # 소스 태그 + 트랜스포머 태그
    assert orders["ownership"]["owners"] == [{"owner": "urn:li:corpuser:datahub", "type": "DATAOWNER"}]                    # 패턴 ".*orders.*" 일치
    assert customers["ownership"]["owners"] == []                                                                        # 불일치여도 빈 ownership 을 낸다
    assert orders["domains"] == {"domains": ["urn:li:domain:learn_10_domain"]}
    assert orders["browsePaths"] == {"paths": ["/learn/learn/orders"]}                                                   # /learn/PLATFORM/DATASET_PARTS
    assert orders["datasetProperties"]["description"] == "orders from LearnSource (via transformer)"                   # 커스텀 aspect 트랜스포머
    assert by["urn:li:tag:from_transformer"] == {"tagKey": {"name": "from_transformer"}}                                # 참조된 태그 엔터티는 자동 생성
    assert by[SUMMARY]["datasetProperties"]["description"] == "14 records passed"                                      # EndOfStream 에서 낸 요약
    assert len(mcps) == 15


def test_patch_vs_overwrite_semantics(graph, emitter, urns):
    u = dataset_urn(unique("10sem"))
    urns.extend([u, "urn:li:tag:manual"])
    for sem, tags, owners in (("PATCH", ["manual", "from_source", "from_transformer"], [("datahub", "DATAOWNER"), ("__datahub_system", "PRODUCER")]),
                              ("OVERWRITE", ["from_source", "from_transformer"], [("__datahub_system", "PRODUCER")])):
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:manual")])))     # UI 에서 붙인 셈
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=OwnershipClass(owners=[OwnerClass(owner="urn:li:corpuser:datahub", type="DATAOWNER")])))
        run({"source": {"type": "learn_plugins.source.LearnSource", "config": {"tables": [u.split(",")[1]], "tag": "urn:li:tag:from_source"}},
             "transformers": [{"type": "simple_add_dataset_tags", "config": {"tag_urns": ["urn:li:tag:from_transformer"], "semantics": sem}},
                              {"type": "simple_add_dataset_ownership", "config": {"owner_urns": ["urn:li:corpuser:__datahub_system"], "ownership_type": "PRODUCER", "semantics": sem}}],
             "sink": rest_sink()})
        assert [t.tag.split(":")[-1] for t in graph.get_aspect(u, GlobalTagsClass).tags] == tags, sem     # PATCH 는 GMS 에 있던 것과 합친다
        assert [(o.owner.split(":")[-1], o.type) for o in graph.get_aspect(u, OwnershipClass).owners] == owners, sem
    # 소스가 그 aspect 를 아예 안 내도 트랜스포머가 만들어 준다 (PATCH 면 서버 값과 합쳐서)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:manual")])))
    recipe = {"source": {"type": "learn_plugins.source.LearnSource", "config": {"tables": [u.split(",")[1]]}},
              "transformers": [{"type": "simple_add_dataset_tags", "config": {"tag_urns": ["urn:li:tag:from_transformer"], "semantics": "PATCH"}}], "sink": rest_sink()}
    run(recipe)
    assert [t.tag.split(":")[-1] for t in graph.get_aspect(u, GlobalTagsClass).tags] == ["manual", "from_transformer"]
    recipe["transformers"][0]["config"]["semantics"] = "OVERWRITE"
    run(recipe)
    assert [t.tag.split(":")[-1] for t in graph.get_aspect(u, GlobalTagsClass).tags] == ["from_transformer"]


def test_add_domain_needs_datahub_api():
    with pytest.raises(Exception, match="requires a datahub_api"):
        Pipeline.create({"source": {"type": "learn_plugins.source.LearnSource", "config": {"tables": ["x"]}},
                         "transformers": [{"type": "simple_add_dataset_domain", "config": {"domains": ["urn:li:domain:d"]}}],
                         "sink": {"type": "file", "config": {"filename": "/dev/null"}}})


def test_cli_dry_run_preview_and_checks(tmp_path):
    env = {"PYTHONPATH": PLUGINS, "DATAHUB_GMS_URL": GMS, "LEARN_OUT": str(tmp_path / "dry.json")}
    r = cli("ingest", "-c", str(RECIPE), "--dry-run", env=env)
    assert "produced 0 events" in r.stdout + r.stderr and json.load(open(tmp_path / "dry.json")) == []      # 싱크에 쓰지 않는다 (파일은 빈 채로 만든다)
    env["LEARN_OUT"] = str(tmp_path / "preview.json")
    cli("ingest", "-c", str(RECIPE), "--preview", "--preview-workunits", "1", env=env)
    preview = json.load(open(tmp_path / "preview.json"))
    datasets = {m["entityUrn"] for m in preview if m["entityType"] == "dataset"} - {SUMMARY}
    assert datasets == {dataset_urn("orders")} and len(preview) == 7      # 소스 workunit 1개만 (customers 없음) + 트랜스포머가 덧붙인 aspect·태그·요약
    r = cli("ingest", "-c", str(RECIPE), "--test-source-connection", env=env)
    assert "does not support test connection" in r.stdout + r.stderr                                            # TestableSource 를 구현해야 된다
    assert "Source mysql is enabled." in cli("check", "plugins", "--source", "mysql").stdout
    assert "learn" not in cli("check", "plugins").stdout                                                        # 경로로 부르는 소스는 플러그인 목록에 없다


def test_custom_source_gets_stateful_ingestion(graph, urns):
    p = unique("10st")
    names = [f"{p}_a", f"{p}_b"]
    urns.extend(dataset_urn(n) for n in names)
    pipeline = unique("10pipe")
    def recipe(tables):
        return {"pipeline_name": pipeline, "source": {"type": "learn_plugins.source.LearnSource", "config": {"tables": tables, "stateful_ingestion": {"enabled": True}}}, "sink": rest_sink()}
    run(recipe(names))
    cp = wait_for(lambda: graph.get_latest_pipeline_checkpoint(pipeline, "learn"), what="checkpoint")
    assert sorted(cp.state.urns) == sorted(dataset_urn(n) for n in names) and cp.job_name == "learn_stale_entity_removal"   # platform 이 job 이름에
    rep = run(recipe(names[:1])).source.get_report().as_obj()
    assert rep["soft_deleted_stale_entities"] == [dataset_urn(names[1])]
    assert graph.get_aspect(dataset_urn(names[1]), StatusClass).removed is True
