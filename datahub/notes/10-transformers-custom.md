# 10. 트랜스포머와 커스텀 소스/싱크

**한 줄 요약**: 인제스천 파이프라인은 `source → workunit 처리기(자동) → transformers(순서대로) → sink` 다. 트랜스포머는 레코드(MCP) 스트림을 받아 aspect 를 고치거나 새 레코드를 덧붙이며, `semantics: PATCH` 면 GMS 에 이미 있는 값(UI 에서 붙인 태그 등) 과 합치고 `OVERWRITE` 면 덮어쓴다. 소스/트랜스포머는 플러그인 등록 없이 recipe 의 `type: 패키지.모듈.클래스` 로 부를 수 있고, 1.9 에선 `StatefulIngestionSourceBase` 를 상속하면 기본 `get_workunit_processors()` 가 stale 삭제·status·browsePathsV2·태그 엔터티 생성 처리기를 알아서 끼워 넣는다.

## 핵심 개념

- **내장 트랜스포머**(`transform_registry`): `simple_add_dataset_tags/terms/ownership/domain/dataproduct/properties`, `pattern_add_dataset_*`(urn 정규식 → 값), `pattern_add_dataset_schema_tags/terms`(열 수준), `set_dataset_browse_path`(`/PLATFORM/DATASET_PARTS` 템플릿), `mark_dataset_status`, `replace_external_url`, `extract_ownership_from_tags`, `tags_to_term`, `tags_to_structured_properties`, `set_attribution`, `rewrite_upstream_urns` 등. 설정은 `transformers: [{type, config}]`, 순서대로 적용.
- **semantics**: `OVERWRITE`(기본) 는 소스가 낸 aspect(없으면 새로) 에 값을 더해 그대로 보낸다 → 서버에 있던 UI 태그는 사라진다. `PATCH` 는 `datahub_api` 로 서버의 현재 aspect 를 읽어 **합친** 뒤 보낸다 → `manual + from_source + from_transformer`. 소스가 그 aspect 를 안 내도 트랜스포머가 aspect 를 만들어 낸다(PATCH 면 서버 값과 합쳐서).
- **처리기(workunit processor)** 가 소스 뒤에 자동으로 붙는다: `status`(removed=false), `browsePathsV2`, 참조된 태그/용어 엔터티(`tagKey`) 생성, stale 삭제, 보고서. 그래서 소스가 7 이벤트를 내도 파일엔 15 레코드가 찍힌다.
- **커스텀 소스** ([plugins/learn_plugins/source.py](../plugins/learn_plugins/source.py)): `ConfigModel`(pydantic) + `Source` 서브클래스에 `create(config_dict, ctx)`, `get_workunits_internal()` 이 `MetadataChangeProposalWrapper(...).as_workunit()` 을 yield, `get_report()`. 데코레이터 `@platform_name/@config_class/@support_status(ALPHA|BETA|GA)`. stateful 을 받으려면 `StatefulIngestionSourceBase` + 설정에 `stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig]` + 보고서가 `StaleEntityRemovalSourceReport` 를 상속. 체크포인트 job 이름은 `<platform>_stale_entity_removal`.
- **커스텀 트랜스포머** ([plugins/learn_plugins/transformer.py](../plugins/learn_plugins/transformer.py)): aspect 하나만 손보려면 `DatasetPropertiesTransformer`/`DatasetTagsTransformer` 같은 `SingleAspectTransformer` 서브클래스에 `transform_aspect(entity_urn, aspect_name, aspect)`. 전체 스트림을 보려면 `Transformer.transform(record_envelopes)` 를 구현하고 마지막에 오는 **`EndOfStream` 제어 레코드**에서 요약 레코드를 더 낼 수 있다(새 레코드엔 `metadata={"workunit_id": …}` 필수, 싱크 콜백이 읽는다). aspect 트랜스포머는 `handle_end_of_stream()` 훅.
- **recipe 에서 부르기**: `type: learn_plugins.source.LearnSource` 처럼 import 경로. CLI 는 `PYTHONPATH=plugins`. `datahub check plugins` 목록엔 안 나온다(entry_points 등록 플러그인만).
- **CLI 옵션**: `--dry-run`(싱크에 안 쓴다, "produced 0 events", file 싱크는 빈 파일), `--preview --preview-workunits N`(소스 workunit N개만 흘린다; 처리기/트랜스포머는 다 돈다), `--test-source-connection`(`TestableSource` 구현 소스만), `--strict-warnings`, `--report-to`, `datahub check plugins --source mysql`.
- **환경 변수/비밀**: recipe 의 `${VAR}` 치환(04장). `datahub ingest -c -` 로 stdin 에서 JSON envelope(`__recipe_yaml__` + `__secrets__`) 도 받는다.

## 헷갈렸던 점 / 함정

- `simple_add_dataset_domain` 등 `add_domain` 계열은 도메인 존재를 확인하려고 **file 싱크여도 `datahub_api: {server}` 가 필요**하다 (`AddDomain requires a datahub_api`).
- `pattern_add_dataset_ownership` 은 패턴이 안 맞는 dataset 에도 **빈 `ownership` aspect 를 낸다** → OVERWRITE 면 기존 소유자가 지워질 수 있다. PATCH 를 쓰거나 패턴을 넓게.
- `SupportStatus` 는 `ALPHA/BETA/GA/UNKNOWN` 뿐(`TESTING/INCUBATING` 없음).
- 1.9 에서 `StaleEntityRemovalHandler.create(...)` 는 사라졌다. 소스가 직접 끼우지 말고 base 의 `get_workunit_processors()` 에 맡긴다(끼우면 `AttributeError`).
- 스트림 끝은 `None` 이 아니라 `EndOfStream` 인스턴스다. 새 레코드의 `RecordEnvelope.metadata` 에 `workunit_id` 가 없으면 file 싱크가 `KeyError`.
- `--preview` 로 1 workunit 만 흘려도 요약 레코드처럼 EndOfStream 에서 만든 것은 나온다.

## 오해 → 실제

- **오해**: 패턴 트랜스포머는 패턴이 안 맞는 엔터티엔 aspect 를 내지 않는다.
  **실제**: 빈 owners 의 `ownership` 을 낸다. `test_custom_source_and_transformer_chain`.
- **오해**: 커스텀 소스가 stateful 을 받으려면 핸들러를 직접 `get_workunit_processors()` 에 넣어야 한다.
  **실제**: 1.9 는 base 가 넣는다; `state_provider` 가 있으면 자동. `test_custom_source_gets_stateful_ingestion`.
- **오해**: `--dry-run` 은 file 싱크엔 쓴다.
  **실제**: 아무 싱크에도 안 쓴다(빈 파일). `test_cli_dry_run_preview_and_checks`.

## 스스로 답해볼 질문

- PATCH semantics 트랜스포머는 UI 에서 붙인 태그를 지우나? → 아니다, 합친다. OVERWRITE 가 지운다.
- 커스텀 소스에서 stateful ingestion 을 받으려면? → `StatefulIngestionSourceBase` 상속 + 설정 `stateful_ingestion` + `StaleEntityRemovalSourceReport` 보고서. 나머지는 base 가 한다.

## 대응 테스트

- [tests/test_10_transformers_custom.py](../tests/test_10_transformers_custom.py), recipe [recipes/10-transformers/custom.yml](../recipes/10-transformers/custom.yml), 플러그인 [plugins/learn_plugins/](../plugins/learn_plugins/)

## 참고

- 트랜스포머 개요: https://docs.datahub.com/docs/metadata-ingestion/docs/transformer/intro
- dataset 트랜스포머 목록/semantics: https://docs.datahub.com/docs/metadata-ingestion/docs/transformer/dataset_transformer
- 커스텀 소스 추가: https://docs.datahub.com/docs/how/add-custom-ingestion-source , 소스 개발 가이드 https://docs.datahub.com/docs/metadata-ingestion/adding-source
- 인제스천 개발 환경: https://docs.datahub.com/docs/metadata-ingestion/developing
- stateful ingestion: https://docs.datahub.com/docs/metadata-ingestion/docs/dev_guides/stateful
