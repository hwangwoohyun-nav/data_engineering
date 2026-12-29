# 04. 인제스천 프레임워크: recipe, 소스/싱크, 상태 저장

**한 줄 요약**: 인제스천은 `source → (transformers) → sink` 를 YAML recipe 로 적고 `datahub ingest -c` 또는 `Pipeline.create(dict).run()` 으로 돌리는 것이다. `mysql` 같은 SQL 소스는 DB 를 컨테이너로, 테이블/뷰를 dataset 으로 만들며 스키마(키·외래키·주석), 프로파일(timeseries), 뷰 정의와 뷰 계보(SQL 파서) 까지 뽑는다. **stateful ingestion** 을 켜면 직전 run 의 urn 목록(체크포인트) 과 비교해 사라진 것을 soft delete 하되 fail-safe(기본 75%) 를 넘는 변화는 거부한다. 기본 REST 싱크는 `ASYNC_BATCH` 라 "Pipeline finished" 가 "저장 완료" 는 아니다.

## 핵심 개념

- **recipe**: `source.type/config`, `sink.type/config`, 선택 `pipeline_name`(stateful 의 상태 키), `transformers`(10장). `${VAR}` 는 실행 환경 변수로 치환된다 ([recipes/04-ingestion/mysql.yml](../recipes/04-ingestion/mysql.yml)). 같은 내용을 Python 에선 `Pipeline.create({...})` → `run()` → `raise_from_status()` 로 돌리고 `source.get_report().as_obj()` / `sink.get_report()` 로 보고서를 읽는다 (`events_produced`, `tables_scanned`, `views_scanned`, `filtered`, `warnings`, `failures`, `soft_deleted_stale_entities`…).
- **mysql 소스가 만드는 것** (테이블 2 + 뷰 1 + 프로파일 → MCP 33개, 전부 UPSERT):
  | 엔터티 | aspect | 내용 |
  |---|---|---|
  | container(DB) | `containerProperties`, `subTypes: Database`, `dataPlatformInstance`, `browsePathsV2`, `status` | DB 하나가 컨테이너 |
  | dataset | `schemaMetadata`(열·`isPartOfKey`·열 COMMENT·`foreignKeys`: `foreignDataset`/`foreignFields`/`sourceFields` 가 schemaField urn), `datasetProperties`(name, 테이블 COMMENT → description), `subTypes: Table/View`, `container`, `browsePathsV2`, `status` | `platformSchema` 는 `MySqlDDL` |
  | dataset(뷰) | `viewProperties`(viewLogic/viewLanguage/materialized), `upstreamLineage`(upstreams + 열 수준 `fineGrainedLineages`) | SQL 파서가 뷰 정의를 읽어 계보를 만든다 |
  | dataset | `datasetProfile`(timeseries: rowCount/columnCount/`fieldProfiles` 의 uniqueCount·nullCount·min·max·mean·sampleValues) | `profiling.enabled: true`. 뷰는 기본 제외 |
  | query | `queryProperties`, `querySubjects` | 뷰 정의가 query 엔터티로도 남는다 |
  `systemMetadata.runId` 는 소스가 붙인 `mysql-<날짜>-<난수>` 이고 `Pipeline.config.run_id` 와 같다 (09장 롤백 키).
- **싱크**: `file`(MCP JSON 파일 → `datahub check metadata-file` 로 검증, 디버깅/재생용), `datahub-rest`(기본 `mode: ASYNC_BATCH` — MCP 토픽으로 묶어 보내고 돌아오므로 run 종료 직후 aspect 가 아직 없을 수 있다; `mode: SYNC` 면 02장의 동기 쓰기), `datahub-kafka`.
- **stateful ingestion** (`stateful_ingestion: {enabled, remove_stale_metadata, fail_safe_threshold}` + `pipeline_name`):
  - run 끝에 이번에 만든 urn 목록을 **체크포인트**(`datahubIngestionCheckpoint` timeseries aspect, `urn:li:dataJob:(…,<platform>_stale_entity_removal)`) 로 저장한다. `graph.get_latest_pipeline_checkpoint(pipeline, platform)` / `datahub state inspect --pipeline-name --platform` 로 본다 (컨테이너 1 + 테이블 8 = 9 urn).
  - 다음 run 은 직전 체크포인트에 있던 urn 중 이번에 안 나온 것을 **soft delete**(`status.removed=true`) 한다. 엔터티는 남아 `exists` 는 참이지만 검색에선 빠진다 (`RemovedStatusFilter.ONLY_SOFT_DELETED` 로 찾는다). 보고서 `soft_deleted_stale_entities`, `entity_type_deletion_summary`.
  - **fail-safe**: 변화 비율이 `fail_safe_threshold`(기본 75%) 를 넘으면 `failures` 에 `Entity difference exceeds fail_safe_threshold` 를 남기고 삭제도 상태 커밋도 하지 않는다 (CLI 는 rc 1). 소스 설정 실수로 전부 지워지는 사고 방지. `0` 으로 두면 어떤 변화도 거부.
- **필터**: `table_pattern.allow/deny`(정규식, `<db>.<table>` 전체 이름), `schema_pattern`, `view_pattern`, `profile_pattern`. 걸러진 이름은 보고서 `filtered` 에 남는다.
- **CLI**: `datahub ingest -c recipe.yml`(`Pipeline finished successfully` 출력, 실패면 rc 1 과 보고서), `--dry-run`/`--preview`(10장), `datahub ingest list-runs`, `datahub check metadata-file`.

## 헷갈렸던 점 / 함정

- **체크포인트는 timeseries aspect** 라 OpenSearch refresh(3초) 뒤에야 보인다. 직전 run 이 끝나고 3초 안에 다음 run 을 돌리면 `get_last_checkpoint` 가 비어 stale 삭제가 **조용히 건너뛰어진다** (오류 없음). 테스트는 `wait_for(get_latest_pipeline_checkpoint)` 로 기다린 뒤 다음 run 을 돌린다. 처음 이걸 모르고 "삭제가 안 된다" 고 헤맸다.
- recipe 의 `pipeline_name` 을 고정해 두고 **다른 DB 를 긁으면** 이전 상태와 100% 다르므로 fail-safe 에 걸려 실패한다. 상태 키는 "같은 소스를 반복해서 긁는 단위" 로 짓는다 (recipe 에서 `${LEARN_DB}` 를 섞었다).
- `datahub-rest` 싱크 기본이 `ASYNC_BATCH` 인 것은 로그 `REST sink mode is ASYNC_BATCH but DATAHUB_EMIT_MODE is SYNC_PRIMARY … Overriding GMS emit mode to ASYNC` 로 드러난다. run 직후 검증하려면 `mode: SYNC` 또는 `wait_for`.
- 프로파일링에 great_expectations 가 더는 필요 없다 (1.9: `mysql` extra 만으로 됨). 뷰를 프로파일하려면 `profiling.profile_table_level_only`/`include_views` 와 별도로 `profile_pattern` 조정.
- `RestSinkConfig.mode` 는 enum 이라 문자열 비교는 `.value`.

## 오해 → 실제

- **오해**: 소스에서 테이블을 지우고 다시 돌리면 (stateful 이 켜져 있으니) 바로 soft delete 된다.
  **실제**: 직전 체크포인트가 인덱스에 보여야 한다. 3초 안에 돌리면 아무 일도 안 일어난다. `test_stateful_ingestion_soft_deletes_stale_entities` 는 체크포인트를 기다린 뒤에야 `soft_deleted_stale_entities == [t8]` 이 된다.
- **오해**: `datahub ingest` 가 성공 메시지를 내면 GMS 에 다 저장된 것이다.
  **실제**: 기본 싱크 모드가 `ASYNC_BATCH` 라 Kafka 를 거치는 중일 수 있다. `test_rest_sink_default_is_async_batch` 는 `wait_for` 로 aspect 를 기다린다.
- **오해**: 뷰 계보는 테이블 수준만 나온다.
  **실제**: `fineGrainedLineages` 로 열 수준(id/amount/email ← orders/customers) 까지 나온다. `test_view_lineage`.

## 스스로 답해볼 질문

- 두 번째 실행은 뭘 다시 쓰나? → 모든 aspect 를 UPSERT 로 다시 보낸다. 값이 같으면 01장의 no-op 이라 버전은 안 쌓이고 `lastObserved` 만 갱신된다. 체크포인트는 매번 새로 쓴다.

## 대응 테스트

- [tests/test_04_ingestion.py](../tests/test_04_ingestion.py), recipe: [recipes/04-ingestion/mysql.yml](../recipes/04-ingestion/mysql.yml)

## 참고

- 인제스천 개요/recipe: https://docs.datahub.com/docs/metadata-ingestion
- MySQL 소스 설정: https://docs.datahub.com/docs/generated/ingestion/sources/mysql
- stateful ingestion(stale entity removal, fail_safe_threshold): https://docs.datahub.com/docs/metadata-ingestion/docs/dev_guides/stateful
- SQL 프로파일링: https://docs.datahub.com/docs/metadata-ingestion/docs/dev_guides/sql_profiles
- REST 싱크(mode): https://docs.datahub.com/docs/metadata-ingestion/sink_docs/datahub
- CLI(ingest/check/state): https://docs.datahub.com/docs/cli
