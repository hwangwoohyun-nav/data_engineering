# 09. 변경 이력, 타임라인, 삭제와 롤백

**한 줄 요약**: versioned aspect 는 `metadata_aspect_v2` 에 (urn, aspect, version) 행으로 쌓이고(0 = 최신, 1 = 가장 오래된 것) OpenAPI `?version=` 으로 읽는다. **timeline API** 는 그 이력을 카테고리(TECHNICAL_SCHEMA/DOCUMENTATION/OWNERSHIP/TAG/…) 별 변경 이벤트와 semantic version(열 추가 MINOR, 삭제 MAJOR) 으로 풀어 준다. 삭제는 **soft**(`status.removed=true`: 검색에서만 숨고 GET/GraphQL 은 되며, 다른 aspect 를 다시 써도 살아나지 않고 `undo-by-filter` 로 되돌린다) 와 **hard**(DB 행·인덱스·엣지 제거; 다른 엔터티 aspect 안의 참조는 남는다 → `delete references`) 가 있다. **롤백**은 `systemMetadata.runId` 단위로 그 run 이 쓴 aspect 를 지우고 이전 버전을 0 으로 승격하며, 그 run 이 만든 엔터티는 soft delete 한다.

## 핵심 개념

- **버전**: 같은 값을 다시 쓰면 no-op(01장). 다른 값이면 기존 0 행이 다음 번호(가장 큰 번호 = 직전) 로 밀리는 게 아니라 **최신이 항상 0, 가장 오래된 것이 1** … 순으로 쌓인다 (v1→v2→… 쓰면 `0=v2, 1=v1`). `GET /openapi/v3/entity/dataset/{urn}/{aspect}?version=N`, 없는 N 은 최신, 음수는 404. `datahub get --urn … --aspect …` 는 최신만.
- **timeline**: `GET /openapi/timeline/v1/{urn}?categories=TECHNICAL_SCHEMA&start=&end=` → `[{timestamp, actor, semVer, semVerChange, changeEvents[{category, operation ADD/MODIFY/REMOVE, modifier(schemaField urn), parameters, description}], versionStamp}]`. CLI `datahub timeline --urn … --category technical_schema|documentation|ownership|tag|glossary_term|domain|structured_property`. 카테고리별로 버전이 따로 계산된다(`0.0.0-computed` 부터).
- **soft delete** (`datahub delete --urn … --soft`, SDK `graph.delete_entity(urn, hard=False)`, 04장 stateful ingestion): `status` aspect 만 쓴다. `exists` True, aspect GET 가능, GraphQL `dataset(urn)` 조회 가능(`status.removed`), 검색/계보/목록에서 제외. 찾으려면 `RemovedStatusFilter.ONLY_SOFT_DELETED`. 되돌리기 `datahub delete undo-by-filter --urn`(또는 `status.removed=false` 쓰기).
- **hard delete** (`--hard`, `delete_entity(hard=True)`): `metadata_aspect_v2` 의 행 전부·검색 문서·그 urn 을 향한 그래프 엣지 제거. 그러나 **다른 엔터티의 aspect 에 적힌 urn 은 그대로** 남는다(하류의 `upstreamLineage.upstreams` 등). 그 aspect 를 다시 쓰면 엣지가 되살아나 "없는 엔터티" 로 가는 계보가 생긴다. 지우기 전 `datahub delete references --urn … [--dry-run]` 이 참조하는 엔터티의 aspect 를 고쳐 준다.
- **aspect 단위 삭제**: CLI `delete --aspect` 는 timeseries aspect 전용(`--start-time/--end-time`). versioned aspect 하나만 지우려면 OpenAPI v3 `DELETE /entity/{type}/{urn}/{aspect}` (02장).
- **필터 삭제**: `delete --platform/--entity-type/--env/--query`, 컨테이너는 `--recursive`, 전부 `--dry-run` 먼저. `--only-soft-deleted --hard` 로 soft delete 된 것만 정리.
- **롤백**: `datahub ingest list-runs`(runId 별 aspect 수), `ingest show --run-id`(aspect 목록), `ingest rollback --run-id [--dry-run] [--safe|--nuke]`. 그 run 이 쓴 aspect 행을 지우고, 이전 버전이 있으면 그것이 0 이 된다. 그 run 에서 처음 생긴 엔터티는 key aspect 만 남기고 `status.removed=true`(safe 기본). 롤백 뒤 `list-runs` 에서 사라지고 다시 돌리면 0 건(멱등).

## 헷갈렸던 점 / 함정

- `datahub ingest list-runs` 는 system metadata 인덱스에서 **행 수가 많은 run 10개**(terms 집계 size 10, `_count` 내림차순) 를 뽑은 뒤 시각순으로 보여준다. pageSize 를 100 으로 줘도 10개 이하이고, aspect 몇 개짜리 작은 run 은 큰 run 이 10개 넘으면 아예 안 보인다. run 하나를 보려면 `ingest show --run-id` 를 쓴다.

- 버전 번호는 "최신 0, 그다음 오래된 순" 이라 1 이 직전 버전이 **아니다** (v1→v2 두 번이면 1 = v1, 세 번이면 1 = v1, 2 = v2).
- `datahub timeline --start 10minutesago` 는 도움말과 달리 `int()` 파싱 오류로 죽는다(1.9.0.8). `--start` 없이 쓰거나 밀리초를 준다.
- `delete references -f` 의 "Deleted N references" 요약은 **stderr(로그)** 로 나온다. 표는 stdout.
- hard delete 가 그래프 엣지는 지워 주니 `lineage` GraphQL 엔 안 보이지만, aspect 의 참조는 남아 있어서 롤백/재인제스천으로 되살아난다. 운영에선 `references` 먼저.
- soft delete 상태에서 다른 aspect 를 UPSERT 해도 `removed` 는 그대로다. 재인제스천으로 되살리려면 소스가 `status` 를 쓰거나(04장 stateful 은 쓴다) undo 를 해야 한다.
- 롤백은 "그 run 의 행 삭제" 지 "시간 되감기" 가 아니다. 다른 run 이 같은 aspect 를 그 뒤에 또 썼으면 그 run 의 값이 남는다.

## 오해 → 실제

- **오해**: hard delete 하면 남은 엔터티의 aspect 안 참조도 정리된다.
  **실제**: 엣지만 지워지고 `upstreamLineage.upstreams` 엔 urn 이 남는다. `test_hard_delete_leaves_dangling_references`.
- **오해**: soft delete 된 엔터티에 aspect 를 다시 쓰면 살아난다.
  **실제**: `removed` 그대로. `test_soft_delete_hides_but_keeps`.
- **오해**: 롤백은 run 이 만든 엔터티를 hard delete 한다.
  **실제**: 기본(safe) 은 key 만 남긴 soft delete. `test_rollback_ingestion_run`.

## 스스로 답해볼 질문

- 롤백은 version 을 되감나 지우나? → 지운다. 그 run 의 행을 삭제하고 남은 최신 행이 0 이 된다.
- 특정 aspect 의 3번째 이전 값은? → `?version=N` 으로 보되 번호가 시간순(오래된 것이 1) 임을 기억.

## 대응 테스트

- [tests/test_09_history_delete_rollback.py](../tests/test_09_history_delete_rollback.py)

## 참고

- 메타데이터 삭제(soft/hard/references/rollback): https://docs.datahub.com/docs/how/delete-metadata
- timeline API: https://docs.datahub.com/docs/dev-guides/timeline
- aspect 버전 관리: https://docs.datahub.com/docs/advanced/aspect-versioning
- OpenAPI 사용 가이드(version 파라미터): https://docs.datahub.com/docs/api/openapi/openapi-usage-guide
- CLI(ingest list-runs/show/rollback): https://docs.datahub.com/docs/cli
