# 10. alias, reindex, index template

**한 줄 요약**: 매핑은 못 바꾸므로 "새 인덱스 + `reindex` + alias 교체" 가 무중단 스키마 변경의 정석이다. alias 는 읽기엔 여러 인덱스를 묶고(`is_write_index` 로 쓰기 대상 하나 지정, `filter`/`routing` 으로 뷰처럼), index template 은 패턴에 맞는 새 인덱스에 설정/매핑을 자동 적용한다(component template 으로 조각 재사용, `priority` 로 충돌 해결).

## 핵심 개념

- **reindex**: `source.index`(+`query`, `_source` 필드 선택) → `dest.index`. `script` 로 변환(`Integer.parseInt`), `dest.op_type: create` + `conflicts: proceed` 로 이미 있는 문서는 건너뛰기(`version_conflicts` 집계). 기본 `conflicts: abort` 는 409 가 하나라도 나면 전체가 `ConflictError` 지만 그 전 항목은 이미 들어가 있다. 큰 작업은 `wait_for_completion=False` → `task` id → `tasks.get(task_id)["completed"]`. 결과는 `.tasks` 시스템 인덱스에 남는다. `slices`, `requests_per_second` 로 병렬/속도 조절, 원격 클러스터(`source.remote`) 도 가능.
- **alias 교체**: `update_aliases(actions=[remove, add])` 는 한 클러스터 상태 변경으로 원자적이라 앱이 빈 순간을 보지 않는다. `indices.create(aliases={...})` 로 처음부터 붙일 수 있고, `get_alias(name)`/`cat.aliases` 로 확인. 교체 뒤 옛 인덱스는 확인하고 지운다.
- **쓰기 alias**: 인덱스 하나면 그게 쓰기 대상. 둘 이상이면 `no write index is defined for alias` 400 → `is_write_index: true` 를 하나에 준다. 읽기는 항상 전체. 11장의 rollover 가 이 성질을 쓴다.
- **필터/라우팅 alias**: `filter` 가 걸린 alias 는 그 쿼리를 AND 한 뷰(테넌트 분리, 권한 범위). `routing` 은 `index_routing`/`search_routing` 둘 다로 들어간다.
- **index template**: `index_patterns` + `priority`(높은 것 하나만 적용, 같은 priority 에 겹치는 패턴은 생성 거부) + `composed_of`(component template 순서대로 병합, 뒤가 덮음) + 자기 `template`(마지막에 병합). **component 는 합쳐지지만 priority 가 낮은 다른 index template 은 합쳐지지 않는다.** `simulate_index_template(name=미래 인덱스 이름)` 으로 적용 결과와 `overlapping` 템플릿을 미리 본다. 자동 생성(`index()` 로 없는 인덱스) 에도 적용된다. 템플릿을 바꿔도 이미 만든 인덱스는 그대로, 새 인덱스부터.
- **keyword range 의 함정**: 문자열 range 는 사전순이라 `"2" >= "10"`. 숫자는 숫자 타입으로 (그래서 reindex 가 필요했다).

## 헷갈렸던 점 / 함정

- `reindex` 의 `conflicts: abort` 실패는 `RequestError(400)` 가 아니라 `ConflictError(409)` 로 온다. 응답 본문 전체가 메시지에 들어 있다.
- 보안 플러그인은 `.tasks` 같은 시스템 인덱스를 보호한다. `admin`(all_access) 도 `indices.delete(".tasks")` 는 403 `no permissions for []`. 시스템 인덱스 접근은 인증서(`kirk`) 로 `securityadmin` 급 권한이 필요하다.
- legacy `_template`(`get_template`) 은 비어 있다. OpenSearch 도 composable `_index_template` + `_component_template` 이 표준.

## 오해 → 실제

- **오해**: keyword 필드에 `range: {"gte": 10}` 을 하면 `"0".."9"` 중 아무것도 안 맞을 것이다.
  **실제**: 사전순이라 `"2".."9"` 가 `"10"` 보다 커서 8건. `test_reindex_to_change_mapping_and_swap_alias`.
- **오해**: `reindex` 의 `conflicts: abort` 실패는 400 `RequestError` 일 것이다.
  **실제**: 409 `ConflictError`. `test_reindex_options`.
- **오해**: admin 이면 `.tasks` 시스템 인덱스도 지울 수 있을 것이다.
  **실제**: 403. 시스템 인덱스 보호. `test_reindex_options`.

## 스스로 답해볼 질문

- 매핑을 바꾸면서 서비스를 안 멈추려면? → 새 인덱스 + reindex + alias 원자 교체 (`test_reindex_to_change_mapping_and_swap_alias`).
- 템플릿 두 개가 겹치면? → priority 높은 하나만. 같은 priority 면 생성 거부. simulate 로 확인 (`test_index_template_with_component_templates`).

## 대응 테스트

- [tests/test_10_alias_reindex_template.py](../tests/test_10_alias_reindex_template.py)

## 참고

- Reindex API: https://docs.opensearch.org/latest/api-reference/document-apis/reindex/ , 데이터 재색인 가이드: https://docs.opensearch.org/latest/im-plugin/reindex-data/
- Alias API: https://docs.opensearch.org/latest/api-reference/index-apis/alias/ , 개요: https://docs.opensearch.org/latest/im-plugin/index-alias/
- Index templates / component templates: https://docs.opensearch.org/latest/im-plugin/index-templates/
- Simulate index template: https://docs.opensearch.org/latest/api-reference/index-apis/simulate-index-template/
- Tasks API: https://docs.opensearch.org/latest/api-reference/tasks/
- 시스템 인덱스 보호: https://docs.opensearch.org/latest/security/configuration/system-indices/
