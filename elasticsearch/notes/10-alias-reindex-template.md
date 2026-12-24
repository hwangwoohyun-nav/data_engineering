# 10. alias, reindex, index template

**한 줄 요약**: 매핑은 못 바꾸므로 "변경" 은 **새 인덱스 + reindex + alias 원자 교체** 다. 애플리케이션은 인덱스 이름이 아니라 alias 를 보게 하고, 새 인덱스가 올바른 설정/매핑으로 태어나도록 **index template**(+ component template) 을 둔다.

## 핵심 개념

- **alias**: 인덱스(들)를 가리키는 이름. `update_aliases(actions=[remove, add])` 한 요청은 **원자적** 이라 검색이 끊기지 않는다. 읽기 alias 는 여러 인덱스를 묶어도 되지만, **쓰기** 는 인덱스가 하나이거나 `is_write_index: true` 인 인덱스가 정확히 하나여야 한다 (없으면 400 `no write index is defined`, 둘이면 500 `has more than one write index`). `filter` + `routing` 을 붙이면 "테넌트별 뷰" 가 되어 검색/카운트/쓰기가 그 조건과 샤드로만 간다. `resolve_index` 로 alias 가 무엇을 가리키는지 확인.
- **reindex**: `source`(index, query, `_source` 필터) → `dest`(index, op_type, routing). 문서만 복사하고 **설정/매핑은 복사하지 않는다**: dest 가 없으면 동적 매핑으로 자동 생성된다(keyword → text+keyword, integer → long). 그러니 dest 를 먼저 만든다. `script` 로 변환/필드 제거, `conflicts: proceed` + `dest.op_type: create` 로 이미 있는 문서는 건너뛰는 증분 복사. 큰 작업은 `wait_for_completion=False` → task id → `tasks.get(wait_for_completion=True)`. `slices=auto` 로 병렬화, `size`/`max_docs` 로 제한.
- **index template**: `index_patterns` 에 맞는 새 인덱스에 settings/mappings/aliases 를 적용. `priority` 가 높은 템플릿 **하나만** 적용된다(합쳐지지 않음). 같은 priority 로 패턴이 겹치면 400. `composed_of` 로 **component template** 들을 순서대로 합치고, 마지막에 index template 자신의 `template` 이 덮는다 (뒤가 이긴다). `simulate_index_template(name=미래 인덱스 이름)` 으로 어떤 결과가 되는지와 `overlapping` 템플릿을 미리 본다.
- 패턴: `logs-*` 템플릿 + 쓰기 alias + 주기적 rollover (11장 data stream 이 이 패턴의 공식 구현).

## 실습 순서

1. v1(text) → alias → 검색 실패 → v2(keyword) 만들고 reindex → remove+add 한 번에 → 검색 성공.
2. 두 인덱스에 alias → 쓰기 400 → `is_write_index` → 두 번째 쓰기 인덱스 지정 시 500.
3. 필터+routing alias 로 테넌트 뷰, `search_shards` 가 샤드 하나.
4. dest 없이 reindex → 동적 매핑, script 변환, `op_type: create` 증분.
5. 2,000건 비동기 reindex 와 tasks API.
6. component 2개 + index template, simulate, 같은 priority 충돌, 높은 priority 가 통째로 이김.

## 헷갈렸던 점 / 함정

- reindex 는 "스냅샷 시점" 의 문서를 복사한다. 복사 중 들어온 쓰기는 빠지므로 전환 절차는 (쓰기 멈춤 또는 이중 쓰기) → reindex → alias 교체 → 차이 보정.
- `index template`(새 API, `_index_template`) 과 옛 `_template`(legacy) 는 다르다. legacy 는 여러 개가 order 로 합쳐졌지만 새 API 는 하나만 적용된다.
- component template 은 index template 이 참조하는 동안 지울 수 없다 → 정리는 index template 부터.
- `tasks.get` 은 클라이언트가 technical preview 경고(`GeneralAvailabilityWarning`)를 낸다 (동작은 한다).

## 오해 → 실제

- **오해**: alias 에 `is_write_index` 인덱스를 둘 지정하면 400 `BadRequestError` 다.
  **실제**: 500 `illegal_state_exception: alias ... has more than one write index`. 검증 단계가 아니라 클러스터 상태 적용 단계에서 걸린다. `test_write_alias_needs_is_write_index`.

## 스스로 답해볼 질문

- 매핑을 바꾸면서 서비스를 안 멈추려면? → 새 인덱스 + reindex + alias 원자 교체 (`test_alias_atomic_swap_zero_downtime`).
- reindex 하면 매핑이 같이 가나? → 아니다. dest 를 먼저 만든다 (`test_reindex_auto_creates_dest_with_dynamic_mapping`).
- 템플릿 두 개가 같은 인덱스에 맞으면? → priority 높은 하나만. 합치고 싶으면 component template (`test_index_template_and_component_templates`).

## 대응 테스트

- [tests/test_10_alias_reindex_template.py](../tests/test_10_alias_reindex_template.py)

## 참고

- Aliases (is_write_index, filter, routing): https://www.elastic.co/docs/manage-data/data-store/aliases
- Reindex API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-reindex
- Index templates (priority, composed_of): https://www.elastic.co/docs/manage-data/data-store/templates
- Simulate index template API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-simulate-index-template
- Tasks API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-tasks-get
