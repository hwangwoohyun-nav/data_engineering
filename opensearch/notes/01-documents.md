# 01. 문서 CRUD, 버전, near real-time

**한 줄 요약**: 문서 API 는 ES 7.10 과 같다. `index` 는 통째로 덮어쓰고 `update` 는 병합/스크립트/upsert 이며, 모든 쓰기는 `_seq_no`/`_primary_term` 으로 순서가 매겨져 낙관적 동시성(`if_seq_no`) 에 쓰인다. `get` 은 translog 까지 보므로 실시간이고 `search` 는 refresh 된 세그먼트만 본다. 삭제는 tombstone 이라 같은 id 를 다시 만들어도 버전이 이어진다.

## 핵심 개념

- **index vs create vs update**
  - `index(id=, body=)`: 없으면 `created`, 있으면 `updated` 이고 **문서 전체를 교체**한다 (필드 병합 아님).
  - `create(id=)` / `index(op_type="create")`: 이미 있으면 `409 version_conflict_engine_exception`. "없을 때만" 보장.
  - `update(id=, body={"doc": ...})`: 부분 병합. 같은 값이면 `result: noop` 이고 버전이 안 오른다 (`detect_noop: false` 로 강제 쓰기). `script` 로 `ctx._source` 를 바꾸거나 `ctx.op = 'delete'` 로 삭제까지 결정할 수 있다 (Painless).
  - 없는 문서 `update` 는 `404 document_missing_exception`. `doc_as_upsert: true` 또는 `upsert: {...}`(이때 스크립트는 안 돌고 upsert 문서가 그대로 들어간다; 다음부터 스크립트) 로 만든다.
- **id**: 안 주면 서버가 20자 base64(시간 기반, 거의 순차) id 를 만든다. 재처리 멱등성이 필요하면 id 를 직접 정한다 (16장).
- **버전**: `_version` 은 쓰기마다 +1. `_seq_no`(샤드 안의 연산 순번) 와 `_primary_term`(primary 가 바뀐 횟수) 가 진짜 순서다. 내부 버전에는 `version=` 조건을 걸 수 없고(`action_request_validation_exception`), **`if_seq_no` + `if_primary_term`** 으로 CAS 한다 → 불일치면 409 `current document has seqNo [...]`. `update(retry_on_conflict=N)` 은 서버가 get→수정→index 를 재시도한다. 외부 버전(`version_type=external`) 은 주는 번호가 현재보다 클 때만 쓴다.
- **near real-time**: `get` 은 기본 `realtime=true` 라 refresh 전 값도 translog 에서 읽는다 (`realtime=false` 면 검색과 같은 시점). `search` 는 refresh 된 것만. `refresh=true`(즉시 refresh, 비용 큼) / `"wait_for"`(다음 주기 refresh 까지 대기, `refresh_interval` 1s 면 1초 안) / `false`(기본). 응답의 `forced_refresh` 가 true 면 강제 refresh 가 일어난 것.
- **삭제 = tombstone**: 세그먼트는 불변이라 삭제 표시만 남기고(09장) `index.gc_deletes`(60s) 동안 버전을 기억한다. 그래서 지운 id 를 다시 만들면 `created` 지만 `_version` 이 이어진다. 두 번 지우면 404 `result: not_found` 인데 **그 응답도 `_version`/`_seq_no` 가 올라간다** (삭제 시도 자체가 연산으로 기록됨).
- `mget(body={"ids": [...]})`: 없는 id 는 오류 없이 `found: false`. `_source_includes`/`_source=False` 로 가져올 필드를 줄인다.

## 헷갈렸던 점 / 함정

- 한 인덱스 안에서 같은 필드 이름에 다른 타입을 넣으면 `400 mapper_parsing_exception` (`v` 에 long 을 넣은 뒤 문자열). 매핑은 첫 문서에서 정해지고 못 바꾼다 (02장).
- `update` 의 `upsert` 와 `scripted_upsert`: 기본은 문서가 없을 때 스크립트를 건너뛴다. 새 문서에도 스크립트를 적용하려면 `scripted_upsert: true`.
- `refresh="wait_for"` 는 `refresh_interval=-1`(대량 적재 때) 이면 영원히 기다릴 수 있다 → 그땐 `refresh=true` 나 명시적 `indices.refresh()`.

## 오해 → 실제

- **오해**: 없는 문서를 `delete` 하면 404 만 나고 버전은 변하지 않을 것이다. 그 뒤 같은 id 를 만들면 버전은 (삭제 때 3 이었으니) 4.
  **실제**: 404 응답에도 `_version: 4`, `_seq_no` 가 증가하고, 다시 만들면 `_version: 5`. `test_delete_is_tombstone_version_continues`.

## 스스로 답해볼 질문

- index 직후 search 하면 보이나? get 은? → search 는 안 보이고 get 은 보인다 (`test_get_is_realtime_search_is_not`). 1초 뒤 주기 refresh 로 보인다.
- 두 클라이언트가 같은 문서를 동시에 고치면? → 둘 다 같은 `_seq_no` 를 들고 오면 뒤의 쓰기가 409 (`test_optimistic_concurrency_with_seq_no`).

## 대응 테스트

- [tests/test_01_documents.py](../tests/test_01_documents.py)

## 참고

- Index document API: https://docs.opensearch.org/latest/api-reference/document-apis/index-document/
- Update document API (doc/script/upsert/retry_on_conflict): https://docs.opensearch.org/latest/api-reference/document-apis/update-document/
- Get document (realtime): https://docs.opensearch.org/latest/api-reference/document-apis/get-documents/
- Delete document: https://docs.opensearch.org/latest/api-reference/document-apis/delete-document/
- Multi-get: https://docs.opensearch.org/latest/api-reference/document-apis/multi-get/
- Optimistic concurrency (if_seq_no / if_primary_term): https://docs.opensearch.org/latest/api-reference/document-apis/index-document/#query-parameters
