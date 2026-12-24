# 01. 문서 CRUD, 버전, near real-time

**한 줄 요약**: 문서 쓰기는 전부 "같은 `_id` 를 통째로 교체" 이고(`update` 도 내부적으로는 get → merge → index), 샤드의 모든 쓰기 연산은 `_seq_no` 로 한 줄로 번호가 매겨진다. 쓰기는 즉시 `get` 에 보이지만 `search` 에는 **refresh 가 일어난 뒤에야** 보인다.

## 핵심 개념

- **`index` vs `create`**: `index(id=)` 는 없으면 만들고 있으면 교체(`result: created/updated`). `create(id=)` 는 있으면 409 `version_conflict_engine_exception`. id 를 안 주면 20자 URL-safe base64 자동 id (시간 기반이라 색인에 유리).
- **`_version`**: 문서 단위 카운터. 교체/갱신/삭제마다 +1. **`_seq_no`/`_primary_term`**: 샤드 단위. `_seq_no` 는 그 샤드의 모든 쓰기 연산(삭제 포함) 일련번호, `_primary_term` 은 primary 가 바뀐 횟수(장애 조치 때 +1). 낙관적 동시성 제어는 `if_seq_no`/`if_primary_term` 으로 하고 (옛 `version=` 방식은 내부 버전엔 더 이상 못 씀), 낡은 값이면 409.
- **`version_type=external`**: 내 시스템의 버전(DB 의 updated_at 등)을 그대로 `_version` 으로 쓴다. 더 큰 값만 받고 같은 값도 거부 (`external_gte` 는 같은 값 허용). 순서가 뒤섞여 도착하는 CDC 적재에서 쓸모 있다.
- **`update`**: `doc=` 부분 갱신(나머지 필드 유지), 같은 값이면 `result: noop` 이고 version 안 오름(`detect_noop`). `script=` 는 painless 로 `ctx._source` 수정. 없는 문서는 404, `doc_as_upsert=True` 나 `upsert={...}` 로 만든다. `upsert` 가 쓰일 땐 script 는 돌지 않는다 (`scripted_upsert=True` 면 돈다).
- **삭제는 tombstone**: `delete` 뒤에도 그 id 의 version 은 `index.gc_deletes`(기본 60s) 동안 기억된다. 그래서 다시 만들면 version 이 1 로 돌아가지 않는다. **없는 문서를 delete 해도 version 이 오른다**(404 응답에 `_version` 이 있다).
- **refresh**: 쓰기는 먼저 메모리 버퍼 + translog 에 들어가고, refresh 때 Lucene 세그먼트가 되어 검색에 보인다. 기본 `refresh_interval` 1s. `get` 은 realtime(translog 까지 봄)이라 바로 보이고 `realtime=False` 면 검색과 같은 시점이다.
  - `refresh=True`: 즉시 refresh. 작은 세그먼트를 양산하므로 대량 적재에선 금지.
  - `refresh="wait_for"`: 다음 주기 refresh 까지 응답을 잡아 둔다. 쓰기는 이미 끝난 상태.
  - `refresh_interval: -1`: 자동 refresh 끔(대량 적재용). 이때 `wait_for` 는 **영원히 기다린다** (강제 refresh 가 아님).
- **`_update_by_query` / `_delete_by_query`**: 검색으로 대상을 찾으므로 refresh 안 된 문서는 못 본다. 시작 시점 스냅샷을 잡고 돌면서 그 사이 바뀐 문서는 version conflict 로 실패시키거나(`conflicts=abort` 기본) 건너뛴다(`proceed`).

## 실습 순서

1. `refresh_interval: -1` 인덱스에서 `index`/`create`/`get`/`delete` 와 `result`, `_version`, `_seq_no` 관찰.
2. `if_seq_no` 로 낙관적 동시성, `version_type=external`.
3. `update` 의 doc/noop/script/upsert.
4. 삭제 뒤 재생성의 version, 없는 문서 delete 의 version.
5. `count` 로 가시성: refresh 없음 → `refresh=True` → `wait_for` 가 막히는 것 → `indices.refresh`.
6. `delete_by_query` 가 refresh 안 된 문서를 못 보는 것, `conflicts=proceed`.

## 헷갈렸던 점 / 함정

- `refresh=True` 는 "이 문서만" 이 아니라 **샤드 전체** 를 refresh 한다. 앞서 refresh 안 된 다른 문서도 같이 보이게 된다.
- `update` 는 원자적이지 않은 read-modify-write 처럼 보이지만 primary 샤드 안에서 직렬화되므로 같은 문서에 대한 두 `update(script)` 는 유실되지 않는다. `retry_on_conflict` 는 `update` 가 내부적으로 get→index 하는 사이 다른 쓰기가 끼어들 때의 재시도 횟수.
- 404 응답인데 본문에 `_version`/`_seq_no` 가 있는 경우(없는 문서 delete)가 있다. 클라이언트는 `NotFoundError` 를 던지고 `e.body` 에 본문이 있다.

## 오해 → 실제

- **오해**: 문서를 만들고(v1) 지우고(v2) 또 지우면(not_found) version 은 그대로, 다시 만들면 v3 이다.
  **실제**: not_found 인 delete 도 version 을 3 으로 올리고 재생성은 **v4** 다. 없는 문서의 삭제도 tombstone 갱신으로 기록된다. `test_delete_and_version_continues`.
- **오해**: `get(realtime=False)` 는 `found: false` 응답을 돌려준다.
  **실제**: 404 라 클라이언트가 `NotFoundError` 를 던진다 (본문은 `{'found': False}`). `test_refresh_controls_search_visibility`.
- **오해**: `refresh_interval=-1` 이어도 `refresh="wait_for"` 는 refresh 를 유발해 돌아온다.
  **실제**: 다음 refresh 가 없으므로 요청이 영원히 막힌다 (클라이언트 timeout). 문서는 이미 색인돼 있고 `indices.refresh()` 를 하면 막혀 있던 요청도 풀린다. `test_refresh_controls_search_visibility`, 주기 refresh 가 있으면 1초 안팎에 돌아온다 (`test_wait_for_returns_with_periodic_refresh`).

## 스스로 답해볼 질문

- index 직후 search 하면 보이나? get 은? → search 는 refresh 뒤에, get 은 즉시 (`test_refresh_controls_search_visibility`).
- 두 클라이언트가 같은 문서를 동시에 고치면? → `if_seq_no`/`if_primary_term` 을 쓰면 늦은 쪽이 409 (`test_seq_no_primary_term_optimistic_concurrency`).
- `delete_by_query` 가 방금 넣은 문서를 못 지우는 이유는? → 검색 기반이라 refresh 전 문서를 못 본다 (`test_by_query_sees_only_refreshed_docs`).

## 대응 테스트

- [tests/test_01_documents.py](../tests/test_01_documents.py)

## 참고

- Index API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-index
- Update API (doc/script/upsert, detect_noop): https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-update
- 낙관적 동시성 제어 (seq_no/primary_term): https://www.elastic.co/docs/reference/elasticsearch/rest-apis/optimistic-concurrency-control
- `?refresh` 파라미터 (true / wait_for / false): https://www.elastic.co/docs/reference/elasticsearch/rest-apis/refresh-parameter
- Near real-time search: https://www.elastic.co/docs/manage-data/data-store/near-real-time-search
- index.gc_deletes: https://www.elastic.co/docs/reference/elasticsearch/index-settings/index-modules
