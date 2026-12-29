# 09. bulk 와 인덱싱 내부: translog, refresh, 세그먼트

**한 줄 요약**: `bulk` 는 HTTP 200 이어도 항목마다 성공/실패가 갈리므로 `errors`/`items` 를 봐야 하고, helpers 는 그걸 `BulkIndexError`/`(ok, errors)` 로 돌려준다. 쓰기는 translog(append) + 메모리 버퍼에 들어갔다가 **refresh** 로 검색 가능한(미커밋) 세그먼트가 되고 **flush** 로 Lucene commit 과 translog 정리가 일어난다. 세그먼트는 불변이라 삭제는 표시만 남고 머지로 정리되지만, soft deletes 이력은 12시간 남는다.

## 핵심 개념

- **bulk API**: NDJSON 으로 `index/create/update/delete` 를 섞어 보낸다. 응답 `errors: true` 면 `items[i][op]["status"]`/`error.type` 을 본다 (`201`, `400 mapper_parsing_exception`, `409 version_conflict_engine_exception`, `200`, 없는 문서 delete 는 `404` 지만 오류 아님). 한 항목 실패가 다른 항목에 영향을 주지 않는다 (트랜잭션 아님).
- **helpers**: `bulk(client, actions)` 는 끝까지 보낸 뒤 실패가 있으면 `BulkIndexError(errors)` (나머지는 이미 들어갔다). `raise_on_error=False` → `(ok수, [실패])`, `stats_only=True` → `(ok수, 실패수)`. action dict 의 `_op_type`(기본 index) 과 `doc`/`doc_as_upsert`. `streaming_bulk` 는 항목마다 `(ok, item)` 을 yield(진행률/재시도), `parallel_bulk` 는 스레드 풀로 chunk 를 동시에 보낸다(제너레이터라 소비해야 실행). `chunk_size`(기본 500) 와 `max_chunk_bytes` 로 요청 크기를 조절한다.
- **쓰기 경로**: 연산은 translog 에 append(fsync, 기본 요청마다) 되고 메모리 버퍼에 쌓인다. `get` 은 translog 에서 읽어 실시간이지만 `count`/`search` 는 세그먼트만 본다. `refresh_interval`(1s) 마다 또는 `indices.refresh()` 로 버퍼가 세그먼트(`searchable: true, committed: false`) 가 된다. refresh 는 translog 를 비우지 않는다(`uncommitted_operations` 유지). `flush` 가 Lucene commit(`committed: true`) + translog 비움. 노드가 죽으면 마지막 commit 이후 연산을 translog 로 재생한다.
- **대량 적재**: `refresh_interval: -1` 로 주기 refresh 를 끄고(세그먼트 난립 방지), replica 0 으로 적재한 뒤 되돌린다. `refresh="wait_for"` 는 이때 영원히 기다리니 쓰지 않는다.
- **세그먼트 불변**: 새 쓰기는 새 세그먼트, 삭제/갱신은 옛 세그먼트에 `docs.deleted` 표시만. 검색은 모든 세그먼트를 돌므로 수가 많으면 느려지고 백그라운드 머지가 합친다. `forcemerge(max_num_segments=1)` 은 읽기 전용 인덱스에만(머지 뒤 큰 세그먼트는 다시 안 합쳐진다). 머지 결과는 refresh 뒤 보인다.
- **soft deletes**: `index.soft_deletes.enabled: true`(기본) 는 삭제를 "삭제됨 표시 + tombstone 문서" 로 남겨 replica/CCR 복구 이력으로 쓴다. 그래서 1건 지우면 `docs.deleted` 가 2 이고 forcemerge/expunge 를 해도 `retention_lease.period`(12h) 동안 안 사라진다.
- **concurrent segment search** (2.12+): 샤드 하나의 세그먼트들을 여러 스레드(slice) 로 나눠 검색. 클러스터 `search.concurrent_segment_search.mode: auto`(집계 같은 무거운 요청만 자동), 인덱스 `index.search.concurrent_segment_search.mode: all|none|auto`. 결과는 같고 지연이 줄며 CPU 를 더 쓴다. `profile: true` 로 실행 방식을 본다.

## 헷갈렸던 점 / 함정

- `indices.stats(metric=...)` 의 머지 메트릭 이름은 `merge` 인데 응답 키는 `merges` 다 (`unrecognized metric: [merges] -> did you mean [merge]`).
- `refresh_interval: -1` 인 인덱스에서 `update` 를 하면 realtime get 때문에 내부 reader 가 열려 `searchable: false` 세그먼트가 보일 수 있다. 검색엔 안 잡힌다.
- `helpers.bulk` 의 기본 예외는 **모든 chunk 를 보낸 뒤** 난다. 실패 항목만 재시도하려면 `e.errors` 또는 `streaming_bulk` 를 쓴다.

## 오해 → 실제

- **오해**: 문서 1건을 지운 뒤 `forcemerge(max_num_segments=1)` 하면 `docs.deleted` 가 0 이 될 것이다.
  **실제**: `docs.deleted: 2`(원본 + tombstone) 가 남는다. soft deletes 이력이 retention lease 12h 동안 보존되기 때문. `test_translog_refresh_flush_segments`.

## 스스로 답해볼 질문

- bulk 에서 한 건이 실패하면 나머지는? → 들어간다. `BulkIndexError.errors` 에 실패만 (`test_helpers_bulk_partial_failure`).
- refresh 와 flush 의 차이는? → refresh 는 검색 가시성(세그먼트 생성), flush 는 영속성(commit + translog 정리) (`test_translog_refresh_flush_segments`).

## 대응 테스트

- [tests/test_09_bulk_indexing.py](../tests/test_09_bulk_indexing.py)

## 참고

- Bulk API: https://docs.opensearch.org/latest/api-reference/document-apis/bulk/
- opensearch-py helpers(bulk/streaming_bulk/parallel_bulk): https://docs.opensearch.org/latest/clients/python-low-level/#bulk-helpers 및 https://opensearch-project.github.io/opensearch-py/api-ref/helpers.html
- Refresh / Flush / Force merge API: https://docs.opensearch.org/latest/api-reference/index-apis/refresh/ , https://docs.opensearch.org/latest/api-reference/index-apis/flush/ , https://docs.opensearch.org/latest/api-reference/index-apis/force-merge/
- 인덱스 설정(refresh_interval, translog, soft_deletes): https://docs.opensearch.org/latest/install-and-configure/configuring-opensearch/index-settings/
- Concurrent segment search: https://docs.opensearch.org/latest/search-plugins/concurrent-segment-search/
- CAT segments: https://docs.opensearch.org/latest/api-reference/cat/cat-segments/
