# 09. bulk 와 인덱싱 내부: translog, refresh, 세그먼트

**한 줄 요약**: 대량 적재는 `helpers.bulk` 계열로 하되 **bulk 는 트랜잭션이 아니다**(항목별 성공/실패). 쓰기는 translog(장애 복구용) 와 메모리 버퍼에 들어가고, **refresh** 가 버퍼를 불변 Lucene **세그먼트** 로 만들어 검색 가능하게 하며, **flush** 가 세그먼트를 디스크에 커밋하고 translog 를 비운다. 삭제/갱신은 옛 세그먼트를 고치지 않고 "지워짐" 표시만 한다.

## 핵심 개념

- **helpers.bulk(es, actions)**: 액션 dict(`_index`, `_id`, `_source`, `_op_type`, `doc`, `doc_as_upsert`, `routing`...)를 `chunk_size`(기본 500) 씩 묶어 `_bulk` 로 보낸다. 반환 `(성공 수, 실패 목록)`. 실패가 있으면 기본으로 `BulkIndexError` 를 던지지만 **같은 청크의 다른 문서는 이미 들어가 있다**. `raise_on_error=False` 로 실패 목록을 받아 처리한다. `streaming_bulk` 는 항목마다 `(ok, item)` 을 yield, `parallel_bulk` 는 스레드로 청크를 병렬 전송.
- **`_op_type`**: `index`(기본, 교체) / `create`(있으면 409) / `update`(`doc`/`script`/`doc_as_upsert`) / `delete`(없으면 404). 항목별 `status` 가 응답에 담기고 bulk 전체는 계속된다. 저수준 `es.bulk(operations=[액션, 소스, 액션, ...])` 는 NDJSON 그대로.
- **refresh 와 세그먼트**: refresh 마다 그때까지의 버퍼가 **새 세그먼트 하나** 가 된다. `refresh_interval: -1` 로 bulk 세 번 → refresh 한 번 → 세그먼트 1개. bulk 마다 `refresh=True` → 세그먼트 3개. 작은 세그먼트가 많으면 검색이 느려지고 머지 비용이 든다. 대량 적재는 `refresh_interval: -1`(또는 `30s`) + 끝나고 refresh.
- **세그먼트는 불변**: `delete` 는 옛 세그먼트의 문서에 "지워짐" 비트만 세우고(`deleted_docs`), `index` 로 갱신하면 옛 것은 지워짐 표시 + 새 세그먼트에 새 문서. 검색은 지워진 문서를 걸러서 보여 주고, `indices.stats` 의 `docs.deleted` 가 쌓인다.
- **soft deletes**: 삭제 연산 자체가 tombstone 문서로 새 세그먼트에 기록된다(새 세그먼트 `num_docs 1, deleted_docs 1`). 복제본/CCR 이 "무슨 연산이 있었는지" 를 seq_no 로 따라잡기 위한 이력이며 retention lease 가 보존 기간을 관리한다.
- **forcemerge**: `max_num_segments=1` 로 세그먼트를 합친다. 하지만 soft-delete 된 문서는 이력 보존 때문에 **남는다**(`only_expunge_deletes` 도, `retention_lease.period=0s` 도 바로 비우지 않았다). 쓰기가 끝난 읽기 전용 인덱스(로그의 옛 날짜 등)에만 쓰고, 쓰는 중인 인덱스에 forcemerge 하면 거대 세그먼트가 머지 대상에서 빠져 오히려 손해.
- **translog 와 flush**: 모든 쓰기는 먼저 translog 에 append(fsync) 된다. refresh 는 커밋이 아니라 `translog.uncommitted_operations` 가 그대로다. `flush` = Lucene commit(세그먼트 fsync) + translog 비우기 → 0. 노드가 죽으면 마지막 commit 이후의 translog 를 재생한다. flush 는 translog 크기(`index.translog.flush_threshold_size` 512MB)나 주기로 자동.

## 실습 순서

1. 5건 중 1건 매핑 위반 bulk → `BulkIndexError`, 나머지 4건은 count 에 있음, `raise_on_error=False`.
2. `_op_type` 여섯 가지의 항목별 status, `es.bulk` NDJSON.
3. `parallel_bulk` 5,000건.
4. `refresh_interval: -1` 에서 bulk 3번 + refresh 1번 = 세그먼트 1, `refresh=True` 3번 = +3.
5. 두 세그먼트에서 delete/갱신 → `deleted_docs`, tombstone, `docs.deleted`; forcemerge 뒤 세그먼트 1개, 삭제 문서는 잔존.
6. translog `uncommitted_operations`: bulk 10 → refresh 10 → flush 0.

## 헷갈렸던 점 / 함정

- `helpers.bulk` 의 실패 목록 항목은 `{"index": {"_id", "status", "error": {"type", "reason"}}}` 처럼 **op_type 이 키** 다.
- `BulkIndexError` 가 났다고 롤백된 게 아니다. 멱등한 `_id` 로 다시 보내는 설계(15장)가 답이다.
- "refresh 하면 디스크에 안전하게 저장됐다" 는 틀렸다. 안전은 translog(fsync) 가 담당하고, 검색 가시성은 refresh, Lucene 커밋은 flush.
- `docs.deleted` 가 많다고 바로 forcemerge 하지 않는다. 자연 머지가 지워진 문서 비율이 높은 세그먼트부터 합친다.

## 오해 → 실제

- **오해**: 문서를 지우고 하나를 갱신하면 새 세그먼트는 `(num_docs 1, deleted_docs 0)` 이고 전체 `docs.deleted` 는 2 다.
  **실제**: 새 세그먼트가 `(1, 1)`, 전체 deleted 는 3 이다. delete 연산이 soft-delete tombstone 문서로 기록되기 때문. `test_segments_are_immutable_delete_marks_until_forcemerge`.
- **오해**: `forcemerge(max_num_segments=1)` 은 지워진 문서를 실제로 버려 `(19, 0)` 이 된다.
  **실제**: 세그먼트는 하나가 되지만 `(19, 3)` 으로 남는다. soft-delete 이력은 retention lease 가 풀릴 때까지 머지에서도 보존된다. `only_expunge_deletes` 와 `index.soft_deletes.retention_lease.period: 0s` 로도 바로 사라지지 않았다. 같은 테스트.

## 스스로 답해볼 질문

- bulk 에서 한 건이 실패하면 나머지는? → 들어간다. 항목별로 확인해야 한다 (`test_bulk_partial_failure_raises_but_others_are_indexed`).
- 세그먼트 수는 왜 늘었다 줄었다 하나? → refresh 마다 하나 생기고 백그라운드 머지가 합친다 (`test_refresh_creates_segments`, forcemerge).
- refresh 와 flush 의 차이는? → 가시성 vs 커밋/translog 정리 (`test_refresh_vs_flush_translog`).

## 대응 테스트

- [tests/test_09_bulk_indexing.py](../tests/test_09_bulk_indexing.py)

## 참고

- Bulk API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk
- Python helpers (bulk/streaming_bulk/parallel_bulk): https://www.elastic.co/docs/reference/elasticsearch/clients/python/helpers
- 인덱싱 속도 튜닝 (refresh_interval, bulk 크기): https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed
- translog 와 flush: https://www.elastic.co/docs/reference/elasticsearch/index-settings/translog
- Refresh / Flush / Force merge API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-forcemerge
- 이력 보존 (soft deletes, retention lease): https://www.elastic.co/docs/reference/elasticsearch/index-settings/history-retention
- Lucene 세그먼트 (near real-time, 불변): https://www.elastic.co/docs/manage-data/data-store/near-real-time-search
