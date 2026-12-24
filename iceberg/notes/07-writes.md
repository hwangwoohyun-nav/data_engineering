# 07. 쓰기: append / overwrite / delete / upsert

한 줄 요약: pyiceberg 의 모든 쓰기는 **copy-on-write** 다. 행 하나를 지우거나 바꾸려면 그 행이 든 parquet 을 (그 행만 빼고) 통째로 다시 쓴다. 파일 전체가 조건에 맞으면 다시 쓰지 않고 manifest 에서만 뺀다. 옛 파일은 디스크에 남는다.

## 핵심 개념

| API | 하는 일 | 스냅샷 |
|---|---|---|
| `append(df)` | 새 parquet + manifest 추가 | `append` 1개 (빈 df 라도 0 파일짜리 스냅샷을 만든다) |
| `delete(filter)` | 파일 전체가 맞으면 manifest 에서 제거, 일부만 맞으면 남는 행으로 재작성 | 전체 제거만이면 `delete`, 재작성이 있으면 `overwrite`. 아무것도 안 맞으면 **스냅샷 없음** + `UserWarning` |
| `delete()` | 필터 없음 = 전부 삭제 | `delete` |
| `overwrite(df, overwrite_filter=)` | `delete(filter)` 뒤 `append(df)` | `delete`/`overwrite` + `append` 2개 |
| `dynamic_partition_overwrite(df)` | df 에 있는 파티션 값만 통째로 교체 | `delete` + `append` |
| `upsert(df, join_cols=)` | 키가 있고 값이 다른 행은 교체, 없는 행은 삽입 | `overwrite`(바뀐 행 제거) + `append`(바뀐 행) + `append`(새 행) 최대 3개 |

- **비용의 단위는 파일**: 1000행 파일에서 `id = 500` 하나를 지우면 `deleted-records 1000 / added-records 999`, 다시 쓴 바이트는 원래 파일과 거의 같다. 두 파일에 걸치면 둘 다 재작성.
- **`overwrite_filter` 는 검사하지 않는다**: 필터 밖의 행을 df 에 넣어도 그대로 append 되어 중복이 생긴다 (`id = 50` 이 2행). 필터와 df 의 일치는 호출자 책임.
- **`dynamic_partition_overwrite`** 는 현재 스펙이 **identity 파티션일 때만** 된다. day/bucket 같은 transform 이면 `ValueError: ... does not support a table with non-identity-transform field`, 파티션이 없으면 `unpartitioned` 오류.
- **`upsert`**: `join_cols` 를 주거나 스키마에 `set_identifier_fields` 를 둬야 한다. 값이 같은 행은 `rows_updated` 에 세지 않는다. df 안에 키가 중복되면 `Duplicate rows` 거부. 업데이트는 "바뀐 행이 든 파일 재작성(그 행 제외) + 바뀐 행만 담은 새 파일" 이라 작은 파일이 늘어난다.
- summary 에서 `added-data-files` 같은 키는 해당 값이 0 이면 **키 자체가 없다** (`delete` 스냅샷에 added-* 없음).

## 실습 순서

1. 1000행 파일에서 한 행 delete → summary 의 records/files/size 비교.
2. 세 파일 중 두 파일에 걸친 delete, 파일 전체 delete, 안 맞는 delete.
3. `overwrite(filter)` 로 일부 교체, 필터 밖 행이 들어갈 때.
4. identity 파티션에서 `dynamic_partition_overwrite`, day 파티션/무파티션에서 거부.
5. `upsert` 의 updated/inserted 수와 스냅샷 수.

## 헷갈렸던 점 / 함정

- `delete` 가 "일부만 지우는" 경우 operation 이 `overwrite` 라서 summary 만 보면 overwrite 처럼 보인다 (02장).
- `UpsertResult` 는 `rows_updated`, `rows_inserted` 둘뿐. 삭제(`when_not_matched_by_source`) 는 없다.
- `t.delete("id > 100")` 처럼 안 맞는 필터는 예외가 아니라 경고. 테스트에선 `pytest.warns` 로 잡았다.
- 빈 arrow 테이블 append 도 스냅샷을 남긴다. "바뀐 게 없으면 스냅샷이 없다" 는 delete 에만 해당.

## 오해 → 실제

- 오해: `overwrite_filter` 밖의 행이 df 에 있으면 거부된다. → 실제: 검사하지 않고 그대로 넣어 중복이 생긴다.
- 오해: `dynamic_partition_overwrite` 는 day 파티션에도 된다. → 실제: identity 파티션만. transform 은 아직 미지원.
- 오해: upsert 는 `overwrite` + `append` 2개 스냅샷, 파일 2개. → 실제: 3개 스냅샷(overwrite, append, append), 파일 3개. 바뀐 행이 별도 파일로 들어간다.
- 오해: 빈 df 를 append 하면 스냅샷이 안 생긴다. → 실제: 0 파일 스냅샷이 생긴다.
- (맞은 예측) 한 행 delete = 파일 재작성(크기 ≈ 원본). 값이 같은 행은 updated 로 세지 않는다. 안 맞는 delete 는 스냅샷 없음.

## 스스로 답해볼 질문

- 한 행을 지우면 몇 바이트를 다시 쓰나? → 그 행이 든 파일 크기만큼. 파일이 클수록 비싸다. (Delta 의 copy-on-write 도 같고, Delta 의 Deletion Vector / Iceberg 의 merge-on-read delete 파일은 이 비용을 "읽기" 로 옮긴다, 12장.)
- 작은 파일이 자꾸 생기는 이유는? → upsert/append 마다 새 parquet. 합치는 건 Spark `rewrite_data_files` (12장). pyiceberg 에는 compaction 이 없다.
- 멱등하게 재적재하려면? → `overwrite(df, filter)` 또는 identity 파티션 + `dynamic_partition_overwrite`. 같은 배치를 두 번 돌려도 결과는 같다 (단, 필터 밖 행은 중복).

## 대응 테스트

- [tests/test_07_writes.py](../tests/test_07_writes.py)

## 참고

- pyiceberg 쓰기 API: https://py.iceberg.apache.org/api/#write-support
- pyiceberg upsert: https://py.iceberg.apache.org/api/#upsert
- 스펙 — Row-level deletes (copy-on-write vs merge-on-read): https://iceberg.apache.org/spec/#row-level-deletes
