# 07. 변경: mutation 과 경량 DELETE/UPDATE

한 줄 요약: 파트는 불변이므로 ClickHouse 의 "변경" 은 셋 중 하나다. ① **mutation**(`ALTER TABLE … UPDATE/DELETE`): 영향 받는 파트를 **통째로 다시 쓰는** 비동기 백그라운드 작업. ② **경량 DELETE**(`DELETE FROM`): `_row_exists` 마스크 열만 쓰는 mutation 이라 즉시 숨겨지고 실제 삭제는 머지 때. ③ **경량 UPDATE**(`UPDATE … SET`): 바뀐 행만 담은 **패치 파트** 를 써 두고 읽을 때 합친다. 셋 다 머지/mutation 풀이 일하므로 `SYSTEM STOP MERGES` 면 멈춘다.

## 핵심 개념

### ALTER TABLE … UPDATE/DELETE = mutation
- 명령은 즉시 돌아오고(`mutations_sync = 0`) `system.mutations` 에 `is_done`, `parts_to_do`, `latest_fail_reason` 으로 진행이 보인다. `mutations_sync = 1`(이 복제본), `2`(모든 복제본) 이면 끝날 때까지 기다린다.
- 결과는 **새 파트** 다: `all_1_1_0` → `all_1_1_0_3` (끝 숫자 = mutation 버전). 10행만 바꿔도 100만 행 파트 전체를 다시 쓴다(`part_log` 의 `MutatePart`, rows 1,000,000). 조건에 안 걸리는 파트는 읽지 않고 하드링크로 새 이름만 만든다(rows 0).
- 정렬 키 열은 바꿀 수 없다(`Code: 420 Cannot UPDATE key column`). `ALTER DELETE` 로 비운 파트는 0행짜리로 남았다가 머지 때 정리된다.
- mutation 버전은 **그 시점까지의 블록** 만 덮는다. 머지를 멈추고 `UPDATE` 를 걸어 둔 뒤 넣은 행(블록 3) 은 버전 2 가 손대지 않는다(`all_3_3_0` 그대로).
- 실패하는 mutation(`throwIf`) 은 `latest_fail_reason` 을 남기며 **계속 재시도** 하고, 그 뒤에 건 mutation 들은 순서를 기다리며 **모두 막힌다**. `KILL MUTATION WHERE mutation_id = …` 로 치우면 목록에서 사라지고 뒤 것이 진행된다. 한도: `number_of_mutations_to_delay` 500 / `to_throw` 1000.

### 경량 DELETE: `DELETE FROM t WHERE …`
- 실체는 `UPDATE _row_exists = 0 WHERE …` mutation 이다. 다른 열은 하드링크하고 마스크 열만 쓰므로 빠르고(100만 행 17ms), `count()` 는 즉시 줄어든다. `system.parts.rows` 는 그대로(1,000,000) 이고 `apply_deleted_mask = 0` 으로 읽으면 다시 보인다.
- 기본 `lightweight_deletes_sync = 2` 라 마스크 쓰기가 끝나야 돌아온다. **머지가 멈춰 있으면 영원히 기다린다**(이 장 탐색에서 `SYSTEM STOP MERGES` 뒤 `DELETE` 가 5분 넘게 걸렸다). `lightweight_deletes_sync = 0` 이면 바로 돌아오지만 행도 아직 보인다.
- 삭제된 행은 머지(`OPTIMIZE FINAL`) 때 물리적으로 사라진다. 마스크가 있는 동안 `count()` 지름길을 못 써 전체를 읽는다(1,000,000 read_rows).

### 경량 UPDATE: `UPDATE t SET … WHERE …` (패치 파트)
- 테이블에 `enable_block_number_column = 1, enable_block_offset_column = 1` 이 있어야 한다(없으면 `Code: 48`). 26.12 에선 `enable_lightweight_update = 1` 이 기본.
- 바뀐 행(100행) 만 담은 `patch-<hash>-all_3_3_0_2` 파트가 생기고 원본 `all_1_1_0` 은 그대로다. `system.mutations` 에는 아무것도 없다. 읽을 때 패치를 합치며(`apply_patch_parts = 0` 이면 옛값) 겹치는 갱신은 패치가 쌓인다. 머지가 패치를 본 파트에 적용한다. 정렬 키는 역시 못 바꾼다.

### 셋을 고르는 기준
| | 비용 | 반영 | 용도 |
|---|---|---|---|
| `ALTER … UPDATE/DELETE` | 파트 전체 재작성 | 비동기 | 드문 대량 정정, GDPR 삭제 |
| `DELETE FROM` | 마스크 열만 | 즉시 숨김 | 자주 쓰는 삭제 |
| `UPDATE … SET` | 패치 파트 | 즉시 | 소량 갱신 |
| 파티션 DROP(03장) | 메타데이터 | 즉시 | 시간 범위 삭제 |
| ReplacingMergeTree(06장) | 삽입 비용뿐 | 머지/FINAL | 스트림 upsert |

## 헷갈렸던 점 / 함정
- "UPDATE 가 끝났다" 는 응답과 "데이터가 바뀌었다" 는 별개다(mutation 비동기). 테스트/배치는 `mutations_sync` 로 기다리거나 `system.mutations` 를 본다.
- 실패한 mutation 하나가 그 테이블의 모든 뒤 mutation 을 막는다. 모니터링 대상.
- `SYSTEM STOP MERGES` 는 머지만 멈추는 게 아니라 mutation, 경량 DELETE 까지 멈춘다.

## 오해 → 실제
- 오해: 경량 DELETE 는 mutation 과 다른 경로라 머지가 멈춰 있어도 된다. → 실제: `UPDATE _row_exists = 0` mutation 이고 머지 풀이 수행한다. `STOP MERGES` 상태에서 기본 설정(`lightweight_deletes_sync = 2`) 으로 실행하면 응답이 오지 않는다.
- 오해: 경량 UPDATE 도 `system.mutations` 에 보인다. → 실제: 패치 파트를 쓰는 별도 경로라 mutation 목록에 없다.

## 대응 테스트
- [tests/test_07_mutations.py](../tests/test_07_mutations.py)

## 참고
- ALTER UPDATE/DELETE (mutation): https://clickhouse.com/docs/sql-reference/statements/alter/update , https://clickhouse.com/docs/sql-reference/statements/alter/delete , mutation 개요: https://clickhouse.com/docs/sql-reference/statements/alter#mutations
- 경량 DELETE: https://clickhouse.com/docs/sql-reference/statements/delete
- 경량 UPDATE(패치 파트): https://clickhouse.com/docs/sql-reference/statements/update
- 갱신 전략 가이드: https://clickhouse.com/docs/guides/developer/mutations , https://clickhouse.com/docs/managing-data/updating-data
- system.mutations: https://clickhouse.com/docs/operations/system-tables/mutations , KILL MUTATION: https://clickhouse.com/docs/sql-reference/statements/kill#kill-mutation
