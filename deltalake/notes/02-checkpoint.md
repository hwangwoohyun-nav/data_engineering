# 02. 체크포인트와 로그 정리

**한 줄 요약**: 버전 N 을 읽으려면 0..N 로그를 전부 재생해야 한다. 체크포인트(`NNN.checkpoint.parquet`)는 그 재생 결과를 parquet 으로 저장한 것이라, 리더는 `_last_checkpoint` 가 가리키는 체크포인트 + 그 뒤의 JSON 몇 개만 읽는다. 오래된 JSON 은 `cleanup_metadata` 가 지우고, 지운 구간의 타임 트래블은 사라진다.

## 핵심 개념
- **체크포인트 파일**: `_delta_log/00000000000000000011.checkpoint.parquet`. 열이 액션 종류(`add`, `remove`, `metaData`, `protocol`, `txn`, `domainMetadata`, `sidecar`), 행이 액션 하나. 버전 11 의 상태 = add 12 행 + metaData 1 + protocol 1.
- **`_last_checkpoint`**: `{"version": 11, "size": 14, "numOfAddFiles": 12, ...}`. 리더는 이 파일 하나를 먼저 읽고 어디서 시작할지 안다 (객체 저장소에서 LIST 를 줄이는 게 목적).
- **자동 생성**: 테이블 속성 `delta.checkpointInterval` (delta-rs 기본 100). `(version + 1) % interval == 0` 인 커밋에서 writer 가 만든다. 5 로 두면 버전 4, 9, 14 …
- **수동 생성**: `DeltaTable.create_checkpoint()`. 긴 배치 끝에 호출해 두면 다음 리더가 빠르다.
- **`cleanup_metadata()`**: 최신 체크포인트보다 오래되고 `delta.logRetentionDuration`(기본 30일) 을 넘긴 JSON/체크포인트를 지운다. **데이터 parquet 은 건드리지 않는다** (그건 vacuum).
- **`compact_logs(start, end)`**: 구간의 JSON 을 하나의 `start.end.compacted.json` 으로 합친다. `commitInfo` 는 빠지고 상태 액션만 남는다. 원본은 그대로.
- **읽기 경로**: `_last_checkpoint` → 체크포인트 parquet → 그 뒤 JSON 순서 재생. 체크포인트 이전 JSON 이 없어도 최신은 읽힌다. 대신 그 구간의 `DeltaTable(version=k)` 는 `TableNotFoundError`.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_02_checkpoint.py -v
uv run python -c "
import pyarrow as pa, pyarrow.parquet as pq; from deltalake import DeltaTable, write_deltalake
for i in range(12): write_deltalake('/tmp/cp', pa.table({'id':[i]}), mode='append' if i else 'error')
DeltaTable('/tmp/cp').create_checkpoint()
print(pq.read_table('/tmp/cp/_delta_log/00000000000000000011.checkpoint.parquet').to_pandas()[['add','metaData','protocol']].notna().sum())"
cat /tmp/cp/_delta_log/_last_checkpoint
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) delta-rs 의 기본 체크포인트 간격은 10 이 아니라 100** 이다 (Spark 문서의 10 을 기억하고 있었다). 12 커밋 뒤에 체크포인트가 없어서 당황했다. 테이블 속성으로 바꾸거나 수동 생성한다.
- `cleanup_metadata()` 는 기본 보존 기간(30일) 때문에 방금 만든 로그는 하나도 안 지운다. 테스트에서는 `alter.set_table_properties({"delta.logRetentionDuration": "interval 0 seconds"})` 로 줄였다. 운영에서 이걸 0 으로 두면 타임 트래블이 사실상 없어진다.
- 로컬 디스크에서는 300 버전을 체크포인트 없이 읽어도 2ms 다. 체크포인트의 가치는 **객체 저장소** 에서 LIST + GET 300번이 수 초가 될 때 나온다. 로컬 벤치마크로 "효과 없네" 라고 결론 내리지 말 것.
- `cleanup_metadata` 뒤 남는 것은 "최신 체크포인트 + 그 버전의 JSON" 이다. 체크포인트만 남는 게 아니다.
- `compact_logs` 는 리더가 쓰는 공식 경로가 아니다 (실험적). 체크포인트와 혼동하지 말 것.

## 오해 → 실제 (테스트로 확인)
- **오해**: 10 커밋마다 체크포인트가 자동으로 생긴다.
  **실제**: 기본 100. 버전 99 에서 처음 생겼다. `delta.checkpointInterval=5` 면 4, 9. (`test_default_checkpoint_interval_is_100_commits`, `test_checkpoint_interval_is_a_table_property`)
- **오해**: 로그를 지우면 테이블이 깨진다.
  **실제**: 체크포인트 이전 JSON 을 전부 지워도 최신은 그대로 읽힌다. 깨지는 것은 그 구간의 타임 트래블뿐. (`test_table_loads_from_checkpoint_even_if_older_json_logs_are_gone`)
- **오해**: `cleanup_metadata` 가 안 쓰는 parquet 도 지운다.
  **실제**: `_delta_log` 안만 정리한다. 데이터 파일 12개는 그대로. (`test_cleanup_metadata_deletes_logs_older_than_retention`)
- **오해**: 체크포인트는 JSON 로그를 합친 것(같은 내용)이다.
  **실제**: 재생 결과(스냅샷)다. `remove` 된 파일과 `commitInfo` 는 들어가지 않는다. 합친 것은 `compact_logs` 쪽. (`test_checkpoint_parquet_is_the_replayed_snapshot`, `test_compact_logs_merges_a_version_range_into_one_file`)

## 스스로 답해볼 질문
1. 리더 A 가 버전 11 을 읽는 중에 writer B 가 `cleanup_metadata` 로 0..10 JSON 을 지우면 A 는 어떻게 되나?
2. 체크포인트를 매 커밋마다 만들면 무엇이 나빠지나? (쓰기 비용, 파일 크기)
3. 체크포인트 parquet 안의 `add.stats` 는 JSON 문자열인가, 구조체인가? 어느 쪽이 data skipping 에 유리한가? (`stats_parsed`)

## 대응 테스트
- [tests/test_02_checkpoint.py](../tests/test_02_checkpoint.py)

## 참고
- delta-rs: 체크포인트와 로그 정리 — https://delta-io.github.io/delta-rs/usage/managing-tables/#checkpoints
- DeltaTable.create_checkpoint / cleanup_metadata API: https://delta-io.github.io/delta-rs/api/delta_table/
- 테이블 속성 (checkpointInterval, logRetentionDuration): https://docs.delta.io/latest/table-properties.html
- 프로토콜: Checkpoints / Last Checkpoint File — https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints
