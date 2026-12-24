# 02. 스냅샷, 타임 트래블, 메타데이터 테이블

한 줄 요약: 모든 커밋은 **스냅샷** 하나(가끔 둘)를 남기고, 스냅샷은 그 시점의 전체 파일 목록을 manifest list 로 가리킨다. 지운 파일도 expire 전까지는 디스크에 남아 있어 옛 스냅샷 id 나 시각으로 그대로 읽을 수 있다.

## 핵심 개념

- **타임 트래블**: `table.scan(snapshot_id=...)`, `table.snapshot_as_of_timestamp(ms)` (그 시각에 current 였던 스냅샷, 첫 커밋 전이면 `None`), `table.history()` (snapshot-log), `table.snapshots()`.
- **summary**: `operation` 은 `append / delete / overwrite / replace` 중 하나. `additional_properties` 는 전부 문자열이고 `added-records, deleted-records, added-data-files, deleted-data-files, total-records, total-data-files, total-files-size, total-delete-files, total-position-deletes, total-equality-deletes` 등을 가진다. `total-*` 가 있어 스냅샷 하나만 보고도 테이블 크기를 안다.
- **operation 의 의미** (pyiceberg 기준)
  - 파일을 통째로 지울 수 있는 delete (`id < 3` 이 파일 하나와 정확히 일치) → `delete` 스냅샷. 데이터 파일은 안 쓴다.
  - 파일의 일부 행만 지우는 delete (`id = 4`) → 남는 행을 새 parquet 으로 다시 쓰고 `overwrite` 스냅샷 (copy-on-write, 07장).
  - `overwrite(df)` → **delete 스냅샷 + append 스냅샷 두 개**. 빈 테이블에 overwrite 하면 delete 가 아무것도 안 지워 append 하나만 남는다 (`UserWarning: Delete operation did not match any records`).
- **delete 의 manifest 처리**: 지운 파일이 들어 있던 manifest 만 다시 써서 그 엔트리를 `DELETED` 로 표시하고, 관계없는 manifest 는 옛 파일 그대로 가리킨다. `fetch_manifest_entry(io, discard_deleted=False)` 로 DELETED 엔트리를 볼 수 있다.
- **refs**: `table.refs()` 는 `{"main": SnapshotRef}`. `scan().use_ref("main")`, `snapshot_by_name("main")`. tag/branch 를 만들면 여기 늘어난다 (09장).
- **메타데이터 테이블** (`table.inspect`): `snapshots, history, refs, manifests, entries, files, data_files, delete_files, all_files, all_data_files, all_manifests, partitions, metadata_log_entries`. `files()` 는 현재 스냅샷의 살아 있는 파일, `all_data_files()` 는 모든 스냅샷의 파일.
- `scan().count()` 는 통계로 셀 수 있으면 파일을 안 읽고, `limit=` 은 행 수를 자른다. `inspect.partitions()` 는 파티션 없는 테이블에도 행 하나(record_count, file_count)를 준다.

## 실습 순서

1. append 두 번 사이에 시각을 기록해 두고 snapshot_id / 시각으로 과거를 읽는다.
2. delete·overwrite 뒤 `snapshots()` 의 operation 과 summary 를 비교한다.
3. delete 뒤 옛 스냅샷으로 지운 행을 다시 읽고, `inspect.files()` 와 `all_data_files()` 차이를 본다.
4. delete 가 manifest 를 어떻게 바꿨는지 manifest list 를 직접 읽어 본다.

## 헷갈렸던 점 / 함정

- `overwrite()` 가 스냅샷 두 개를 만든다는 것. "마지막 스냅샷" 만 보면 append 처럼 보이고, 하나 전이 delete 다. 두 스냅샷은 한 트랜잭션에서 나오지만 id 가 다르므로 타임 트래블로 "텅 빈 중간 상태"(total-records 0) 도 읽힌다.
- summary 값은 문자열이다. 숫자 비교 전에 `int()`.
- `Summary.operation` 은 `Operation` enum 이라 `.value` 로 문자열을 꺼낸다. `additional_properties` 는 dict.
- `snapshot_as_of_timestamp` 는 밀리초 정수. `time.time()*1000` 으로 만들 때 커밋과 같은 ms 에 걸리면 경계가 모호하므로 테스트에서 10ms 씩 띄웠다.

## 오해 → 실제

- 오해: `overwrite(df)` 는 operation 이 `overwrite` 인 스냅샷 하나를 만든다. → 실제: `delete` + `append` 두 스냅샷. `overwrite` operation 은 파일을 **부분적으로** 다시 쓸 때(행 단위 delete, 필터 overwrite 가 파일 일부에 걸릴 때) 나온다.
- (맞은 예측) delete 는 해당 파일이 있던 manifest 만 다시 쓰고 나머지는 재사용한다. 옛 스냅샷은 그대로 읽힌다. 첫 커밋 전 시각은 `None`.

## 스스로 답해볼 질문

- 스냅샷마다 전체 파일 목록을 다시 쓰나? → manifest list(목록의 목록) 는 매번 새로 쓰지만, manifest 자체는 바뀐 것만 다시 쓴다. 파일이 100만 개여도 append 한 번의 메타데이터 쓰기는 작다.
- 지운 행을 되살리려면? → 옛 snapshot_id 로 읽어 다시 쓰거나, 09장의 rollback.
- delete 가 `delete` 스냅샷인지 `overwrite` 스냅샷인지 왜 중요한가? → `overwrite` 는 parquet 을 다시 썼다는 뜻 = 쓰기 비용. 한 행 지우려고 파일 전체를 다시 쓴다 (07장).

## 대응 테스트

- [tests/test_02_snapshots.py](../tests/test_02_snapshots.py)

## 참고

- 스펙 — Snapshot summary / operation: https://iceberg.apache.org/spec/#snapshots
- pyiceberg Table API (scan, snapshots, time travel): https://py.iceberg.apache.org/api/#query-the-data
- pyiceberg inspect: https://py.iceberg.apache.org/api/#inspecting-tables
