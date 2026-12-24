# 01. 테이블 포맷 해부

한 줄 요약: Iceberg 테이블은 `metadata.json` → snapshot → **manifest list**(avro) → **manifest**(avro) → parquet 의 4층 트리다. append 한 번은 새 parquet·새 manifest·새 manifest list·새 metadata.json 을 각각 하나씩 만들고, **옛 manifest 는 다시 쓰지 않고 새 manifest list 가 그대로 가리킨다.**

## 핵심 개념

| 층 | 파일 | 담는 것 |
|---|---|---|
| metadata.json | `metadata/0000N-<uuid>.metadata.json` | 스키마들, 파티션 스펙들, 정렬 순서들, 속성, **snapshots 목록**, `current-snapshot-id`, `refs`(main 브랜치), `snapshot-log`, `metadata-log`, `last-sequence-number` |
| manifest list | `metadata/snap-<snapshot-id>-0-<uuid>.avro` | 스냅샷 하나가 가진 manifest 들의 목록. manifest 마다 경로·added/existing/deleted 파일 수·추가한 스냅샷 id·sequence number·파티션 요약 |
| manifest | `metadata/<uuid>-m0.avro` | 데이터 파일 목록. 엔트리마다 status(ADDED/EXISTING/DELETED), 파일 경로·포맷·record_count·크기, **열 ID 를 키로 한 통계**(value_counts, null_value_counts, lower/upper_bounds) |
| data | `data/00000-0-<uuid>.parquet` | 실제 행 |

- **스냅샷**: `snapshot-id`, `parent-snapshot-id`, `sequence-number`(1,2,3…), `manifest-list` 경로, `summary`(operation, added-records, total-records …). metadata.json 의 `snapshots` 배열에 전부 쌓인다 (09장 expire 전까지).
- **sequence number**: 커밋 순서. manifest 와 manifest 엔트리에도 찍혀 있어, 나중에 delete 파일이 어느 데이터 파일보다 뒤에 왔는지 판단하는 데 쓴다 (12장 merge-on-read).
- **snapshot-log** 는 "언제 어느 스냅샷이 current 였나" (타임 트래블용), **metadata-log** 는 이전 metadata.json 경로들 (현재 파일 자신은 빠진다).
- **`refs`**: `main` 브랜치가 현재 스냅샷을 가리킨다. tag/branch 는 09장.
- `table.inspect.snapshots()/manifests()/files()/entries()/history()/metadata_log_entries()` 가 이 파일들을 arrow 테이블로 보여 준다. 원본을 직접 보려면 `snapshot.manifests(table.io)` → `manifest.fetch_manifest_entry(table.io)`.

## 실습 순서

1. create → append → append 하면서 `.metadata.json / snap-*.avro / *-m0.avro / *.parquet` 개수를 센다.
2. 파일 이름 규칙 확인. metadata.json 을 열어 snapshots/snapshot-log/metadata-log/refs 를 본다.
3. 두 번째 스냅샷의 manifest list 가 manifest 2개를 가리키고, 옛 manifest 파일은 첫 스냅샷의 것 그대로인지 확인.
4. manifest 엔트리의 통계가 열 ID(1=id, 2=name) 를 키로 하는 것을 본다.
5. `inspect.*` 결과와 원본 파일이 일치하는지 비교.

## 헷갈렸던 점 / 함정

- `inspect.snapshots()` 의 `summary` 는 arrow **map** 타입이라 `to_pylist()` 하면 `[("added-records","3"), …]` 튜플 리스트로 온다. `dict(...)` 로 감싸야 한다. 값은 전부 문자열.
- `metadata-log` 는 3번째 metadata.json 시점에 2개(00000, 00001) 다. 현재 파일은 안 들어간다. `inspect.metadata_log_entries()` 는 현재 것까지 3개를 돌려준다.
- 통계의 `lower_bounds/upper_bounds` 는 bytes 다. long 은 little-endian 8바이트, 문자열은 UTF-8 그대로.
- manifest 이름의 `-m0` 는 한 커밋에서 쓴 manifest 번호. 파티션이 많거나 파일이 많으면 `-m1`, `-m2` 가 생긴다.

## 오해 → 실제

- 이 장의 예측(append 마다 parquet/manifest/manifest list/metadata.json 각 +1, 옛 manifest 재사용) 은 모두 맞았다. 틀린 것 없음.

## 스스로 답해볼 질문

- append 두 번이면 manifest 는 몇 개? → 2개. 두 번째 manifest list 가 둘을 모두 가리킨다. (manifest 가 수천 개로 늘어나는 문제는 Spark 의 `rewrite_manifests` 로 다룬다, 12장.)
- 테이블 상태를 알려면 로그를 재생해야 하나? → 아니다. 현재 metadata.json 하나 + 현재 스냅샷의 manifest list 만 읽으면 된다. 옛 스냅샷은 타임 트래블 때만 읽는다.
- 통계는 왜 열 이름이 아니라 열 ID 로 저장되나? → 열 이름을 바꿔도 옛 파일 통계가 그대로 유효하도록 (03장).

## 대응 테스트

- [tests/test_01_metadata_tree.py](../tests/test_01_metadata_tree.py)

## 참고

- 스펙 — Snapshots / Manifest Lists / Manifests: https://iceberg.apache.org/spec/#snapshots
- 스펙 — Sequence Numbers: https://iceberg.apache.org/spec/#sequence-numbers
- pyiceberg inspect 메타데이터 테이블: https://py.iceberg.apache.org/api/#inspecting-tables
