# 09. 스냅샷 관리: expire, tag/branch, rollback

한 줄 요약: `expire_snapshots` 는 **metadata.json 의 `snapshots` 목록에서 빼는 것**이고 parquet/avro 는 한 바이트도 지우지 않는다 (pyiceberg 에는 고아 파일 삭제가 없다). tag/branch 는 `refs` 에 이름을 붙여 스냅샷을 expire 에서 보호하고, rollback 은 main 포인터만 옮긴다.

## 핵심 개념

- **expire**: `t.maintenance.expire_snapshots().by_id(id) / .by_ids([...]) / .older_than(datetime).commit()`. 현재(main) 스냅샷과 **어떤 ref 가 가리키는 스냅샷은 지울 수 없다** (`ValueError`). `older_than(now)` 는 현재 것만 남긴다. 지운 뒤 `scan(snapshot_id=옛것)` 은 `Snapshot not found`.
- **파일은 안 지운다**: expire 뒤에도 parquet·manifest·manifest list 수는 그대로다. `inspect.all_data_files()` 는 남은 스냅샷 기준이라 줄어들지만, 디스크의 고아 파일을 치우는 건 Spark `remove_orphan_files` (12장) 의 몫.
- **tag**: `manage_snapshots().create_tag(snapshot_id, "v1")`. 움직이지 않는 이름. `scan().use_ref("v1")`, `snapshot_by_name("v1")`. `remove_tag`.
- **branch**: `create_branch(snapshot_id, "dev")` 뒤 `append(df, branch="dev")`, `delete(filter, branch="dev")`. main 은 안 바뀌고 dev 의 스냅샷은 분기점을 parent 로 갖는다. main 에도 쓰면 두 갈래가 된다. `remove_branch`. (merge/fast-forward 는 pyiceberg 에 없다 — Spark `fast_forward` 프로시저.)
- **rollback**: `rollback_to_snapshot(id)` 는 main 의 **조상** 스냅샷으로만 (`not an ancestor` 오류). 새 스냅샷을 만들지 않고 `refs.main` 만 옮기며 `snapshot-log` 에 기록된다. 이후 커밋은 그 스냅샷을 parent 로 하므로 원래 뒤에 있던 스냅샷들은 main 의 조상이 아니게 된다 (expire 대상). `set_current_snapshot(id)` 는 조상이 아니어도 된다. `rollback_to_timestamp(ms)` 도 있다.
- **metadata.json 정리**: 속성 `write.metadata.delete-after-commit.enabled=true` + `write.metadata.previous-versions-max=N` 이면 커밋 때 현재 + 직전 N 개만 남기고 옛 metadata.json 을 **실제로 지운다** (`metadata-log` 도 N 개). 스냅샷/데이터와는 무관.
- 모든 ref 는 `max_ref_age_ms`, branch 는 추가로 `max_snapshot_age_ms`, `min_snapshots_to_keep` 을 가질 수 있다 (expire 정책용).

## 실습 순서

1. append/append/delete/append 로 스냅샷 4개를 만들고 `by_id`, `older_than(now)` 로 지우며 디스크 파일 수를 센다.
2. 현재 스냅샷·태그된 스냅샷 expire 거부.
3. tag 만들고 append 뒤에도 안 움직이는지, use_ref 로 읽기.
4. branch 에 append/delete 하고 main 과 비교, main 에 써서 분기.
5. rollback 뒤 history/parent 확인, 조상 아닌 스냅샷 거부, `set_current_snapshot`.
6. metadata.json 정리 속성.

## 헷갈렸던 점 / 함정

- `expire_snapshots()` 는 `table.maintenance` 아래에 있고 `manage_snapshots()` 는 `table` 바로 아래. 둘 다 builder 라 `.commit()` / `with` 로 끝내야 적용된다.
- `SnapshotRef.snapshot_ref_type` 은 enum 이라 `.value` 가 `"tag"`/`"branch"`. `inspect.refs()` 는 대문자 `TAG`/`BRANCH`.
- `scan().use_ref("dev")` 는 `DataScan` 을 돌려주므로 그 뒤에 `.to_arrow()`. `scan(snapshot_id=)` 와 섞어 쓰지 않는다.
- expire 가 파일을 안 지우므로 "스토리지 비용을 줄이려고 expire" 는 절반만 맞다. 반드시 orphan 제거를 따로 돌린다.

## 오해 → 실제

- 이 장의 예측(expire 는 metadata 만, 태그는 보호, rollback 은 포인터만, metadata.json 정리 속성) 은 모두 맞았다.

## 스스로 답해볼 질문

- expire 하면 데이터 파일도 지워지나? → 아니다 (pyiceberg). Spark 의 `expire_snapshots` 프로시저는 더 이상 참조되지 않는 파일을 지운다 — 엔진에 따라 다르다.
- 태그와 브랜치의 차이는? → 둘 다 `refs` 의 이름이지만 태그는 고정, 브랜치는 그 이름으로 커밋하면 움직인다. 태그 = "릴리스", 브랜치 = "WAP(write-audit-publish) 작업 공간".
- rollback 으로 잘못된 커밋을 되돌린 뒤 그 커밋은 어디 있나? → `snapshots` 에 그대로. 조상이 아니므로 다음 `older_than` expire 에 사라진다.

## 대응 테스트

- [tests/test_09_snapshot_management.py](../tests/test_09_snapshot_management.py)

## 참고

- 스펙 — Branches and Tags: https://iceberg.apache.org/spec/#branches-and-tags
- Iceberg 문서 — Branching and Tagging: https://iceberg.apache.org/docs/latest/branching/
- pyiceberg snapshot management / maintenance: https://py.iceberg.apache.org/api/#snapshot-management
- 테이블 속성 `write.metadata.*`: https://iceberg.apache.org/docs/latest/configuration/#write-properties
