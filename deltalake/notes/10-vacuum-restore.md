# 10. VACUUM, retention, restore

**한 줄 요약**: 지금까지의 모든 쓰기(overwrite, DML, OPTIMIZE)는 옛 parquet 을 디스크에 남겼다. `vacuum()` 이 "로그가 더 이상 가리키지 않고 보존 기간(기본 168시간)을 넘긴" 파일을 물리 삭제한다. 그 순간 그 파일에 의존하는 과거 버전의 타임 트래블과 restore 는 끝난다. `restore(v)` 는 과거 버전의 파일 목록을 **새 커밋** 으로 다시 add 하는 것이라 파일이 남아 있어야 한다.

## 핵심 개념
- **vacuum(retention_hours, dry_run=True, enforce_retention_duration=True)**: 기본은 dry run(후보 목록만). 168시간(`delta.deletedFileRetentionDuration`) 미만은 `enforce_retention_duration=False` 를 같이 줘야 한다 — "지금 읽고 있는 리더가 보는 파일을 지우는 사고" 를 막는 안전장치.
- **무엇을 지우나**: 테이블 디렉터리 안에 있지만 **현재 스냅샷이 참조하지 않는** parquet(remove 된 것, 실패한 커밋이 남긴 것). `_delta_log` 는 건드리지 않는다(그건 02장 cleanup_metadata).
- **기록**: `VACUUM START` / `VACUUM END` 커밋이 history 에 남는다.
- **타임 트래블 뒤**: 로그가 있으니 `DeltaTable(path, version=0)` 객체는 만들어지지만 읽으면 "file not found".
- **restore(target)**: target 은 버전 번호 또는 timestamp. 메트릭 `numRemovedFile / numRestoredFile`. 버전은 뒤로 가지 않고 **앞으로** 간다 (v3 = RESTORE). 파일을 복사하지 않아 즉시 끝난다. 되돌리기도 그냥 또 restore.
- **vacuum 뒤 restore**: "Find missing file … when restore" 로 거부. `ignore_missing_files=True` 면 커밋은 되지만 없는 파일을 가리키는 깨진 버전이 된다 — 쓰지 말 것.
- **운영 순서**: OPTIMIZE(09) → 며칠 뒤 vacuum. retention 은 "가장 긴 쿼리 시간" 과 "되돌리고 싶은 기간" 중 긴 쪽. GDPR 삭제(06장 delete)는 vacuum 까지 돌아야 디스크에서 사라진다.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_10_vacuum_restore.py -v
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable, write_deltalake
write_deltalake('/tmp/v', pa.table({'id':[1]})); write_deltalake('/tmp/v', pa.table({'id':[2]}), mode='overwrite')
print(DeltaTable('/tmp/v').vacuum(retention_hours=0, enforce_retention_duration=False))   # dry run: 후보
print(DeltaTable('/tmp/v').restore(0), DeltaTable('/tmp/v').to_pyarrow_table(engine='datafusion').to_pydict())"
ls /tmp/v
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) `restore(ignore_missing_files=True)` 가 "빈 테이블로라도 되살린다" 일 줄 알았다.** 실제로는 없는 파일을 add 한 커밋을 만들고 읽기가 깨진다. 그 뒤 다른 버전으로 다시 restore 해야 산다.
- `vacuum()` 은 **기본이 dry run** 이다. 돌렸는데 용량이 안 줄면 `dry_run=False` 를 빠뜨린 것.
- `retention_hours=0` 은 테스트에서만. 운영에서 0 으로 두면 지금 실행 중인 긴 쿼리가 읽던 파일이 사라져 실패한다(03장 OCC 는 커밋만 보호하지 읽기를 보호하지 않는다).
- vacuum 은 로그(`_delta_log`)와 `_change_data`(11장 CDF) 를 각각 다르게 취급한다. CDF 파일도 retention 을 넘긴 것은 vacuum 이 지운다.
- restore 는 스키마도 되돌린다(05장). 열을 추가한 뒤 restore 하면 열이 사라진다.

## 오해 → 실제 (테스트로 확인)
- **오해**: vacuum 은 바로 지운다.
  **실제**: 기본 dry run + 168시간 보존 + 그 미만은 명시적 플래그 필요. (`test_vacuum_is_dry_run_by_default_and_refuses_short_retention`)
- **오해**: restore 는 버전 번호를 되돌린다.
  **실제**: 새 커밋(v3 RESTORE)이 생기고 옛 파일을 다시 add 한다. 파일 복사 없음. (`test_restore_is_a_new_commit_that_re_adds_old_files`)
- **오해**: vacuum 뒤에도 로그가 있으니 과거 버전은 읽힌다.
  **실제**: 객체는 만들어지나 읽기는 "not found". restore 도 거부. (`test_vacuum_deletes_unreferenced_files_and_breaks_time_travel`, `test_restore_after_vacuum_cannot_bring_the_data_back`)
- **오해**: OPTIMIZE 가 용량을 줄인다.
  **실제**: OPTIMIZE 뒤 21개, vacuum 뒤 1개. (`test_vacuum_after_optimize_reclaims_the_small_files`)

## 스스로 답해볼 질문
1. 보존 기간 7일, 매일 overwrite 하는 1TB 테이블의 디스크 사용량은 대략 얼마인가?
2. vacuum 이 돌고 있는 동안 다른 writer 가 overwrite 하면 방금 add 된 파일이 지워질 수 있나? (VACUUM START 커밋의 역할)
3. 실수로 `delete` 한 행을 되살리는 가장 싼 방법은? (restore vs CDF 로 preimage 재삽입)

## 대응 테스트
- [tests/test_10_vacuum_restore.py](../tests/test_10_vacuum_restore.py)

## 참고
- delta-rs vacuum: https://delta-io.github.io/delta-rs/usage/managing-tables/#vacuuming-tables
- delta-rs restore: https://delta-io.github.io/delta-rs/usage/managing-tables/#restoring-tables
- DeltaTable.vacuum / restore API: https://delta-io.github.io/delta-rs/api/delta_table/
- Delta 문서: Remove files no longer referenced (vacuum) — https://docs.delta.io/latest/delta-utility.html#remove-files-no-longer-referenced-by-a-delta-table
