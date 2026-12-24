# 09. OPTIMIZE: compaction 과 Z-order

**한 줄 요약**: 작은 파일이 많으면 읽기마다 파일 열기·메타데이터 비용이 쌓이고 통계 skipping 도 무력해진다. `optimize.compact()` 는 작은 파일을 `target_size` 로 묶고, `optimize.z_order([...])` 는 묶으면서 여러 열의 값이 **파일 단위로 모이도록** 재배치해 두 열 이상의 필터가 동시에 파일을 건너뛰게 한다. 둘 다 데이터는 안 바꾼다(`dataChange=false`).

## 핵심 개념
- **작은 파일 문제**: 50번 append = 50개 파일(각 780B). 읽기는 50번 열고, 로그 add 도 50줄. 스트리밍/마이크로배치 테이블의 숙명.
- **compact**: 메트릭 `numFilesAdded / numFilesRemoved / filesAdded(avg,max,min) / partitionsOptimized`. 파티션 안에서만 묶는다 (`partition_filters` 로 범위 제한). 묶을 게 없으면 커밋도 없다(`numFilesAdded 0`).
- **target_size**: 기본 약 100MB(`delta.targetFileSize`). 테스트에서는 100KB 로 29KB×20 → 7개.
- **dataChange=false**: OPTIMIZE 의 add/remove 는 "같은 데이터의 다른 배치" 다. CDF(11장)나 스트리밍 리더는 이 커밋을 건너뛴다. 03장 충돌 규칙에서도 다르게 취급된다.
- **Z-order**: 선형 정렬은 첫 열만 돕는다(`x` 정렬: `x<100` 1개, `y<100` 10개). Z-order 는 (x, y) 를 Z-curve 로 섞어 정렬해 두 열의 min/max 범위가 모두 좁아진다. 효과는 파일이 많을수록, 열이 적을수록(2~4개) 크다. 카디널리티 낮은 열은 넣지 않는다.
- **디스크**: OPTIMIZE 뒤에도 옛 파일은 남는다(51개). 용량 회수는 10장 vacuum.
- **언제**: 배치 적재 직후 하루 한 번, 또는 파일 수/평균 크기 임계값 기준. 자주 하면 재작성 비용이 읽기 이득을 넘는다.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_09_optimize.py -v
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable, write_deltalake
for i in range(50): write_deltalake('/tmp/o', pa.table({'id':[i]}), mode='append' if i else 'error')
print(len(DeltaTable('/tmp/o').file_uris())); m = DeltaTable('/tmp/o').optimize.compact(); print(m['numFilesAdded'], m['numFilesRemoved'], len(DeltaTable('/tmp/o').file_uris()))"
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) Z-order 결과 파일 수는 같은 입력에도 4개/5개로 흔들렸다.** 묶음(bin packing)이 압축 후 크기 기준이라 그렇다. 테스트는 정확한 수가 아니라 "두 열 모두 전체보다 적게 연다" 를 단언한다.
- 파일이 2~3개뿐이면 Z-order 효과가 안 보인다 (범위가 0..999 전체). 파일이 수십 개는 돼야 min/max 가 갈린다. 작은 실험으로 "효과 없다" 결론 금지.
- `optimize.compact()` 는 **파티션 경계를 넘지 않는다.** 파티션 1,000개(04장)에 파일 1개씩이면 compact 는 아무것도 못 한다. 그건 파티션 설계 문제.
- 메트릭의 `filesAdded`/`filesRemoved` 는 JSON **문자열** 이다. 숫자로 쓰려면 `json.loads`.
- Z-order 는 "정렬" 이라기보다 "재배치" 다. 파일 안의 행 순서는 x 순도 y 순도 아니다. 단일 열 범위 조회만 한다면 그냥 정렬 후 쓰기가 더 좋다.

## 오해 → 실제 (테스트로 확인)
- **오해**: OPTIMIZE 는 파일을 합치면서 옛 파일을 지운다.
  **실제**: 디스크에는 51개(옛 50 + 새 1). 로그가 remove 할 뿐. (`test_compact_merges_small_files_into_one_without_changing_data`)
- **오해**: OPTIMIZE 커밋도 일반 쓰기처럼 `dataChange=true` 다.
  **실제**: add/remove 모두 `false`. (`test_optimize_commit_is_marked_as_no_data_change`)
- **오해**: x 로 정렬해 두면 y 조건도 어느 정도 빨라진다.
  **실제**: y 조건은 10개 파일 전부 연다. Z-order 만 둘 다 줄인다. (`test_sorting_by_one_column_only_helps_that_column`, `test_z_order_lets_both_columns_skip`)
- **오해**: 랜덤 데이터도 파일이 나뉘어 있으면 조금은 건너뛴다.
  **실제**: 모든 파일 min/max 가 0..999 라 0개 건너뜀. 통계는 배치(레이아웃)가 전부다. (`test_random_layout_cannot_skip_anything`)

## 스스로 답해볼 질문
1. 매 5분 append 하는 테이블에 OPTIMIZE 를 몇 시간마다 돌리면 좋은가? 돌리는 동안 append 와 충돌하나? (03장: OPTIMIZE 는 dataChange=false)
2. Z-order 열을 5개 주면 왜 효과가 희석되나?
3. `target_size` 를 1GB 로 두면 읽기·쓰기·DML(06장) 각각에 어떤 영향이 있나?

## 대응 테스트
- [tests/test_09_optimize.py](../tests/test_09_optimize.py)

## 참고
- delta-rs OPTIMIZE (compact / z_order): https://delta-io.github.io/delta-rs/usage/optimize/small-file-compaction-with-optimize/ , https://delta-io.github.io/delta-rs/usage/optimize/delta-lake-z-order/
- TableOptimizer API: https://delta-io.github.io/delta-rs/api/delta_table/delta_table_optimizer/
- Delta 문서: Optimize / Z-ordering — https://docs.delta.io/latest/optimizations-oss.html
