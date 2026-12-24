# 06. 통계, data skipping, 정렬

한 줄 요약: manifest 엔트리는 파일마다 열별 `lower_bound / upper_bound / value_count / null_value_count` 를 갖고, `plan_files()` 는 **파일을 열지 않고 이 bound 만으로** 필터와 겹치지 않는 파일을 뺀다. 파티션이 없어도 파일 안의 값 범위가 좁으면(시간순 append 처럼) 건너뛴다.

## 핵심 개념

- **통계의 위치**: parquet 안에도 row group 통계가 있지만, Iceberg 는 manifest(avro) 에 파일 단위 통계를 **복사해 둔다**. 그래서 parquet footer 를 하나도 열지 않고 스캔 계획을 짠다. `inspect.files()` 의 `readable_metrics` 가 열 이름으로 풀어서 보여 준다.
- **pruning 규칙**: `id >= 350` 은 upper_bound < 350 인 파일 제외. `and` 는 교집합, `or` 는 합집합. `is null` 은 null_value_count = 0 인 파일 제외, `is not null` 은 value_count = null_value_count 인 파일 제외.
- **문자열 bound 는 사전순**이다. `name = 'n250'` 은 `'n0'..'n99'` 파일도 포함한다 (`'n250' < 'n99'`). 숫자를 문자열로 저장하면 skipping 이 거의 안 된다.
- **값이 섞여 들어가면 못 건너뛴다**: 파일마다 id 범위가 겹치면 `id = 50` 으로 5개 파일 전부 연다. 데이터가 들어오는 순서(시간순, 키순) 가 곧 skipping 효율이다.
- **`write.metadata.metrics.default`**: `none`(통계 없음, map 이 빈 `[]`) / `counts`(value/null count 만) / `truncate(n)`(기본 16) / `full`. 열별로는 `write.metadata.metrics.column.<name>`. `none` 이면 `plan_files` 가 전부 돌려주지만 결과는 맞다 (행 필터가 거른다).
- **truncate 상한**: `truncate(2)` 로 `n0..n99` 를 요약하면 lower `n0`, upper `n:` — 잘라낸 뒤 마지막 문자를 +1 해 안전한 상한을 만든다 (`'9'+1 = ':'`).
- **NaN**: pyiceberg 는 `nan_value_count` 를 기록하지 않고(None), bound 는 NaN 을 빼고 계산한다. `x is nan` 은 파일을 못 거른다.
- **정렬 순서 (sort order)**: `update_sort_order().asc("id", IdentityTransform())` 로 metadata 에 기록할 수 있지만 **pyiceberg 는 쓸 때 정렬하지 않는다.** parquet 은 들어온 순서 그대로고 `sort_order_id` 도 찍히지 않는다. 정렬 쓰기는 Spark 쪽 (`write.distribution-mode`, `rewrite_data_files(sort)` 12장).

## 실습 순서

1. id 범위가 겹치지 않는 파일 5개 → 필터별 `plan_files` 수. 섞인 파일 5개와 비교.
2. `readable_metrics` 로 파일별 bound/count 확인.
3. `metrics.default = none/counts/truncate(2)` 로 만들고 통계 차이 확인.
4. null/NaN 이 있는 파일로 `is null / is nan` pruning.
5. sort order 설정 후 섞인 데이터를 append 해 parquet 순서 확인.

## 헷갈렸던 점 / 함정

- 통계가 없을 때 `lower_bounds` 는 `None` 이 아니라 빈 리스트 `[]` (arrow map 의 빈 값).
- 데이터 파일 이름은 uuid 라 정렬로 "가장 최근 파일" 을 찾을 수 없다. 전/후 집합 차로 구한다.
- `UpdateSortOrder.asc(name, transform)` 은 transform 이 필수 인자다.
- 테이블 속성 변경은 `with t.transaction() as tx: tx.set_properties(...)`. 이후 쓰기부터 적용된다.

## 오해 → 실제

- 오해: `and` 가 붙은 필터는 넓은 쪽 조건 기준으로 파일을 고른다 (`id >= 350 and name = 'n420'` → 2개). → 실제: 각 조건의 pruning 결과를 교집합해 1개.
- 오해: `name = 'n150'` 은 `'n100'..'n199'` 파일 하나만 연다. → 실제: `'n0'..'n99'` 도 사전순 범위 안이라 2개.
- 오해: truncate 상한은 `n9 → na` 로 올린다. → 실제: 마지막 바이트 +1 이라 `n:`.
- 오해: NaN 개수가 기록돼 `x is nan` 이 파일을 거른다. → 실제: `nan_value_count` 는 None, 전부 연다.
- (맞은 예측) 파티션 없이도 bound 로 건너뛴다. `metrics none` 이면 못 건너뛴다. sort order 는 메타데이터만.

## 스스로 답해볼 질문

- 파티션이 없어도 파일을 건너뛰나? → 그렇다, bound 가 좁으면. 파티션은 "경로로 확실히 거르기", 통계는 "값 범위로 거르기".
- 왜 parquet 통계를 manifest 에 복사하나? → 파일 N 개를 열어 footer 를 읽는 N 번의 I/O 대신 manifest 몇 개만 읽기 위해. S3 에서 특히 중요.
- skipping 이 안 될 때 할 일은? → 들어오는 순서를 키순으로 만들거나(정렬/클러스터링 재작성), 파티션을 추가(05장).

## 대응 테스트

- [tests/test_06_stats_skipping.py](../tests/test_06_stats_skipping.py)

## 참고

- 스펙 — Manifest data file 필드(column stats): https://iceberg.apache.org/spec/#manifests
- 스펙 — Sorting: https://iceberg.apache.org/spec/#sorting
- 테이블 속성 `write.metadata.metrics.*`: https://iceberg.apache.org/docs/latest/configuration/#write-properties
- pyiceberg 표현식(row_filter): https://py.iceberg.apache.org/api/#filtering
