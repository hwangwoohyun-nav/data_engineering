# 02. 파티션과 버킷

**한 줄 요약**: 테이블은 **파티션**(보통 시간, 1차) → **버킷**(해시/랜덤, 2차) 으로 쪼개지고 그 조각 하나가 **tablet**(저장·복제·스케줄링 단위) 이다. 쿼리가 파티션 열과 해시 키로 필터하면 `EXPLAIN` 의 `partitions=1/3`, `tabletRatio=1/4` 처럼 읽을 tablet 이 줄어든다. 파티션은 표현식 파티셔닝으로 **적재할 때 자동으로** 만드는 것이 권장이다.

## 핵심 개념
- **tablet 수 = 파티션 × 버킷 × 복제 수**. `SHOW TABLETS FROM t` 로 센다. 파티션이 없는 테이블도 테이블 이름과 같은 파티션 하나가 있다 (`SHOW PARTITIONS` 에 `flat`).
- **표현식 파티셔닝 (권장)**: `PARTITION BY date_trunc('day', dt)` 또는 `PARTITION BY city`(열 값 기반, LIST 성격). 만들 때는 파티션이 0개이고 **적재가 파티션을 만든다** (`p20260101`, `pseoul`). 틀로 쓰는 숨은 `$shadow_automatic_partition` 이 하나 있어 tablet 수는 `(파티션 + 1) × 버킷` 이다. `information_schema.partitions_meta` 에는 보이고 `SHOW PARTITIONS` 에는 안 보인다.
- **RANGE 파티셔닝 (legacy)**: 파티션을 미리 선언한다. 어느 파티션에도 안 들어가는 행은 **적재 전체가 실패** 한다 ("Insert has filtered data"). `ALTER TABLE ADD/DROP PARTITION` 으로 관리하고, DROP 한 파티션은 `catalog_trash_expire_second`(이 이미지 1시간) 안에 `RECOVER PARTITION` 으로 되살릴 수 있다.
- **동적 파티셔닝**: `dynamic_partition.*` 속성으로 "오늘 ~ end" 파티션을 미리 만들고 "start 이전" 파티션을 지운다. 만드는 주체는 FE 스케줄러(`dynamic_partition_check_interval_seconds`, 기본 600초) 라 `CREATE TABLE` 직후에는 파티션이 0~1개일 수 있다 (몇 초 안에 채워진다).
- **버킷**: `DISTRIBUTED BY HASH(id) BUCKETS 4` 면 `id = 3` 같은 등호/IN 조건이 버킷 하나로 좁혀진다 (`tabletRatio=1/4`). `DISTRIBUTED BY RANDOM` 은 버킷 프루닝이 없고, 버킷 수를 안 쓰면 자동(이 환경·작은 테이블은 1, `bucket_size` 로 늘어난다).
- **`EXPLAIN` 읽기**: `partitions=선택/전체`, `tabletRatio=선택/선택된 파티션의 tablet 수`. 분모가 전체 tablet 이 아니다.
- **`count(*)` 는 MetaScan**: 파티션 조건만 있는 `count(*)` 는 `OlapScanNode` 가 아니라 `MetaScan` 으로 tablet 메타데이터의 행 수를 합친다. 값 열 조건이 붙거나 `sum(v)` 처럼 데이터가 필요하면 진짜 스캔.

## 헷갈렸던 점 / 함정
- 프루닝을 `count(*)` 로 확인하려 하면 MetaScan 이 되어 `partitions=` 줄이 아예 없다. `sum(v)` 처럼 데이터를 읽는 쿼리로 본다.
- 표현식 파티션 테이블의 tablet 수가 계산보다 버킷 수만큼 많으면 shadow 파티션이다. 고정 RANGE 파티션 테이블에는 없다.
- `dynamic_partition.start=-2` 는 "2일 전보다 오래된 파티션 삭제" 이지 과거 파티션을 만드는 옵션이 아니다. 과거까지 만들려면 `dynamic_partition.history_partition_num`.

## 오해 → 실제 (테스트로 확인)
- **오해**: 표현식 파티션 테이블의 tablet 수는 파티션 3 × 버킷 4 = 12.
  **실제**: 16. `$shadow_automatic_partition` 이 버킷 4개를 더 가진다. (`test_tablets_are_partitions_times_buckets`)
- **오해**: `tabletRatio` 의 분모는 테이블 전체 tablet 수(12) 다.
  **실제**: 선택된 파티션 안의 tablet 수. `dt = '2026-01-02' AND id = 3` 은 `partitions=1/3`, `tabletRatio=1/4`. (`test_partition_and_bucket_pruning`)
- **오해**: 동적 파티션은 `CREATE TABLE` 이 끝나면 오늘~+2 의 3개가 이미 있다.
  **실제**: 직후에는 0 또는 1개. FE 스케줄러가 비동기로 만들며 1~2초 뒤 3개가 된다. (`test_dynamic_partition_precreates_future_partitions`)
- **오해**: `SELECT count(*) ... WHERE dt >= ...` 도 `OlapScanNode` 로 파티션 2/3 을 읽는다.
  **실제**: `MetaScan`. 데이터를 읽지 않는다. (`test_count_star_with_partition_filter_is_meta_scan`)

## 대응 테스트
- [tests/test_02_partition_bucket.py](../tests/test_02_partition_bucket.py)

## 참고
- 데이터 분산(파티션/버킷/tablet): https://docs.starrocks.io/docs/table_design/data_distribution/Data_distribution/
- 표현식 파티셔닝: https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/
- RANGE/동적 파티셔닝: https://docs.starrocks.io/docs/table_design/data_distribution/dynamic_partitioning/
- RECOVER: https://docs.starrocks.io/docs/sql-reference/sql-statements/backup_restore/RECOVER/
