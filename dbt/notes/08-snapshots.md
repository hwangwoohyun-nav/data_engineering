# 08. snapshot (SCD Type 2)

**한 줄 요약**: snapshot 은 원본 테이블의 **현재 상태**를 주기적으로 찍어, 행이 바뀌면 옛 행을 `dbt_valid_to` 로 닫고 새 행을 연다 (SCD Type 2). 원본이 이력을 안 남기는(덮어쓰는) 테이블일 때 "그때 그 값" 을 남기는 유일한 수단이다. 변경을 알아채는 방법이 `strategy` (timestamp / check), 삭제를 다루는 방법이 `hard_deletes` 다.

## 핵심 개념
- **정의 (1.9+ YAML)**: `snapshots/*.yml` 의 `snapshots: - name, relation: source(...)|ref(...), config: {unique_key, strategy, ...}`. 옛 `{% snapshot %}` SQL 블록도 되지만 YAML 이 권장.
- **추가되는 열**: `dbt_scd_id`(행 버전 해시), `dbt_updated_at`, `dbt_valid_from`, `dbt_valid_to`(null = 현재 유효), `hard_deletes: new_record` 면 `dbt_is_deleted`. `snapshot_meta_column_names` 로 이름을 바꿀 수 있다.
- **timestamp 전략**: `updated_at` 열이 지난 snapshot 보다 **커진** 행을 변경으로 본다. `dbt_valid_from` = 그 행의 `updated_at`, 닫힌 행의 `dbt_valid_to` = 새 행의 `updated_at`. 싸고 정확하지만 **원본이 updated_at 을 안 올리면 변경을 놓친다**.
- **check 전략**: `check_cols: [email, tier]` 또는 `all` 의 값이 달라지면 변경. `dbt_valid_from` 은 snapshot 을 **찍은 시각**이라 "언제 바뀌었나" 가 아니라 "언제 알아챘나" 다. 열이 많으면 비교 비용이 든다.
- **hard_deletes** (원본에서 행이 사라졌을 때): `ignore`(기본) 는 아무것도 안 해서 열린 행이 영원히 남는다. `invalidate` 는 `dbt_valid_to` 를 찍어 닫는다. `new_record` 는 닫고 `dbt_is_deleted='True'` 인 새 행을 추가한다 (삭제 시점을 행으로 남김). 되살아나면 `new_record` 는 다시 열린 행을 만든다.
- **멱등**: 바뀐 게 없으면 `dbt snapshot` 을 여러 번 돌려도 행이 늘지 않는다. 스케줄로 자주 돌릴수록 변경 포착 해상도가 높아진다.
- **config.schema: snapshots** → 실제 스키마는 `main_snapshots` (`<target.schema>_<custom>`, 09장 `generate_schema_name`). 모델과 분리해 두면 `dbt run --full-refresh` 등으로 날아가지 않는다. snapshot 은 **절대 full-refresh 하지 않는다**는 점이 incremental 과의 차이 (이력이 지워진다).

## 실습 순서
```bash
uv run pytest tests/test_08_snapshots.py -v
cd project && uv run dbt snapshot && uv run dbt show --inline "select * from main_snapshots.profiles_ts order by id, dbt_valid_from"
```

## 헷갈렸던 점 / 함정
- `dbt_is_deleted` 는 boolean 이 아니라 **문자열 `'True'/'False'`** 로 들어간다 (DuckDB 어댑터). 필터는 `dbt_is_deleted = 'True'`.
- timestamp 전략으로 못 본 변경(`updated_at` 그대로인 email 변경)은 **영원히** 안 잡힌다. 나중에 updated_at 이 올라가면 그때의 값으로 새 행이 생기고, 중간 값은 없다. 원본 updated_at 을 믿을 수 없으면 check.
- snapshot 테이블의 unique_key 는 `(id, dbt_valid_from)` 이 아니라 `dbt_scd_id` 다. 04장 테스트를 붙일 땐 `dbt_scd_id` 에 unique.
- 원본에 `unique_key` 중복이 있으면 snapshot 이 깨진다 (여기선 미검증). 찍기 전에 04장 unique 테스트.

## 오해 → 실제 (테스트로 확인)
실행 전 예측(timestamp 가 updated_at 미갱신 변경을 놓침, check 는 잡음, hard_deletes 세 가지 동작, valid_from 의 출처)이 모두 맞았다. 예측 밖에서 알게 된 것:
- **오해**: `dbt_is_deleted` 는 boolean 열이다.
  **실제**: varchar `'True'`/`'False'`. (`test_hard_deletes_ignore_vs_invalidate_vs_new_record`)
- **오해**: 열 순서는 원본 열 뒤에 dbt 열이 `dbt_valid_from, dbt_valid_to, dbt_scd_id, dbt_updated_at` 순.
  **실제**: `dbt_scd_id, dbt_updated_at, dbt_valid_from, dbt_valid_to, dbt_is_deleted`. (`test_first_snapshot_copies_the_source_and_adds_scd_columns`)

## 스스로 답해볼 질문
1. `main_snapshots` 라는 스키마 이름은 어디서 결정되나? prod 에서 `snapshots` 로만 두려면? (09장)
2. snapshot 을 하루 한 번 돌리면 하루에 두 번 바뀐 값은? (check 는 마지막 값만, timestamp 도 마지막 값만. 중간 이력은 원본이 남겨야 한다)

## 대응 테스트
- [tests/test_08_snapshots.py](../tests/test_08_snapshots.py)

## 참고
- Snapshots: https://docs.getdbt.com/docs/build/snapshots
- strategy / updated_at / check_cols: https://docs.getdbt.com/reference/resource-configs/strategy
- hard_deletes: https://docs.getdbt.com/reference/resource-configs/hard-deletes
- snapshot_meta_column_names: https://docs.getdbt.com/reference/resource-configs/snapshot_meta_column_names
