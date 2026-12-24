# 04. 파티셔닝과 hidden partitioning

한 줄 요약: 파티션 값은 **원본 열에 transform 을 적용해 유도**되고(`ts_day = day(ts)`), 데이터 파일에도 스캔 결과에도 나타나지 않는다. 사용자는 원본 열 `ts` 로만 필터하고, 엔진이 transform 을 거꾸로 적용해 파티션을 걸러낸다. 그래서 "hidden".

## 핵심 개념

- `PartitionSpec(PartitionField(source_id=<열 ID>, field_id=1000+, transform=..., name=...))`. transform: `IdentityTransform, BucketTransform(n), TruncateTransform(w), YearTransform, MonthTransform, DayTransform, HourTransform`. `field_id` 는 1000 부터 (열 ID 와 겹치지 않게).
- **파일 배치**: append 한 번에 파티션마다 parquet 하나. 경로는 `data/<name>=<값>/...`, 스펙에 필드가 여럿이면 순서대로 중첩 (`city=seoul/id_bucket=2/`). 경로는 사람용이고 엔진은 manifest 의 partition 값을 쓴다.
- **파티션 값 표현**: 경로에는 `ts_day=2026-01-01`, `ts_month=2026-01`, `ts_hour=2026-01-01-00`, `city_trunc=seo` 처럼 사람이 읽는 형태. manifest 엔트리의 `partition` Record 에는 day 가 epoch 일 수(2026-01-01 = 20454), month 는 epoch 월 수 등 정수로 저장된다. `inspect.partitions()` 는 다시 date 로 보여 준다.
- **pruning**: `scan(row_filter="ts >= '2026-01-02T00:00:00'").plan_files()` 가 파티션 2개의 파일만 돌려준다. 등호(`ts = ...`), 범위, bucket 열의 등호(`id = 101` → 버킷 하나) 모두 된다. 파티션과 무관한 열 필터는 파일을 못 거른다 (통계로 거르는 건 06장).
- **파티션 열 이름으로는 필터할 수 없다**: `ts_day` 는 스키마에 없으므로 `Could not find field with name ts_day`. 항상 원본 열로 쓴다.
- 파티션이 없으면 append 한 번 = parquet 한 개 (`data/` 바로 아래).

## 실습 순서

1. `day(ts)` 스펙으로 3일치를 append 하고 디렉터리·parquet 스키마·스캔 열을 본다.
2. `ts` 필터별 `plan_files()` 개수, `ts_day` 필터 거부.
3. `identity(city) + bucket(4, id)`, `truncate(3, city)`, year/month/hour 이름 규칙.
4. manifest 엔트리의 partition Record 와 `inspect.partitions()` 비교.

## 헷갈렸던 점 / 함정

- **day/bucket 등 transform 으로 쓰려면 `pyiceberg-core`(Rust) 가 필요하다.** 없으면 `NotInstalledError: pyiceberg_core needs to be installed`. identity 파티션이나 파티션 없는 쓰기는 순수 Python 으로 된다. `pyiceberg[pyiceberg-core]` 를 의존성에 넣었다.
- manifest 엔트리의 `partition` 은 `Record` 라 `partition[0]` 처럼 위치로 꺼낸다. 이름 속성(`.ts_day`) 은 없다.
- timestamp 열은 arrow `timestamp("us")` 로 만든다. `datetime` 리스트를 그냥 `pa.table` 에 넣으면 `us` 가 되지만 pandas 에서 오면 `ns` 라 `downcast-ns-timestamp-to-us-on-write` 설정이 필요하다.
- bucket 파티션의 파일 수는 데이터 분포에 따라 버킷 수 이하다. 테스트에서 정확한 수를 단정하지 않았다.

## 오해 → 실제

- 이 장의 예측(파티션당 파일 하나, parquet 에 파티션 열 없음, 원본 열 필터로 pruning, 파티션 열 이름 필터 거부) 은 모두 맞았다. 다만 transform 쓰기에 Rust 확장이 필요한 건 예상 밖이었다.

## 스스로 답해볼 질문

- `ts >= '2026-01-02'` 가 day 파티션을 자동으로 쓰나? → 쓴다. Hive 처럼 `ts_day` 열을 따로 만들어 필터할 필요가 없고, 그래서 사용자가 파티션 열을 빼먹는 실수가 사라진다.
- 파티션 값은 어디에 저장되나? → manifest 엔트리에 (정수로). 디렉터리 이름은 보조.
- 파티션을 나중에 바꾸면? → 05장.

## 대응 테스트

- [tests/test_04_partitioning.py](../tests/test_04_partitioning.py)

## 참고

- 스펙 — Partitioning / Partition Transforms: https://iceberg.apache.org/spec/#partitioning
- Hidden partitioning 설명: https://iceberg.apache.org/docs/latest/partitioning/
- pyiceberg 파티션 쓰기: https://py.iceberg.apache.org/api/#partitioned-tables
