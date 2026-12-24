# 05. 파티션 진화

한 줄 요약: 파티션 스펙을 바꾸는 것은 metadata.json 의 `partition-specs` 에 스펙을 하나 더 추가하는 일이다. **기존 파일은 옛 스펙 그대로, 이후 쓰는 파일만 새 스펙**으로 배치되며, 스캔은 파일마다 자기 스펙으로 pruning 한다. 데이터를 다시 쓰지 않고 스냅샷도 생기지 않는다.

## 핵심 개념

- `table.update_spec()` 컨텍스트: `add_field(source, transform, name)`, `add_identity(col)`, `remove_field(name)`, `rename_field(old, new)`. 블록을 나가면 새 스펙이 커밋되고 `default-spec-id` 가 바뀐다.
- `table.specs()` 는 `{spec_id: PartitionSpec}`. 바꾼 결과가 **기존 스펙과 똑같으면 그 id 를 재사용**한다 (모든 필드를 지우면 spec 0 으로 돌아간다). 새 필드의 `field_id` 는 1000 부터 증가하되, 옛 스펙에 같은 (원본 열, transform) 이 있으면 그 field_id 를 다시 쓴다.
- manifest 는 하나의 스펙으로만 쓰이고 `partition_spec_id` 를 갖는다. `inspect.files()` 의 `spec_id` 로 파일별 스펙을 볼 수 있다 (`inspect.entries()` 의 `data_file` 에는 없다).
- `inspect.partitions()` 는 모든 스펙의 필드를 합친 struct 로 보여 주고, 옛 파일은 새 필드가 `None` 이다. 행마다 `spec_id` 가 있다.
- 스캔: 옛 파일은 새 파티션 필드로는 못 거르지만 **열 통계(lower/upper bound) 로는 거를 수 있다** (06장). 어느 경우든 결과는 행 필터로 정확하다.
- 같은 열에 `day` 와 `month` 를 같이 두는 중복 스펙은 **커밋은 되지만 쓰기가 `ValueError: Cannot have redundant partitions` 로 막힌다.** 테이블이 쓰기 불능 상태가 되므로 바로 `update_spec` 으로 고쳐야 한다.

## 실습 순서

1. 파티션 없이 쓰기 → `add_field("ts", DayTransform(), "ts_day")` → 다시 쓰기. 파일 위치·`specs()`·`inspect.files().spec_id` 를 본다.
2. `plan_files` 로 옛/새 파일이 어떻게 걸러지는지 본다.
3. `rename_field`, `remove_field` 뒤 spec id 와 새 파일 경로.
4. day+month 중복 스펙을 만들어 보고 쓰기 실패를 확인, 같은 블록에서 remove+add 로 복구.

## 헷갈렸던 점 / 함정

- `files()` 헬퍼는 경로 정렬이라 `data/00000-...` 이 `data/day=.../` 보다 앞에 온다. "가장 최근 파일" 은 집합 차로 구한다.
- `table.last_partition_id()` 는 메서드다 (`format_version` 같은 property 와 다르다).
- `inspect.entries()` 에는 `spec_id` 가 없고 `inspect.files()` 에만 있다.
- 파티션 진화 뒤 Hive 식 "디렉터리 = 파티션" 가정은 깨진다. `data/` 바로 아래 파일과 `ts_day=` 아래 파일이 한 테이블에 공존한다. 디렉터리를 보고 판단하는 외부 도구는 틀린다.

## 오해 → 실제

- 오해: 모든 필드를 지우면 새 spec id(3) 가 생긴다. → 실제: 내용이 spec 0 과 같으므로 spec 0 을 재사용한다. id 는 "내용" 에 붙는다.
- 오해: 같은 열의 day + month 는 `update_spec` 단계에서 거부된다. → 실제: 스펙 커밋은 통과하고 append 때 `Cannot have redundant partitions` 로 실패한다.
- 오해: 스펙 추가 뒤 `ts >= '2026-01-04'` 필터는 옛 파일을 못 걸러 2개(옛+새)를 읽는다. → 실제: 1개. 옛 파일은 파티션이 없어도 `ts` upper bound 가 1월 2일이라 통계로 걸러졌다.
- 오해: 지웠다 다시 추가한 파티션 필드는 새 field_id(1002) 를 받는다. → 실제: 옛 스펙에 같은 정의가 있으면 1001 을 재사용한다.

## 스스로 답해볼 질문

- 파티션을 바꾸면 기존 데이터를 다시 쓰나? → 아니다. 옛 파일은 옛 스펙으로 남고 새 파일부터 새 스펙. (전부 새 스펙으로 맞추고 싶으면 Spark 의 `rewrite_data_files`, 12장.)
- 스펙이 둘인 테이블의 필터는 어떻게 동작하나? → manifest 마다 자기 스펙으로 pruning + 열 통계 + 행 필터. 사용자는 신경 쓸 게 없다.
- Hive 에서는 왜 이게 안 되나? → 파티션이 디렉터리 이름이자 열이라, 바꾸려면 테이블을 다시 만들어야 한다.

## 대응 테스트

- [tests/test_05_partition_evolution.py](../tests/test_05_partition_evolution.py)

## 참고

- 스펙 — Partition Evolution: https://iceberg.apache.org/spec/#partition-evolution
- Iceberg 문서 — Partition evolution: https://iceberg.apache.org/docs/latest/evolution/#partition-evolution
- pyiceberg partition evolution: https://py.iceberg.apache.org/api/#partition-evolution
