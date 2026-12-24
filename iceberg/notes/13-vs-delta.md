# 13. Delta Lake 와 비교

한 줄 요약: 두 포맷 모두 "parquet + 메타데이터, copy-on-write, 타임 트래블" 이지만 메타데이터의 모양이 반대다. **Delta 는 작은 커밋 파일을 쌓고 읽을 때 재생(replay)** 하고, **Iceberg 는 커밋마다 전체 상태(metadata.json) 를 다시 쓰고 트리로 내려간다.** 그 차이가 열 ID·hidden partitioning·파티션 진화·카탈로그 의존성으로 이어진다.

## 핵심 개념 (같은 데이터로 확인한 것)

| 항목 | Iceberg (pyiceberg 0.12) | Delta (delta-rs 1.7) |
|---|---|---|
| 50 커밋 뒤 메타데이터 | metadata.json 51 (현재 것은 첫 것의 20배 이상, 스냅샷 50개를 품음) + manifest list 50 + manifest 50 | `_delta_log/*.json` 50 (각각 작고 크기 일정), 체크포인트 0 (기본 간격 100) |
| 현재 상태를 읽는 비용 | metadata.json 1 + manifest list 1 + manifest N | 마지막 체크포인트 + 그 뒤 json 전부 (여기선 50개) |
| 열 식별 | 열 ID (`PARQUET:field_id`). rename 은 metadata 만 | 열 이름. delta-rs 에 rename 없음, column mapping protocol feature 필요. 로그의 schemaString 에 ID 없음 |
| 파티션 | hidden transform (`day(ts)` → 파티션 3개), 파티션 열이 스키마에 없음 | 열 값 그대로 (`partition_by=["ts"]` → timestamp 6개 = 파티션 6개). day 로 나누려면 `day` 열을 물리적으로 추가하고 사용자가 그 열로 필터 |
| parquet 안 파티션 열 | 없음 | 없음 (같다) |
| 한 행 delete | 파일 재작성: deleted 1 / added 1 파일, 999행 | 같다: `remove` 1 + `add` 1. 옛 파일은 둘 다 디스크에 남음 |
| 버전 식별 | 임의의 64비트 snapshot id + sequence number | 0 부터 연속 정수 version |
| 정리 | pyiceberg `expire_snapshots` 는 metadata 만 (파일 그대로) | `vacuum` 이 참조 안 되는 parquet 을 지움. vacuum 자체가 VACUUM START/END 커밋 2개를 남김 |
| 통계 위치 | manifest(avro) 의 열 ID 키 (`lower_bounds[1]`) | 커밋 json 의 `add.stats` JSON 문자열, 열 이름 키 (`minValues.id`) |
| 커밋 원자성 | 카탈로그의 포인터 CAS (sqlite/REST) | `_delta_log/N.json` 의 put-if-absent (S3 는 conditional put) |

- Iceberg 의 metadata.json 이 커지는 건 스냅샷 목록 때문이고 expire(09장) 로 줄인다. Delta 의 재생 비용은 체크포인트(deltalake 02장) 로 줄인다. 둘 다 "유지보수를 안 하면 메타데이터가 비싸진다".
- Iceberg 는 **카탈로그가 필수**(현재 포인터), Delta 는 디렉터리만으로 완결(로그 번호가 곧 포인터). 그래서 Delta 는 `DeltaTable(path)`, Iceberg 는 `catalog.load_table(name)` 또는 `StaticTable.from_metadata(정확한 파일)`.

## 실습 순서

1. 1행씩 50번 append 하며 두 디렉터리의 파일 수·크기를 센다.
2. rename 가능 여부, 로그의 스키마에 ID 가 있는지.
3. `day(ts)` 파티션 vs `partition_by=["ts"]` / 물리 `day` 열.
4. 1000행 중 한 행 delete 의 파일 수.
5. 버전 식별 방식, expire vs vacuum 의 파일 삭제.
6. 통계가 어디에 어떤 키로 있는지.

## 헷갈렸던 점 / 함정

- delta-rs `history()` 는 제너레이터다 (`list()` 로 감싼다). `get_add_actions()` 는 arro3 Table 이라 `pa.table(...)` 로 바꿔야 `to_pylist()` 가 된다.
- Delta `vacuum` 이 커밋을 2개 남겨서 history 길이가 4 가 아니라 6 이었다.
- 두 포맷 모두 Spark 에선 더 많은 기능이 있다 (Delta 의 column mapping/Deletion Vector, Iceberg 의 MoR/프로시저). 이 비교는 Python 네이티브 라이브러리 기준이다.

## 오해 → 실제

- 오해: Delta `vacuum` 뒤 history 는 그대로 4개다. → 실제: VACUUM START/END 가 커밋으로 남아 6개.
- (맞은 예측) 체크포인트 전에는 Delta 가 json 50개, Iceberg 는 metadata.json 1개로 현재 상태를 안다. 두 포맷 다 parquet 에 파티션 열이 없다. 한 행 delete 는 둘 다 파일 재작성.

## 스스로 답해볼 질문

- Delta 는 10,000 커밋이면 로그를 다 읽는데 Iceberg 는? → 마지막 체크포인트 이후 것만 읽는다(기본 100개 이내). Iceberg 는 metadata.json 하나(단, 스냅샷 10,000개가 들어 있어 파일이 크다) + manifest. 어느 쪽이든 유지보수(체크포인트/expire) 가 전제다.
- 언제 Iceberg 를 고르나? → 여러 엔진·여러 언어가 같은 테이블을 쓰고 카탈로그(REST) 를 둘 수 있을 때, 파티션을 나중에 바꿀 가능성이 있을 때, 열 이름 변경이 잦을 때.
- 언제 Delta 를 고르나? → Spark/Databricks 중심이고 디렉터리만으로 테이블이 완결되길 바랄 때, delta-rs 로 가벼운 Python 적재를 할 때.

## 대응 테스트

- [tests/test_13_vs_delta.py](../tests/test_13_vs_delta.py)

## 참고

- Iceberg 스펙: https://iceberg.apache.org/spec/
- Delta 프로토콜: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
- 이 레포의 deltalake 주제: [../../deltalake/README.md](../../deltalake/README.md) (01 로그, 02 체크포인트, 05 스키마 진화, 10 vacuum)
