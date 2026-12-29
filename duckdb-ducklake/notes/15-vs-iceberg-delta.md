# 15. DuckLake vs Iceberg vs Delta

**한 줄 요약**: 세 포맷 모두 "데이터는 parquet, 메타데이터로 스냅샷·통계·스키마를 관리" 하지만 **메타데이터를 어디에 두느냐** 가 다르다. Iceberg 는 객체 저장소의 파일 트리(metadata.json → manifest list → manifest), Delta 는 `_delta_log/` 의 JSON 로그(+체크포인트), DuckLake 는 **SQL 데이터베이스의 테이블**. 같은 DuckDB 2.0 으로 같은 작업을 돌려 보면 그 차이가 그대로 드러난다: 1행 커밋 50번에 Iceberg 는 파일 201개, Delta 는 101개, DuckLake 는 0개(인라인); 조회 계획은 DuckLake 4ms / Iceberg 6ms / Delta 20ms; CDC·스키마 기본값·작은 쓰기 흡수는 DuckLake 가, 생태계(외부 리더·카탈로그 표준) 는 Iceberg/Delta 가 넓다.

## 비교표 (전부 이 레포의 테스트로 확인한 것)

| 항목 | DuckLake 1.1 (12~14장) | Iceberg (10장, REST 카탈로그) | Delta (11장) |
|---|---|---|---|
| 메타데이터 위치 | 카탈로그 DB 테이블(DuckDB/SQLite/PostgreSQL) | `metadata/*.metadata.json` + manifest list/manifest(Avro) | `_delta_log/*.json` + `.checkpoint.parquet` |
| 1행 INSERT 50번의 파일 수 | **0**(인라인) / 50(인라인 끄면) | **201** = parquet 50 + metadata.json 51 + manifest 50 + manifest list 50 | **101** = parquet 50 + json 51 |
| metadata 크기 추세 | 행 추가 | metadata.json 이 스냅샷 이력을 품어 커밋마다 커진다(50 커밋에 47KB) | json 은 커밋당 하나, 로그 재생 비용이 커짐 |
| 50행 `sum` 계획 비용(로컬) | **3.9ms** | 5.8ms | 20.1ms(체크포인트 없음) |
| 커밋 단위 | 카탈로그 DB 트랜잭션(다중 문장 = 스냅샷 1) | REST 커밋(테이블당) | 로그 파일 원자적 생성 |
| 시간 여행 | `AT (VERSION\|TIMESTAMP)`, `snapshots()` | `AT (VERSION\|TIMESTAMP)`, `iceberg_snapshots/history/refs` | `AT (VERSION)`, `delta_scan(version=>)`, ATTACH VERSION |
| CDC | `table_changes/insertions/deletions`(공짜) | 없음(DuckDB 에선) | 없음(CDF 는 Spark 쪽 기능) |
| 스키마 진화(DuckDB 로) | ADD(DEFAULT 포함)/RENAME/넓히기/DROP, 메타데이터만 | ADD(NULL)/RENAME 등, field id | **불가**(ALTER 미지원) |
| UPDATE 1행 | 인라인 또는 새 파일(+1행 파일은 통째 교체) | 새 데이터 파일 + positional delete 파일(merge-on-read) | DuckDB 불가 → deltalake 가 copy-on-write 로 파일 재작성 |
| 컴팩션 | `ducklake_merge_adjacent_files` 50→1, 옛 파일은 scheduled_for_deletion | `iceberg_rewrite_data_files(min_input_files=>2)` 50→1, 옛 파일은 expire 전까지 디스크에 | 없음(`CHECKPOINT` 는 로그만) |
| 다중 writer | 카탈로그 DB 가 결정(파일=단일, SQLite=WAL 필요, PG=진짜) | REST 카탈로그의 낙관적 커밋 | 로그 파일 생성 경쟁(2.0.1 "commit conflict") |
| 외부 리더 | DuckDB 전용(데이터는 평범한 parquet, 카탈로그는 평범한 SQL) | pyiceberg/Spark/Trino/Flink… | deltalake/Spark/… |
| 암호화 | 파일별 키를 카탈로그에(내장) | 테이블 암호화는 엔진 의존 | 없음(스토리지) |

## 핵심 관찰
- **메타데이터 발자국** (`test_small_commits_metadata_footprint`): Iceberg 의 커밋은 "새 metadata.json 전체 + 새 manifest list + 새 manifest + 데이터" 라 작은 커밋일수록 메타데이터 비율이 폭증한다(스트리밍/빈번한 upsert 의 고질병). Delta 는 2배, DuckLake 는 인라인으로 0. 쓰기 시간도 0.31 / 0.46 / 0.37 초.
- **계획 비용** (`test_query_planning_cost_after_many_commits`): 읽을 파일 목록을 얻는 비용이 DuckLake 는 SQL 한 번(인덱스 가능), Iceberg 는 파일 3단계(manifest cache 로 완화), Delta 는 JSON 51개 재생. 객체 저장소라면 이 차이가 HTTP 왕복 수(08장) 로 곱해진다.
- **시간 여행과 CDC** (`test_time_travel_and_change_feed_apis`): 셋 다 버전/시각 조회는 되지만 "두 스냅샷 사이에 무엇이 바뀌었나" 는 DuckLake 만 함수로 준다. `AT` 절엔 서브쿼리를 못 쓴다.
- **스키마 진화** (`test_schema_evolution_support`): DuckLake 는 `initial_default` 로 옛 행에 7 을 채우고, Iceberg 는 NULL, Delta 는 DuckDB 에서 ALTER 자체가 안 된다.
- **갱신 전략** (`test_update_strategies`): 1행 파일을 갱신하면 Iceberg 는 1행짜리 delete 파일까지 만들지만 DuckLake 는 그 파일을 통째로 end_snapshot 처리한다(파일 단위 삭제가 공짜). Delta 는 DuckDB 가 못 하고 deltalake 가 파일을 다시 쓴다.
- **컴팩션** (`test_compaction_paths`): DuckLake 는 합친 파일에 스냅샷 범위를 남겨 시간 여행을 보존하고 옛 파일을 삭제 예약으로 넘긴다. Iceberg 는 새 스냅샷(`rewrite`) 을 만들고 옛 파일은 만료 전까지 남는다.
- **상호운용** (`test_interoperability`): pyiceberg/deltalake 는 각자 포맷을 바로 읽는다. DuckLake 는 전용 리더가 없지만 "살아 있는 파일 목록 = `ducklake_data_file where end_snapshot is null`" 한 줄로 어떤 parquet 리더든 현재 상태를 재구성할 수 있다(DuckDB 파일 카탈로그는 sqlite3 로 못 열지만 SQLite/PostgreSQL 카탈로그면 어디서나).

## 언제 무엇을
- 여러 엔진(Spark/Trino/Flink/Snowflake…) 이 같은 테이블을 읽고 써야 하면 **Iceberg**(카탈로그 REST 표준, 가장 넓은 생태계) — 단, 작은 커밋을 모아 쓰고 컴팩션/만료를 꼭 운영해야 한다.
- Databricks/Spark 중심이고 CDF·Liquid clustering 같은 Delta 고유 기능이 필요하면 **Delta** — DuckDB 쪽은 읽기 + blind append 까지만 기대한다.
- DuckDB(또는 DuckLake 를 읽는 엔진) 가 주 엔진이고 잦은 작은 쓰기·CDC·즉시 스키마 변경·다중 writer 를 PostgreSQL 트랜잭션으로 간단히 해결하고 싶으면 **DuckLake** — 생태계가 아직 작다는 것과(2.0.1 의 `iceberg_to_ducklake` 도 0.4 에 묶여 있다) 카탈로그 DB 가 단일 장애점/병목이 된다는 것을 감수한다.

## 헷갈렸던 점 / 함정
- 1행 파일을 UPDATE 하면 DuckLake 는 delete 파일을 안 만든다(파일 전체 삭제). "UPDATE 는 항상 delete 파일" 로 단정하면 틀린다.
- `DeltaTable.history()` 는 deltalake 1.7 에서 generator 다(`next(iter(...))`).
- 계획 비용은 머신 상태로 흔들린다. 테스트는 순서(DuckLake < Delta, Iceberg < Delta) 만 단정한다.

## 오해 → 실제
- **오해**: 컴팩션 뒤엔 세 포맷 모두 옛 파일이 즉시 사라진다.
  **실제**: 셋 다 남는다. DuckLake 는 삭제 예약 테이블로, Iceberg 는 만료까지, Delta 는 vacuum 까지 (`test_compaction_paths`).
- **오해**: Iceberg 1행 UPDATE 는 데이터 파일 하나만 새로 쓴다.
  **실제**: 데이터 1 + positional delete 1, 두 파일 (`test_update_strategies`).
- **오해**: DuckLake 데이터는 DuckDB 없이 못 읽는다.
  **실제**: 카탈로그 SQL 로 파일 목록을 뽑으면 어떤 parquet 리더로도 현재 상태를 읽는다 (`test_interoperability`).

## 대응 테스트
- [tests/test_15_vs_iceberg_delta.py](../tests/test_15_vs_iceberg_delta.py) — Iceberg REST(`scripts/up.sh`, `:18189`) 가 없으면 모듈 전체 skip.

## 참고
- DuckLake manifesto(왜 SQL 카탈로그인가): https://ducklake.select/manifesto/ , DuckLake 1.1: https://ducklake.select/2026/10/21/ducklake-11/
- Iceberg 스펙: https://iceberg.apache.org/spec/ , Delta 프로토콜: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
- 이 레포의 관련 노트: `iceberg/`(pyiceberg), `parquet-arrow/notes/14-*`(테이블 포맷의 바닥), `hudi/`(또 다른 테이블 포맷)
- DuckDB 확장 문서: iceberg https://duckdb.org/docs/2.0/core_extensions/iceberg/overview.html , delta https://duckdb.org/docs/2.0/core_extensions/delta.html , ducklake https://ducklake.select/docs/stable/duckdb/introduction
