# 04. 데이터 적재: LOAD, INSERT, CTAS

**한 줄 요약**: Hive 에 데이터를 넣는 일은 결국 **테이블 디렉터리에 파일을 놓는 일**이다. `LOAD DATA` 는 파일을 그대로 옮기거나 복사하고(내용 검사 없음), `INSERT` 는 쿼리 결과를 새 파일로 쓰며(작은 INSERT 마다 파일 하나), 외부 테이블은 디렉터리에 파일을 떨어뜨리기만 해도 바로 보인다.

## 핵심 개념
- **`LOAD DATA [LOCAL] INPATH '...' [OVERWRITE] INTO TABLE t`**
  - `LOCAL` = HS2 가 있는 머신의 로컬 경로를 **복사**. 없으면 Hive 의 파일시스템(여기선 같은 로컬 FS) 안에서 **이동**(원본이 사라진다).
  - 파일 이름이 그대로 들어가고, 같은 이름이 이미 있으면 `people3_copy_1.csv` 처럼 바뀐다. `OVERWRITE` 는 기존 파일을 모두 지운 뒤 넣는다.
  - **내용을 검사하지 않는다**. 숫자 열에 글자가 오면 NULL, 열이 모자라면 NULL, 남으면 무시. 쿼리할 때 비로소 드러난다.
- **`INSERT INTO ... VALUES/SELECT`**: 실행마다 파일이 하나씩 늘어난다 (`000000_0`, `000000_0_copy_1`, …). `INSERT OVERWRITE TABLE` 은 디렉터리를 비우고 다시 쓴다. 열 목록(`INSERT INTO t (c, a)`) 을 주면 나머지는 NULL, 열 목록 없이 개수가 모자라면 오류.
- **multi-insert**: `FROM src INSERT INTO a SELECT … WHERE … INSERT OVERWRITE TABLE b SELECT … GROUP BY …` — 원본을 **한 번만 스캔**(계획에 `TableScan [TS_0]` 하나)해 여러 테이블에 쓴다. 이 구문은 CBO 를 타지 않는다 (`Plan not optimized by CBO`).
- **CTAS**: `CREATE TABLE t [STORED AS ORC] AS SELECT …`. 열 타입은 SELECT 결과에서 온다. 01장의 번역 규칙이 그대로 적용돼 `EXTERNAL_TABLE` + purge 가 된다. Hive 4 는 `PARTITIONED BY (kind) AS SELECT …` 도 된다 (SELECT 의 마지막 열이 파티션 열).
- **외부 테이블 디렉터리에 파일 두기**: 메타스토어를 건드리지 않아도 다음 쿼리에 바로 보인다 (파티션이 없을 때. 파티션은 05장). `.` 이나 `_` 로 시작하는 파일은 무시, 하위 디렉터리는 읽는다. `INSERT` 하면 손으로 둔 파일 옆에 `000000_0` 이 생긴다.
- **통계 자동 수집**: INSERT 계획에 집계용 Reducer/File Output 이 더 붙어 있다 (`hive.stats.autogather=true`, 08장).

## 헷갈렸던 점 / 함정
- `LOAD DATA` 의 경로는 **HS2 프로세스가 보는 경로**다. docker 모드에서는 컨테이너 안 경로(`/opt/hive/data/staging/...`)를 줘야 한다 (`conftest.hs2_path()`).
- `ORDER BY` 에서 NULL 은 뒤로 간다 (`hive.default.nulls.last=true`, Hive 4 기본).
- 작은 INSERT 를 반복하면 파일이 그 수만큼 생긴다 (small files). 운영에서는 배치로 모아 쓰거나 `hive.merge.*`/compaction 으로 합친다.

## 오해 → 실제
- **오해**: CTAS 는 파티션 테이블을 못 만든다.
  **실제**: Hive 4 는 `PARTITIONED BY` 를 CTAS 에 허용하고 `kind=a/`, `kind=b/` 디렉터리까지 만든다. `test_ctas_creates_translated_external_table_with_chosen_format`.
- **오해**: 외부 테이블의 하위 디렉터리는 설정을 켜야 읽는다.
  **실제**: 기본으로 읽는다. `test_files_dropped_into_external_dir_are_visible_immediately`.
- **오해**: `ORDER BY name` 에서 NULL 이 먼저 온다.
  **실제**: 뒤에 온다. `test_load_does_not_validate_content`.
- (맞은 예측) LOCAL 은 복사·비-LOCAL 은 이동, OVERWRITE 는 파일 교체, INSERT 마다 `_copy_N` 파일, LOAD 는 내용 검사 없음, 디렉터리에 둔 파일은 바로 보임.

## 대응 테스트
- [tests/test_04_loading.py](../tests/test_04_loading.py)

## 참고
- DML (LOAD/INSERT/multi-insert): https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DML
- CTAS: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-CreateTableAsSelect(CTAS)
