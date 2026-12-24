# 09. 증분 쿼리, CDC, 타임 트래블, 스트리밍

**한 줄 요약**: Hudi 의 읽기는 네 가지다. snapshot(최신), `as.of.instant`(과거 시점), incremental(어느 커밋 범위에서 바뀐 레코드의 최신 상태), cdc(레코드별 변경 이벤트 op/before/after). 증분 쿼리는 begin 포함·end 미포함이고 삭제는 보여주지 않는다. 삭제까지 보려면 테이블을 만들 때 `hoodie.table.cdc.enabled=true` 여야 한다. Structured Streaming 싱크/소스는 이 증분 읽기 위에 체크포인트를 얹은 것이다.

## 핵심 개념
- **incremental**: `hoodie.datasource.query.type=incremental` + `read.begin.instanttime`(필수) + `read.end.instanttime`(선택). 결과는 "범위 안 커밋에서 마지막으로 바뀐 레코드" 의 **end 직전 커밋 시점 상태**. `_hoodie_commit_time` 으로 어느 커밋인지 알 수 있다. 삭제된 레코드는 사라질 뿐 알려주지 않는다. begin 은 타임라인에 없는 값(`0`, `c1-1`) 도 된다.
- **cdc**: 테이블 속성 `hoodie.table.cdc.enabled=true`(`supplemental.logging.mode=DATA_BEFORE_AFTER` 기본) 로 만들면 파티션 안에 CDC 로그 파일이 추가로 쓰인다. `hoodie.datasource.query.incremental.format=cdc` 로 읽으면 `op`(i/u/d), `ts_ms`(커밋 instant), `before`, `after` 네 컬럼. before/after 는 **JSON 문자열**(데이터 컬럼만). CDC 가 꺼진 테이블에 cdc 포맷 읽기는 예외.
- **타임 트래블 (DataFrame)**: `option("as.of.instant", t)`. 커밋 사이 시각은 직전 커밋 상태, 첫 커밋 이전은 빈 결과(07장 SQL 과 같다).
- **스트리밍 싱크**: `writeStream.format("hudi")` + 쓰기 옵션 + `checkpointLocation`. 마이크로배치마다 커밋 하나. `trigger(availableNow=True)` 로 테스트.
- **스트리밍 소스**: `readStream.format("hudi").load(path)` 는 증분 쿼리를 체크포인트의 instant 부터 이어서 읽는다. 첫 실행은 처음부터(각 레코드의 최신 상태, 중간 버전은 안 나온다), 다음 실행은 새 커밋만.

## 헷갈렸던 점 / 함정
- pyspark 4.1.2+ 는 Jackson 2.21 인데 Hudi 1.2.0 spark4.1 번들은 Spark 4.1.1(Jackson 2.20) 기준이라 CDC 읽기와 스트리밍 소스가 `Scala module 2.20.0 requires Jackson Databind version >= 2.20.0 and < 2.21.0 - Found 2.21.2` 로 죽는다. 일반 읽기/쓰기는 멀쩡해서 09장에 와서야 드러났다. pyspark 를 4.1.1 로 고정했다 (Hudi `pom.xml` 의 `spark41.version=4.1.1`).
- 증분 쿼리 end 는 "그 커밋까지 포함" 이 아니라 "그 커밋 직전 상태" 다. c1..c2 를 주면 c1 의 레코드만 나온다.
- COW 증분 쿼리는 파일 슬라이스 단위로 읽으므로 begin=c1 과 begin=c1-1 의 결과가 같다. c1 의 흔적(1:a, 2:b) 은 뒤 커밋에 덮였거나 지워져서 남아 있지 않다.

## 오해 → 실제
- **오해**: begin 은 미포함, end 는 포함이다.
  **실제**: begin 포함, end 미포함. `begin=c2` 에 c2 의 변경이 나오고, `c1..c2` 는 c1 시점 상태(1:a, 2:b) 를 돌려준다. (`test_incremental_begin_inclusive_end_exclusive`)
- **오해**: CDC 의 before/after 는 구조체(struct) 라 `r.after["id"]` 로 꺼낸다.
  **실제**: JSON 문자열이다. `json.loads` 가 필요하고 메타 컬럼은 들어 있지 않다. (`test_cdc_query_shows_before_after_and_deletes`)

## 스스로 답해볼 질문
- 증분 쿼리의 begin 커밋이 archive(10장) 되어 타임라인에서 사라지면? (`hoodie.datasource.read.incr.fallback.fulltablescan.enable`)
- MOR 테이블의 CDC 는 로그 파일에서 before 를 어떻게 구하나? (`supplemental.logging.mode=OP_KEY_ONLY` 와 비교)

## 대응 테스트
- [tests/test_09_incremental_cdc.py](../tests/test_09_incremental_cdc.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/sql_queries/#incremental-query , https://hudi.apache.org/docs/sql_queries/#change-data-capture-query , https://hudi.apache.org/docs/hoodie_streaming_ingestion/ , https://hudi.apache.org/docs/configurations/#Read-Options
