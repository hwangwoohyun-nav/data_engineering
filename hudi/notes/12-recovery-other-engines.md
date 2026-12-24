# 12. 복구와 다른 엔진 (hudi-rs)

**한 줄 요약**: 완료 파일(`*.commit`) 이 없는 커밋은 읽기에 보이지 않고, 다음 쓰기가 EAGER 정책으로 먼저 롤백한다. 사람이 되돌릴 때는 `rollback_to_instant`(마지막 커밋만), `create_savepoint` + `rollback_to_savepoint`(여러 커밋을 한 번에, clean 으로부터 슬라이스 보호) 를 쓴다. 테이블 버전은 `hoodie.write.table.version` 으로 6/8/9 를 만들 수 있고 `upgrade_table`/`downgrade_table` 로 바꾼다. Python `hudi`(hudi-rs) 는 JVM 없이 6/8/9 모두 읽고, 쓰기(upsert/delete_keys/create) 도 Spark 와 왕복이 된다.

## 핵심 개념
- **원자성**: 읽기는 완료 instant 만 본다. 완료 파일을 지워 "커밋 직전에 죽은" 상황을 만들면 데이터 파일이 있어도 보이지 않는다. 다음 쓰기가 `hoodie.cleaner.policy.failed.writes=EAGER`(기본) 로 `rollback` 액션을 먼저 남긴다. 11장의 OCC 는 LAZY 라 clean 이 치운다.
- **마커**: 롤백이 지울 데이터 파일은 `.hoodie/.temp/<instant>/` 의 마커로 찾는다. 커밋이 완료되면 마커는 지워지므로, 이 실험처럼 완료 파일만 지우면 parquet 은 고아로 남는다. 진짜 장애(완료 전) 는 마커가 남아 있어 지워진다.
- **rollback_to_instant**: 마지막 완료 커밋만 되돌릴 수 있다. 그보다 앞의 instant 를 주면 `Found commits after time` 로 거부. 되돌린 커밋의 데이터 파일은 지워지고 `show_rollbacks` 에 기록된다.
- **savepoint/restore**: `create_savepoint(table, commit_time)` 는 `.savepoint` instant 를 남기고 그 슬라이스를 cleaner 로부터 보호한다(`retained=1` 로 3번 더 써도 남는다). `rollback_to_savepoint` 는 그 뒤 커밋 전부를 되돌리고 `restore` 액션을 남긴다. 끝나면 `delete_savepoint`.
- **테이블 버전**: 9(기본, timeline v2) / 8(timeline/ 디렉터리, 완료 파일에 완료 시각) / 6(레거시, `.hoodie/` 바로 아래 커밋 파일). `hoodie.write.table.version` 으로 처음부터 낮은 버전으로 만들 수 있다. `CALL downgrade_table(table, to_version => 'SIX')`, `upgrade_table(... 'NINE')`. 버전 이름은 enum 그대로 대문자.
- **hudi-rs (Python `hudi` 0.7.0)**: `HudiTableBuilder.from_base_uri(path).build()` → `read(options)` 는 Arrow RecordBatch 목록(메타 컬럼 5개 포함), `get_schema()`(메타 컬럼 없음), `get_partition_schema()`, `get_timeline()`, `get_file_slices()`(최신 슬라이스, partition_path/creation_instant_time/has_log_files). `HudiReadOptions().with_filters([("part","=","p1")])`, `.with_as_of_timestamp(c1)`, `.with_query_type(HudiQueryType.Incremental)`(문자열은 TypeError), `.with_hudi_option("hoodie.read.use.read_optimized.mode","true")`. MOR 로그도 병합해 읽는다. 쓰기는 `upsert(arrow_table)`, `delete_keys([...])`, `append`, `HudiTable.create(path, record_key=, partition_by=, ordering_fields=, table_name=)`(버전 9, SIMPLE keygen). Spark 가 그대로 읽고 이어서 쓸 수 있다.

## 헷갈렸던 점 / 함정
- hudi-rs 가 만든 테이블에 Spark 로 쓰려면 `hoodie.table.name` 이 같아야 한다. 다르면 `Config conflict ... hoodie.table.name`.
- `downgrade_table` 에 틀린 버전 이름('six') 을 주면 예외가 아니라 드라이버 로그 ERROR 만 남고 버전이 안 바뀐다. 결과를 `hoodie.properties` 로 꼭 확인한다.
- savepoint 를 지우지 않으면 그 슬라이스는 영원히 안 지워진다. 디스크가 새는 흔한 원인.

## 오해 → 실제
- **오해**: 다음 쓰기의 자동 롤백이 죽은 커밋의 parquet 도 지운다.
  **실제**: 완료 파일만 지운 실험에서는 마커가 없어 parquet 이 남는다(3개). 롤백 대상 파일은 마커로 찾는다. (`test_crashed_commit_is_invisible_and_rolled_back_by_next_write`)
- **오해**: `to_version => 'six'` 처럼 소문자.
  **실제**: `'SIX'`/`'NINE'` 이어야 하고 틀리면 조용히 실패한다. 내리면 커밋 파일은 `.hoodie/` 로 옮겨지고 빈 `timeline/history` 만 남는다. (`test_table_version_downgrade_and_hudi_rs_reads_all_versions`)
- **오해**: hudi-rs 증분 쿼리의 start 는 docstring 대로 exclusive 라 c2 의 변경만 온다.
  **실제**: Spark(09장) 와 같다. begin 포함이고, COW 가 다시 쓴 파일의 안 바뀐 행 (2,'b') 도 `_hoodie_commit_time=c1` 그대로 온다. end 는 exclusive (c2 를 주면 c1 상태). (`test_hudi_rs_snapshot_matches_spark_and_exposes_file_slices`)
- **오해**: `with_query_type("incremental")` 문자열도 된다.
  **실제**: `HudiQueryType.Incremental` enum 만. 문자열은 TypeError.

## 스스로 답해볼 질문
- OCC(LAZY) 와 단일 writer(EAGER) 에서 실패 커밋이 치워지는 시점이 다른 이유는?
- hudi-rs 로 쓰는 프로세스와 Spark writer 가 동시에 돌면 11장의 어떤 설정이 필요한가?

## 대응 테스트
- [tests/test_12_recovery_other_engines.py](../tests/test_12_recovery_other_engines.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/disaster_recovery/ (savepoint/restore), https://hudi.apache.org/docs/procedures/ (rollback_to_instant, create_savepoint, upgrade_table/downgrade_table), https://hudi.apache.org/docs/timeline/ (테이블 버전과 timeline 레이아웃), https://hudi.apache.org/docs/configurations/#Write-Configurations (`hoodie.write.table.version`), hudi-rs: https://github.com/apache/hudi-rs , https://pypi.org/project/hudi/
