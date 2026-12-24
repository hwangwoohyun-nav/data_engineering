# 11. 동시성 제어

**한 줄 요약**: 기본(SINGLE_WRITER) 은 writer 들이 서로를 모른 채 커밋하고 나중 커밋이 파일 슬라이스째 이긴다. OCC(`optimistic_concurrency_control` + lock provider) 는 커밋 직전에 "내가 시작한 뒤 같은 파일 그룹을 바꾼 커밋이 있나" 를 검사해 하나를 `HoodieWriteConflictException` 으로 실패시키고, 다른 파티션이면 둘 다 성공시킨다. MOR + bucket index 테이블은 NBCC 로 같은 파일 그룹에 동시에 로그를 쓰고 읽을 때 ordering 필드로 병합한다.

## 핵심 개념
- **실험 방법**: 같은 SparkSession 에서 파이썬 스레드 2개가 각각 `df.write.format("hudi")` 를 호출한다(py4j 는 스레드별 연결). 1만 행 배치라 쓰기가 수 초 겹친다.
- **SINGLE_WRITER (기본)**: 같은 파일 그룹을 동시에 upsert 해도 둘 다 커밋된다. 결과는 나중에 커밋된 쪽의 슬라이스 전체(앞 writer 의 변경은 사라진다). 충돌을 알려주지 않는다.
- **OCC**: `hoodie.write.concurrency.mode=optimistic_concurrency_control`, `hoodie.cleaner.policy.failed.writes=LAZY`, `hoodie.write.lock.provider=...`. 커밋 시 락을 잡고 타임라인을 비교한다. 같은 파일 그룹 → 한쪽 `HoodieWriteConflictException`, 다른 파티션 → 둘 다 성공. 실패한 writer 의 inflight 는 LAZY 정책이라 남아 있다가 다음 clean 이 치운다.
- **lock provider**: `InProcessLockProvider`(한 JVM 안, 테스트/단일 프로세스 멀티스레드), `FileSystemBasedLockProvider`(기본 경로 `<base>/.hoodie/lock`, 쓰는 동안만 존재), 운영에서는 ZooKeeper/Hive metastore/DynamoDB 등. OCC 에 lock provider 가 없으면 쓰기가 실패한다.
- **NBCC**: `hoodie.write.concurrency.mode=NON_BLOCKING_CONCURRENCY_CONTROL`. MOR + simple bucket index 에서만. 같은 파일 그룹에 동시에 써도 둘 다 성공(각자 로그 파일), 읽을 때 ts 가 큰 쪽이 보인다. 기존 테이블에만 쓸 수 있다(테이블 생성 쓰기에는 안 된다).

## 헷갈렸던 점 / 함정
- Spark 4 는 datasource 쓰기 예외를 `[DATA_SOURCE_EXTERNAL_ERROR] Encountered error when saving to external data source` 로 감싸 Python 쪽에는 원인 문장이 안 온다. "lock provider 를 설정하라" 는 메시지는 드라이버 로그에서 봐야 한다.
- OCC 충돌은 "커밋 시점" 에 감지된다. 두 writer 모두 데이터 파일을 다 쓴 뒤 한쪽이 버려지므로 비용이 낭비된다(early conflict detection 옵션은 이 장에서 다루지 않았다).
- SINGLE_WRITER 로 동시에 쓰면 조용히 데이터를 잃는다. 멀티 writer 가 조금이라도 가능하면 OCC 를 켜야 한다.

## 오해 → 실제
- **오해**: OCC 에 lock provider 가 없으면 "lock" 이 들어간 메시지로 실패한다.
  **실제**: `AnalysisException [DATA_SOURCE_EXTERNAL_ERROR]` 뿐이고 메시지에 lock 이 없다. (`test_occ_requires_lock_provider`)
- **오해**: FileSystemBasedLockProvider 는 `.hoodie/.locks/` 디렉터리를 남긴다.
  **실제**: `.hoodie/lock` 파일이 쓰는 동안만 있다가 지워진다. (`test_filesystem_lock_provider_uses_transient_lock_file`)
- **오해**: NBCC 설정으로 테이블을 처음부터 만들 수 있다.
  **실제**: 생성 쓰기는 `Non-blocking concurrency control requires the MOR table with simple bucket index` 로 거부되고 빈 `.hoodie` 가 남는다. MOR+bucket 으로 먼저 만든 뒤 NBCC 로 써야 한다. (`test_non_blocking_concurrency_control_merges_both`)

## 스스로 답해볼 질문
- OCC 에서 실패한 writer 가 남긴 inflight 와 데이터 파일은 정확히 누가 언제 지우나? (12장 rollback, LAZY vs EAGER)
- 테이블 서비스(compaction/clustering) 를 별도 잡으로 돌릴 때도 같은 lock provider 를 써야 하는 이유는?

## 대응 테스트
- [tests/test_11_concurrency.py](../tests/test_11_concurrency.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/concurrency_control/ , https://hudi.apache.org/docs/configurations/#Write-Configurations (`hoodie.write.concurrency.mode`), https://hudi.apache.org/docs/configurations/#Lock-Configs
