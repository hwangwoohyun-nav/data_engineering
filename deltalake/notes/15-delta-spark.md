# 15. (선택) delta-spark 와 비교

**한 줄 요약**: 같은 디렉터리를 delta-spark(JVM, Spark 4.3 + Delta 4.5) 와 delta-rs(1.7) 가 번갈아 쓰고 읽을 수 있다 — 포맷은 하나다. 다른 것은 구현의 기본값과 지원 범위다: 체크포인트 주기(10 vs 100), Deletion Vector 쓰기(가능 vs 불가), `txnAppId/txnVersion` 의 중복 처리(건너뜀 vs 기록만). 앞 장에서 "delta-rs 는 못 한다" 고 남긴 빈칸을 Spark 로 채운다.

## 핵심 개념
| 항목 | delta-spark 4.5 | delta-rs 1.7 | 장 |
|---|---|---|---|
| 체크포인트 | 10 커밋마다 (`00…10.checkpoint.parquet`) | 100 커밋마다 | 02 |
| Deletion Vector | DELETE 가 DV 를 **쓴다** (`numCopiedRows 0`, `numDeletionVectorsAdded 2`) | 읽기만 | 07 |
| `txnAppId/txnVersion` | 같거나 낮은 버전은 **조용히 건너뛴다** (3번 써도 1번) | `txn` 만 기록, 전부 들어감 | 08 |
| VACUUM 안전장치 | `retentionDurationCheck.enabled=false` 없이는 `RETAIN 0 HOURS` 거부 | `enforce_retention_duration=False` | 10 |
| CDF | `option("readChangeFeed","true").option("startingVersion", n)` | `load_cdf(starting_version=n)` | 11 |
| 누가 썼나 | `commitInfo.engineInfo = "Apache-Spark/4.3.0 Delta-Lake/4.5.0"` | `"delta-rs:py-1.7.0"` | 01 |

- **상호 운용**: Spark 가 만든 테이블에 delta-rs 가 append, Spark 가 다시 읽기 ✓. Spark 가 DV 로 지운 테이블에 delta-rs 가 append ✓ (append 는 DV 를 건드리지 않는다 — 07장 질문 3 의 답). delta-rs 가 CDF 켜고 update 한 것을 Spark 가 `readChangeFeed` 로 읽기 ✓.
- **기동 비용**: SparkSession 은 JVM 기동 + 첫 실행 시 Maven 에서 delta jar 다운로드(`.spark/ivy`, gitignore). 테스트 6개에 약 1분, delta-rs 의 같은 실험은 1초 미만. "작은 테이블을 많이, 빠르게" 는 delta-rs, "큰 테이블을 분산으로" 는 Spark.
- **설치**: 선택 의존성 그룹 `spark` (`uv sync --group spark`), java 17+. CI 는 이 그룹을 설치하지 않아 skip 된다.

## 실습 순서
```bash
cd deltalake
uv sync --group spark
uv run --group spark pytest tests/test_15_delta_spark.py -v      # 첫 실행은 jar 다운로드로 느리다
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) history 의 클라이언트 표기가 두 가지다.** delta-rs 커밋에는 `engineInfo: "delta-rs:py-1.7.0"` 과 `clientVersion: "delta-rs.py-1.7.0"` 이 둘 다 있고(콜론/점이 다르다), Spark 커밋에는 `engineInfo` 만 있다. 엔진을 구분하려면 `engineInfo` 를 본다.
- Spark 의 `txnVersion` 중복은 **에러가 아니라 무시** 다. 로그에도 남지 않으므로 "왜 안 들어갔지" 를 찾기 어렵다. 재적재가 필요하면 txnVersion 을 올려야 한다.
- `spark.range(n)` 으로 만든 테이블은 파일이 파티션 수(코어 수)만큼 쪼개진다. 행 10개에 parquet 2개. 파일 수 단언은 쓰지 않았다.
- `pyspark 4.3` 은 pandas 3 에 대해 FutureWarning 을 낸다(12장에서 pandas 3.1.2 를 고정). 경고일 뿐 테스트는 통과한다.
- `configure_spark_with_delta_pip` 는 네트워크가 필요하다. 오프라인이면 `.spark/ivy` 캐시가 있어야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: DV 는 Databricks 전용이다.
  **실제**: OSS delta-spark 4.5 가 DELETE 에서 DV 를 쓰고 delta-rs 가 8행으로 정확히 읽는다. (`test_c_spark_delete_writes_deletion_vectors_that_delta_rs_reads`)
- **오해**: `txnAppId/txnVersion` 은 delta-rs 의 `app_transactions` 와 같은 동작이다.
  **실제**: Spark 는 중복을 건너뛰고(2행), delta-rs 는 전부 쓴다(4행). (`test_d_spark_txn_options_skip_duplicates_silently_delta_rs_only_records`)
- **오해**: 두 구현의 체크포인트 주기는 같다.
  **실제**: 11 커밋 뒤 Spark 는 체크포인트가 있고 delta-rs 는 없다. (`test_b_spark_checkpoints_every_10_commits_delta_rs_every_100`)

## 스스로 답해볼 질문
1. Spark 가 DV 로 지운 테이블에 delta-rs 로 `delete()` 를 하면? (DV 가 있는 파일을 copy-on-write 로 다시 쓰면 DV 는 어떻게 되나)
2. 같은 테이블을 Spark 와 delta-rs 가 동시에 쓰면 S3 에서 안전한가? (13장 conditional put vs Spark 의 LogStore 설정)
3. 체크포인트 주기를 두 엔진이 같은 값으로 쓰게 하려면 어느 설정을 테이블에 넣나? (`delta.checkpointInterval`, 02장)

## 대응 테스트
- [tests/test_15_delta_spark.py](../tests/test_15_delta_spark.py)

## 참고
- Delta Lake (Spark) 문서: https://docs.delta.io/latest/index.html — Deletion vectors https://docs.delta.io/latest/delta-deletion-vectors.html , Idempotent writes https://docs.delta.io/latest/delta-batch.html#idempotent-writes , CDF https://docs.delta.io/latest/delta-change-data-feed.html
- delta-spark 와 Spark 버전 호환표: https://docs.delta.io/latest/releases.html
- delta-rs 프로토콜 지원 현황: https://github.com/delta-io/delta-rs#protocol-support
