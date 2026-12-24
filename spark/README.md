# Apache Spark (PySpark)

한 줄 요약: 대용량 데이터를 여러 노드에 나눠 처리하는 분산 연산 엔진. DataFrame/SQL API 로 배치·스트리밍 파이프라인을 쓰는 데이터 엔지니어링의 기본 도구.

- 버전: pyspark[connect] 4.3.0 + pandas 2.3.3 + pyarrow 27.0.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12, Java 17 (Spark 4.x 는 Java 17/21 필요)
- 설치/실행: `uv sync && uv run pytest`
- 테스트는 `local[2]` 마스터로 JVM 을 띄워 돌린다. warehouse/임시 파일은 `.spark/`(gitignore) 에 두고 세션 종료 시 지운다 (`tests/conftest.py`).
- 실습용 소규모 데이터는 `data/` 에 둔다. 큰 파일은 테스트 안에서 생성한다. 테스트 대상 예제 잡은 `jobs/` 에 둔다.
- 12장 k8s 테스트: kind 클러스터 `kind-learn`(`LEARN_KUBE_CONTEXT` 로 변경)과 `apache/spark:4.3.0` 이미지가 있어야 돌고, 없으면 skip. 네임스페이스 `learn-spark-12` 를 만들고 지운다.
- 공식 문서: https://spark.apache.org/docs/latest/api/python/

## 노트

| 번호 | 노트 | 테스트 | 상태 |
|---|---|---|---|
| 01 | [SparkSession 과 실행 모델: driver/executor, lazy, transformation vs action](notes/01-session.md) | [test_01_session.py](tests/test_01_session.py) | |
| 02 | [DataFrame 기본: 스키마/타입, Column 표현식, null, ANSI](notes/02-dataframe.md) | [test_02_dataframe.py](tests/test_02_dataframe.py) | |
| 03 | [읽기/쓰기: csv/json/parquet, save mode, partitionBy, 스키마 병합](notes/03-io.md) | [test_03_io.py](tests/test_03_io.py) | |
| 04 | [조인과 집계: join 종류, groupBy/agg, window, pivot](notes/04-join-agg.md) | [test_04_join_agg.py](tests/test_04_join_agg.py) | |
| 05 | [Spark SQL 과 카탈로그: temp view, 파라미터 SQL, managed/external 테이블](notes/05-sql.md) | [test_05_sql.py](tests/test_05_sql.py) | |
| 06 | [파티션과 셔플: narrow/wide, stage/task, repartition/coalesce, AQE](notes/06-partition-shuffle.md) | [test_06_partition_shuffle.py](tests/test_06_partition_shuffle.py) | |
| 07 | [캐시와 persist: storage level, 계획 매칭, stale 캐시, checkpoint](notes/07-cache.md) | [test_07_cache.py](tests/test_07_cache.py) | |
| 08 | [UDF: Python/Arrow/pandas UDF, 옵티마이저와의 관계](notes/08-udf.md) | [test_08_udf.py](tests/test_08_udf.py) | |
| 09 | [옵티마이저: Catalyst, explain 읽기, 조인 전략, AQE, 통계/CBO](notes/09-optimizer.md) | [test_09_optimizer.py](tests/test_09_optimizer.py) | |
| 10 | [Structured Streaming: 소스/싱크, trigger, 체크포인트, 출력 모드, 워터마크](notes/10-streaming.md) | [test_10_streaming.py](tests/test_10_streaming.py) | |
| 11 | [Spark 코드 테스트 전략: pyspark.testing, 순수 변환, 스키마 계약, 계획 검사](notes/11-testing.md) | [test_11_testing.py](tests/test_11_testing.py) · [jobs/orders.py](jobs/orders.py) | |
| 12 | [배포와 운영: spark-submit, 설정 우선순위, 메모리, Spark Connect, Kubernetes](notes/12-deploy.md) | [test_12_deploy.py](tests/test_12_deploy.py) · [jobs/submit_demo.py](jobs/submit_demo.py) · [manifests/12-deploy/](manifests/12-deploy/) | k8s 는 kind 필요, 없으면 skip |
