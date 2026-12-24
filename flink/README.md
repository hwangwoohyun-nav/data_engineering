# Apache Flink (PyFlink)

한 줄 요약: 무한 스트림을 "이벤트 하나하나" 단위로 상태를 갖고 처리하는 분산 스트림 처리 엔진. 이벤트 시간·워터마크·상태·체크포인트가 핵심이며, 배치는 유한 스트림의 특수한 경우로 본다. Spark Structured Streaming 과 비교하며 배운다.

- 버전: apache-flink 2.4.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12, Java 17 (Flink 2.x 는 Java 11/17/21)
- 설치/실행: `uv sync && uv run pytest`
- 테스트는 클러스터 없이 로컬 MiniCluster 로 돈다 (`execute()` 마다 같은 JVM 안에 뜬다). 공용 fixture 는 `tests/conftest.py`: `env`(STREAMING), `batch_env`(BATCH), `tenv_batch`, `tenv_stream`, 병렬도 2.
- 체크포인트/임시 파일은 `.flink/`(gitignore) 에 둔다. 실습용 소규모 데이터는 `data/`.
- 09장(Kafka) 은 docker(testcontainers) 와 Kafka 커넥터 jar(`jars/`, 없으면 테스트가 Maven Central 에서 받는다), 12장은 kind 클러스터(`kind-learn`) + Flink Kubernetes Operator + `apache/flink:2.4.0-java17` 이미지(`kind load`) 가 필요하다(설치 명령은 notes/12-deploy.md). 없으면 skip 된다.
- 공식 문서: https://nightlies.apache.org/flink/flink-docs-release-2.4/

## 노트

| 번호 | 노트 | 테스트 | 상태 |
|---|---|---|---|
| 00 | [환경 설정: PyFlink 설치, Java, 로컬 MiniCluster, 실행 모드](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) | |
| 01 | [실행 모델: lazy 그래프, execute vs execute_and_collect, BATCH vs STREAMING, 병렬도/체이닝](notes/01-execution.md) | [test_01_execution.py](tests/test_01_execution.py) | |
| 02 | [DataStream 기본 연산: 타입 정보, map/flat_map/filter, key_by, union/connect, side output](notes/02-datastream.md) | [test_02_datastream.py](tests/test_02_datastream.py) | |
| 03 | [Table API & SQL: TableEnvironment, 커넥터 DDL, DataStream 변환, 동적 테이블과 changelog](notes/03-table-sql.md) | [test_03_table_sql.py](tests/test_03_table_sql.py) | |
| 04 | [시간과 워터마크: event/processing time, WatermarkStrategy, 지각 이벤트, idle source, min 워터마크](notes/04-time-watermark.md) | [test_04_time_watermark.py](tests/test_04_time_watermark.py) | |
| 05 | [윈도우: tumbling/sliding/session/count, reduce·aggregate·process, allowed lateness, SQL window TVF](notes/05-window.md) | [test_05_window.py](tests/test_05_window.py) | |
| 06 | [상태(State): keyed state 종류, TTL, 타이머와 함께 쓰기, broadcast state](notes/06-state.md) | [test_06_state.py](tests/test_06_state.py) | |
| 07 | [체크포인트와 내결함성: 설정, 재시작 전략, exactly-once 상태, 세이브포인트/uid, state backend](notes/07-checkpoint.md) | [test_07_checkpoint.py](tests/test_07_checkpoint.py) | |
| 08 | [조인: regular join 의 상태 누적과 retract, interval join, temporal join, DataStream 은 connect 뿐](notes/08-join.md) | [test_08_join.py](tests/test_08_join.py) | |
| 09 | [커넥터와 전달 보장: Kafka source/sink, at-least-once vs exactly-once(트랜잭션), 단일 브로커 함정](notes/09-connector.md) | [test_09_connector.py](tests/test_09_connector.py) | docker 필요 |
| 10 | [Python UDF: scalar/table/aggregate UDF, pandas(벡터화) UDF, Python worker 프로세스](notes/10-udf.md) | [test_10_udf.py](tests/test_10_udf.py) | |
| 11 | [테스트 전략과 디버깅: 결정적 테스트 만들기, execute_and_collect, explain, Web UI](notes/11-testing.md) | [test_11_testing.py](tests/test_11_testing.py) | |
| 12 | [배포와 운영: application/session 모드, 설정 우선순위, Flink Kubernetes Operator 로 k8s 에 배포](notes/12-deploy.md) | [test_12_deploy.py](tests/test_12_deploy.py) | kind + operator 필요 |

진행 순서는 바뀔 수 있다. 노트가 완성되면 "상태" 를 지우고 링크를 건다.
