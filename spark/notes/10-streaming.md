# 10. Structured Streaming: 소스/싱크, trigger, 체크포인트, 출력 모드, 워터마크

**한 줄 요약**: 스트리밍 DataFrame 은 "끝없이 자라는 테이블" 에 대한 같은 DataFrame 계획이고, `writeStream.start()` 가 마이크로배치를 반복 실행한다. 체크포인트가 "어디까지 읽었나" 를, 워터마크가 "얼마나 늦은 데이터까지 기다리나" 를 정하며, 늦은 데이터 판정에는 **직전 배치의 워터마크** 가 쓰인다.

## 핵심 개념
- **소스**: `spark.readStream.schema(s).json(dir)` 처럼 **스키마 필수** (`IllegalArgumentException: Schema must be specified`; `spark.sql.streaming.schemaInference` 로 켤 수는 있지만 운영에서는 안 쓴다). `isStreaming=True`. `count()`, `collect()`, `write` 같은 배치 action 은 `AnalysisException` (`writeStream.start()` 로만 실행). 변환(`filter/select/join/groupBy`)은 배치와 같다.
- **trigger**: 기본은 "이전 배치가 끝나면 바로 다음", `processingTime="10 seconds"`, `availableNow=True`(지금 있는 입력을 전부 처리하고 종료 → 배치처럼 쓰는 스트리밍, 테스트/일 1회 증분 작업에 적합). 파일 소스는 `maxFilesPerTrigger` 로 배치 크기를 제한한다.
- **체크포인트** (`option("checkpointLocation", dir)`): `offsets/`, `commits/`, `sources/0/`(파일 소스가 본 파일 목록), `state/`. 같은 체크포인트로 다시 시작하면 **새 입력만** 처리하고, 입력이 없으면 아무것도 안 한다. 체크포인트 없이 시작하면 처음부터 전부. **memory 싱크는 체크포인트 복구를 지원하지 않는다** (`does not support recovering from checkpoint location`). 파일 싱크(parquet)는 출력 디렉터리에 `_spark_metadata/` 커밋 로그를 두어 부분 쓰기를 읽기에서 격리한다.
- **출력 모드**: `append`(확정된 행만 한 번), `complete`(결과 테이블 전체를 매번), `update`(바뀐 행만). 집계 + `append` 는 **워터마크 없이는 불가** (언제 확정할지 모르니까). 집계 없는 쿼리는 `complete` 불가.
- **워터마크** (`withWatermark("ts", "10 minutes")`): 배치가 끝날 때 `max(ts) − 지연` 으로 갱신되고 **다음 배치에 적용** 된다. 첫 배치는 `1970-01-01`. 적용되는 워터마크보다 끝이 이른 창은 확정(append 출력)되고 상태에서 제거된다.
  - **늦은 데이터 판정은 한 배치 더 늦다**: 배치 N 의 늦은 행 필터는 배치 N−1 에 적용됐던 워터마크(`watermarkForLateEvents`)를, 창 확정(eviction)은 배치 N 의 워터마크를 쓴다. 그래서 워터마크가 지나간 **바로 다음 배치** 에 도착한 늦은 행은 살아서 창에 합쳐지고, **두 배치 뒤** 에 온 행부터 `numRowsDroppedByWatermark` 로 버려진다.
  - `query.recentProgress[i]["eventTime"]["watermark"]` 는 그 배치에 적용된 워터마크(UTC 표기). `stateOperators[].numRowsDroppedByWatermark` 가 폐기 수.
- **stream-static join**: 스트림 DataFrame 과 일반 DataFrame 의 조인은 배치마다 정적 쪽을 다시 읽어 수행된다 (`left` 는 스트림 쪽이 왼쪽일 때만).
- **foreachBatch(fn)**: 마이크로배치를 **일반 DataFrame** 으로 받아 아무 싱크에나 쓴다 (parquet append, JDBC, merge …). `fn(batch_df, batch_id)`; `batch_id` 로 멱등성을 설계한다.

## 헷갈렸던 점 / 함정
- 타임존: JSON 의 `"2024-01-01T10:01:00"` 은 세션 타임존(이 머신 Asia/Seoul)으로 해석되고 progress 의 워터마크는 UTC(`01:20:00Z`)로 찍힌다. 비교할 때 9시간 차이에 속지 말 것. 운영에서는 `spark.sql.session.timeZone=UTC` 를 고정하는 편이 안전하다.
- memory 싱크는 테스트/디버그용이다. 체크포인트 복구도 안 되고 driver 메모리에 쌓인다.
- `availableNow` 는 마지막에 입력 0 인 빈 배치를 한 번 더 돌릴 수 있다. 배치 수를 셀 때 주의.
- "워터마크 10분 = 10분 늦은 데이터까지 받는다" 는 **대략** 그렇다. 정확히는 배치 경계와 한 배치 지연 때문에 그보다 조금 더 받는다. 손실을 정확히 세려면 `numRowsDroppedByWatermark` 를 모니터링한다.
- 파일 소스는 mtime 순으로 처리한다. 테스트에서는 `os.utime` 으로 순서를 고정했다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 워터마크가 10:20 으로 오른 바로 다음 배치에 10:03 행이 오면 버려진다.
  **실제**: 살아남아 10:00 창에 합쳐졌다(count 3). 늦은 행 필터는 직전 배치의 워터마크(09:52)를 쓴다. 두 배치 뒤에 두어야 버려졌다. (`test_watermark_closes_windows_and_drops_late_rows`)
- **오해**: memory 싱크도 체크포인트로 이어서 돌릴 수 있다.
  **실제**: `This query does not support recovering from checkpoint location`. 파일 싱크로 검증했다. (`test_file_source_with_checkpoint_processes_each_file_once`)
- **오해**: 스키마 없는 `readStream.json` 은 `AnalysisException`.
  **실제**: `IllegalArgumentException`. 그리고 `stream.write` 는 `CALL_ON_STREAMING_DATASET_UNSUPPORTED`. (`test_streaming_dataframe_needs_schema_and_cannot_run_batch_actions`)

## 스스로 답해볼 질문
1. Kafka 소스에서 체크포인트가 기록하는 오프셋과 Kafka 의 consumer group 커밋은 어떻게 다른가? 어느 쪽이 진실인가?
2. `foreachBatch` 안에서 같은 batch_id 가 두 번 들어올 수 있는 경우는? 싱크를 어떻게 멱등하게 만드나?
3. stream-stream join 에 워터마크가 양쪽 모두 필요한 이유는? 상태 크기는 무엇으로 제한되나?

## 대응 테스트
- [tests/test_10_streaming.py](../tests/test_10_streaming.py)

## 참고
- Structured Streaming Programming Guide: https://spark.apache.org/docs/latest/streaming/index.html
- 출력 모드와 지원 매트릭스: https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#output-modes
- 워터마크와 늦은 데이터: https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#handling-late-data-and-watermarking
- Triggers (availableNow): https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#triggers
- 체크포인트와 복구: https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#recovering-from-failures-with-checkpointing
- foreachBatch: https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#using-foreach-and-foreachbatch
- StreamingQuery progress 필드: https://spark.apache.org/docs/latest/api/python/reference/pyspark.ss/api/pyspark.sql.streaming.StreamingQuery.recentProgress.html
- 워터마크 전파(late events vs eviction, SPARK-40925): https://issues.apache.org/jira/browse/SPARK-40925
