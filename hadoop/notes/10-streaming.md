# 10. Hadoop Streaming: Python 으로 맵/리듀스

**한 줄 요약**: 스트리밍은 맵/리듀스를 **stdin → stdout 의 탭 구분 줄**로 하는 아무 실행 파일로 바꾼다. 리듀서는 "같은 키의 값 묶음" 이 아니라 **키 순으로 정렬된 줄을 하나씩** 받으므로 키가 바뀌는 경계를 스스로 처리해야 한다. 스크립트는 `-files` 로 배포하고, 비정상 종료는 재시도 뒤 잡 실패다.

## 핵심 개념

- **프로토콜**: 맵은 입력 줄을 받아 `key\tvalue` 를 찍고, 프레임워크가 키로 정렬·파티셔닝해 리듀서 stdin 에 `key\tvalue` 줄로 준다. 리듀서가 받은 순서를 기록해 보면 `apple×4, banana×3, cherry, durian` 처럼 **같은 키가 연속**으로 올 뿐 묶이지 않는다. 그래서 `scripts/streaming/reducer.py` 는 `current != key` 경계에서 누적값을 내보낸다.
- **`-files a.py,b.py`**: 클라이언트 로컬 파일을 HDFS 스테이징에 올리고 각 태스크 작업 디렉터리에 심링크한다. 그래서 `-mapper mapper.py` 처럼 상대 이름으로 부른다 (`#!/usr/bin/env python3` + 실행 권한, 노드에 python3 가 있어야 한다).
- **`-combiner reducer.py`**: 같은 스크립트를 맵 쪽 combiner 로 쓸 수 있다 (출력이 입력과 같은 형식이면). 카운터 `COMBINE_INPUT/OUTPUT_RECORDS` 9/6, 리듀서는 키당 "출력이 있는 맵 수" 만큼의 줄만 받는다. combiner 는 맵 태스크 안에서 돌므로 환경 변수 `mapreduce_task_ismap=true` 로 구분된다.
- **`-numReduceTasks 0`**: 맵 출력이 정렬 없이 `part-NNNNN` 으로 그대로 나온다. 맵마다 `mapreduce_map_input_file`/`_start` 환경 변수로 어느 split 을 받았는지 알 수 있다.
- **`-cmdenv K=V`** 로 스크립트에 환경 변수를 준다. `-D` 같은 generic option 은 **스트리밍 옵션보다 앞에** 둔다 (뒤에 두면 `Try -help` 로 실패).
- **실패와 재시도**: 맵 스크립트가 `exit 7` 하면 시도의 diagnostics 가 `PipeMapRed.waitOutputThreads(): subprocess failed with code 7`, `mapreduce.map.maxattempts`(기본 4, 테스트는 2) 만큼 시도한 뒤 잡이 `Job failed as tasks failed. failedMaps:1 failedReduces:0` 으로 FAILED, 클라이언트는 `Streaming Command Failed!`, YARN 앱은 FINISHED/FAILED, 출력 디렉터리에 `_SUCCESS` 가 없다.
- 스트리밍 출력 파일 이름은 `part-00000` (`part-r-` 접두 없음, 구 API).

## 헷갈렸던 점 / 함정

- **스트리밍은 구 API(`org.apache.hadoop.mapred`) 다.** 구 `FileInputFormat.getSplits(numSplits)` 는 `mapreduce.job.maps`(기본 2) 를 **힌트로 실제 반영**한다: goalSize = 전체 59B / 2 = 29B, a.txt(38B) 는 38/29 > 1.1 이라 `[0,29)` + `[29,38)` 둘로 쪼개져 맵이 3 개다. `[29,38)` 은 줄 중간에서 시작해 다음 줄바꿈까지 건너뛰면 남는 게 없어 **단어 0 개**인 맵이 된다. `-D mapreduce.job.maps=1` 로 주면 파일당 1 개(2 맵). 09장의 새 API wordcount 는 이 힌트를 무시했다.
- 리듀서 스크립트를 combiner 로도 쓸 때 디버그 출력(trace) 을 섞으면 리듀서 입력이 깨진다 (`int("apple,apple,…")`). 출력 형식을 입력과 똑같이 유지해야 한다.
- 스트리밍 클라이언트 로그는 stdout 으로 나온다 (`Output directory:` 가 stderr 에 없다).
- 실패한 잡의 이력은 클라이언트가 끝난 뒤 조금 늦게 JobHistory 에 들어온다. 바로 조회하면 없거나 모양이 다르므로 `wait_for` 로 기다린다. 입력이 20B 여도 `job.maps=2` 힌트로 맵이 2 개라 실패 태스크는 상태로 골라야 한다.

## 오해 → 실제
- **오해**: 작은 파일 2 개면 스트리밍도 맵 2 개다.
  **실제**: 구 API 라 `mapreduce.job.maps=2` 힌트로 a.txt 가 둘로 쪼개져 맵 3 개 (`test_python_mapper_and_reducer_over_stdin_stdout`, `test_map_only_job_with_zero_reducers_keeps_map_output_unsorted`).
- **오해**: `-files … -D k=v` 순서는 상관없다.
  **실제**: generic option(`-D`) 이 스트리밍 옵션 뒤에 오면 파싱 실패 (`test_combiner_and_multiple_reducers`).

## 대응 테스트
- [tests/test_10_streaming.py](../tests/test_10_streaming.py) (약 1 분 20 초), 스크립트 [scripts/streaming/](../scripts/streaming/)

## 참고
- Hadoop Streaming: https://hadoop.apache.org/docs/r3.5.0/hadoop-streaming/HadoopStreaming.html
- 스트리밍 환경 변수(`mapreduce_map_input_file` 등, 점이 밑줄로): 같은 문서 "How do I get the Job variables in a streaming job's mapper/reducer?"
- 구 API split 계산(`FileInputFormat.getSplits`): https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapred/FileInputFormat.html
- mapred-default.xml (`mapreduce.map.maxattempts`, `mapreduce.job.maps`): https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/mapred-default.xml
