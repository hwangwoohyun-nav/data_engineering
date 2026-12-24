# 09. MapReduce 실행 모델

**한 줄 요약**: 맵 태스크 수는 **입력 split 수**(파일 수와 블록 크기) 가 정하고 `mapreduce.job.maps` 는 힌트일 뿐이다. 리듀서 수(`mapreduce.job.reduces`) 가 `part-r-NNNNN` 파일 수고, 같은 키는 해시 파티셔닝으로 한 리듀서에만 간다. 잡의 모든 숫자는 카운터와 JobHistory REST 로 본다.

## 핵심 개념

- **맵 수 = split 수**: 작은 파일 2 개 → 맵 2 개. 3MB 파일을 블록 1MB 로 올리면 split 3 개 → 맵 3 개 (`mapreduce.job.maps=10` 을 줘도 3). split 경계에 걸친 줄은 **앞 split 이 끝까지 읽고 뒤 split 은 첫 줄(조각) 을 건너뛴다**. 그래서 줄 수는 정확히 맞고 `FileInputFormatCounter.BYTES_READ` 는 파일 크기보다 크다 (split 마다 읽기 버퍼 4096 만큼 더 읽음).
- **리듀서 수 = part 파일 수**: 기본 1 → `part-r-00000`. `-D mapreduce.job.reduces=3` → `part-r-00000..2`, 키는 한 파일에만 나온다 (HashPartitioner). 리듀서 입력이 정렬되므로 각 part 안은 키 순이다. 리듀서 0 → `part-m-NNNNN`(맵 수만큼), 셔플/정렬 없음.
- **`_SUCCESS`**: 출력 디렉터리에 빈 마커 파일. 출력 디렉터리가 이미 있으면 **제출 전에** `FileAlreadyExistsException: Output directory … already exists` 로 거부된다 (앱 id 도 안 나온다).
- **카운터**(wordcount, 4 줄 9 단어 4 고유어, 리듀서 2): `MAP_INPUT_RECORDS` 4(줄), `MAP_OUTPUT_RECORDS` 9(단어), `COMBINE_INPUT/OUTPUT_RECORDS` 9/6 (파일별 (단어,수) 쌍), `REDUCE_INPUT_GROUPS` 4(고유 키), `REDUCE_INPUT_RECORDS` 6, `REDUCE_OUTPUT_RECORDS` 4, `TOTAL_LAUNCHED_MAPS/REDUCES` 2/2. REST(`/ws/v1/history/mapreduce/jobs/<job>/counters`) 와 CLI(`mapred job -counter <job> <그룹 FQCN> <이름>`) 가 같은 값이다.
- **JobHistory REST**: `/jobs/<job>` (mapsTotal, reducesTotal, uberized, queue `root.default`, avgMapTime …), `/tasks` (타입 MAP/REDUCE, state, successfulAttempt), `/tasks/<task>/attempts` (assignedContainerId `container_…_01_00000N`, nodeHttpAddress, 리듀스엔 shuffleFinishTime ≤ mergeFinishTime ≤ finishTime 과 elapsedShuffle/Merge/ReduceTime). AM 이 `_000001`, 태스크 컨테이너는 그 뒤 번호다. `mapred job -status <job>` 도 같은 내용.
- **추측 실행**은 `mapreduce.map/reduce.speculative=true` 가 기본이지만 느린 태스크가 있어야 일어난다. 짧은 잡은 `NUM_KILLED_MAPS` 가 없다 (설정만 확인, 실제 발동은 미검증).

## 헷갈렸던 점 / 함정

- JobHistory REST 는 원소가 **하나면 리스트 대신 객체 하나**를 준다 (`taskAttempt`, `counterGroup`, `counter` 모두). 코드에서 `as_list()` 로 감싼다.
- `hadoop jar examples.jar wordcount -D k=v in out` 처럼 `-D` 는 프로그램 이름 뒤 (예제 드라이버가 `GenericOptionsParser` 로 받는다).
- `hdfs dfs -D dfs.blocksize=1m -put` 으로 블록 크기를 작게 주면 큰 파일 없이 split 여러 개를 만들 수 있다 (`dfs.namenode.fs-limits.min-block-size` 는 01장에서 1MB 로 둠).

## 오해 → 실제
- **오해**: 리듀서가 0 이어도 combiner 가 맵 출력을 파일별로 합쳐 `part-m` 에 (단어, 수) 쌍이 7 줄 나온다.
  **실제**: combiner 는 정렬/스필 단계에서 돌기 때문에 map-only 잡에선 아예 안 돈다. 단어마다 `(단어, 1)` 9 줄이고 `COMBINE_*` 카운터 자체가 없다 (`test_reducers_decide_part_files_and_each_key_goes_to_exactly_one`).
- **오해**: `FileInputFormatCounter.BYTES_READ` 는 파일 크기(3,000,000) 와 같다.
  **실제**: 3,008,192 = 파일 크기 + 2 split × 4096. 앞 split 이 경계 너머 줄을 마저 읽을 때 버퍼 단위로 읽는다 (`test_map_count_comes_from_input_splits_not_from_job_maps`).
- **오해**: combiner 출력은 7 쌍이다.
  **실제**: a.txt (apple 3, banana 2, cherry 1) + b.txt (banana 1, durian 1, apple 1) = 6 쌍. 내 셈이 틀렸다 (`test_counters_describe_the_data_flow`).

## 대응 테스트
- [tests/test_09_mapreduce_model.py](../tests/test_09_mapreduce_model.py) (약 1 분 40 초)

## 참고
- MapReduce Tutorial (wordcount, 입력/출력, 카운터): https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html
- mapred-default.xml (`mapreduce.job.reduces`, `mapreduce.job.maps`, speculative): https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/mapred-default.xml
- JobHistory REST: https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-hs/HistoryServerRest.html
- `mapred job` 명령: https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapredCommands.html
