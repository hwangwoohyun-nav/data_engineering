# 11. 입력 포맷, 파티셔너, 정렬, 압축

**한 줄 요약**: split 은 "블록" 이 아니라 `max(minsize, min(maxsize, blocksize))` 로 잘리고, **gzip 은 split 불가**라 블록이 몇 개든 맵 하나다 (bzip2 는 가능). 작은 파일 N 개는 맵 N 개이고 `CombineTextInputFormat` 이 묶어 준다. 복합 키는 `KeyFieldBasedPartitioner`/`Comparator` 로 "어떤 필드로 나누고 어떤 필드로 정렬할지" 를 따로 정한다. 정렬은 리듀서 안에서만 보장된다.

## 핵심 개념

- **gzip vs bzip2**: 같은 2.96MB 텍스트(난수 포함, 압축해도 1.3~1.5MB) 를 블록 1MB 로 올리면 평문 3 맵, **gzip 1 맵**(스트림 중간에서 못 시작), **bzip2 2 맵**(블록 수만큼; `SplittableCompressionCodec`). 압축 입력은 확장자로 코덱을 골라 투명하게 풀리므로 결과는 셋 다 같다.
- **split 크기**: 블록 128MB 평문 2.96MB 는 기본 1 맵. `mapreduce.input.fileinputformat.split.maxsize=1000000` → 3 맵, `split.minsize=10000000` (블록 1MB 파일) → 1 맵. 마지막 조각은 split 의 10% 이하면 앞 split 에 붙는다 (SPLIT_SLOP 1.1): maxsize 1,400,000 → 3 맵(조각 164,000 = 11.7%), 1,450,000 → 2 맵(조각 64,000 = 4.4%). 블록을 넘는 split 은 지역성이 떨어진다.
- **작은 파일**: 5 개 → 맵 5 개. 스트리밍에 `-inputformat org.apache.hadoop.mapred.lib.CombineTextInputFormat` → 맵 1 개. 이때 맵은 키(바이트 오프셋) 도 같이 받는다 (`stream.map.input.ignoreKey` 는 TextInputFormat 전용).
- **KeyFieldBasedPartitioner**: `-D stream.num.map.output.key.fields=2` (키 = 앞 두 필드) + `-D mapreduce.partition.keypartitioner.options=-k1,1` + `-partitioner org.apache.hadoop.mapred.lib.KeyFieldBasedPartitioner` → 같은 국가(1 번째 필드) 는 같은 리듀서로. 정렬은 여전히 키 전체의 문자열 순이라 `kr 12 < kr 3 < kr 8`. 기본 HashPartitioner 는 키 전체(`kr\t3`) 로 해시하므로 같은 국가가 두 파일로 흩어진다.
- **KeyFieldBasedComparator**(secondary sort): `-D mapreduce.job.output.key.comparator.class=…KeyFieldBasedComparator -D mapreduce.partition.keycomparator.options="-k1,1 -k2,2nr"` → 국가 안에서 점수 숫자 내림차순 `kr 12, 8, 3`.
- **출력 압축**: `mapreduce.output.fileoutputformat.compress=true` + `.codec=…GzipCodec` → `part-r-00000.gz` (매직 `1f 8b`). `hdfs dfs -cat` 은 압축 바이트 그대로, `-text` 가 풀어 준다. 압축 출력은 그대로 다음 잡의 입력이 된다 (gzip 이라 맵 1 개).
- **정렬 범위**: 리듀서 3 개면 각 part 안은 정렬돼 있지만 이어 붙이면 정렬이 아니다. 전역 정렬은 `TotalOrderPartitioner`(샘플링) 가 필요하다 (미실습).

## 헷갈렸던 점 / 함정

- "gzip 은 split 불가" 를 보려면 **압축 뒤 크기가 블록보다 커야** 한다. `yes 'lorem ipsum dolor'` 같은 반복 문장은 3MB 가 3KB 로 줄어 블록 하나가 돼 gzip 이든 bzip2 든 맵 1 개다. 난수 토큰을 섞어야 한다.
- 스트리밍 옵션 순서: 모든 `-D` 는 `-partitioner`/`-inputformat` 같은 스트리밍 옵션보다 앞에. 중간에 `-D` 가 끼면 `Try -help` 로 실패한다.
- 컨테이너 이미지에 `bzip2` 명령이 없다 → `python3 -c 'import bz2'` 로 만든다. `printf '%s' 'a\tb'` 는 리터럴 `\t` 를 넣으므로 탭이 든 입력은 stdin 으로 넘긴다.
- `hadoop checknative`: zlib/zstd/bzip2 네이티브는 있고 snappy/lz4 는 없다 (이미지 기준).

## 오해 → 실제
- **오해**: bzip2 로 압축한 3MB 파일(블록 1MB) 은 맵 3 개다.
  **실제**: 압축 뒤 1.3MB 라 블록 2 개 → 맵 2 개. split 은 압축된 바이트 기준이다 (`test_gzip_is_not_splittable_but_bzip2_is`).
- **오해**: `CombineTextInputFormat` 의 맵 입력은 TextInputFormat 처럼 값(줄) 만 온다.
  **실제**: `0\t<줄>` 처럼 오프셋 키가 붙는다 (`test_many_small_files_mean_many_maps_unless_combined`).
- **오해**: `-partitioner` 뒤에 `-D` 를 더 줘도 된다.
  **실제**: 파싱 실패. generic option 은 전부 앞에 (`test_key_field_based_partitioner_and_comparator`).

## 대응 테스트
- [tests/test_11_input_formats_partition_compress.py](../tests/test_11_input_formats_partition_compress.py) (약 3 분 10 초)

## 참고
- Hadoop Streaming (KeyFieldBasedPartitioner/Comparator, `-inputformat`): https://hadoop.apache.org/docs/r3.5.0/hadoop-streaming/HadoopStreaming.html
- FileInputFormat split 계산: https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapreduce/lib/input/FileInputFormat.html
- CombineTextInputFormat: https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapred/lib/CombineTextInputFormat.html
- 압축 코덱(`SplittableCompressionCodec`, BZip2Codec): https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/io/compress/SplittableCompressionCodec.html
- mapred-default.xml (`split.minsize/maxsize`, `output.fileoutputformat.compress*`): https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/mapred-default.xml
