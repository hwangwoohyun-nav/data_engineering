# 12. Parquet 과 다른 엔진: pyarrow, Spark 가 HDFS 를 읽는 법

**한 줄 요약**: HDFS 입장에서 Parquet 은 그냥 바이트 파일이고, "열만 골라 읽기" 는 Parquet 푸터의 **열 청크 오프셋** 덕분에 클라이언트가 블록의 일부만 요청해서 생긴다. pyarrow 는 WebHDFS(fsspec) 로, pyspark 는 내장 hadoop-client 로 NameNode RPC·DataNode 에 **직접** 붙으며 Hadoop 설치 없이 읽고 쓴다. 복제 수·유저 이름 같은 건 **클라이언트가 정한다**.

## 핵심 개념

- **pyarrow + WebHDFS**: `pafs.PyFileSystem(pafs.FSSpecHandler(fsspec.filesystem("webhdfs", …)))` 로 `pq.write_table(..., row_group_size=50_000)` → 20 만 행이 row group 4 개. 푸터 메타데이터에 row group 마다 열 청크의 `dictionary_page_offset`/`data_page_offset`/압축 크기가 있어 `columns=["category"]` 로 한 열만 읽는다. 기본 인코딩은 사전(`RLE_DICTIONARY`) + snappy. 파일 머리와 꼬리가 `PAR1`.
- **HDFS 메타**: WebHDFS 로 쓴 파일은 블록 128MB, 복제 2 (서버 기본값). Spark 로 쓴 파일은 `spark.hadoop.dfs.replication=1` 이 이겨 복제 1 — `spark.hadoop.*` 가 Hadoop `Configuration` 으로 넘어가고 복제 수는 클라이언트 설정이다.
- **CSV 대비 크기** (20 만 행: id, category 5 종, value 난수 double, note 고정 문자열): CSV 11.1MB vs Parquet 3.26MB (3.4 배). 열별로 보면 `note` 279B(사전 1 개 + RLE), `category` 19KB(행당 3 비트쯤), `id` 298KB, `value` 498KB. 압축률은 "열의 성질" 이 정한다.
- **pyspark 가 HDFS 를 읽는 법**: `pyspark` 패키지에 hadoop-client 3.5.0 jar 가 들어 있어(`VersionInfo.getVersion()`) `hdfs://127.0.0.1:18020/...` 경로만 주면 NameNode RPC 로 블록 위치를 받고 DataNode(10.77.0.x:9866) 에 직접 붙는다. Hadoop 설정 파일이 없으니 `fs.defaultFS` 는 `file:///`. pyarrow 가 쓴 파일을 Spark 가, Spark 가 쓴 디렉터리(`_SUCCESS` + `part-*.snappy.parquet`) 를 pyarrow 가 (`ignore_prefixes=["_", "."]`) 서로 읽는다.
- **유저 이름**: simple 인증은 OS 유저를 그대로 보낸다. `HADOOP_USER_NAME` 없이 Spark 를 돌리면 `Permission denied: user=cauly, access=WRITE`. JVM 시작 전에 환경 변수로 준다.
- **열 프루닝의 증거**: 21 열 Parquet 에서 `sum(c0)` 와 21 열 합을 각각 읽고 DataNode JMX `DataNodeActivity.BytesRead` 의 증가량을 비교하면 한 열이 전체의 1/5 미만이다. 실행 계획엔 `ReadSchema: struct<c0:bigint>` 로 보인다. 즉 프루닝은 Parquet 푸터 + HDFS 의 범위 읽기(positioned read) 조합이다.

## 헷갈렸던 점 / 함정

- DataNode JMX 는 metrics 시스템 캐시(`*.period` 10 초) 를 거치므로 읽기 직후엔 안 늘어난다. 11 초 뒤에 읽어야 한다.
- 호스트의 Spark 가 DataNode 에 붙으려면 NameNode 가 알려 주는 주소가 호스트에서 닿아야 한다. 이 클러스터는 `dfs.datanode.hostname=<고정 IP>` 라 리눅스 호스트에서 바로 닿는다 (00장).
- pyarrow 27 의 `ColumnChunkMetaData.file_offset` 은 0 이다 (deprecated). 오프셋은 `dictionary_page_offset`/`data_page_offset` 으로 본다.
- Spark 는 `hadoop/.spark/`(gitignore) 를 local dir 로 쓴다. 테스트는 `uv sync --group spark` 와 Java 17 이 없으면 skip.

## 오해 → 실제
- **오해**: 반복 많은 열이 있으니 Parquet 이 CSV 보다 10 배 작다.
  **실제**: 3.4 배. 난수 double 열은 압축이 안 돼 전체 크기를 지배한다 (`test_parquet_is_much_smaller_than_csv_for_repetitive_columns`).
- **오해**: 난수 double 열은 8B × 행수 그대로다.
  **실제**: 25% 더 크다. 사전 인코딩을 먼저 시도해 사전 페이지를 쓰다가 한도를 넘어 PLAIN 으로 떨어지므로 (`encodings` 에 RLE_DICTIONARY 와 PLAIN 이 둘 다 있다).
- **오해**: `file_offset` 으로 열 청크 위치를 본다.
  **실제**: 0 이 나온다. `data_page_offset` 을 써야 한다 (`test_pyarrow_writes_parquet_over_webhdfs_with_row_groups`).
- **오해**: DataNode `BytesRead` 는 읽자마자 는다.
  **실제**: JMX 캐시 10 초 (`test_column_pruning_reads_fewer_bytes_from_datanodes`).

## 대응 테스트
- [tests/test_12_parquet_and_engines.py](../tests/test_12_parquet_and_engines.py) (약 1 분, `uv sync --group spark`)

## 참고
- WebHDFS REST: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/WebHDFS.html
- pyarrow Parquet (row group, 메타데이터, fsspec 연동): https://arrow.apache.org/docs/python/parquet.html
- Parquet 포맷(열 청크/페이지/사전 인코딩): https://parquet.apache.org/docs/file-format/
- Spark `spark.hadoop.*` 설정: https://spark.apache.org/docs/latest/configuration.html#custom-hadoophive-configuration
- Hadoop simple 인증과 `HADOOP_USER_NAME`: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/SecureMode.html
- Hadoop metrics2 (`*.period`): https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/metrics2/package-summary.html
