# Apache Hadoop

한 줄 요약: **HDFS(분산 파일시스템) + YARN(자원 관리/스케줄링) + MapReduce(분산 배치 실행 모델)** 로 이루어진 빅데이터 플랫폼의 바닥. Spark/Flink/Hive/Trino 가 모두 HDFS 의 블록·복제·네임스페이스 모델과 YARN 의 컨테이너 모델 위에서 돌거나 그 설계를 빌려 왔으므로, "왜 그렇게 생겼는지" 를 여기서 배운다.

- 버전: 서버 `apache/hadoop:3.5.0` (Java 17, Ubuntu 24.04, python3 포함; `docker-compose.yml` 로 고정), 호스트 클라이언트는 `requests`/`fsspec`(webhdfs)/`pyarrow` (`pyproject.toml`, uv.lock 으로 고정), Python 3.12
- 구성: NameNode 1 + DataNode 3 + ResourceManager 1 + NodeManager 2 + JobHistoryServer 1 (의사분산, 각 데몬이 컨테이너 하나). 복제 수 2, 노드매니저당 4096MB/16 vcores, 큐 default/batch/adhoc. 14장용 RustFS(S3 호환, `127.0.0.1:19004`) 도 같은 compose 에 있다.
- S3A(14장): `scripts/fetch-aws-bundle.sh` 로 AWS SDK v2 번들(약 650MB) 을 `jars/`(gitignore) 에 받는다. RustFS 자격 증명은 `.env`(`.env.example` 참고) 가 없으면 compose/테스트 기본값. 둘 중 하나라도 없으면 S3 테스트만 skip.
- 띄우기: `scripts/up.sh` (바인드 마운트 디렉터리 `.hadoop/<서비스>/` 를 만들고 `docker compose up -d --wait`). 내리기: `docker compose down -v` (데이터는 `.hadoop/` 에 남는다. 완전히 지우려면 `docker run --rm --user root -v $PWD/.hadoop:/x apache/hadoop:3.5.0 rm -rf /x` — uid 1001 소유라 호스트에서 못 지운다).
- 접속: NameNode UI http://127.0.0.1:19870 , ResourceManager UI http://127.0.0.1:18088 , JobHistory http://127.0.0.1:19888 . 데이터노드/노드매니저는 고정 IP 10.77.0.11~13 / 21~22 로 직접 접근한다 (리눅스 호스트만. WebHDFS 가 데이터노드로 리다이렉트하기 때문).
- CLI: `docker exec learn-hadoop-namenode hdfs dfs -ls /` 처럼 namenode 컨테이너에서 돌린다 (테스트의 `conftest.hadoop()`).
- 테스트: `uv sync && uv run pytest` (클러스터가 없으면 skip). 12장(pyspark) 은 `uv sync --group spark` + Java 17 이 필요하고 없으면 skip. 테스트는 HDFS `/learn/<모듈>-<uuid>` 아래에서만 작업하고 끝나면 지운다.
- 공식 문서: https://hadoop.apache.org/docs/r3.5.0/

## 목차

네 묶음으로 간다. **HDFS** (00~05: 환경·블록/복제·WebHDFS/CLI·쓰기 의미론·장애·권한/쿼터/스냅샷) → **YARN** (06~08: 구조·스케줄러/큐·자원 요청) → **MapReduce** (09~11: 실행 모델·Streaming(Python)·입력 포맷/파티셔너/압축) → **바깥과 연결/운영** (12~14: Parquet+Spark·NN 메타데이터/안전모드/밸런서·DistCp/S3A).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: 의사분산 클러스터](notes/00-setup.md) | 데몬 5 종의 역할, 환경변수→XML 설정, WebHDFS 2 단계(NN→DN 리다이렉트), CLI/REST/fsspec 이 같은 네임스페이스, 첫 MapReduce 잡과 JobHistory | 잡은 어느 노드가 실행하나? | ✅ |
| 01 | [블록과 복제: 파일은 어떻게 저장되나](notes/01-blocks-and-replication.md) | 블록 크기(`dfs.blocksize`, 클라이언트 설정), 한 파일이 여러 블록으로, 마지막 블록은 짧게, `hdfs fsck -files -blocks -locations`, 블록 ID 와 데이터노드 디스크의 `blk_*`/`.meta`, 작은 파일 1 개 = 블록 1 개(= NN 메모리 항목), `setrep` | 300MB 파일은 디스크에 몇 조각으로 남나? | ✅ |
| 02 | [HDFS CLI 와 WebHDFS 로 파일 다루기](notes/02-cli-and-webhdfs.md) | `hdfs dfs` put/get/ls/mkdir/mv/cp/rm/cat/du/stat/chmod, 와일드카드, WebHDFS op 매핑(LISTSTATUS/GETFILESTATUS/RENAME/DELETE/GETCONTENTSUMMARY/APPEND), `user.name` 과 `dr.who`, fsspec/pyarrow 로 읽고 쓰기 | 디렉터리 하나 옮기는 데 데이터가 움직이나? | ✅ |
| 03 | [쓰기 의미론: append-only, lease, rename 원자성, 휴지통](notes/03-write-semantics.md) | 랜덤 쓰기 없음(`APPEND` 만), 쓰는 중인 파일을 다른 리더가 보는 범위(hflush), 한 파일에 두 writer → `AlreadyBeingCreatedException`(lease), `overwrite=false` 면 `FileAlreadyExistsException`, rename 은 원자적이라 "임시 경로에 쓰고 rename" 패턴, `-rm` 은 `.Trash` 로(`fs.trash.interval`), `-skipTrash` | 두 클라이언트가 같은 파일을 동시에 쓰면? | ✅ |
| 04 | [복제와 장애: 데이터노드가 죽으면](notes/04-replication-and-failure.md) | heartbeat/dead 판정(20 초), `docker kill` 로 DN 하나 죽여도 읽기 성공(복제 2), under-replicated 블록이 다른 DN 으로 재복제, DN 복귀 후 over-replicated 정리, 2 대 죽이면 missing blocks 와 읽기 실패, `fsck` 의 상태, `dfs.replication.min` | DN 하나가 죽으면 파일은 읽을 수 있나? 언제부터 재복제하나? | ✅ |
| 05 | [권한, ACL, 쿼터, 스냅샷](notes/05-permissions-quota-snapshot.md) | POSIX 권한과 umask, superuser = 데몬 유저, `HADOOP_USER_NAME` 을 그대로 믿는 simple 인증, 다른 유저로 쓰기 → `AccessControlException`, ACL(`setfacl`), 네임스페이스 쿼터(파일 수)/공간 쿼터(복제 포함 바이트) 와 `QuotaExceededException`, 스냅샷(`.snapshot/`)과 삭제해도 안 돌아오는 공간 | 공간 쿼터는 파일 크기 기준인가 복제 포함인가? | ✅ |
| 06 | [YARN 구조: RM, NM, AM, 컨테이너](notes/06-yarn-architecture.md) | 앱 상태 전이(NEW→SUBMITTED→ACCEPTED→RUNNING→FINISHED), 분산 셸(`distributedshell`) 로 컨테이너에서 명령 실행, AM 컨테이너 + 작업 컨테이너 수, `yarn application -list/-status/-kill`, 로그 집계(`yarn logs`, HDFS `/tmp/yarn-logs`), NM REST 의 컨테이너 목록 | 셸 명령 하나 돌리면 컨테이너가 몇 개 뜨나? | ✅ |
| 07 | [Capacity Scheduler: 큐와 용량](notes/07-capacity-scheduler.md) | 큐 계층과 capacity/maximum-capacity(default 60/batch 30/adhoc 10, adhoc 은 탄력 없음), 큐 지정 제출, 없는 큐 → 제출 실패, 작은 큐에 큰 요청 → ACCEPTED 로 대기, `yarn rmadmin -refreshQueues` 로 재시작 없이 변경, 스케줄러 REST(`/scheduler`) 의 used/absoluteCapacity | 클러스터가 비어 있어도 adhoc 큐 앱은 10% 만 쓰나? | ✅ |
| 08 | [자원 요청과 컨테이너 크기](notes/08-resource-requests.md) | 노드당 자원(`yarn.nodemanager.resource.*`), 최소 할당 단위로 올림(1000MB 요청 → 1024MB), 최대 할당 초과 → `InvalidResourceRequestException`, DominantResourceCalculator 에서 vcore 도 자원, 물리 메모리 초과 컨테이너 kill(`pmem-check`), MapReduce 의 `mapreduce.map.memory.mb` 와 컨테이너 수 | 1000MB 요청하면 몇 MB 를 받나? | ✅ |
| 09 | [MapReduce 실행 모델](notes/09-mapreduce-model.md) | wordcount 예제, 입력 split 수 = 맵 태스크 수(파일 수·블록 크기), `mapreduce.job.reduces` 로 리듀서 수 = `part-r-NNNNN` 파일 수, `_SUCCESS`, 셔플(같은 키는 같은 리듀서), 카운터(MAP_INPUT_RECORDS 등), JobHistory REST 로 태스크 시도 보기, speculative/retry | 맵 태스크 수는 누가 정하나? | ✅ |
| 10 | [Hadoop Streaming: Python 으로 맵/리듀스](notes/10-streaming.md) | `hadoop-streaming.jar -mapper/-reducer` 로 stdin/stdout 프로토콜(탭 구분 key\tvalue), 리듀서는 정렬된 키를 연속으로 받는다(경계 처리), `-files` 로 스크립트 배포, combiner, `-numReduceTasks 0`(map-only), 비정상 종료 태스크 → 재시도 뒤 잡 실패, `-D stream.*` | 리듀서는 같은 키를 한 번에 받나? | ✅ |
| 11 | [입력 포맷, 파티셔너, 정렬, 압축](notes/11-input-formats-partition-compress.md) | gzip 은 splittable 이 아니라 맵 1 개, `mapreduce.input.fileinputformat.split.maxsize` 로 split 쪼개기, 작은 파일 N 개 = 맵 N 개(CombineTextInputFormat), `KeyFieldBasedPartitioner` 로 복합 키 파티셔닝, 출력 압축(`mapreduce.output.fileoutputformat.compress`), 정렬 보장은 리듀서 안에서만 | gzip 1 개짜리 입력은 왜 맵이 하나인가? | ✅ |
| 12 | [Parquet 과 다른 엔진: pyarrow, Spark 가 HDFS 를 읽는 법](notes/12-parquet-and-engines.md) | pyarrow 로 WebHDFS(fsspec) 에 Parquet 쓰기/읽기, 블록 크기와 row group, CSV 대비 크기, pyspark(hadoop-client 내장) 가 `hdfs://127.0.0.1:18020/` 를 RPC 로 읽기(데이터노드 IP 직접 접근), `spark.hadoop.*` 설정, 열 프루닝으로 읽는 바이트 차이 | Spark 는 Hadoop 설치 없이 HDFS 를 읽을 수 있나? | ✅ |
| 13 | [NameNode 운영: fsimage/edits, 안전모드, 밸런서, decommission](notes/13-namenode-operations.md) | edits 가 쌓이고 체크포인트로 fsimage 가 되는 과정(`-saveNamespace`, `oiv` 로 fsimage 읽기), 안전모드에서 쓰기 → `SafeModeException`, NN 재시작 뒤 edits 재생, `hdfs balancer`, `dfs.hosts.exclude` + `-refreshNodes` 로 decommission(블록이 옮겨진 뒤 DECOMMISSIONED), JMX 메트릭 | NN 을 재시작하면 메타데이터는 어디서 오나? | ✅ |
| 14 | [바깥으로: DistCp 와 S3A](notes/14-distcp-and-s3a.md) | `hadoop distcp` 는 MapReduce 잡(맵 수 = 파일 묶음), `-update/-overwrite/-delete` 의미, 체크섬 비교, S3A 커넥터(`hadoop-aws` + AWS SDK bundle, `jars/` 에 받으면 실행 아니면 skip) 로 RustFS 에 `hdfs dfs -ls s3a://`, HDFS→S3 distcp | distcp 는 왜 MapReduce 인가? | ✅ |

## 노트

| 번호 | 노트 | 테스트 |
|---|---|---|
| 00 | [환경: 의사분산 클러스터](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [블록과 복제](notes/01-blocks-and-replication.md) | [test_01_blocks_and_replication.py](tests/test_01_blocks_and_replication.py) |
| 02 | [HDFS CLI 와 WebHDFS](notes/02-cli-and-webhdfs.md) | [test_02_cli_and_webhdfs.py](tests/test_02_cli_and_webhdfs.py) |
| 03 | [쓰기 의미론](notes/03-write-semantics.md) | [test_03_write_semantics.py](tests/test_03_write_semantics.py) |
| 04 | [복제와 장애](notes/04-replication-and-failure.md) | [test_04_replication_and_failure.py](tests/test_04_replication_and_failure.py) |
| 05 | [권한, ACL, 쿼터, 스냅샷](notes/05-permissions-quota-snapshot.md) | [test_05_permissions_quota_snapshot.py](tests/test_05_permissions_quota_snapshot.py) |
| 06 | [YARN 구조](notes/06-yarn-architecture.md) | [test_06_yarn_architecture.py](tests/test_06_yarn_architecture.py) |
| 07 | [Capacity Scheduler](notes/07-capacity-scheduler.md) | [test_07_capacity_scheduler.py](tests/test_07_capacity_scheduler.py) |
| 08 | [자원 요청과 컨테이너 크기](notes/08-resource-requests.md) | [test_08_resource_requests.py](tests/test_08_resource_requests.py) |
| 09 | [MapReduce 실행 모델](notes/09-mapreduce-model.md) | [test_09_mapreduce_model.py](tests/test_09_mapreduce_model.py) |
| 10 | [Hadoop Streaming](notes/10-streaming.md) | [test_10_streaming.py](tests/test_10_streaming.py) |
| 11 | [입력 포맷, 파티셔너, 정렬, 압축](notes/11-input-formats-partition-compress.md) | [test_11_input_formats_partition_compress.py](tests/test_11_input_formats_partition_compress.py) |
| 12 | [Parquet 과 다른 엔진](notes/12-parquet-and-engines.md) | [test_12_parquet_and_engines.py](tests/test_12_parquet_and_engines.py) (`uv sync --group spark`) |
| 13 | [NameNode 운영](notes/13-namenode-operations.md) | [test_13_namenode_operations.py](tests/test_13_namenode_operations.py) |
| 14 | [DistCp 와 S3A](notes/14-distcp-and-s3a.md) | [test_14_distcp_and_s3a.py](tests/test_14_distcp_and_s3a.py) (RustFS + `scripts/fetch-aws-bundle.sh`) |
