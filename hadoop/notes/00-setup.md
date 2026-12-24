# 00. 환경: 의사분산 클러스터 (NameNode + DataNode×3 + ResourceManager + NodeManager×2 + JobHistoryServer)

**한 줄 요약**: Hadoop 은 "저장(HDFS)" 과 "실행(YARN)" 두 시스템이고, 각각 마스터 하나(NameNode / ResourceManager) + 워커 여럿(DataNode / NodeManager) 구조다. 마스터는 메타데이터와 스케줄만 쥐고, 데이터(블록)와 일(컨테이너)은 모두 워커에 있다.

## 핵심 개념

| 데몬 | 역할 | 여기서 | 포트 (호스트) |
|---|---|---|---|
| NameNode | HDFS 네임스페이스(디렉터리 트리, 파일→블록 목록, 블록→데이터노드 위치)를 **메모리**에 들고, fsimage/edits 로 디스크에 남긴다. 블록 데이터는 갖지 않는다 | `namenode` (10.77.0.10) | Web UI/WebHDFS 19870, RPC 18020 |
| DataNode | 블록(`blk_<id>` + `.meta` 체크섬)을 로컬 디스크에 저장하고, NN 에 heartbeat/블록 리포트를 보낸다 | `datanode1~3` (10.77.0.11~13) | 데이터 전송 9866, HTTP 9864 (호스트에 안 열고 IP 로 접근) |
| ResourceManager | 클러스터 전체 자원(메모리/vcore) 을 큐로 나눠 앱에 컨테이너를 할당한다 | `resourcemanager` (10.77.0.20) | Web UI/REST 18088 |
| NodeManager | 노드 하나의 자원을 RM 에 보고하고, 할당된 컨테이너(프로세스) 를 띄우고 감시한다 | `nodemanager1~2` (10.77.0.21~22), 각 4096MB/16 vcores | HTTP 8042 |
| JobHistoryServer | 끝난 MapReduce 잡의 태스크/카운터 기록을 HDFS 에서 읽어 보여준다 | `historyserver` (10.77.0.23) | 19888 |

- **HDFS 와 YARN 은 독립이다.** 데이터노드 3 대, 노드매니저 2 대처럼 수가 달라도 된다. YARN 의 총 자원은 노드매니저 합(2×4096MB = 8192MB, 32 vcores) 이고 데이터노드 수와 무관하다. 실제 클러스터에선 "데이터 지역성" 때문에 같은 머신에 둘 다 띄운다.
- **설정은 4 개 XML** (`core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, `mapred-site.xml`) + `capacity-scheduler.xml`. `apache/hadoop` 이미지의 `starter.sh` 가 `HDFS-SITE.XML_dfs.replication=2` 같은 환경변수를 그 파일로 바꿔 준다 ([hadoop.env](../hadoop.env)). 설정 안 한 키는 `*-default.xml` 의 기본값이다 (`hdfs getconf -confKey dfs.blocksize` → 134217728).
- **WebHDFS 는 2 단계다.** 메타데이터 op(LISTSTATUS/GETFILESTATUS/MKDIRS/DELETE) 는 NN 이 바로 답하지만, 데이터 op(CREATE/OPEN/APPEND) 는 NN 이 `307 Location: http://<데이터노드>:9864/...` 로 보내고 바이트는 데이터노드와 직접 주고받는다. NN 을 데이터 경로에서 빼는 HDFS 설계가 REST 에도 그대로 드러난다.
- **인증은 simple**: `user.name=hadoop` 쿼리(WebHDFS) 나 `HADOOP_USER_NAME` 환경변수(CLI) 를 그대로 믿는다. 데몬을 돌리는 유저 `hadoop` 이 HDFS superuser 다. (05장)
- **MapReduce 잡은 YARN 앱이다.** `hadoop jar ... pi 2 10` 을 namenode 컨테이너에서 실행해도 거기서 계산하지 않는다. 클라이언트는 RM 에 제출만 하고, ApplicationMaster 와 맵/리듀스 태스크 컨테이너는 노드매니저에서 돈다 (`amHostHttpAddress` 가 nodemanager1/2). 끝난 뒤의 태스크 수(맵 2, 리듀스 1) 는 JobHistoryServer REST 에서 본다.

## 헷갈렸던 점 / 함정

- **바인드 마운트 루트를 데이터 디렉터리로 주면 데이터노드가 안 뜬다.** DataNode 는 `dfs.datanode.data.dir` 을 700 으로 `chmod` 하는데, 호스트 유저(uid 1000) 소유 디렉터리를 컨테이너의 `hadoop`(uid 1001) 이 chmod 하지 못해 `DiskErrorException: Too many failed volumes` 로 죽는다. 마운트는 `/data`, 데이터 디렉터리는 그 아래 `/data/dn` 처럼 **데몬이 직접 만들게** 한다 ([scripts/up.sh](../scripts/up.sh) 가 777 로 만든다).
- **호스트에서 데이터노드에 닿아야 한다.** WebHDFS 가 데이터노드 주소로 리다이렉트하므로 NN 포트만 열어선 쓰기/읽기가 안 된다. 리눅스 호스트는 docker 브리지로 컨테이너 IP 에 직접 닿으므로 고정 IP(10.77.0.x) 를 주고 `dfs.datanode.hostname=<IP>` 로 데이터노드가 그 주소로 자신을 알리게 했다 (`dfs.namenode.datanode.registration.ip-hostname-check=false` 필요). macOS/Windows 의 Docker Desktop 에선 이 방식이 안 된다.
- **RM 웹앱은 `localhost` 가 아니라 `yarn.resourcemanager.hostname` 에 바인드된다.** 컨테이너 안에서 `http://localhost:8088` 은 거부된다 (healthcheck 는 `http://resourcemanager:8088`).
- NN 의 JMX (`/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo`) 에서 `Safemode` 는 꺼져 있으면 **빈 문자열**, `LiveNodes`/`DeadNodes` 는 JSON **문자열**이라 한 번 더 파싱해야 한다. `FSNamesystem` 빈에는 `Safemode` 키가 없다.
- `dfs.heartbeat.interval=1`, `dfs.namenode.heartbeat.recheck-interval=5000` 으로 줄여 데이터노드 사망 판정을 20 초(= 2×recheck + 10×heartbeat) 로 만들었다. 기본값은 10.5 분이다. (04장에서 쓴다)

## 오해 → 실제
- **오해**: RM REST 의 앱 `queue` 는 제출한 큐 이름 `default` 로 나온다.
  **실제**: Capacity Scheduler 는 전체 경로 `root.default` 로 보고한다 (`test_first_mapreduce_job_runs_on_yarn_not_on_namenode` 의 `app["queue"] == "root.default"`). 큐 이름이 겹칠 수 있어 3.x 부터 경로로 식별한다.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 클러스터 구성: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/ClusterSetup.html
- HDFS 아키텍처: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
- YARN 아키텍처: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YARN.html
- WebHDFS REST: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/WebHDFS.html
- RM REST: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html
- docker 이미지: https://hub.docker.com/r/apache/hadoop
