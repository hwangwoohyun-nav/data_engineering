# 04. 복제와 장애: 데이터노드가 죽으면

**한 줄 요약**: 복제 2 인 파일은 데이터노드 하나가 죽어도 바로 읽히고, NameNode 가 약 20 초(설정값) 뒤 dead 로 판정하면 남은 노드로 **자동 재복제**한다. 노드가 돌아오면 초과 복제본을 지운다. 블록의 모든 복제본을 가진 노드가 죽으면 그 블록은 **missing** 이 되어 읽기만 실패하고, 메타데이터(ls) 와 쓰기는 계속된다.

## 핵심 개념

- **dead 판정 시간** = `2 × dfs.namenode.heartbeat.recheck-interval + 10 × dfs.heartbeat.interval`. 기본 2×5분 + 10×3초 = 10.5 분. 여기선 5 초/1 초로 줄여 20 초다. 그 전까지 NN 은 죽은 노드를 Live 로 알고 블록 위치에 계속 포함한다.
- **RPC 클라이언트(`hdfs dfs -cat`, Spark 등) 는 스스로 failover 한다.** 죽은 노드에 `NoRouteToHost` 가 나면 WARN 을 찍고 다음 복제본으로 넘어간다. 복제가 "읽기 가용성" 인 이유.
- **WebHDFS 는 failover 가 없다.** NN 이 고른 데이터노드 하나로 307 리다이렉트할 뿐이라, 죽은 지 20 초 안에 그 노드로 보내지면 연결 오류다. dead 판정 뒤에는 NN 이 그 노드를 고르지 않는다. (WebHDFS 로 읽는 쪽은 재시도를 직접 넣어야 한다)
- **재복제**: dead 판정 → 그 노드의 블록들이 under-replicated 큐에 들어감 → NN 이 남은 노드에 복사 명령 → 모든 블록이 다시 `Live_repl=2` (블록 ID 는 그대로, 위치만 바뀜). 3 MB(블록 3 개) 는 수 초 안에 끝난다.
- **복귀**: 죽었던 노드가 다시 뜨면 블록 리포트로 자기 블록을 알리고, NN 은 복제본 3 개(초과) 중 하나를 지우라고 한다 → 2 로 수렴. 어느 복제본을 지울지는 NN 이 고른다 (디스크 여유 등).
- **2 대가 죽으면 (블록의 두 복제본 모두)**: `-cat` 은 약 30 초 재시도 뒤 `Could not obtain block: … No live nodes contain current block` (BlockMissingException). fsck 는 그 파일을 `MISSING`/`CORRUPT` 로 보고하고 NN JMX `NumberOfMissingBlocks` 가 오른다. 그러나 `ls`/`GETFILESTATUS` 는 정상이다. 메타데이터와 데이터가 분리돼 있어서다. 노드가 돌아오면 블록은 디스크에 그대로 있었으므로 missing 이 0 이 되고 다시 읽힌다.
- **쓰기는 살아 있는 노드가 1 대뿐이어도 된다.** 복제 2 를 요구해도 NN 은 `dfs.namenode.replication.min`(1) 만 만족하면 블록을 할당하고, 목표 복제 수(2) 는 파일에 기록해 두었다가 노드가 돌아오면 채운다 (`Live_repl=1` → 2).

## 헷갈렸던 점 / 함정

- NN JMX 의 `NumberOfMissingBlocks` 는 클러스터 전체 값이다. 같은 테스트 디렉터리의 다른 파일, `/tmp` 의 잡 로그 등 두 복제본이 모두 죽은 노드에 있던 블록이 다 포함된다. 파일 하나만 보려면 `hdfs fsck <path>` 의 `Missing blocks:` 를 읽는다.
- `docker kill` 뒤의 `-cat` 은 성공하지만 `NoRouteToHostException` WARN 스택이 stdout 에 섞여 나온다. 검증은 바이트 수로 한다.
- 모듈이 어떻게 끝나든 데이터노드를 다시 살리는 autouse 픽스처를 둔다 (다음 장이 3 대를 전제한다). 복귀 뒤 missing 0 까지 기다린다.

## 오해 → 실제
- **오해**: 데이터노드가 죽은 직후에도 WebHDFS 읽기는 다른 복제본으로 성공한다 (RPC 클라이언트처럼).
  **실제**: NN 이 아직 모르는 20 초 동안은 죽은 노드로 리다이렉트될 수 있고 그러면 `ConnectionError: No route to host` 다 (`test_one_dead_datanode_file_still_readable_then_rereplicated`). failover 는 DFSClient 의 기능이지 WebHDFS 의 기능이 아니다.
- **오해**: `-cat` 실패 메시지에 `BlockMissingException` 클래스 이름이 나온다.
  **실제**: 메시지 `Could not obtain block: … No live nodes contain current block` 만 나온다 (`test_two_dead_datanodes_make_blocks_missing_and_reads_fail`).

## 대응 테스트
- [tests/test_04_replication_and_failure.py](../tests/test_04_replication_and_failure.py) (약 3 분: dead 판정 대기 + 재복제 + 복귀)

## 참고
- HDFS 설계(복제, 재복제, heartbeat): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html#Data_Replication
- hdfs-default.xml (`dfs.heartbeat.interval`, `dfs.namenode.heartbeat.recheck-interval`, `dfs.namenode.replication.min`): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml
- fsck: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html#fsck
