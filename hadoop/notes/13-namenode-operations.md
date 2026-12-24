# 13. NameNode 운영: fsimage/edits, 안전모드, 밸런서, decommission

**한 줄 요약**: NameNode 의 메타데이터는 **fsimage(스냅샷) + edits(그 뒤의 변경 로그)** 다. 재시작하면 fsimage 를 읽고 edits 를 재생하며, 새 fsimage 는 체크포인트(`-saveNamespace`, 또는 오래됐을 때 시작 시) 때만 쓴다. 안전모드는 쓰기만 막고, decommission 은 노드의 블록을 전부 다른 노드로 복사한 뒤에야 끝난다.

## 핵심 개념

- **`/data/name/current` 구성**: `fsimage_<txid>`(+`.md5`) 최근 2 개(`dfs.namenode.num.checkpoints.retained`), 닫힌 `edits_<start>-<end>` 들, 진행 중 `edits_inprogress_<start>`, `seen_txid`, `VERSION`. 메타데이터 변경마다 트랜잭션 id(JMX `FSNamesystem.LastWrittenTransactionId`) 가 늘고 edits 에 기록된다.
- **체크포인트**: `hdfs dfsadmin -saveNamespace` 는 안전모드에서만 된다 (`Safe mode should be turned ON in order to create namespace image`). 실행하면 `fsimage_<T>` 가 생기고 edits 세그먼트가 `T+1` 부터 새로 열리며 `seen_txid` 가 `T+1` 이 된다. 이 클러스터엔 SecondaryNameNode/Standby 가 없어 자동 체크포인트가 없다 (edits 는 재시작할 때까지 쌓인다).
- **`hdfs oiv -p Delimited`** 로 fsimage 의 경로 목록을, **`hdfs oev -p XML`** 로 edits 의 연산(`OP_MKDIR` + `<PATH>`) 을 본다. 이미지 뒤에 만든 디렉터리는 oiv 엔 없고 oev 엔 있다.
- **안전모드**: `-safemode enter` → 쓰기는 `Name node is in safe mode`(WebHDFS 는 403 `SafeModeException`), 읽기는 된다. JMX `NameNodeInfo.Safemode` 문자열, `-safemode get/leave`.
- **NN 재시작**(`docker restart`): fsimage 로드 → edits 재생(로그 `edits # N loaded`) → 안전모드 → 데이터노드 재등록·블록 리포트 → `Leaving safe mode`. 진행 중이던 세그먼트는 `edits_<start>-<end>` 로 닫히고 새 세그먼트가 열린다. 파일은 그대로다.
- **밸런서**: `hdfs balancer -threshold 5` 는 노드 간 사용률 차이가 5% 안이면 `The cluster is balanced. Exiting...`.
- **decommission**: `dfs.hosts.exclude` 파일(`/data/dfs.exclude`, 호스트의 `.hadoop/namenode/dfs.exclude`) 에 노드 이름(이 클러스터는 IP) 을 적고 `hdfs dfsadmin -refreshNodes` → `Decommission in progress` → 그 노드의 **모든 블록**이 다른 노드로 복사된 뒤 `Decommissioned`. 노드는 살아 있고(`NumLiveDataNodes` 3, `NumInServiceLiveDataNodes` 2, `NumDecomLiveDataNodes` 1) fsck 는 복제본 3 개 중 `Live_repl=2`, `DecommissionedReplicas: 1` 로 보인다. 그동안 새 파일은 그 노드에 안 간다. 목록을 비우고 다시 refresh 하면 `Normal` 로 돌아오고 초과 복제본이 지워진다.

## 헷갈렸던 점 / 함정

- **`seen_txid` 는 트랜잭션마다 갱신되지 않는다.** 세그먼트가 시작될 때 그 txid 를 적는 파일이다. 현재 txid 는 JMX 로 본다 (JMX 도 metrics 캐시 10 초).
- 복제·decommission 속도는 기본값이 느리다 (`dfs.namenode.replication.work.multiplier.per.iteration=2` → 3 노드에서 초당 2 블록쯤, 판정 주기 30 초). 197 블록에 2 분 반 걸려 `hadoop.env` 에서 multiplier 10, `decommission.interval=5s` 로 올렸다.
- `dfs.hosts.exclude` 경로는 NN 시작 때 정해지고 파일이 있어야 한다 (`scripts/up.sh` 가 `touch`). 내용만 `-refreshNodes` 로 다시 읽는다.
- 체크포인트 보존 2 개: 새 이미지를 쓰면 **직전 것은 남고 그 앞 것이 지워진다**.
- CLI 오류 문구엔 예외 클래스 이름이 없다 (`SafeModeException` 은 WebHDFS JSON 에서만).

## 오해 → 실제
- **오해**: 디렉터리를 만들면 `seen_txid` 가 바로 는다.
  **실제**: 그대로다. 세그먼트 시작 txid 를 적는 파일이다 (`test_edits_accumulate_and_save_namespace_writes_a_new_fsimage`).
- **오해**: NN 을 재시작하면 edits 를 재생하고 항상 새 fsimage 를 저장한다.
  **실제**: 마지막 체크포인트가 `checkpoint.period`(1h) 보다 오래됐거나 `checkpoint.txns`(100 만) 를 넘었을 때만 다시 저장한다. 방금 saveNamespace 한 뒤 재시작하면 이미지는 그대로고 edits 만 재생한다. (이전에 클러스터를 다시 띄웠을 땐 1 시간 넘은 이미지라 새 이미지가 생겼다) (`test_namenode_restart_replays_edits_and_saves_a_fresh_fsimage`).
- **오해**: saveNamespace 하면 직전 fsimage 가 지워진다.
  **실제**: 2 개 보존이라 직전 것은 남고 그 앞 것이 지워진다.
- **오해**: fsck 가 decommissioned 복제본을 `DECOMMISSIONED` 표시로 보여 준다.
  **실제**: 위치 목록은 그대로 3 개고 `Live_repl=2` 와 요약의 `DecommissionedReplicas: 1` 로 구분한다 (`test_decommission_moves_replicas_then_recommission_trims_them`).

## 대응 테스트
- [tests/test_13_namenode_operations.py](../tests/test_13_namenode_operations.py) (약 1 분, NN 을 재시작하고 datanode3 을 decommission 했다가 되돌린다)

## 참고
- HDFS 아키텍처(fsimage/edits, 안전모드): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
- `hdfs dfsadmin`/`balancer`/`oiv`/`oev` 명령: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html
- Offline Image Viewer: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsImageViewer.html
- Offline Edits Viewer: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsEditsViewer.html
- Decommission(`dfs.hosts.exclude`, `-refreshNodes`): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDataNodeAdminGuide.html
- hdfs-default.xml (`checkpoint.period/txns`, `num.checkpoints.retained`, `replication.work.multiplier.per.iteration`, `decommission.interval`): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml
