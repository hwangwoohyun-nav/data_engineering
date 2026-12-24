# 03. 쓰기 의미론: append-only, lease, 쓰는 중 가시성, rename, 휴지통

**한 줄 요약**: HDFS 파일은 "한 번 쓰고(끝에 덧붙이기만 가능) 여러 번 읽는" 모델이다. 쓰는 동안은 **lease** 로 writer 가 하나뿐임을 보장하고, 완성된 결과를 원자적으로 내놓는 수단은 **rename** 이다.

## 핵심 개념

- **랜덤 쓰기가 없다.** 파일 중간을 고치는 API 가 없고 `APPEND`(끝에 붙이기) 와 `TRUNCATE`(끝을 잘라내기) 만 있다. 블록 경계가 아닌 길이로 truncate 하면 마지막 블록의 복구가 필요해 `false` 를 돌려주고 잠시 뒤 끝난다. 경계(예: 0) 면 바로 `true`.
- **append 는 마지막 블록을 키운다.** 1MB 블록으로 1.5MB 를 쓴 뒤 0.25MB 를 append 하면 블록 2 개 `[1MB, 0.75MB]` 그대로이고 마지막 블록의 **generation stamp 만 오른다** (`blk_<id>_<gen>`). 마지막 블록이 꽉 차면 그 다음부터 새 블록이다. generation stamp 는 "이 블록의 몇 번째 버전인가" 라서, 복구 뒤 옛 복제본(낮은 gen) 을 가려내는 데 쓰인다.
- **lease = 단일 writer.** 쓰는 중인 파일에 다른 클라이언트가 append 하거나 `overwrite=false` 로 create 하면 `AlreadyBeingCreatedException: … this file lease is currently owned by DFSClient_…` 로 실패한다. 클라이언트가 닫으면(lease 반납) 바로 append 된다. 클라이언트가 죽으면 soft limit(60 초) 뒤 다른 클라이언트가 가져갈 수 있고 hard limit(20 분) 뒤 NN 이 강제로 닫는다.
- **그러나 `overwrite=true` create 는 lease 를 뚫는다.** 쓰는 중인 inode 를 지우고 새 파일을 만들며, 원래 writer 는 다음 쓰기에서 `File does not exist … does not have any open files` 로 죽고 그 데이터는 사라진다. "같은 경로에 두 잡이 쓰면 늦게 연 쪽이 이긴다" 는 뜻이니, 출력 경로는 잡마다 달리 하고 rename 으로 넘긴다.
- **쓰는 중 가시성**: writer 가 100KB 를 보내고 닫지 않은 상태에서 NN 이 아는 길이(`ls`, `GETFILESTATUS`) 는 **0** 이다 (NN 은 블록이 완료되거나 닫힐 때 길이를 안다). 리더(`-cat`) 는 데이터노드에게 "ack 된 길이" 를 물어 **64512 바이트** 를 읽는다: 패킷 하나(64KB) 에 실리는 데이터 = 126 청크 × 512. 나머지 36KB 는 아직 클라이언트 버퍼에 있고 `hflush()` 를 불러야 보낸다. 즉 가시성 단위는 패킷이고, `hflush` 는 "지금까지를 리더가 보게" 하며 `hsync` 는 거기에 디스크 fsync 까지 더한다.
- **rename 은 원자적이고 대상 파일이 있으면 실패한다** (`RENAME` → `false`, `-mv` → `File exists`). 대상이 디렉터리면 그 안으로 들어간다. 그래서 `_tmp/part-0` 에 다 쓴 뒤 `final/part-0` 로 rename 하면 리더는 "없거나 완성된 파일" 만 본다. MapReduce/Spark 의 output committer 가 `_temporary/` 에 쓰고 rename 하는 이유다. `hdfs dfs -put` 도 같은 패턴을 쓴다: `<dst>._COPYING_` 에 쓰고 끝에 rename (`-d` 로 끄면 바로 쓴다).
- **휴지통은 셸(클라이언트) 기능이다.** `fs.trash.interval=60`(분) 이면 `hdfs dfs -rm` 은 `/user/<유저>/.Trash/Current/<원래 경로>` 로 **rename** 한다 (`Moved: …`). 복구는 그냥 `-mv`. `-skipTrash` 는 바로 지운다. WebHDFS `DELETE` 나 FileSystem API 의 `delete()` 는 휴지통을 거치지 않는다. NN 의 Emptier 가 interval 마다 `Current` 를 타임스탬프 체크포인트로 바꾸고 오래된 것을 지운다. `-expunge -immediate` 로 즉시 비운다.

## 헷갈렸던 점 / 함정

- 테스트에서 "쓰는 중인 파일" 을 만들려면 `-put -` 이 아니라 `-appendToFile -` 로 stdin 을 열어 둬야 한다. `-put` 은 `._COPYING_` 에 쓰기 때문에 목적지 경로에 파일이 없다.
- `subprocess.Popen` 의 stdin 을 직접 `close()` 한 뒤 `communicate()` 를 부르면 `ValueError: flush of closed file` 이 난다. `communicate()` 가 stdin 을 닫아 준다.
- CLI 의 오류 메시지엔 예외 클래스 이름이 없다 (`appendToFile: Failed to APPEND_FILE … because this file lease is currently owned by …`). WebHDFS 는 `RemoteException.exception` 에 클래스 이름이 온다.

## 오해 → 실제
- **오해**: `overwrite=true` 로 create 해도 다른 클라이언트가 쓰는 중이면 lease 때문에 `AlreadyBeingCreatedException` 이 난다.
  **실제**: 201 로 성공하고 쓰는 중이던 파일이 통째로 바뀐다. 원래 writer 는 다음 쓰기에서 `does not have any open files` 로 실패한다 (`test_single_writer_lease_blocks_append_but_not_overwrite_create`). lease 는 append 와 non-overwrite create 만 막는다.
- **오해**: 쓰는 중 리더가 보는 길이는 패킷 크기 64KB(65536) 단위다.
  **실제**: 64512 바이트다. 64KB 패킷에 헤더(33 바이트) 와 청크마다 CRC(4 바이트) 가 같이 들어가 데이터는 126 × 512 바이트다 (`test_readers_see_acked_packets_but_namenode_size_lags_until_close`).

## 대응 테스트
- [tests/test_03_write_semantics.py](../tests/test_03_write_semantics.py)

## 참고
- HDFS 설계(단일 writer, append): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
- 휴지통(`fs.trash.interval`): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html#File_Deletes_and_Undeletes , core-default.xml
- WebHDFS APPEND/TRUNCATE/RENAME/DELETE: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/WebHDFS.html
- FileSystem shell `-put -d`, `-rm -skipTrash`, `-expunge -immediate`: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html
