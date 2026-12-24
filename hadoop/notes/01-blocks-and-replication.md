# 01. 블록과 복제: 파일은 어떻게 저장되나

**한 줄 요약**: HDFS 파일은 고정 크기 블록(기본 128MB) 의 나열이고, 블록마다 복제 수만큼의 데이터노드에 `blk_<id>` 파일로 놓인다. 블록 크기와 복제 수는 **파일마다 다를 수 있는 클라이언트 설정**이고, NameNode 는 파일→블록→데이터노드 매핑만 기억한다.

## 핵심 개념

- **300MB 파일 = 블록 3 개 (128MB, 128MB, 44MB)**. 마지막 블록만 짧고, 디스크를 128MB 단위로 미리 차지하지 않는다 (10 바이트 파일은 10 바이트짜리 블록 1 개). `hdfs dfs -du` 의 두 번째 열은 복제를 포함한 실제 사용량(300MB × 2 = 600MB).
- **`dfs.blocksize` 는 쓰는 쪽(클라이언트) 설정이다.** `hdfs dfs -D dfs.blocksize=1048576 -put` 처럼 파일마다 다르게 줄 수 있고, 파일 메타데이터에 기록된다 (`hdfs dfs -stat %o`). NN 의 `dfs.blocksize` 는 NN 이 직접 쓰는 일이 없으니 의미가 없다. WebHDFS 는 NN 설정이 기본값이 되고 `blocksize=` 파라미터로 바꾼다.
- NN 이 지키는 한계: `dfs.namenode.fs-limits.min-block-size`(1MB) 미만이면 **NN 이** 거부한다. 블록 크기가 `dfs.bytes-per-checksum`(512) 의 배수가 아니면 **클라이언트가** 거부한다 (NN 에 가기도 전에).
- **블록의 실체**: 데이터노드 디스크 `/data/dn/current/BP-<풀>/current/finalized/subdir*/subdir*/` 아래의 `blk_<id>` (바이트 그대로) + `blk_<id>_<gen>.meta` (체크섬: 7 바이트 헤더 + 512 바이트 청크당 CRC32C 4 바이트 → 1MB 블록의 meta 는 8199 바이트). `hdfs fsck <path> -files -blocks -locations` 가 블록 ID·길이·위치를 보여주고, `hdfs fsck -blockId blk_<id>` 로 블록이 어느 파일 것인지 거꾸로도 찾는다.
- **`dfs.replication` 도 클라이언트 설정**이다 (`-D dfs.replication=3 -put`). 나중에 `hdfs dfs -setrep [-w] N` 으로 바꾸면 NN 이 복제본을 늘리거나(다른 DN 에 복사) 줄인다(초과분 삭제). `-w` 는 목표에 도달할 때까지 기다린다.
- 복제 수 > 데이터노드 수여도 `setrep` 은 성공한다. 목표(4) 는 기록되고 실제 복제본은 3 에서 멈추며, fsck 가 under-replicated 로 보고하지만 읽을 수 있으니 상태는 여전히 HEALTHY 다 (CORRUPT 는 missing/corrupt 블록이 있을 때).
- **작은 파일 문제**: 파일 5 개를 더하면 NN 의 "Total blocks" 가 5 늘어난다. NN 은 파일·블록 하나당 메모리 항목(약 150 바이트) 을 들고 있으므로, 같은 100GB 라도 1KB 파일 1 억 개는 NN 메모리를 다 먹는다. 블록 크기를 크게 두는 이유(한 블록이 디스크 순차 읽기 단위, 맵 태스크 단위) 와 같은 맥락이다.

## 헷갈렸던 점 / 함정

- `hdfs fsck` 의 블록 줄은 `0. BP-…:blk_<id>_<gen> len=<바이트> Live_repl=<n> [DatanodeInfoWithStorage[<ip>:9866,DS-…,DISK], …]` 형식이다. `Live_repl` 이 실제 복제본 수고, 목표 복제 수는 `hdfs dfs -stat %r` 로 본다.
- `-setrep -w` 로 복제본 **줄이기**는 즉시 끝나지 않는다. NN 이 초과 복제본 삭제를 DN 에 지시하고 블록 리포트로 확인하기까지 수 초가 걸린다. 테스트는 `wait_for` 로 기다린다.
- `/dev/zero` 로 만든 블록도 압축 없이 그대로 저장된다 (HDFS 는 바이트를 해석하지 않는다).

## 오해 → 실제
- **오해**: 블록 크기 검사(최소 1MB, 512 의 배수) 는 모두 NameNode 가 한다.
  **실제**: 최소 크기는 NN 이 `Specified block size … is less than configured minimum value dfs.namenode.fs-limits.min-block-size` 로 거부하지만, 512 의 배수 검사는 클라이언트의 `DFSOutputStream` 이 `dfs.bytes-per-checksum (=512) must divide block size` 로 먼저 거부한다 (`test_namenode_rejects_blocksize_below_minimum`).

## 대응 테스트
- [tests/test_01_blocks_and_replication.py](../tests/test_01_blocks_and_replication.py)

## 참고
- HDFS 설계(블록, 복제): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
- hdfs-default.xml (`dfs.blocksize`, `dfs.replication`, `dfs.namenode.fs-limits.min-block-size`): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml
- fsck: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html#fsck
- FileSystem shell (`du`, `setrep`, `stat`): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html
