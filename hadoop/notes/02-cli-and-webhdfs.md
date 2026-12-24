# 02. HDFS CLI 와 WebHDFS 로 파일 다루기

**한 줄 요약**: `hdfs dfs` 명령과 WebHDFS op 는 같은 NameNode RPC(`FileSystem` API) 를 다른 껍데기로 부른 것이다. 디렉터리/파일 **이름을 바꾸는 일은 메타데이터만** 바꾸므로 데이터가 움직이지 않고(블록 ID 그대로), **복사는 새 블록**을 쓴다.

## 핵심 개념

- 일상 명령: `-mkdir -p`, `-put [-f] [-p]`, `-get`, `-moveFromLocal`, `-cat`/`-tail`/`-head`, `-ls [-R]`, `-mv`, `-cp [-p]`, `-rm [-r] [-skipTrash]`, `-du [-s]`, `-count`, `-stat <포맷>`, `-test -e/-d/-f/-z/-s`, `-touchz`, `-appendToFile`, `-chmod`, `-checksum`. `-put -` 은 stdin 을 쓴다. 와일드카드(`dir/*.txt`) 는 클라이언트가 LISTSTATUS 로 푼다.
- `-ls` 한 줄: `권한 복제수 소유자 그룹 크기 날짜 시간 경로`. 디렉터리는 복제 수 자리가 `-`, 크기 0. `-du` 는 `크기 복제포함사용량 경로`, `-count` 는 `디렉터리수 파일수 바이트`.
- **`-mv` = rename**: 파일 20 개 + 3MB 를 가진 디렉터리를 옮겨도 `fsck` 의 블록 ID 가 그대로다. NN 의 트리에서 노드를 떼어 붙이는 한 번의 edits 기록이고 원자적이다 (03장 "임시 경로에 쓰고 rename" 패턴의 근거). 반면 `-cp` 는 클라이언트가 읽어서 다시 쓰므로 새 블록 ID 가 생기고, **복사하는 클라이언트의 설정**(블록 크기 128MB, 복제 2) 으로 쓰인다.
- **WebHDFS op ↔ FileSystem 호출**: `MKDIRS`→mkdirs, `LISTSTATUS`→listStatus, `GETFILESTATUS`→getFileStatus, `RENAME(destination=)`→rename, `DELETE(recursive=)`→delete, `GETCONTENTSUMMARY`→getContentSummary(= `du -s`+`count`), `CREATE`/`APPEND`/`OPEN`/`GETFILECHECKSUM` 은 데이터노드로 307 리다이렉트. `OPEN` 은 `offset`/`length` 로 일부만 읽는다. 오류는 HTTP 코드 + `{"RemoteException":{"exception":"…","message":"…"}}` 로 온다 (404 `FileNotFoundException`, 403 `PathIsNotEmptyDirectoryException`/`AccessControlException`/`FileAlreadyExistsException`).
- `overwrite=false` 로 이미 있는 파일에 CREATE 하면 NN 은 그래도 307 을 주고, **데이터노드 단계에서 403 FileAlreadyExistsException** 이 난다. NN 의 1 단계는 데이터노드를 고르는 일만 하고 실제 create 는 데이터노드가 NN 에 RPC 로 한다.
- **`user.name` 을 안 주면 `dr.who`** (`hadoop.http.staticuser.user` 기본값). 755 디렉터리를 읽을 수는 있지만 쓰면 403 `AccessControlException: Permission denied: user=dr.who`. `user.name=alice` 를 주면 **그 이름을 그대로 믿고** 쓸 수 있는 곳(777 디렉터리) 에 alice 소유로 만든다. 이것이 simple 인증의 전부다 (05장).
- fsspec 의 `webhdfs` 구현(`fsspec.filesystem("webhdfs", host, port, user)`) 이 pandas/pyarrow 가 `webhdfs://` 경로에 쓰는 것이다. `open/cat_file(start,end)/info/ls/glob/mv/du` 가 위 op 로 번역된다. `fs.du` 는 복제를 세지 않는다 (`length` 기준).
- **체크섬은 블록 경계에 의존한다.** 기본 `-checksum` 알고리즘 `MD5-of-0MD5-of-512CRC32C` 는 512 바이트 CRC → 블록별 MD5 → 전체 MD5 라서, 같은 2MB 바이트를 128MB 블록과 1MB 블록으로 쓰면 값이 다르다. `-D dfs.checksum.combine.mode=COMPOSITE_CRC` 로 바꾸면 블록 크기와 무관하게 같다 (distcp 가 다른 블록 크기의 클러스터끼리 검증할 때 쓰는 모드).

## 헷갈렸던 점 / 함정

- `-ls dir` 의 `Found N items` 는 바로 아래 항목만 센다. `-ls -R` 은 `Found` 줄 없이 모든 항목을 한 줄씩 낸다.
- `/tmp` 는 첫 MapReduce 잡이 `drwxrwx--- hadoop supergroup` 으로 만들었으므로 다른 유저는 못 쓴다. 다른 유저 실험은 테스트 디렉터리 아래에 777 로 따로 만든다.
- WebHDFS `GETFILECHECKSUM` 의 `bytes` 는 `length`(28 바이트 = 56 hex) 뒤에 0 이 4 바이트 더 붙은 64 hex 다. 앞 56 hex 만 CLI `-checksum` 값과 같다.
- `-put` 은 기존 파일이 있으면 `File exists` 로 거부하고 `-f` 를 줘야 덮어쓴다. `-moveFromLocal` 은 성공하면 로컬 원본을 지운다.

## 오해 → 실제
- **오해**: `hdfs dfs -cp -p` 는 블록 크기까지 보존한다.
  **실제**: `-p` 는 시간/소유자/권한(`-p[topax]`) 만 보존하고, 복사본은 클라이언트 기본 블록 크기(128MB) 로 쓰인다 (`test_mv_is_metadata_only_but_cp_writes_new_blocks` 의 `%o == 134217728`). 블록 크기 보존은 `distcp -pb` 의 몫이다.
- **오해**: WebHDFS `GETFILECHECKSUM` 의 `bytes` 는 CLI `-checksum` 값과 글자까지 같다.
  **실제**: 뒤에 `00000000` 이 더 붙는다 (`length` 가 28 인데 32 바이트가 직렬화된다). 앞 56 hex 만 비교해야 한다 (`test_checksum_depends_on_block_size_unless_composite_crc`).

## 대응 테스트
- [tests/test_02_cli_and_webhdfs.py](../tests/test_02_cli_and_webhdfs.py)

## 참고
- FileSystem shell: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html
- WebHDFS REST API: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/WebHDFS.html
- fsspec WebHDFS: https://filesystem-spec.readthedocs.io/en/latest/api.html#fsspec.implementations.webhdfs.WebHDFS
- 체크섬 결합 모드(`dfs.checksum.combine.mode`): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml
