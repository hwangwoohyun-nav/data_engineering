# 05. 권한, ACL, 쿼터, 스냅샷

**한 줄 요약**: HDFS 권한은 POSIX 그대로(소유자/그룹/기타 + umask) 이고 **데몬을 돌리는 유저가 superuser** 다. Kerberos 없는 simple 인증은 "내가 누구라고 말하면 그대로 믿는" 식별일 뿐이다. 공간 쿼터는 **복제 포함** 이고 쓰는 순간엔 **블록 전체를 예약** 해 센다. 스냅샷은 블록을 복사하지 않지만, 스냅샷이 잡고 있는 동안은 지워도 공간이 안 돌아온다.

## 핵심 개념

- **권한**: 새 파일 644, 디렉터리 755 (`fs.permissions.umask-mode=022`, 클라이언트 설정이라 `-D` 로 바꾸면 그 클라이언트만 달라진다). 검사 실패는 `AccessControlException: Permission denied: user=alice, access=WRITE, inode=…`. `-chown` 은 superuser 만, `-chmod` 는 소유자도 된다.
- **superuser** = NameNode 프로세스의 유저(`hadoop`) + `dfs.permissions.superusergroup`(`supergroup`) 멤버. 권한 검사를 아예 건너뛴다 (000 파일도 읽는다). `HADOOP_USER_NAME=hadoop` 이라고 환경변수만 주면 누구나 superuser 가 되는 것이 simple 인증이다. 그룹은 NN 이 **자기 OS** 에서 찾는다 (`hdfs groups alice` → 없음). 그래서 운영에선 Kerberos + LDAP 그룹 매핑을 쓴다.
- **ACL** (`dfs.namenode.acls.enabled=true`): `-setfacl -m user:alice:rwx dir` 로 소유자/그룹/기타 밖의 주체에 권한을 준다. `ls` 의 권한 문자열 끝에 `+` 가 붙고, **그룹 자리는 mask** 를 보여준다. `chmod 750` 처럼 그룹 비트를 바꾸면 mask 가 바뀌어 이름 있는 항목의 effective 권한이 줄어든다 (`user:alice:rwx #effective:r-x`). `default:` 항목은 그 아래 **새로** 만드는 항목에 복사된다 (기존 항목엔 소급 없음). `-setfacl -b` 로 전부 제거.
- **네임스페이스 쿼터** `hdfs dfsadmin -setQuota N dir`: 디렉터리 **자신을 포함한** 항목 수 (3 이면 파일 2 개). 초과하면 `The NameSpace quota (directories and files) of directory … is exceeded: quota=3 file count=4` (NSQuotaExceededException). `-count -q` 로 본다.
- **공간 쿼터** `-setSpaceQuota 3m dir`: 복제 포함 바이트. 쓰기 시작 시점에 **블록 크기 × 복제 수** 를 예약으로 세므로 기본 블록(128MB×2 = 256MB) 으론 1 바이트 파일도 `The DiskSpace quota of … is exceeded: quota = 3 MB but diskspace consumed = 256.00 MB` 로 실패한다. `-D dfs.blocksize=1m` 으로 쓰면 2MB 예약 → 성공, **닫히면 실제 바이트 × 복제로 줄어든다** (예약은 쓰는 동안만). 그래서 두 번째 1MB 블록 쓰기도 들어간다. 작은 쿼터 디렉터리엔 작은 블록으로 써야 한다.
- **스냅샷**: `hdfs dfsadmin -allowSnapshot dir` 뒤 `hdfs dfs -createSnapshot dir s1`. `dir/.snapshot/s1/…` 로 읽고(`ls` 에는 `.snapshot` 이 안 보인다), `hdfs snapshotDiff dir s1 .` 로 차이를 본다 (`+` 생성, `-` 삭제, `M` 수정, `R` 이름 변경). 블록 복사가 없어 즉시 만들어지고, 스냅샷에 잡힌 파일을 지워도 블록은 남는다. 스냅샷이 있는 디렉터리는 `-rm -r` 도 `-disallowSnapshot` 도 안 된다. `-deleteSnapshot` 하면 공간이 돌아온다.

## 헷갈렸던 점 / 함정

- CLI 오류 메시지에는 예외 클래스 이름이 없다. `NSQuotaExceededException`/`DSQuotaExceededException` 은 메시지 본문(`The NameSpace quota …`/`The DiskSpace quota …`) 으로 알아본다.
- `chown` 거부 메시지는 `User alice is not a super user (non-super user cannot change owner)` 다.
- 스냅샷이 있는 디렉터리의 `GETCONTENTSUMMARY`/`du` 는 `length` 도 스냅샷이 잡고 있는(현재 뷰엔 없는) 파일까지 센다. "지금 보이는 것" 은 `ls` 로 본다.

## 오해 → 실제
- **오해**: default ACL `default:user:bob:r-x` 는 파일에 복사될 때 실행 비트가 빠진 `user:bob:r--` 가 된다.
  **실제**: 항목은 `r-x` 그대로 복사되고, 파일 생성 모드(644) 의 그룹 비트가 mask(`r--`) 가 되어 `#effective:r--` 로만 줄어든다 (`test_acl_grants_beyond_owner_group_other_and_chmod_moves_the_mask`).
- **오해**: `hdfs dfs -put -f` 로 덮어쓴 파일은 `snapshotDiff` 에 `M` 으로 나온다.
  **실제**: overwrite 는 inode 를 새로 만들므로 `-` 와 `+` 두 줄이다. 같은 inode 에 append 한 파일만 `M` 이다 (`test_snapshot_keeps_deleted_data_and_its_space_until_snapshot_is_deleted`).
- **오해**: ContentSummary 의 `length` 는 현재 뷰이고 `spaceConsumed` 만 스냅샷을 포함한다.
  **실제**: 둘 다 스냅샷에 잡힌 파일을 센다 (삭제 뒤에도 `length ≥ 1MB`).

## 대응 테스트
- [tests/test_05_permissions_quota_snapshot.py](../tests/test_05_permissions_quota_snapshot.py)

## 참고
- 권한 가이드: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsPermissionsGuide.html
- 쿼터 가이드: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsQuotaAdminGuide.html
- 스냅샷: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsSnapshots.html
- simple 인증과 `HADOOP_USER_NAME`: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/SecureMode.html
