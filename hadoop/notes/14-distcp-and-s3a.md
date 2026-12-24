# 14. 바깥으로: DistCp 와 S3A

**한 줄 요약**: `hadoop distcp` 는 **맵 전용 MapReduce 잡**이다. 복사 목록을 만들어 맵들에 나눠 주고 각 맵이 파일을 복사하므로 클러스터 전체 대역폭으로 복사한다. `-update` 는 길이·블록 크기·체크섬으로 "같은 파일" 을 판단하는데, 블록 크기가 다르면 CRC 체크섬이 달라 실패하고(`-pb`/`COMPOSITE_CRC`/`-skipcrccheck`), 체크섬이 없는 S3 는 길이 + 수정 시각으로 본다. S3A 는 `hadoop-aws` + AWS SDK 번들로 `s3a://` 를 HDFS 처럼 쓰게 해 준다.

## 핵심 개념

- **DistCp = MR 잡**: JobHistory 에 이름 `distcp`, 리듀서 0. 맵 수는 파일 수가 아니라 복사 목록(디렉터리 항목 포함) 을 `-m`(기본 20) 기준으로 바이트 균등 분할한 수 (파일 3 개에 맵 5 개). `-m 1` 이면 맵 하나. 카운터 그룹 `CopyMapper$Counter` 의 `COPY`/`SKIP`/`BYTESCOPIED`/`DIR_COPY` 로 무엇을 했는지 본다.
- **대상 경로 의미**: 대상 디렉터리가 **이미 있으면 그 밑에 소스 이름으로** 복사된다 (`dst/src/...`, `cp -r` 와 같다). `-update`/`-overwrite` 는 소스의 **내용**을 대상에 바로 넣는다.
- **`-update`**: 길이와 (HDFS 끼리는) 체크섬이 같으면 `SKIP`. 같은 길이로 내용만 바꿔도 CRC 가 달라 복사한다. `-delete` 는 `-update`/`-overwrite` 와 함께 써서 소스에 없는 대상 파일을 지운다. `-overwrite` 는 전부 다시 복사.
- **블록 크기와 체크섬**: HDFS 기본 체크섬(MD5-of-MD5-of-CRC) 은 블록 크기에 의존한다. 1MB 블록 파일을 그냥 distcp 하면 대상이 128MB 블록으로 써져 `Checksum mismatch … Source and target differ in block-size` 로 **실패**한다. 해결은 셋: `-pb`(블록 크기 보존, 같은 체크섬), `-Ddfs.checksum.combine.mode=COMPOSITE_CRC`(블록 크기와 무관한 파일 CRC 로 비교; `hdfs dfs -checksum` 도 같은 옵션으로 같은 값), `-skipcrccheck`(길이만).
- **S3A**: 이미지의 `common/lib/hadoop-aws-3.5.0.jar` 와 **AWS SDK v2 번들**(`scripts/fetch-aws-bundle.sh` → `jars/bundle-2.35.4.jar`, 컨테이너 `/opt/hadoop/jars`, `HADOOP_CLASSPATH`/`yarn.application.classpath`) 로 `hadoop fs -ls/-cat/-put s3a://버킷/...` 이 된다. 엔드포인트/path-style/SSL 은 `hadoop.env` 의 `fs.s3a.*`, 자격 증명은 `-D fs.s3a.access.key/secret.key`(없으면 `NoAuthWithAWSException`). `-ls` 의 권한(`rw-rw-rw-`)·복제(1)·블록 크기(`fs.s3a.block.size` 32MB) 는 흉내고, 디렉터리는 접두사다 (`-mkdir` 는 `dir/` 마커 객체). 체크섬은 `NONE`. 버킷은 S3A 가 만들지 않는다 (테스트는 pyarrow `S3FileSystem` 으로 만든다).
- **HDFS → S3 distcp**: 같은 명령 (`distcp hdfs경로 s3a://…`, 반대도 된다). S3 엔 체크섬이 없어 `-update` 는 **길이 + 수정 시각**으로 판단한다: 같은 길이로 내용을 바꾸면(수정 시각이 새로움) 복사, `touch` 만 해도 복사, **내용을 바꿨어도 수정 시각이 대상보다 옛날이면 건너뛴다** (S3 에 옛 내용이 남는다).

## 헷갈렸던 점 / 함정

- `starter.sh` 는 env 값 안의 `$HADOOP_CONF_DIR` 같은 변수를 (빈 값으로) 펼친다. `yarn.application.classpath` 를 `$HADOOP_COMMON_HOME/...` 로 적었더니 `/share/hadoop/common/*` 이 돼 AM 이 `NoClassDefFoundError: CompositeService` 로 죽었다. 절대 경로로 적는다.
- `-D` 옵션은 `distcp` 바로 뒤, 경로 앞에 둔다 (`hadoop distcp -D k=v -update src dst`).
- 컨테이너 이미지에 `unzip`/`bzip2` 가 없다. jar 안을 보려면 호스트에서 본다.
- RustFS 자격 증명은 `.env`(`.env.example`) 가 없으면 compose 기본값을 쓴다. 테스트도 같은 규칙으로 읽는다. 다른 장과 달리 `.env` 가 없어도 클러스터는 뜬다.

## 오해 → 실제
- **오해**: 파일 3 개면 맵도 3 개 이하다.
  **실제**: 5 개. 목록을 바이트로 균등 분할한다 (`test_distcp_is_a_map_only_mapreduce_job`).
- **오해**: 블록 크기가 다른 파일은 CRC 비교를 위해 distcp 가 블록 크기를 자동 보존한다.
  **실제**: 보존하지 않고 체크섬 불일치로 실패하며 `-pb`/`COMPOSITE_CRC`/`-skipcrccheck` 를 안내한다 (`test_block_size_is_preserved_automatically_so_crc_matches`).
- **오해**: S3 대상엔 체크섬이 없으니 `-update` 는 길이만 본다.
  **실제**: 길이 + 수정 시각. 같은 길이라도 소스가 더 새로우면 복사하고, 더 오래됐으면 내용이 달라도 건너뛴다 (`test_distcp_hdfs_to_s3_compares_length_and_mtime_without_checksums`).

## 대응 테스트
- [tests/test_14_distcp_and_s3a.py](../tests/test_14_distcp_and_s3a.py) (약 3 분 40 초, RustFS 와 `jars/bundle-*.jar` 가 없으면 S3 테스트 2 개 skip)

## 참고
- DistCp 가이드(옵션, `-update`/`-overwrite` 의미, 체크섬): https://hadoop.apache.org/docs/r3.5.0/hadoop-distcp/DistCp.html
- S3A 커넥터(설정, 자격 증명, SDK 번들): https://hadoop.apache.org/docs/r3.5.0/hadoop-aws/tools/hadoop-aws/index.html
- S3A 서드파티 스토어(path-style, 엔드포인트): https://hadoop.apache.org/docs/r3.5.0/hadoop-aws/tools/hadoop-aws/third_party_stores.html
- `dfs.checksum.combine.mode` (hdfs-default.xml): https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml
