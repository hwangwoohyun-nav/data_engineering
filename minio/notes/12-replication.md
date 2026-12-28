# 12. 버킷 복제 (main → site2) 와 양방향 복제

**한 줄 요약**: 버킷 복제는 **양쪽 모두 버저닝** 된 버킷 사이에서 새 쓰기(버전) 를 비동기로 대상에 그대로(같은 VersionId·메타데이터·태그) 복사한다. 원본 객체의 `ReplicationStatus` 가 `PENDING → COMPLETED`(실패 시 `FAILED`, 대상 쪽은 `REPLICA`) 로 바뀌고, 대상이 죽어 있으면 원본 쓰기는 성공한 채 밀렸다가 복귀하면 재시도된다. 삭제는 옵션(`delete`, `delete-marker`) 으로 전파하고, 규칙 이전의 객체는 `existing-objects` 를 켜야 스캐너가 집어 간다. 반대 방향 규칙을 더하면 active-active 가 되며 `REPLICA` 는 되돌려 보내지 않는다.

## 핵심 개념
- **설정** (`test_rule_requires_versioning_on_both_sides`): `mc replicate add local/<src> --remote-bucket http://<user>:<pw>@<host>:9000/<dst> --replicate delete,delete-marker,existing-objects,replica-metadata-sync --priority 1 [--prefix --tags --storage-class --bandwidth]`. 대상 버킷에 버저닝이 없으면 "remote target does not have versioning enabled" 로 거부. 원격 자격 증명은 대상 버킷에 `s3:ReplicateObject/ReplicateDelete/ReplicateTags/GetBucketVersioning/…` 권한이 있는 사용자(여기선 루트; 운영에선 전용 서비스 계정). 규칙은 `arn:minio:replication::<uuid>:<dst>` 를 대상으로 하는 S3 `ReplicationConfiguration` 그대로 저장되고 `GetBucketReplication` 으로 보인다(`Role` 은 빈 값). `--replicate` 플래그: `delete`(버전 지정 삭제 전파), `delete-marker`(마커 전파), `existing-objects`(규칙 이전 객체), `replica-metadata-sync`(대상에서 바꾼 메타데이터/태그를 원본으로 되돌림).
- **상태와 내용** (`test_object_metadata_tags_and_deletes_replicate`): 원본 HEAD 의 `x-amz-replication-status` 는 쓰기 직후 `PENDING`(빠르면 바로 `COMPLETED`), 대상은 `REPLICA`. VersionId·ETag·사용자 메타데이터·Content-Type·태그가 같다(AWS 처럼 대상에서 새 VersionId 를 만들지 않는다). 태그 변경(PutObjectTagging) 은 별도 복제 이벤트로 전파. `DELETE`(마커) 는 `delete-marker`, 버전 지정 삭제는 `delete` 를 켰을 때만 대상에 반영. 대상 버킷은 **읽기 전용이 아니다** — 직접 쓰면 써진다(상태 없음).
- **대상 장애** (`test_target_outage_pending_then_retry`): 대상이 죽어도 원본 PUT 은 200, 상태는 `PENDING` 으로 남고 `mc replicate status` 의 `downtimeInfo`/`queueStats` 에 잡힌다. 대상이 돌아오면 큐와 스캐너가 재시도해 `COMPLETED` 가 된다(테스트에선 복귀 직후~수십 초). 영구 실패는 `FAILED` 가 되고 `mc replicate resync` 로 다시 민다.
- **기존 객체와 양방향** (`test_existing_objects_and_two_way_replication`): 규칙 추가 전 객체는 상태가 없고 복제되지 않는다. `mc replicate update --id <id> --replicate …,existing-objects` 로 켜면 스캐너가 돌면서(수 초~분) 보낸다. 대상 버킷에 반대 방향 규칙을 더하면 양쪽 쓰기가 서로 전파되고, `REPLICA` 로 들어온 객체는 다시 돌려보내지 않아 되돌이가 없다(각 버킷에 버전 1개씩). 충돌은 "마지막 쓰기(mtime) 우선".
- **사이트 복제**(`mc admin replicate add site1 site2`) 는 버킷 단위가 아니라 **배포 전체**(버킷·IAM·정책·버킷 설정) 를 동기화한다. 추가할 때 한쪽은 비어 있어야 하고 한 번 묶으면 양쪽이 하나처럼 동작한다. 이 환경은 site2 를 티어/복제 대상으로 이미 쓰고 있어 테스트하지 않았다.

## 헷갈렸던 점 / 함정
- `--remote-bucket` URL 의 호스트는 **원본 서버가 닿는 주소** 다(컨테이너 네트워크의 `minio-site2:9000`, 역방향은 `minio:9000`). 호스트의 `127.0.0.1:19620` 을 쓰면 서버가 자기 자신을 가리킨다.
- `mc admin bucket remote ls` 는 없어졌다. 대상은 `mc replicate ls` 의 ARN 으로 본다. `mc replicate resync start` 는 `--remote-bucket <ARN>` 이 필요하다.
- 규칙을 지우지 않고 버킷을 비우면 복제 큐가 남아 삭제가 대상까지 간다. 정리는 `mc replicate rm --all --force` 먼저.
- 대상 쓰기 권한이 넓으면 운영자가 대상에 직접 쓰는 사고가 난다. 대상 버킷은 정책으로 복제 사용자만 쓰게 막는 편이 안전하다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 복제 규칙을 걸면 이미 있던 객체도 복제된다.
  **실제**: `existing-objects` 를 켜야 하고(기본 `Disabled`), 그마저도 스캐너 주기로 간다. (`test_existing_objects_and_two_way_replication`)
- **오해**: 복제 대상 버킷은 읽기 전용이다.
  **실제**: 직접 PUT 이 된다. (`test_object_metadata_tags_and_deletes_replicate`)
- **오해**: 대상 쪽 복사본은 새 VersionId 를 받는다 (AWS S3 처럼).
  **실제**: 원본과 같은 VersionId. (`test_object_metadata_tags_and_deletes_replicate`)

## 대응 테스트
- [tests/test_12_replication.py](../tests/test_12_replication.py) (`scripts/up.sh --profile site2`, 없으면 skip; site2 를 kill/start 한다)

## 참고
- 버킷 복제(소스 README): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/replication/README.md , 설계: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/replication/DESIGN.md
- 아카이브 문서: https://github.com/minio/docs/blob/main/source/administration/bucket-replication.rst , mc replicate add: https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-replicate-add.rst
- 사이트 복제: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/site-replication/README.md
- S3 복제 설정 스키마: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ReplicationConfiguration.html
