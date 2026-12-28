# 04. 버전 관리

**한 줄 요약**: 버저닝을 켜면 같은 키에 쓸 때마다 **새 VersionId 가 쌓이고**, 버전 없는 DELETE 는 데이터를 지우는 대신 **delete marker** 를 최신으로 올린다(GET 은 404 `NoSuchKey` + `x-amz-delete-marker: true`). 옛 버전은 `VersionId` 로 읽고, 마커를 버전 id 로 지우면 복구, 데이터 버전을 id 로 지우면 영구 삭제다. 켜기 전 객체와 Suspended 상태의 쓰기는 `null` 버전 하나를 공유한다. MinIO 는 접두어 제외(`ExcludedPrefixes`) 확장을 갖고, 연속 DELETE 에 마커를 하나만 둔다.

## 핵심 개념
- **상태 3가지**: 처음엔 `GetBucketVersioning` 에 `Status` 가 없다(꺼짐). `Enabled` 로 켜고 `Suspended` 로 멈출 수 있지만 완전히 끄는 API 는 없다. 켜기 전 객체는 `VersionId="null"` 로 남고 새로 쓰면 uuid 버전이 위에 쌓인다 (`test_enable_versioning_keeps_null_version`).
- **DELETE 의 두 얼굴**: `DeleteObject(Key)` → delete marker(`x-amz-delete-marker: true`, 마커도 VersionId 를 갖는다). 이후 GET/HEAD 는 404, 일반 목록에서 사라지지만 `ListObjectVersions` 엔 `DeleteMarkers` 로 보인다. 마커 자체를 `VersionId` 로 GET 하면 405 `MethodNotAllowed`. `DeleteObject(Key, VersionId=마커)` 가 복구이고, `DeleteObject(Key, VersionId=데이터 버전)` 은 영구 삭제라 최신을 지우면 그 아래 버전이 최신이 된다 (`test_delete_creates_marker_and_versions_survive`).
- **연속 DELETE**: AWS 는 호출마다 마커를 더 쌓지만 MinIO 는 최신이 이미 마커면 **같은 마커를 돌려준다**(마커 1개). 반복 삭제로 마커가 불어나는 일이 없다.
- **디스크**: 버전이 늘어도 `xl.meta` 는 하나이고 그 안의 `Versions` 배열(최신이 앞, null 버전은 VersionID 0) 에 쌓인다. 인라인되지 않는 크기는 버전마다 자기 DDir(`part.1`) 을 가져 **모든 버전이 용량을 차지** 하고(`mc ls --versions`), 버전을 영구 삭제하면 DDir 도 사라진다 (`test_large_versions_have_separate_data_dirs`). 오래된 버전 정리는 ILM(06장).
- **버전을 원본으로 복사**: `CopySource={"VersionId": …}` 로 옛 내용을 새 최신 버전으로 되살린다(버전은 하나 더 는다). minio-py `list_objects(include_version=True)` 는 버전/마커를 모두 주고 `is_latest` 는 **문자열** `"true"/"false"`, `is_delete_marker` 는 bool. 응답 XML 이 `Version` 들 뒤에 `DeleteMarker` 를 두므로 **최신인 마커가 목록 끝** 에 온다 (`test_copy_and_sdk_version_listing`).
- **Suspended**: 새 쓰기는 VersionId 없이 **null 버전 하나를 덮어쓰고** 기존 uuid 버전들은 그대로 남는다. DELETE 는 null 버전을 지우고 null delete marker 를 놓는데, MinIO 는 이때 응답에 `x-amz-delete-marker`/`x-amz-version-id` 헤더를 주지 않는다(목록으로만 보인다) (`test_suspend_writes_null_version_only`). Object Lock 버킷은 Suspended 도 안 된다(05장).
- **ExcludedPrefixes(MinIO 확장)**: `mc version enable --excluded-prefixes tmp/,logs/ --exclude-folders` 로 특정 prefix 를 버저닝에서 뺀다(최대 10개). 그 아래는 덮어쓰기/진짜 삭제가 되고 다른 prefix 는 버저닝된다. boto3 의 표준 `GetBucketVersioning` 응답엔 이 필드가 안 보인다 (`test_excluded_prefixes_minio_extension`). Spark/Hadoop 의 `_temporary`, 스트리밍 체크포인트처럼 버전이 쌓이면 곤란한 경로에 쓴다.
- **버저닝 없는 버킷**: 모든 객체가 `VersionId="null"` 이고 `VersionId="null"` 로 GET 할 수 있다. 다른 id 는 `NoSuchVersion`/`InvalidArgument` (`test_unversioned_bucket_has_null_version_id_everywhere`).

## 헷갈렸던 점 / 함정
- 버저닝을 켠 버킷을 비우려면 `ListObjectVersions` 로 **버전과 마커를 모두** 지워야 한다(`conftest.purge_bucket`). 일반 목록만 보고 지우면 마커만 쌓인다.
- 버저닝은 복제(12장), Object Lock(05장) 의 전제 조건이다. 켜 두면 덮어쓰기가 많은 워크로드(체크포인트, 매니페스트 갱신) 의 용량이 계속 는다 → ILM 의 `NoncurrentVersionExpiration` 과 짝지어 쓴다.
- minio-py 의 `is_latest` 가 문자열인 것은 SDK 의 XML 파싱 잔재다. `if o.is_latest:` 는 `"false"` 도 참이다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 마커 위에 또 DELETE 하면 AWS 처럼 마커가 하나 더 쌓인다.
  **실제**: MinIO 는 같은 마커 id 를 돌려주고 마커는 1개다. (`test_delete_creates_marker_and_versions_survive`)
- **오해**: Suspended 버킷의 DELETE 응답에도 `x-amz-delete-marker: true` 와 `VersionId: null` 이 온다.
  **실제**: 응답 헤더엔 아무것도 없고 목록에서만 `null` 마커가 보인다. (`test_suspend_writes_null_version_only`)
- **오해**: minio-py 의 `Object.is_latest` 는 bool 이고, 버전 목록은 최신(마커) 이 첫 번째다.
  **실제**: `is_latest` 는 `"true"/"false"` 문자열이고(`is_delete_marker` 는 bool), 마커는 XML 순서대로 데이터 버전들 **뒤** 에 온다. (`test_copy_and_sdk_version_listing`)
- **오해**: `mc du --versions` 를 객체 하나에 쓸 수 있다.
  **실제**: `du` 는 폴더(prefix) 전용이다. 객체 하나의 버전별 크기는 `mc ls --versions`. (`test_large_versions_have_separate_data_dirs`)

## 대응 테스트
- [tests/test_04_versioning.py](../tests/test_04_versioning.py)

## 참고
- S3 버저닝 / delete marker: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html , https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeleteMarker.html
- Suspended 동작: https://docs.aws.amazon.com/AmazonS3/latest/userguide/AddingObjectstoVersionSuspendedBuckets.html
- MinIO 버저닝 설계(xl.meta Versions, ExcludedPrefixes): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/versioning/README.md , https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/versioning/DESIGN.md
- mc version: https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-version-enable.rst
