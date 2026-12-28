# 03. 복사·삭제·일괄 작업과 mc

**한 줄 요약**: `CopyObject` 는 **서버 안에서** 복사하며 메타데이터는 `COPY`(그대로) 또는 `REPLACE`(통째 교체) 뿐이라, 객체의 메타데이터를 "수정" 하는 유일한 길은 자기 자신으로 REPLACE 복사다. 삭제는 멱등(없는 키도 204/Deleted) 이고 일괄 삭제는 1000개 단위다. 목록은 1000개 페이지를 `ContinuationToken`/`StartAfter` 로 이어 읽는다. `mc` 는 이 모든 것을 `cp/mirror/rm/find/du` 로 디렉터리처럼 다룬다.

## 핵심 개념
- **CopyObject**: 기본 `MetadataDirective=COPY` 는 사용자 메타데이터/Content-Type/태그를 그대로 가져온다. `REPLACE` 는 요청에 준 것으로 **전부** 바뀌고 Content-Type 도 다시 줘야 한다(minio-py 는 안 주면 서버 기본 `binary/octet-stream`). 같은 키로 복사하면서 아무것도 안 바꾸면 `InvalidRequest`; REPLACE 로 바꾸면 ETag(데이터) 는 그대로고 LastModified 만 갱신 — 이것이 "메타데이터 수정" 이다. `CopySourceIfMatch` 등 조건부 복사도 있다 (`test_copy_object_and_metadata_directive`).
- **multipart 객체를 복사하면 ETag 가 바뀐다**: 서버가 데이터를 다시 쓰면서 단일 객체로 만들어 ETag 가 본문 MD5 가 된다. 같은 바이트인데 원본은 `…-2`, 복사본은 MD5. ETag 로 두 객체가 같은지 비교하면 틀린다. 5 GiB 를 넘는 복사는 `UploadPartCopy` 로 조각내야 하며 minio-py `compose_object` 가 그 경로다(원본은 마지막을 빼고 5 MiB 이상, 아니면 SDK 가 `ValueError`). compose 결과는 multipart ETag(`-N`) 이고 내용은 이어 붙인 것 (`test_copy_of_multipart_object_becomes_single_part`).
- **삭제 의미론**: `DeleteObject` 는 없는 키도 204 (멱등, 재시도 안전). `DeleteObjects` 는 요청당 1000개까지(초과는 `MalformedXML`), 없는 키도 `Deleted` 로 보고되고 `Errors` 는 권한 거부 같은 실패만. `Quiet=true` 면 실패만 돌려준다. minio-py `remove_objects` 는 1000개씩 끊어 보내는 **지연 이터레이터** 라 `list()` 로 소비해야 실행된다. 버킷은 비어야 지워진다(`BucketNotEmpty`) (`test_delete_semantics`). 버저닝 버킷의 삭제는 04장(delete marker).
- **페이지네이션**: `MaxKeys`(기본/최대 1000) 로 자르고 `IsTruncated` 면 `NextContinuationToken` 으로 다음 페이지. `StartAfter` 는 사전순 커서(그 키 뒤부터). boto3 paginator 가 토큰을 따라간다. minio-py 는 `start_after` (`test_list_pagination`). 큰 prefix 를 여러 워커가 나눠 읽을 때 `StartAfter` 로 범위를 가른다.
- **mc**: `mc mirror <src> <dst>` 는 재귀 동기화(크기/시각 비교, 멱등 — 두 번째 실행은 `total 0`), `--remove` 로 소스에서 사라진 것을 대상에서 지운다. 같은 alias 안의 `mc cp` 는 서버 측 복사라 데이터가 mc 를 거치지 않는다. `mc stat` 은 메타데이터와 체크섬(CRC64NVME), `mc find --name`, `mc du`(객체 수/바이트), `mc ls --recursive`, `mc rm --recursive --force`(프롬프트 없이) (`test_mc_cp_mirror_find_du_rm`). mc 는 **확장자로 Content-Type 을 정한다**(`.csv` → `text/csv`); SDK 기본과 다르다.
- **mc --json 출력**: 파일마다 한 줄(병렬이라 순서 불정), 마지막에 요약 한 줄(`total/transferred/duration/speed`). 스크립트에선 줄 단위로 파싱한다 (`conftest.mc`).

## 헷갈렸던 점 / 함정
- "메타데이터만 고치기" API 는 없다. 태그만 `PutObjectTagging` 으로 따로 바뀐다(01장). 큰 객체의 Content-Type 을 고치려면 그 크기만큼 서버가 다시 쓴다.
- `remove_objects` 를 호출만 하고 결과를 안 읽으면 아무것도 지워지지 않는다.
- `mc mirror` 의 첫 줄 `totalCount` 는 "남은 개수" 식의 진행 카운터라 파일 수로 믿으면 안 된다. 요약 줄의 `transferred` 바이트를 본다.
- `mc find` 의 `key` 는 `alias/bucket/key` 전체 경로다.

## 오해 → 실제 (테스트로 확인)
- **오해**: multipart 로 올린 객체를 CopyObject 하면 ETag(`…-2`) 도 그대로 복사된다.
  **실제**: 서버가 단일 객체로 다시 쓰므로 복사본 ETag 는 본문 MD5 다. (`test_copy_of_multipart_object_becomes_single_part`)
- **오해**: `REPLACE` 로 사용자 메타데이터만 바꾸면 Content-Type 은 원본 것이 유지된다.
  **실제**: Content-Type 도 요청 값으로 바뀐다. minio-py 에서 안 주면 `binary/octet-stream`. (`test_copy_object_and_metadata_directive`)
- **오해**: `mc mirror --json` 의 파일별 줄은 소스 순서대로 나오고 `totalCount` 가 전체 파일 수다.
  **실제**: 병렬 전송이라 순서가 바뀌고 `totalCount` 는 진행 카운터(2, 1, …) 다. 요약 줄(`transferred`) 로 확인한다. (`test_mc_cp_mirror_find_du_rm`)

## 대응 테스트
- [tests/test_03_copy_delete_mc.py](../tests/test_03_copy_delete_mc.py)

## 참고
- CopyObject / MetadataDirective: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
- UploadPartCopy(5 GiB 초과 복사): https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html , minio-py `compose_object`: https://minio-py.min.io/
- DeleteObjects: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
- ListObjectsV2 페이지네이션: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
- mc 명령 레퍼런스(아카이브): https://github.com/minio/mc/tree/RELEASE.2025-08-13T08-35-41Z/docs , `mc mirror`: https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-mirror.rst
