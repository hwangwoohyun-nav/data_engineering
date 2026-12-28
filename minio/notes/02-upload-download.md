# 02. 업로드·다운로드 경로

**한 줄 요약**: 객체는 **단일 PUT**(ETag = MD5) 아니면 **multipart**(파트 5 MiB 이상, ETag = `md5(파트 MD5 들)-N`) 로 올라간다. 읽기는 범위(206) 와 조건부(304/412) 요청이 되고, 쓰기도 `If-None-Match: *`/`If-Match` 로 **조건부 생성/CAS** 가 된다(레이크하우스 커밋의 기반). 서명 URL(presigned) 과 POST policy 는 자격 증명 없이 한 키에 한정된 권한을 잠깐 빌려주는 방법이다.

## 핵심 개념
- **multipart 프로토콜**: `CreateMultipartUpload`(UploadId) → `UploadPart`(번호 1~10000, 파트 ETag = 파트 MD5) → `CompleteMultipartUpload`(번호+ETag 목록). 완료 전엔 객체가 없고(`HEAD 404`) `ListMultipartUploads`/`ListParts` 로만 보인다. 완료된 객체의 ETag 는 `md5(각 파트 MD5 의 바이트 연결)-<파트 수>` 라 본문 MD5 와 다르다 → ETag 로 무결성 검증하려면 파트 크기를 알아야 한다. 마지막이 아닌 파트가 5 MiB 미만이면 complete 에서 `EntityTooSmall` (`test_multipart_etag_and_minimum_part_size`).
- **디스크**: 파트는 `<DDir>/part.1 … part.N` 으로 남고 `xl.meta` 엔 `PartNums/PartSizes` 와 합성 ETag 만 있다(`PartETags` 는 null). 미완료 업로드의 파트는 `.minio.sys/multipart/` 에 쌓이고 `abort` 하거나 `stale_uploads_expiry`(기본 24h) 가 지나야 정리된다. ILM 의 `AbortIncompleteMultipartUpload` 로도 지운다(06장).
- **SDK 의 자동 분할**: minio-py `put_object` 는 **길이를 알아도 5 MiB 를 넘으면 multipart** 로 보낸다(part_size 를 안 주면 최소 5 MiB 로 계산). `length=-1` 스트림은 `part_size` 필수(5 MiB 하한, 작으면 `ValueError`). boto3 `put_object` 는 크기와 무관하게 단일 PUT 이고 분할은 `upload_file`(TransferConfig, 8 MiB 기본) 이 한다 (`test_sdk_streams_unknown_length_as_multipart`). 같은 파일인데 도구에 따라 ETag 가 달라지는 이유.
- **범위 GET**: `Range: bytes=10-19` → 206 + `Content-Range: bytes 10-19/1024`. `bytes=-16`(끝 16), `bytes=1000-`(끝까지). 시작이 크기를 넘으면 416 `InvalidRange`, 끝만 넘으면 잘라 준다. minio-py 는 `offset/length` (`test_range_get`). parquet 푸터 읽기가 이 경로다.
- **조건부 GET**: `If-None-Match: <etag>` 가 같으면 304(본문 없음, boto3 는 `ClientError` 코드 `"304"`), `If-Match` 가 다르면 412 `PreconditionFailed`, `If-Modified-Since` 는 초 단위 (`test_conditional_get`).
- **조건부 PUT**: `If-None-Match: *` 는 "없을 때만 생성" — 있으면 412 이고 기존 내용이 보존된다. `If-Match: <etag>` 는 CAS — 그 사이 바뀌었으면 412. 없는 키에 `If-Match` 는 404 `NoSuchKey` (`test_conditional_put_prevents_overwrite`). Iceberg/Delta 가 메타데이터 파일을 "원자적으로 한 번만" 쓰는 데 쓴다(14장).
- **체크섬**: boto3 1.36+ 는 기본(`request_checksum_calculation=when_supported`) 으로 `x-amz-checksum-crc32` 를 붙이고(awscrt 가 있으면 CRC64NVME), 서버는 저장해 두었다가 `HEAD … ChecksumMode=ENABLED` 로 돌려준다(`ChecksumType: FULL_OBJECT`). 틀린 체크섬은 `XAmzContentChecksumMismatch`/`BadDigest` 로 거부 (`test_checksums`). 체크섬 헤더를 모르는 옛 S3 호환 서버는 boto3 1.36+ 와 깨진다(15장 RustFS 비교에서 본다).
- **presigned URL**: 서명에 메서드/경로/만료/서명된 헤더가 들어가므로 그중 하나라도 바꾸면 403. 만료 뒤엔 `AccessDenied` + "Request has expired". presigned PUT 에 `ContentType` 을 넣으면 그 헤더로 올려야 한다. `response-content-disposition` 같은 응답 헤더 덮어쓰기도 서명에 포함된다 (`test_presigned_urls`).
- **POST policy**: 브라우저 폼 업로드용. 정책(만료, key 접두어, 크기 범위, Content-Type) 에 서명해 폼 필드로 주면 클라이언트가 `multipart/form-data` 로 올리고 성공은 204. 접두어 위반은 403 `AccessDenied`, 크기 초과는 400/403 (`test_post_policy_upload`).

## 헷갈렸던 점 / 함정
- minio-py 6 MiB 단일 `put_object` 가 `-2` ETag 를 돌려줘서 당황했다. 길이를 아는 경우에도 5 MiB 초과면 multipart 다. 단일 PUT 이 필요하면 boto3 `put_object` 또는 `part_size` 를 크게.
- boto3 조건부 GET 의 304 는 예외(`ClientError`) 로 온다. 코드 문자열이 `"304"`.
- `generate_presigned_url` 의 `Params` 에 넣은 `ContentType` 은 서명된 헤더가 된다. 업로더가 헤더를 빼먹으면 403.
- 미완료 multipart 는 `mc ls --incomplete` 로 보고 `mc rm --incomplete` 로 지운다. 용량에 계속 잡힌다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `xl.meta` 에 파트별 ETag(`PartETags`) 가 남아 있어 파트 MD5 를 디스크에서 확인할 수 있다.
  **실제**: `PartETags` 는 null 이고 합성 ETag 와 파트 크기/번호만 남는다. (`test_multipart_etag_and_minimum_part_size`)
- **오해**: minio-py 는 길이를 알고 주면 단일 PUT 으로 올린다.
  **실제**: 5 MiB 를 넘으면 자동으로 multipart(ETag `-N`) 다. 5 MiB 이하만 단일 PUT. (`test_sdk_streams_unknown_length_as_multipart`)
- **오해**: 없는 키에 `If-Match` PUT 은 412 PreconditionFailed 다.
  **실제**: 404 NoSuchKey. 412 는 키가 있는데 ETag 가 다를 때만. (`test_conditional_put_prevents_overwrite`)

## 대응 테스트
- [tests/test_02_upload_download.py](../tests/test_02_upload_download.py)

## 참고
- Multipart 업로드/ETag: https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html , https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
- 조건부 요청(If-Match/If-None-Match 쓰기): https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-requests.html
- 체크섬: https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html , boto3 기본 체크섬 변경: https://github.com/boto/boto3/issues/4392
- 범위 GET: https://www.rfc-editor.org/rfc/rfc9110#name-range
- presigned URL / POST policy: https://docs.aws.amazon.com/AmazonS3/latest/userguide/ShareObjectPreSignedURL.html , https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTConstructPolicy.html
- minio-py put_object/presigned/PostPolicy: https://minio-py.min.io/
- MinIO 미완료 업로드 정리(api stale_uploads_expiry): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/config/README.md
