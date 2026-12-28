# 01. 객체 모델과 디스크 레이아웃

**한 줄 요약**: S3 의 키 공간은 **평평하다**. "폴더" 는 목록을 delimiter 로 자를 때 생기는 CommonPrefixes 일 뿐이고, 객체는 데이터 + 메타데이터(Content-Type, `x-amz-meta-*`, 태그) + ETag 로 이루어진 불변 단위다. MinIO 는 키의 `/` 를 그대로 디렉터리로 써서 `<bucket>/<key>/xl.meta`(메타데이터 + 128 KiB 미만이면 데이터까지 인라인) 로 저장하므로, **객체 이름과 같은 prefix 가 있으면 목록에서 자식이 가려진다**.

## 핵심 개념
- **플랫 네임스페이스**: `2026/01/a.csv` 를 올려도 `2026/` 라는 객체는 없다(`stat_object("2026/")` → `NoSuchKey`). `Delimiter="/"` 를 주면 서버가 `2026/` 를 `CommonPrefixes` 로 접어 주고, `Prefix` 는 순수한 문자열 접두어라 `2026/0` 같은 값도 된다. 목록은 키의 UTF-8 바이트 사전순. minio-py 는 `recursive=False` 가 delimiter `/` 이고 prefix 를 `is_dir=True` 객체로 섞어 주는데, 순서는 응답 XML 그대로 **Contents 먼저, CommonPrefixes 뒤** 다 (`test_keys_are_flat_and_folders_are_prefixes`).
- **디스크 레이아웃**: 버킷 = 데이터 디렉터리의 최상위 디렉터리, 객체 = `<키>/xl.meta` 디렉터리. 키의 `/`, 공백, 한글이 그대로 경로가 된다 (`test_key_names_and_bucket_names`). `xl.meta` 는 msgpack 이라 `xl-meta` 도구(이미지에 포함) 로 JSON 으로 본다: `Versions[].Metadata.V2Obj` 에 `Size`, `MTime`, `EcM/EcN/EcBSize`(단일 드라이브: 1/0/1 MiB), `PartNums/PartSizes`, `MetaUsr`(content-type, etag, `X-Amz-Meta-*`, `X-Amz-Tagging`), `MetaSys`.
- **인라인 vs part 파일**: 128 KiB 미만 객체는 데이터가 `xl.meta` 안에 들어간다(`MetaSys["x-minio-internal-inline-data"]=true`, 디렉터리에 파일 하나). 그 이상이면 `<DDir uuid>/part.1` 에 데이터(+bitrot 체크섬) 를 둔다 (`test_small_objects_are_inlined_and_large_get_part_files`). 작은 파일이 많은 데이터 레이크에서 inode/IOPS 를 아끼는 설계.
- **ETag 와 덮어쓰기**: 단일 PUT 의 ETag 는 본문 MD5 (multipart 는 02장). 버저닝이 없는 버킷에서 덮어쓰면 `Versions` 는 하나뿐이고 ModTime/ETag/DDir 이 바뀐다. 새 데이터를 임시 경로에 다 쓴 뒤 rename 하므로 읽는 쪽은 옛 객체 아니면 새 객체만 본다 (`test_etag_is_md5_for_single_put_and_overwrite_is_atomic`).
- **메타데이터**: Content-Type 은 **클라이언트가 정한다** (minio-py 기본 `application/octet-stream`, boto3 기본 `binary/octet-stream`). 사용자 메타데이터는 `x-amz-meta-<key>` 헤더로 가고 키의 대소문자는 잃는다(boto3 `Metadata` 는 접두어 없이 소문자). 합계 2 KiB 초과는 `MetadataTooLarge`. 메타데이터는 객체와 함께 불변이라 바꾸려면 자기 자신으로 복사해야 하고(03장), **태그** 만 `PutObjectTagging` 으로 따로 바꿀 수 있다(최대 10개, 초과는 `BadRequest`). 태그도 `xl.meta` 의 `X-Amz-Tagging` 에 쿼리스트링으로 들어간다 (`test_metadata_content_type_and_tags`).
- **객체 이름 = prefix 충돌**: `data` 와 `data/part-0` 는 둘 다 저장되고 GET 도 된다. 하지만 목록 스캐너는 `data/` 디렉터리에 `xl.meta` 가 있으면 잎으로 보고 내려가지 않아 **`data/part-0` 가 목록에서 사라진다** (`prefix="data/"` 로 줘도 빈 목록). 부모를 지우면 다시 보인다 (`test_object_named_like_a_prefix_shadows_its_children`). MinIO 문서가 "객체와 prefix 에 같은 이름을 쓰지 말라" 고 하는 이유이고, Hive 스타일 경로(`dt=2026-01-01/`) 와 같은 이름의 파일을 만들지 않아야 한다. 정리 코드도 목록이 빌 때까지 반복해야 한다 (`conftest.purge_bucket`).
- **디렉터리 마커**: `empty-dir/` 처럼 `/` 로 끝나는 0 바이트 객체(콘솔의 "폴더 만들기"). 디스크엔 `empty-dir/xl.meta` 가 아니라 **형제 디렉터리 `empty-dir__XLDIR__/xl.meta`** 로 저장해 위의 가림 문제를 피한다. 목록에선 마커와 자식이 함께 보이고 delimiter 를 주면 마커는 prefix 로 접힌다. `/` 로 끝나는 키에 내용이 있어도 거부하지 않는다 (`test_directory_marker_object`).
- **이름 규칙**: 키는 1024 바이트까지(`KeyTooLongError`). 버킷은 3~63자 소문자/숫자/하이픈/점, IP 형식 금지 — 서버가 `InvalidBucketName` 으로 거부하고 대문자는 minio-py 가 먼저 `ValueError`. HEAD 는 본문이 없어 boto3 의 오류 코드가 `"404"` 다(minio-py 는 `NoSuchKey`).

## 헷갈렸던 점 / 함정
- `xl-meta` 출력은 첫 줄이 파일 경로이고 그 뒤가 JSON 이라 `{` 부터 파싱한다 (`conftest.xl_meta`).
- 02장 이후에도 "목록에 안 보이는데 GET 은 된다" 는 현상을 보면 먼저 같은 이름의 객체가 있는지 의심한다.
- 모듈 정리가 `BucketNotEmpty` 로 실패한 것이 바로 이 가림 현상 때문이었다. 가려진 자식은 `list_object_versions` 로도 안 보인다.

## 오해 → 실제 (테스트로 확인)
- **오해**: minio-py 의 `recursive=False` 목록은 사전순으로 prefix(`2026/`) 가 객체(`readme.md`) 앞에 온다.
  **실제**: 응답 XML 순서대로 객체(Contents) 가 먼저, CommonPrefixes 가 뒤다. 섞어서 정렬하지 않는다. (`test_keys_are_flat_and_folders_are_prefixes`)
- **오해**: 객체 `data` 와 `data/part-0` 는 공존하며 목록에도 둘 다 나온다.
  **실제**: 저장/GET 은 되지만 목록에서 `data/...` 가 전부 사라진다. `data` 를 지우면 다시 보인다. (`test_object_named_like_a_prefix_shadows_its_children`)
- **오해**: 디렉터리 마커 `empty-dir/` 는 `empty-dir/__XLDIR__/xl.meta` 에 저장된다.
  **실제**: 형제 디렉터리 `empty-dir__XLDIR__/xl.meta` 다. 자식 `empty-dir/child.txt` 와 디렉터리를 공유하지 않는다. (`test_directory_marker_object`)
- **오해**: `/` 로 끝나는 키에 내용(1 바이트) 을 넣으면 `XMinioInvalidObjectName` 으로 거부한다.
  **실제**: 받아 주고 같은 `__XLDIR__` 레이아웃으로 저장한다. 거부는 SDK/콘솔의 몫이 아니라 그냥 허용이다. (`test_directory_marker_object`)

## 대응 테스트
- [tests/test_01_object_model.py](../tests/test_01_object_model.py)

## 참고
- 객체 이름 제약(객체/prefix 충돌, `__XLDIR__`): https://github.com/minio/docs/blob/main/source/operations/concepts/thresholds.rst (아카이브) , 코드: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/xl-storage.go
- xl.meta 포맷: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/versioning/DESIGN.md , 디코더: https://github.com/minio/minio/tree/RELEASE.2025-10-15T17-29-55Z/docs/debugging/xl-meta
- 인라인 데이터 임계(128 KiB): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/erasure-object.go (`shouldInline`)
- S3 ListObjectsV2 / 객체 키 규칙: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html , https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
- 버킷 이름 규칙: https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html
- minio-py list_objects / 메타데이터: https://minio-py.min.io/
