# 06. 수명 주기(ILM) 와 티어링

**한 줄 요약**: ILM 규칙은 "어떤 객체(prefix/태그/크기) 를 언제(Days/Date) 어떻게(만료/noncurrent 만료/마커 정리/티어 이동) 할지" 를 버킷에 선언하고, **스캐너** 가 돌며 적용한다. 규칙에 걸리는 객체는 `x-amz-expiration` 헤더로 바로 알 수 있고, 이미 만료 시점이 지난 객체는 스캐너 전이라도 **GET/HEAD 가 404** 다. 버저닝 버킷의 만료는 삭제가 아니라 **delete marker** 라 noncurrent 규칙을 같이 둬야 디스크가 비워진다. 티어링은 데이터를 다른 S3 로 옮기고 로컬엔 `xl.meta` 만 남기며 읽기는 투명하다. 커뮤니티 빌드는 `AbortIncompleteMultipartUpload` 를 **받아도 버린다**.

## 핵심 개념
- **규칙 문법과 검증** (`test_rule_validation`): `Expiration{Days|Date|ExpiredObjectDeleteMarker}`, `NoncurrentVersionExpiration{NoncurrentDays|NewerNoncurrentVersions}`, `Transitions[{Days|Date, StorageClass=티어 이름}]`, `Filter{Prefix | And{Prefix,Tags,ObjectSizeGreaterThan/LessThan}}`. `Days` 는 양수(0 은 `InvalidArgument`), `Date` 는 UTC 자정이어야 하고 **과거여도 된다**(= 지금 당장). 없는 티어는 `InvalidStorageClass`. `AbortIncompleteMultipartUpload` 만 있는 규칙은 거부, 다른 동작과 함께 주면 200 이지만 저장된 설정엔 없다 → 미완료 업로드 정리는 서버 설정 `api stale_uploads_expiry`(기본 24h, 02장) 가 한다.
- **x-amz-expiration 헤더**: 규칙에 걸리는 객체의 PUT 응답과 HEAD 에 `expiry-date="<자정>", rule-id="<id>"` 가 붙는다. 날짜는 만료일의 **다음 자정** 으로 올림. 태그/크기 필터가 제대로 맞는지 스캐너를 기다리지 않고 이 헤더로 검증할 수 있고, 태그를 나중에 붙여도 그때부터 걸린다 (`test_tag_and_size_filters_via_expiration_header`).
- **읽기 시 평가(expire-on-read)**: 과거 Date 규칙에 걸리는 객체는 올리자마자 GET/HEAD 가 `NoSuchKey`/404 다. 디스크엔 아직 있고 스캐너가 지나가야 사라진다(`MINIO_SCANNER_SPEED=fastest` 로 수십 초, 기본은 느리다) (`test_expiration_header_and_expire_on_read`). "ILM 이 아직 안 돌았는데 객체가 안 보인다" 는 이 때문이다.
- **버저닝 버킷의 만료**: 현재 버전 만료 = **delete marker 추가**(AWS 와 같다). 데이터 버전은 noncurrent 로 남아 용량을 차지하므로 `NoncurrentVersionExpiration` 이 필요하다. `NewerNoncurrentVersions: 1` 은 "최신 + noncurrent 1개" 만 남기고 오래된 것부터 지운다(NoncurrentDays 없이도 된다). `ExpiredObjectDeleteMarker` 는 데이터 버전이 하나도 없는 "좀비 마커" 를 치운다 (`test_versioned_bucket_expiration_and_noncurrent_rules`). 세 규칙이 한 세트.
- **스캐너**: 백그라운드로 네임스페이스를 훑으며 ILM/복제/사용량 집계/heal 을 한다. `MINIO_SCANNER_SPEED=slowest|slow|default|fast|fastest`(`mc admin config set scanner speed=`). 학습용은 fastest 로 두었고 운영에선 I/O 를 먹으니 기본값. 사용량(`mc admin info` 의 usage, `mc du`) 도 이 주기로 갱신된다.
- **티어링(transition)** (`test_transition_to_remote_tier_and_restore`): `mc ilm tier add minio|s3|azure|gcs <alias> <TIER> --endpoint … --bucket … --prefix …` 로 원격 티어를 등록(배포 전체 공용, 이름은 대문자). 규칙의 `StorageClass` 에 티어 이름을 쓴다. 적용되면 HEAD 의 `StorageClass` 가 티어 이름이 되고(STANDARD 는 헤더 생략) 로컬 객체 디렉터리엔 `xl.meta` 만 남으며 `MetaSys` 에 `x-minio-internal-transition-tier/-status/-transitioned-object` 가 기록된다. 티어 쪽 객체 이름은 `<prefix>/<해시>/xx/yy/<uuid>` 라 **원래 키로 찾을 수 없다**(티어 버킷을 직접 읽는 용도가 아니다). GET 은 투명하고, `RestoreObject(Days)` 는 비동기로 로컬 복사본을 되살려 `Restore: ongoing-request="false", expiry-date=…` 를 준다(데이터 디렉터리가 다시 생긴다). 버전을 지우면 티어 객체도 지운다. 티어 등록은 과거 Date 규칙이면 **즉시** 적용됐다.

## 헷갈렸던 점 / 함정
- 과거 Date 규칙을 걸어 두면 그 prefix 에 올리는 모든 객체가 즉시 404 가 된다(테스트용으로는 편하지만 운영에선 사고).
- `AbortIncompleteMultipartUpload` 가 조용히 버려지는 것은 응답 코드만 보면 모른다. 설정을 다시 읽어 확인해야 한다. (AIStor 문서엔 지원으로 나오므로 커뮤니티 빌드의 차이일 수 있다.)
- `mc ilm rule add` 플래그: `--expire-days`, `--expire-delete-marker`, `--noncurrent-expire-days`, `--noncurrent-expire-newer`, `--transition-days/--transition-tier`, `--tags`, `--size-gt/--size-lt`. Date 지정은 API/SDK 로만.
- 티어 이름은 전역이라 테스트는 `LEARN<hex>` 로 만들고 끝나면 `mc ilm tier rm` 한다. 규칙이 참조 중인 티어를 지우는 것도 막지 않으니 주의.
- `RestoreObject` 직후 HEAD 는 `ongoing-request="true"`. 완료를 기다려야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 과거 Date 만료 규칙에 걸린 객체도 스캐너가 돌기 전까지는 GET 이 된다.
  **실제**: 올린 직후부터 GET/HEAD 가 404 다(읽기 시 ILM 평가). 디스크 삭제만 스캐너가 한다. (`test_expiration_header_and_expire_on_read`)
- **오해**: `AbortIncompleteMultipartUpload` 는 다른 동작과 함께 주면 저장된다.
  **실제**: 200 을 주지만 저장된 규칙에서 빠진다. 단독이면 `InvalidArgument`. (`test_rule_validation`)
- **오해**: 과거 Date 규칙의 만료/transition 은 다음 스캐너 주기(수십 초) 를 기다려야 한다.
  **실제**: transition 은 PUT 직후 이미 적용돼 있었고, 만료도 10초 안에 마커가 붙었다(fastest 기준). (`test_transition_to_remote_tier_and_restore`)
- **오해**: `RestoreObject` 는 동기라 응답 뒤 바로 `ongoing-request="false"` 다.
  **실제**: 비동기. 처음엔 `"true"`. (`test_transition_to_remote_tier_and_restore`)

## 대응 테스트
- [tests/test_06_lifecycle_tiering.py](../tests/test_06_lifecycle_tiering.py) (스캐너 대기, 티어 테스트는 `--profile site2` 필요)

## 참고
- S3 Lifecycle 규칙 요소/필터: https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html , https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketLifecycleConfiguration.html
- MinIO ILM/티어링(소스 README): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/lifecycle/README.md , 스캐너: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/config/README.md
- MinIO 티어링 문서(아카이브): https://github.com/minio/docs/blob/main/source/administration/object-management/transition-objects-to-s3.rst
- mc ilm: https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-ilm-rule-add.rst , https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-ilm-tier-add.rst
- x-amz-expiration 헤더: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html
