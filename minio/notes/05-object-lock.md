# 05. Object Lock 과 보존(WORM)

**한 줄 요약**: Object Lock 은 **버킷을 만들 때만** 켤 수 있고(버저닝 강제, Suspended 불가), 객체 **버전** 에 보존 기간(GOVERNANCE/COMPLIANCE) 이나 legal hold 를 붙여 그 버전의 삭제·덮어쓰기(= 버전 삭제) 를 막는다. GOVERNANCE 는 `x-amz-bypass-governance-retention` 헤더(+권한) 로 풀 수 있지만 COMPLIANCE 는 **루트도, bypass 도 안 되고 기간이 끝나야** 지워진다. 보존은 연장만 된다. 버전 없는 DELETE(마커) 와 새 버전 쓰기는 막지 않는다 — 보호 대상은 "그 버전의 바이트" 다.

## 핵심 개념
- **켜는 시점**: `CreateBucket(ObjectLockEnabledForBucket=True)`. 버저닝이 자동 Enabled 이고 `Suspended` 는 `InvalidBucketState`. 버저닝을 켠 기존 버킷에 `PutObjectLockConfiguration` 을 해도 `InvalidBucketState`(AWS 는 2023 년부터 기존 버킷에도 허용하지만 MinIO 는 아니다). Lock 버킷에 보존 없이 올린 객체는 보통 객체다(`GetObjectRetention` → `NoSuchObjectLockConfiguration`) (`test_object_lock_is_decided_at_bucket_creation`).
- **보존 모드**: PUT 헤더 `x-amz-object-lock-mode`/`-retain-until-date` 또는 `PutObjectRetention`. 보존 정보는 객체 메타데이터(`xl.meta` 의 `x-amz-object-lock-mode`) 로 저장되고 HEAD 에 `ObjectLockMode/RetainUntilDate` 로 나온다.
  - **GOVERNANCE**: 보존 중 버전 삭제·단축은 **루트라도** `InvalidRequest "Object is WORM protected"`. `BypassGovernanceRetention=True`(헤더) 를 주면 단축/삭제 가능. IAM 사용자는 `s3:BypassGovernanceRetention` 권한도 필요(07장) (`test_governance_blocks_until_bypassed`).
  - **COMPLIANCE**: bypass 헤더를 줘도, 루트여도 거부. 모드 변경(→GOVERNANCE) 도 거부. **연장만** 가능하고 기간이 지나면 보통 객체처럼 지워진다 (`test_compliance_cannot_be_bypassed_only_extended`). 규제 보관용 — 잘못 걸면 그 기간 동안 디스크를 비울 수 없다.
- **무엇이 막히고 무엇이 되나**: 막히는 것 = `DeleteObject(VersionId)`, 보존 단축. 되는 것 = 버전 없는 `DeleteObject`(delete marker 가 올라가 목록에서 사라지지만 버전은 남는다), 같은 키에 새 PUT(새 버전, 보존은 새 버전에 안 붙는다). 즉 "보이지 않게" 는 할 수 있어도 "없애는" 것은 못 한다.
- **Legal hold**: 기간 없는 ON/OFF 플래그. 보존과 독립이고 bypass 로도 안 풀리며 `OFF`(`mc legalhold clear`) 해야 지울 수 있다 (`test_legal_hold_is_independent_of_retention`). 소송 보존처럼 "언제 끝날지 모르는" 잠금에 쓴다.
- **기본 보존 규칙**: `PutObjectLockConfiguration(Rule.DefaultRetention{Mode, Days|Years})`. 헤더 없이 올린 새 객체에 자동으로 붙고(Days 1 → 24h), 요청 헤더가 있으면 그것이 우선한다. Days 와 Years 를 같이 주면 `InvalidArgument`. 규칙을 지워도 이미 붙은 보존은 남는다 (`test_default_retention_applies_to_new_objects`).
- **정리**: 보존 중 버전이 있으면 `DeleteBucket` 은 `BucketNotEmpty`. GOVERNANCE 는 bypass 로 지우고(`conftest.purge_bucket` 이 `BypassGovernanceRetention=True` 로 `DeleteObjects`), COMPLIANCE/legal hold 는 만료/해제를 기다릴 수밖에 없다. 테스트는 보존을 초 단위로 짧게 준다.

## 헷갈렸던 점 / 함정
- 루트 계정이면 GOVERNANCE 를 자동으로 우회할 줄 알았다. 권한이 있어도 **헤더를 명시** 해야 한다. 실수로 지우는 것을 막는 장치.
- `RetainUntilDate` 는 미래 시각이면 초 단위도 받는다(AWS 콘솔은 일 단위만 보여 준다). 테스트에선 12초짜리 COMPLIANCE 로 만료를 본다.
- mc: `mc retention set/info/clear`, `mc legalhold set/clear/info`. `--default` 로 버킷 기본 보존, `--bypass` 로 GOVERNANCE 우회.
- Object Lock 버킷에 복제(12장) 를 걸면 보존 메타데이터도 함께 복제되고 대상도 Lock 버킷이어야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 루트 계정은 GOVERNANCE 보존을 헤더 없이도 무시하고 버전을 지울 수 있다.
  **실제**: 루트도 `InvalidRequest "WORM protected"`. `BypassGovernanceRetention=True` 를 명시해야 한다. (`test_governance_blocks_until_bypassed`)
- **오해**: 버저닝이 켜진 기존 버킷엔 나중에 Object Lock 을 켤 수 있다 (AWS 처럼).
  **실제**: MinIO 는 `InvalidBucketState "cannot be enabled on existing buckets"`. 생성 시에만. (`test_object_lock_is_decided_at_bucket_creation`)

## 대응 테스트
- [tests/test_05_object_lock.py](../tests/test_05_object_lock.py)

## 참고
- S3 Object Lock 개요/모드/legal hold: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html , https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-overview.html
- PutObjectRetention / bypass: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectRetention.html
- MinIO Object Lock(아카이브 문서): https://github.com/minio/docs/blob/main/source/administration/object-management/object-retention.rst , 소스 README: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/retention/README.md
- mc retention / legalhold: https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-retention-set.rst
