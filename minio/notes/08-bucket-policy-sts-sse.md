# 08. 버킷 정책·STS·서버 측 암호화

**한 줄 요약**: MinIO 의 **버킷 정책은 익명(서명 없는) 요청에만** 평가된다. 인증된 사용자는 IAM 정책만 보고, 루트는 아무 정책도 안 본다 — AWS 처럼 "버킷 정책으로 특정 IAM 사용자에게 권한 주기/Deny 로 막기" 는 통하지 않는다. **STS AssumeRole** 은 "내 키로 만료 있는 임시 키 발급" 이며 세션 정책으로 좁힐 수 있고 부모 상태를 그대로 따른다. **SSE-S3/SSE-KMS** 는 서버가 KMS 키(여기선 `MINIO_KMS_SECRET_KEY` 정적 키) 로 객체 키를 봉인해 xl.meta 에 두고 읽기는 투명하다. **SSE-C** 는 클라이언트 키라 TLS 에서만 되고 서버는 키를 저장하지 않는다.

## 핵심 개념
- **버킷 정책 = 익명 접근 제어** (`test_bucket_policy_for_anonymous_access`, `test_bucket_policy_applies_only_to_anonymous_requests`): `Principal: {"AWS": ["*"]}` 로 쓴다. 소스 `authorizeRequest` 는 `AccessKey == ""` 일 때만 `PolicySys` 를 보고, 아니면 `IAMSys.IsAllowed` 만 본다. 그래서 `Principal: arn:aws:iam::*:user/x` 는 받아들여지지만 효과가 없고, 버킷 정책의 Deny 는 IAM 으로 허용된 사용자/루트를 못 막는다. 익명 정책 안에서는 Deny > Allow 가 정상 동작한다. `Condition` 도 지원한다(`s3:prefix` 는 요청의 `prefix` 파라미터와 **정확히** 비교: `dl` 은 통과, `dl/` 은 거부).
- **mc anonymous**: `mc anonymous set download|upload|public|none <alias/bucket[/prefix]>` 는 기존 정책에 해당 prefix 의 문장을 **합친다**(GetObject + GetBucketLocation + `s3:prefix` 조건부 ListBucket). `mc anonymous get` 은 `custom` 처럼 요약만 준다. `GetBucketPolicyStatus` 는 MinIO 에선 항상 `IsPublic: false` 라 공개 여부 판단에 못 쓴다 — 정책을 직접 읽는다.
- **STS AssumeRole** (`test_sts_assume_role_issues_temporary_credentials`): `boto3.client("sts", endpoint=MinIO)` 로 **사용자 자신의 키** 로 호출. `RoleArn` 은 형식만 맞으면 무시(`AssumedRoleUser.Arn` 빈 값), `DurationSeconds` 900초~. 응답의 `SessionToken` 은 JWT 이고 `parent` 클레임에 원래 사용자가 들어 있다. 임시 키는 토큰 없이 쓰면 `InvalidTokenId`, IAM 사용자 목록에 없고(`user info` 실패), **부모의 현재 정책/상태** 를 따라간다(부모 disable → AccessDenied, 부모가 readonly 가 되면 임시 키도 readonly). `Policy` 파라미터(세션 정책) 는 부모 권한과 교집합. 루트도 AssumeRole 이 되고(AWS 는 불가) `GetCallerIdentity` 는 미지원(`InvalidParameterValue`). 다른 STS 흐름(AssumeRoleWithWebIdentity/LDAP/ClientGrants) 은 외부 IdP 가 필요해 여기선 다루지 않았다.
- **서버 측 암호화 세 가지** (`test_sse_s3_and_sse_kms_with_static_kms_key`, `test_sse_c_over_tls`):

  | 방식 | 요청 | 키 보관 | ETag | 비고 |
  |---|---|---|---|---|
  | SSE-S3 (`AES256`) | 헤더 하나 | 서버: 객체 키(DEK) 를 KMS 기본 키로 봉인해 xl.meta `MetaSys` 에 | 평문 md5 그대로 | 버킷 기본 암호화로 자동 적용 가능 |
  | SSE-KMS (`aws:kms` + 키 id) | 키 id 지정(생략 시 기본 키) | 서버: 지정 KMS 키로 봉인 | 평문 md5 | 없는 키는 `kms:KeyNotFound`, 정적 키 KMS 라 `kms key create` 는 실패 |
  | SSE-C | 요청마다 32바이트 키 + MD5 헤더 | **저장 안 함**: GET/HEAD/COPY 때도 같은 키 필요 | md5 아님 | **TLS 전용**(HTTP 면 `InvalidRequest`), 키 없이 GET 은 400 `InvalidRequest`, 틀린 키는 `AccessDenied` |

  디스크의 `part.1` 은 세 경우 모두 암호문이고 평문보다 조금 크다(청크마다 인증 태그). 복사는 원본 키로 풀고 새 방식으로 다시 잠글 수 있다(SSE-C → SSE-S3). 목록(ListObjects) 에는 키 없이 보인다. presigned URL 도 SSE-S3 객체는 그대로 된다.
- **KMS**: 이 서버는 `MINIO_KMS_SECRET_KEY=learn-key:<base64 32바이트>` 로 단일 정적 키를 쓴다(학습/개발용; 운영은 KES/Vault). `mc admin kms key status` 로 확인. 키 이름이 `SSEKMSKeyId` 에 `arn:aws:kms:learn-key` 로 돌아온다. 이 키를 잃으면 SSE-S3/KMS 객체 전부를 못 읽는다(IAM 설정도 이 키로 암호화돼 있다).
- **버킷 기본 암호화**: `PutBucketEncryption`(`mc encrypt set sse-s3|sse-kms`) 이후 헤더 없이 올린 객체도 암호화된다. 멀티파트도 적용된다. 설정 전엔 `ServerSideEncryptionConfigurationNotFoundError`.
- **TLS 노드(profile tls)**: `--certs-dir` 안의 `public.crt`/`private.key` 로 HTTPS 가 켜진다. 자체 서명이라 클라이언트는 CA 를 줘야 한다(boto3 `verify=`, requests `verify=`, mc 는 `--insecure` 또는 `~/.mc/certs/CAs/`). `conftest.ensure_alias` 가 TLS 컨테이너엔 CA 를 넣는다.

## 헷갈렸던 점 / 함정
- `MINIO_CERTS_DIR` 환경 변수는 안 먹었다. `--certs-dir /certs` 를 전역 플래그로(`server` 앞에) 줘야 했고, 그 디렉터리에 `CAs/` 를 만들 수 있어야 한다(읽기 전용 마운트면 HTTP 로 뜬다, 오류 없이).
- 버킷 정책 테스트에서 `err(...) and "OK"` 처럼 오류 튜플도 truthy 인 헬퍼를 썼다가 "IAM 사용자에게 버킷 정책이 먹는다" 고 잘못 읽었다. 소스를 읽고 다시 확인해 바로잡았다 — 동작 확인은 반드시 코드(assert) 로.
- SSE 테스트의 본문은 128 KiB 보다 커야 `part.1` 이 생긴다(작으면 xl.meta 에 인라인).
- SSE-C 키를 잃으면 서버도 못 푼다. 메타데이터만 남은 객체가 된다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 버킷 정책에 `Principal: arn:aws:iam::*:user/<name>` 을 쓰면 그 IAM 사용자에게 권한이 생기고, 버킷 정책의 Deny 는 IAM Allow 보다 세다 (AWS 평가 규칙).
  **실제**: 버킷 정책은 익명 요청에만 평가된다. 사용자 지목은 무효, Deny 도 IAM 으로 허용된 사용자와 루트를 못 막는다. (`test_bucket_policy_applies_only_to_anonymous_requests`)
- **오해**: 버킷 전체를 `*` 에게 GetObject 로 열면 `GetBucketPolicyStatus` 가 `IsPublic: true` 다.
  **실제**: MinIO 는 항상 `false` 다. (`test_bucket_policy_for_anonymous_access`)
- **오해**: 루트는 AssumeRole 을 못 한다(AWS 처럼).
  **실제**: 된다. 반면 `GetCallerIdentity` 는 미지원. (`test_sts_assume_role_issues_temporary_credentials`)
- **오해**: SSE-C 객체의 ETag 도 평문 md5 다.
  **실제**: SSE-S3/KMS 는 평문 md5 를 돌려주지만 SSE-C 는 다른 값이다. (`test_sse_c_over_tls`)
- **오해**: SSE-C 로 올린 객체를 키 없이 HEAD 하면 `AccessDenied` 다.
  **실제**: GET/HEAD 모두 400 (`InvalidRequest`: 암호화 파라미터가 필요하다는 뜻). 틀린 키일 때만 `AccessDenied`. (`test_sse_c_over_tls`)

## 대응 테스트
- [tests/test_08_bucket_policy_sts_sse.py](../tests/test_08_bucket_policy_sts_sse.py) (SSE-C 테스트는 `scripts/up.sh --profile tls`, 없으면 skip)

## 참고
- 인가 소스: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/auth-handler.go (`authorizeRequest`), https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/iam.go (`IsAllowed`)
- 버킷 정책/익명 접근(아카이브 문서): https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-anonymous-set.rst
- STS AssumeRole: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/sts/assume-role.md , 전체 STS: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/sts/README.md
- 암호화: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/security/README.md , KMS 설정: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/kms/README.md
- TLS: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/tls/README.md
- S3 SSE-C 규격: https://docs.aws.amazon.com/AmazonS3/latest/userguide/ServerSideEncryptionCustomerKeys.html
