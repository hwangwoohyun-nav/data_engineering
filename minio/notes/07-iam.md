# 07. IAM: 사용자·그룹·정책·서비스 계정

**한 줄 요약**: MinIO 의 접근 제어는 **루트 계정**(환경 변수, IAM 목록에 없음) 아래에 **IAM 사용자/그룹** 을 두고 **정책 JSON**(Action/Resource/Condition, AWS 문법 + `admin:*` 동작) 을 붙이는 구조다. 정책이 없으면 전부 거부, 명시 Deny 는 어떤 Allow 보다 세고, `${aws:username}` 같은 변수로 "자기 홈만" 을 표현한다. **서비스 계정** 은 사용자에 딸린 장기 키로 부모 권한을 상속하며 인라인 정책은 **교집합** 으로만 좁힐 수 있다. 루트의 서비스 계정은 admin 권한을 그대로 갖는다.

## 핵심 개념
- **내장 정책**: `readonly`(GetBucketLocation/GetObject 만 — ListBucket 이 없어 키를 알아야 읽는다), `readwrite`(`s3:*`), `writeonly`, `diagnostics`(`admin:ServerInfo/Prometheus/…`), `consoleAdmin`(`admin:*` + `s3:*` + `kms:*`). `admin:` 동작은 MinIO 확장 네임스페이스로 `mc admin` API 를 다룬다 (`test_builtin_policies_and_user_without_policy`).
- **사용자**: `mc admin user add <alias> <access> <secret>`. 정책을 붙이기 전엔 `AccessDenied`(기본 deny). IAM 데이터는 `.minio.sys/config/iam/{users,groups,policies,policydb,service-accounts}/…` 에 **객체(xl.meta)** 로 저장된다 — 별도 DB 가 없고, 분산 모드에선 다른 메타데이터와 같이 erasure 코딩된다.
- **정책 JSON** (`test_policy_document_variables_and_deny`): AWS 와 같은 `Version/Statement/Effect/Action/Resource/Condition`. 버킷 수준 동작(`s3:ListBucket`) 은 `arn:aws:s3:::bucket`, 객체 수준(`s3:GetObject`) 은 `arn:aws:s3:::bucket/key*`. `${aws:username}` 은 요청자 이름(서비스 계정이면 **부모** 이름) 으로 치환된다. 평가는 **명시 Deny > Allow > 기본 Deny** 이고 사용자 정책과 그룹 정책은 합쳐서 본다(그룹이 readwrite 를 줘도 사용자 정책의 Deny 가 이긴다). 변경은 즉시 반영(캐시 없음). 정책은 버전이 없어 같은 이름으로 `create` 하면 교체된다. `mc admin policy attach/detach --user|--group`, `mc admin policy entities --policy` 로 매핑을 본다.
- **ListBuckets 의 MinIO 동작**: `s3:ListAllMyBuckets` 가 없어도 거부하지 않고 **접근 권한이 있는 버킷만 걸러서** 돌려준다(AWS 는 AccessDenied). 콘솔/도구가 "내 버킷 목록" 을 보여 주기 위한 확장.
- **그룹**: `mc admin group add <alias> <group> <user…>` 로 만들면서 멤버를 넣고, 정책은 그룹에 붙인다. 멤버에서 빼면 그 정책이 바로 빠진다. `mc admin user info` 의 `memberOf` 에 그룹과 그룹 정책이 보인다.
- **서비스 계정** (`test_service_accounts_are_bounded_by_parent`): `mc admin user svcacct add <alias> <parent> --access-key --secret-key [--policy file] [--expiry]`. 기본은 부모와 같은 권한, 만료 없음(`expiration 1970-01-01`). `--policy` 는 **부모 권한 ∩ 인라인 정책** — `s3:*` 를 줘도 부모가 못 하는 것은 못 하고, `GetObject` 만 주면 그만큼만 된다. IAM 사용자 목록엔 안 나오고 `svcacct ls <parent>`/`info` 로 본다. 애플리케이션(Spark/Trino/Airflow) 에 주는 키는 사용자 비밀번호가 아니라 서비스 계정이어야 한다: 회수(`svcacct rm`)·만료·정책 축소가 되기 때문.
- **비활성화/삭제** (`test_disable_user_disables_service_accounts`): `mc admin user disable` 하면 그 사용자 키는 `InvalidAccessKeyId`(없는 키처럼), 딸린 서비스 계정은 `AccessDenied`. `enable` 로 복구. 사용자를 지우면 서비스 계정도 함께 사라진다.
- **루트 서비스 계정** (`test_root_service_account_is_admin`): 루트(`MINIO_ROOT_USER`) 로 만든 서비스 계정은 `mc admin` 까지 전부 된다. 루트 키를 설정 파일에 뿌리는 대신 이것을 쓰고 필요하면 회수한다. `api root_access=off`(00장) 로 루트의 API 접근 자체를 끌 수도 있다.

## 헷갈렸던 점 / 함정
- 정책 파일은 **mc 가 도는 컨테이너 안** 에 있어야 한다. 테스트는 `docker exec -i … cat > /tmp/x.json` 으로 넣는다(`conftest.container_file`/`policy_create`).
- `readonly` 를 붙였는데 `mc ls` 가 안 된다 — ListBucket 이 없어서다. 목록까지 주려면 `s3:ListBucket` 을 더한 정책을 만든다.
- 서비스 계정에 넓은 정책을 줘서 권한을 "올리려" 하면 조용히 거부만 난다. 부모를 바꾸거나 다른 사용자로 만든다.
- 사용 중인 정책을 `policy rm` 하면 매핑이 남아 혼란스럽다. 먼저 detach.
- 비밀번호(secret key) 는 8~40자. 서비스 계정 access key 는 3자 이상.

## 오해 → 실제 (테스트로 확인)
- **오해**: `s3:ListAllMyBuckets` 가 없으면 ListBuckets 가 AccessDenied 다 (AWS 처럼).
  **실제**: MinIO 는 허용된 버킷만 걸러서 200 으로 준다. (`test_policy_document_variables_and_deny`)
- **오해**: 비활성화된 사용자는 AccessDenied 를 받는다.
  **실제**: 사용자 자신은 `InvalidAccessKeyId`(없는 키 취급), 딸린 서비스 계정은 `AccessDenied` 로 다르다. (`test_disable_user_disables_service_accounts`)

## 대응 테스트
- [tests/test_07_iam.py](../tests/test_07_iam.py)

## 참고
- MinIO IAM/정책(아카이브 문서): https://github.com/minio/docs/blob/main/source/administration/identity-access-management/policy-based-access-control.rst , 내장 정책: https://github.com/minio/docs/blob/main/source/administration/identity-access-management/policy-based-access-control.rst#built-in-policies
- 서비스 계정: https://github.com/minio/docs/blob/main/source/administration/identity-access-management/minio-user-management.rst
- 정책 변수/Condition(AWS 문법): https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_variables.html , 평가 로직: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html
- mc admin user/group/policy: https://github.com/minio/docs/tree/main/source/reference/minio-mc-admin
- 정책 평가 소스: https://github.com/minio/minio/tree/RELEASE.2025-10-15T17-29-55Z/internal/bucket/policy , https://github.com/minio/pkg/tree/main/policy
