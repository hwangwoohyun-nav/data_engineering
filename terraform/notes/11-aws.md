# 11. AWS 프로바이더 (moto)

**한 줄 요약**: AWS 프로바이더는 "리소스 하나 = API 객체 하나" 로 잘게 쪼개져 있고(버킷 / 버전관리 / 알림 / 정책이 전부 별개 리소스), `data "aws_iam_policy_document"` 처럼 API 호출 없이 JSON 만 만드는 데이터 소스와 `default_tags` 로 반복을 줄인다. 실제 계정 대신 moto 서버에 붙여도 provider 블록은 `skip_*` 몇 줄만 다르다.

## 핵심 개념
- **mock 에 붙이기**: 자격 증명/엔드포인트는 SDK 환경변수(`AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID=test` ...). provider 블록엔 `skip_credentials_validation`, `skip_metadata_api_check`, `skip_region_validation`, `s3_use_path_style` 만 더한다. `data "aws_caller_identity"` 는 moto 의 고정 계정 `123456789012` 를 돌려준다.
- **`default_tags`**: provider 수준 태그가 모든 리소스의 `tags_all` 에 합쳐진다. 두 번째 plan 에서 drift 를 만들지 않는다.
- **S3**: `aws_s3_bucket`(이름은 ForceNew → 바꾸면 replace 가 object/versioning/notification 까지 연쇄), `aws_s3_bucket_versioning`, `aws_s3_bucket_notification`(큐로 `s3:ObjectCreated:*`, `filter_prefix`), `aws_s3_object`(`source` + `etag = filemd5()` 로 파일이 바뀌면 in-place update). `force_destroy = true` 가 없으면 객체/버전이 남은 버킷은 destroy 가 실패한다.
- **SQS + 정책**: 큐가 S3 의 메시지를 받으려면 `aws_sqs_queue_policy` 로 `s3.amazonaws.com` 에 `sqs:SendMessage` 를 허용(`aws:SourceArn` 조건). 알림 리소스는 정책 뒤에 만들어져야 하므로 `depends_on`. 이벤트 메시지의 객체 키는 **URL 인코딩**되어 온다(`unquote_plus` 필요; moto 는 `/` 까지 `%2F`, 실제 S3 는 공백→`+` 수준).
- **IAM**: `data "aws_iam_policy_document"` 는 HCL → 정책 JSON 변환만 한다(`Read complete after 0s`). `aws_iam_role`(assume policy) + `aws_iam_role_policy`(inline).
- **DynamoDB**: `hash_key`/`range_key` 와 `attribute` 블록은 키에 쓰는 속성만 선언한다(스키마리스).
- **느린 리소스**: SQS 큐 생성/정책/삭제가 각 25초 — 프로바이더가 전파 대기(consistency) 를 하기 때문. apply 전체 ~50초, destroy ~30초.

## 헷갈렸던 점 / 함정
- **프로바이더 6.23+ 는 S3 버킷 태그를 S3 Control API(`https://<계정ID>.<호스트>/v20180820/tags/...`) 로 읽는다.** `123456789012.127.0.0.1` 은 DNS 가 없고, Go 바이너리는 `/etc/hosts` 밖 이름을 못 풀어 "no such host". 폴백은 `AccessDenied`/`MethodNotAllowed` 일 때만(6.76 에서 넓어짐). 그래서 이 장은 `~> 6.22.0` 으로 고정했다. 실제 AWS 에서는 문제없다.
- 엔드포인트는 `127.0.0.1` 로 둔다. `localhost` 도 Go 리졸버는 서브도메인을 못 푼다(glibc 는 푼다).
- `aws_s3_bucket_notification` 은 버킷당 하나다. 여러 큐/람다는 한 리소스 안에 블록으로 나열한다.
- 버킷 이름은 전역 유일이라 계정 ID 를 섞는 관례가 있다 (`${project}-raw-${account_id}`).

## 오해 → 실제
- **오해**: 최신 프로바이더(6.75)를 그냥 쓰면 된다.
  **실제**: S3 Control 태그 조회가 mock 에서 DNS 오류로 실패해 버킷을 만들 수 없었다. 변경 로그로 원인을 찾아 6.22 로 고정. (노트의 함정 참고, 수동 확인)
- **오해**: S3 이벤트의 키는 평문이다.
  **실제**: URL 인코딩된다. `new file.csv` → `new+file.csv`(moto 는 `landing%2Fnew+file.csv`). (`test_s3_event_lands_in_sqs_with_url_encoded_key`)
- (맞은 예측: 계정 123456789012, default_tags 무 drift, etag 변경은 in-place update, 이름 변경은 연쇄 replace)

## 대응 테스트
- [tests/test_11_aws.py](../tests/test_11_aws.py) / 실습 파일 [configs/11-aws](../configs/11-aws) (moto 서버는 `conftest.moto` 픽스처가 띄운다, 약 1분 40초)

## 참고
- AWS 프로바이더 설정(`skip_*`, `default_tags`, 엔드포인트): https://registry.terraform.io/providers/hashicorp/aws/latest/docs
- `aws_s3_bucket`: https://registry.terraform.io/providers/hashicorp/aws/latest/docs/resources/s3_bucket , 알림: https://registry.terraform.io/providers/hashicorp/aws/latest/docs/resources/s3_bucket_notification
- `aws_iam_policy_document`: https://registry.terraform.io/providers/hashicorp/aws/latest/docs/data-sources/iam_policy_document
- 프로바이더 변경 로그 (6.23 S3 Control 태깅): https://github.com/hashicorp/terraform-provider-aws/blob/main/CHANGELOG.md
- moto 서버 모드: https://docs.getmoto.org/en/latest/docs/server_mode.html
