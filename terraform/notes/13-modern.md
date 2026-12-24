# 13. 최신 기능 — ephemeral / write-only / store / action / list·query

**한 줄 요약**: 1.10~1.16 의 새 기능은 한 줄로 "state 에 남기지 않을 값(ephemeral, write-only)과, 남길 값(`store`)을 구분하고, CRUD 밖의 일(action)과 state 밖의 인프라(list/query)를 다루는 문법" 이다.

## 핵심 개념
- **ephemeral 변수** (1.10, `variable { ephemeral = true }`): 값이 plan 파일에도 state 에도 안 남는다. 쓸 수 있는 곳은 **ephemeral 컨텍스트**뿐 — write-only 인자, provider 설정, ephemeral 리소스 인자, 다른 ephemeral 값, 자식 모듈의 `ephemeral = true` 출력. 일반 리소스 인자에 넣으면 "Invalid use of ephemeral value".
- **ephemeral 리소스** (1.10, `ephemeral "random_password" "db" {}`): plan/apply 동안만 열리고(open → renew → close) state 에 저장되지 않는다. `plan -json` 의 `resource_changes` 에도 없다. 매 실행마다 **새 값**이 만들어지므로 그 자체로는 안정적이지 않다. AWS 에서는 `aws_secretsmanager_secret_version`(읽기), `aws_secretsmanager_random_password` 등.
- **write-only 인자** (1.11, `secret_string_wo` + `secret_string_wo_version`): 프로바이더가 값을 받아 쓰기만 하고 state 에는 `has_secret_string_wo = true` 와 `_wo_version` 만 남는다. plan JSON 의 `after` 도 `null`. 값이 바뀌어도 Terraform 은 모르므로(비교 대상이 없음) **`_wo_version` 을 올려야** 다시 쓴다. 이 리소스에서는 version 변경이 update 가 아니라 **replace**(새 버전 생성) 다.
- **`terraform_data` `store` 블록** (1.16): ephemeral/민감 값을 "이번 apply 때 값" 으로 state 에 **의도적으로** 저장한다. `store { input, sensitive = true, version }` → `store.sensitive_output`. `version` 이 같으면 input 이 바뀌어도(매번 새 random) 다시 안 쓴다. ephemeral random 비밀번호를 "한 번 만들고 계속 쓰는" 패턴.
- **ephemeral 로 읽어 write-only 로 쓰기**: `ephemeral.aws_secretsmanager_secret_version.db_read.secret_string` → 다른 `secret_string_wo`. 비밀이 plan/state 어디에도 평문으로 남지 않고 복사된다.
- **action** (1.14): 프로바이더가 정의한 일회성 작업(`aws_sns_publish`, `aws_lambda_invoke`, `aws_dynamodb_create_backup` …). `action "타입" "이름" { config {} }` 를 선언하고 리소스의 `lifecycle { action_trigger { events = [after_create, after_update], actions = [action.x.y] } }` 로 건다. plan 에 "Actions: 1 to invoke" 로 보이고 apply 로그에 `Action started/complete`. 변경 없이 실행만 하려면 `apply -invoke=action.x.y`. 1.16 부터 `on_failure = halt|taint|continue`, `before_destroy/after_destroy`.
- **list 리소스 + `terraform query`** (1.14): `*.tfquery.hcl` 에 `list "aws_iam_role" "all" { provider = aws }` 를 두면 `terraform query` 가 **state 와 무관하게** 기존 객체를 나열한다. `-generate-config-out=파일` 로 `import` 블록 + 리소스 초안을 만들어 06장 import 로 이어진다 (기존 인프라 흡수 워크플로).

## 헷갈렸던 점 / 함정
- ephemeral 리소스는 매번 새로 열리므로 `random_password` 는 **매 plan 마다 다른 값**이다. 그런데도 두 번째 plan 이 no-op 인 이유는 write-only 는 비교하지 않고 `store` 는 version 으로 게이트하기 때문. version 을 안 올리면 비밀은 영원히 첫 값이다.
- `-invoke` 의 plan 은 "refresh-only plan" 처럼 출력되며 리소스 변경은 0, 액션만 1.
- list 리소스는 프로바이더마다 아직 소수(beta). 이름이 리소스와 같아도 `list` 블록은 `.tfquery.hcl` 에만 쓸 수 있다.
- moto 의 SNS→SQS 전달은 `raw_message_delivery = true` 로 본문만 받게 했다. 큐 정책에 `sns.amazonaws.com` 의 `sqs:SendMessage` 허용이 필요하다.

## 오해 → 실제
- **오해**: `secret_string_wo_version` 을 올리면 `aws_secretsmanager_secret_version` 이 in-place update 된다.
  **실제**: `delete`+`create`(replace). Secrets Manager 의 "버전" 자체가 불변이라 새 버전 객체를 만든다. (`test_bumping_wo_version_rotates_and_triggers_action`)
- (맞은 예측: 값이 state/plan 에 없음 + 실제로는 써짐, store 보존과 version 게이트, ephemeral 변수 오용 오류, action → SNS → SQS 와 `-invoke`, query 로 role 나열)

## 대응 테스트
- [tests/test_13_modern.py](../tests/test_13_modern.py) / 실습 파일 [configs/13-modern](../configs/13-modern) (`roles.tfquery.hcl`, moto, 약 2분 30초)

## 참고
- ephemeral 값/리소스: https://developer.hashicorp.com/terraform/language/resources/ephemeral , write-only: https://developer.hashicorp.com/terraform/language/resources/ephemeral/write-only
- `terraform_data` store: https://developer.hashicorp.com/terraform/language/resources/terraform-data
- action: https://developer.hashicorp.com/terraform/language/resources/actions , `aws_sns_publish`: https://registry.terraform.io/providers/hashicorp/aws/latest/docs/actions/sns_publish
- list/query: https://developer.hashicorp.com/terraform/cli/commands/query , `aws_iam_role` list: https://registry.terraform.io/providers/hashicorp/aws/latest/docs/list-resources/iam_role
- Terraform 1.14~1.17 변경 로그: https://github.com/hashicorp/terraform/blob/main/CHANGELOG.md
