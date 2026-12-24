# 07. 백엔드와 원격 상태

**한 줄 요약**: 백엔드는 "state 를 어디에 두고 어떻게 잠그나" 다. `s3` 백엔드는 state 객체 + 조건부 PutObject 로 만드는 `.tflock` 객체로 동작하고, workspace 는 키 앞에 `env:/<이름>/` 을 붙인 별도 state 다. 백엔드 설정을 바꾸면 `init -migrate-state`(복사) 또는 `-reconfigure`(그냥 새 위치) 를 골라야 한다.

## 핵심 개념
- **`backend "s3" {}` 부분 설정**: 백엔드 블록에는 변수/표현식을 못 쓴다("Variables not allowed"). 환경마다 다른 값은 `init -backend-config=key=value` 또는 `-backend-config=파일.hcl` 로 준다. 엔드포인트/자격 증명은 AWS SDK 환경변수(`AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID` ...) 를 읽는다. 이 레포는 moto 서버를 그렇게 가리킨다.
- **init 의 산출물**: `.terraform/terraform.tfstate` 는 **백엔드 설정 메타데이터** 다(실제 state 아님). 실제 state 는 `s3://bucket/key` 에만 있고 로컬 `terraform.tfstate` 는 생기지 않는다. `state pull` 로 원격 JSON 을 그대로 받을 수 있다.
- **잠금 `use_lockfile = true`** (1.10+, DynamoDB 테이블 불필요): 작업 중 `key.tflock` 객체를 `If-None-Match` 조건부 PutObject 로 만든다. 이미 있으면 `PreconditionFailed` → "Error acquiring the state lock". 끝나면 지운다.
- **workspace**: `workspace new/select/list [-json]/delete`. 현재 이름은 `.terraform/environment` 와 `terraform.workspace` 표현식. s3 키는 `env:/<이름>/<key>` (default 는 접두어 없음). 비어 있지 않은 workspace 삭제는 오류, `-force` 면 state 만 지워 리소스가 **고아**가 된다.
- **`terraform_remote_state`**: 다른 설정의 **출력값만** 읽는 data source(`outputs.<이름>`). 백엔드 종류와 `config` 를 그대로 적는다. 결합이 생기므로 출력 계약을 안정적으로 유지해야 한다.
- **백엔드 변경**: 설정이 바뀐 채 `init` 하면 "Backend configuration changed" 오류. `-migrate-state`(+자동화에선 `-force-copy`) 는 기존 state 를 새 위치로 **복사**(리소스/serial 유지, **lineage 는 새로 발급**), `-reconfigure` 는 복사 없이 새 위치를 쓴다(state 없음 → plan 이 전부 create).
- **로컬 → 원격 마이그레이션**: 백엔드 블록 없이 apply 한 뒤 블록을 추가하고 `init -migrate-state`. 끝나면 로컬 `terraform.tfstate` 는 **0 바이트로 비워지고** 옛 내용은 `terraform.tfstate.backup` 에 남는다.

## 헷갈렸던 점 / 함정
- `-reconfigure` 뒤 `state list` 는 빈 목록이 아니라 "State management commands require a state file" 오류다. 백엔드에 객체가 아직 없기 때문(plan 만으로는 안 생긴다).
- `workspace delete -force` 는 리소스를 지우지 않는다. 지우려면 그 workspace 에서 `destroy` 먼저.
- 부분 설정 값은 `.terraform/terraform.tfstate` 에 평문으로 남는다(자격 증명을 `-backend-config` 로 주면 거기 남는다). 환경변수가 낫다.
- moto 의 state 는 서버 프로세스 메모리에만 있다. 테스트 세션마다 새 서버라서 버킷을 매번 만든다.

## 오해 → 실제
- **오해**: `init -migrate-state` 는 state 를 그대로 복사하므로 lineage 도 같다.
  **실제**: 리소스와 serial 은 복사되지만 lineage 는 새 uuid 다 (`test_migrate_local_state_to_s3`). 옛 lineage 는 backup 파일에만 남는다.
- **오해**: 마이그레이션 뒤 로컬 `terraform.tfstate` 는 손대지 않고 그대로 남는다.
  **실제**: 파일은 남지만 0 바이트로 비워진다. 내용은 `terraform.tfstate.backup` 으로.
- **오해**: `-reconfigure` 로 빈 키를 가리키면 `state list` 가 빈 목록을 돌려준다.
  **실제**: "state 파일이 없다" 오류. 빈 state 와 없는 state 는 다르다. (`test_changing_backend_config_needs_migrate_or_reconfigure`)
- (맞은 예측: 백엔드 블록 변수 금지, "Backend configuration changed", remote_state 로 출력 읽기, 비어 있지 않은 workspace 삭제 오류와 `-force`)

## 대응 테스트
- [tests/test_07_backend.py](../tests/test_07_backend.py) / 실습 파일 [configs/07-backend](../configs/07-backend) (`consumer/` remote_state, `migrate/` 로컬→S3)

## 참고
- 백엔드 설정/부분 설정: https://developer.hashicorp.com/terraform/language/backend
- s3 백엔드 (`use_lockfile`, 엔드포인트, 환경변수): https://developer.hashicorp.com/terraform/language/backend/s3
- workspace: https://developer.hashicorp.com/terraform/language/state/workspaces , CLI: https://developer.hashicorp.com/terraform/cli/workspaces
- terraform_remote_state: https://developer.hashicorp.com/terraform/language/state/remote-state-data
- `init -migrate-state`/`-reconfigure`: https://developer.hashicorp.com/terraform/cli/commands/init#backend-initialization
- moto server: https://docs.getmoto.org/en/latest/docs/server_mode.html
