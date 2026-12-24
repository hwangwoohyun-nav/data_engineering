# 12. 운영 패턴

**한 줄 요약**: 자동화의 뼈대는 "`plan -out` 으로 계획을 파일에 고정 → 검토 → 같은 파일을 `apply`" 이고, 환경은 tfvars/디렉터리/workspace 로 나눈다. plan 파일과 state 에는 민감값이 평문으로 들어가므로 둘 다 비밀로 다룬다.

## 핵심 개념
- **환경 분리**: (1) `envs/dev.tfvars`, `envs/prod.tfvars` + `-var-file` (같은 코드, 다른 값, state 는 같은 백엔드 키 → 보통 workspace 와 조합), (2) workspace(07장), (3) 환경별 디렉터리(코드 중복 대신 모듈 호출만 두는 방식, state 완전 분리). 이 장은 (1).
- **plan 파일**: `plan -out=tfplan` 은 zip(계획 `tfplan`, 당시 state `tfstate`/`tfstate-prev`, 설정 스냅샷 `tfconfig/`, lock 파일). `apply tfplan` 은 변수도 승인 프롬프트도 없이 **그 계획 그대로** 적용한다. 그 사이 state 가 바뀌면 "Saved plan is stale". `show -json tfplan` 으로 리뷰/정책 검사에 쓴다(`variables` 에 민감 변수값이 평문!).
- **종료 코드**: `plan -detailed-exitcode` → 0 변경 없음 / 1 오류 / 2 변경 있음. CI 에서 "drift 감지" 나 "변경 있을 때만 승인 단계" 분기에 쓴다.
- **`-target=주소`**: 대상과 그 의존성만 계획/적용. 항상 "Resource targeting is in effect" 경고. 장애 복구용이지 일상 도구가 아니다(나머지 drift 를 숨긴다).
- **`-parallelism=N`** (기본 10): 의존성 없는 노드를 동시에 처리한다. 2초짜리 3개가 기본은 ~2초, `-parallelism=1` 이면 ~6초. API rate limit 에 걸리면 낮춘다.
- **자동화 환경변수/플래그**: `TF_IN_AUTOMATION=1`(안내문 억제), `-input=false`/`TF_INPUT=0`(프롬프트 대신 오류), `-auto-approve`, `-no-color`. `apply -json`/`plan -json` 은 **JSON 라인 스트림**(`type`: version → refresh_* → planned_change → change_summary → apply_* → outputs) 으로 파싱하기 쉽다.
- **로그**: `TF_LOG=TRACE|DEBUG|INFO|WARN|ERROR`, `TF_LOG_PATH=파일`. 프로바이더 플러그인 기동/RPC 까지 보인다. `TF_LOG_PROVIDER`/`TF_LOG_CORE` 로 분리 가능.
- **민감값**: `sensitive` 는 사람용 출력만 가린다(`(sensitive value)`). state 파일, plan 파일, `show -json` 의 `values` 는 평문이고 `sensitive_values` 로 "어느 속성이 민감한지" 만 표시한다. 그래서 state 저장소 암호화/접근 제어, plan 파일 아티팩트 보호가 필수. 값을 아예 안 남기려면 13장 ephemeral/write-only.

## 헷갈렸던 점 / 함정
- `terraform_data` 의 `input` 을 바꾸면 update 라 provisioner 가 다시 돌지 않는다(create 때만). 병렬 실험에서 두 번째 apply 가 0.1초에 끝나 당황했다 → 지우고 다시 만들어 측정.
- plan 파일은 설정 스냅샷을 품고 있어 적용 시 작업 디렉터리의 `.tf` 가 바뀌어도 그 스냅샷으로 적용한다. 대신 lock 파일/프로바이더는 맞아야 한다.
- `-detailed-exitcode` 없이는 변경이 있어도 0 이라 CI 분기가 안 된다 (01장).

## 오해 → 실제
- (예측 6개 모두 맞음: plan 파일 zip + stale, `-target` 경고와 범위, 병렬 vs 직렬 시간, TF_LOG 파일, state 평문, JSON 라인 UI). 추가로 확인: plan 파일 `variables` 에도 민감 변수값이 평문으로 들어간다.

## 대응 테스트
- [tests/test_12_operations.py](../tests/test_12_operations.py) / 실습 파일 [configs/12-operations](../configs/12-operations) (`envs/*.tfvars`)

## 참고
- 자동화에서 Terraform 실행: https://developer.hashicorp.com/terraform/tutorials/automation/automate-terraform
- plan 옵션(`-out`, `-detailed-exitcode`, `-target`, `-parallelism`): https://developer.hashicorp.com/terraform/cli/commands/plan
- 기계 판독 UI(`-json`): https://developer.hashicorp.com/terraform/internals/machine-readable-ui
- 환경변수(`TF_LOG`, `TF_INPUT`, `TF_IN_AUTOMATION`): https://developer.hashicorp.com/terraform/cli/config/environment-variables
- state 의 민감 데이터: https://developer.hashicorp.com/terraform/language/state/sensitive-data
