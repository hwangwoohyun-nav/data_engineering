# 10. 검증과 테스트

**한 줄 요약**: 검증은 단계별로 다르다 — `fmt`(모양) → `validate`(문법/타입, 값 없음) → 변수 `validation`/`precondition`(plan 에서 값으로 검사, 막는다) → `postcondition`(apply 뒤 `self` 로 검사) → `check`(경고만). `terraform test` 는 `.tftest.hcl` 의 run 블록으로 plan/apply 를 실제로 돌려 assert 하고 끝나면 스스로 destroy 한다.

## 핵심 개념
- **`fmt`**: `-check` 는 고칠 파일이 있으면 exit **3** 과 파일 목록, `-diff` 는 차이를 보여 주면서 고친다, `-recursive` 로 하위 모듈까지.
- **`validate`**: 프로바이더 스키마로 문법·타입·참조를 검사한다. 변수 값은 넣지 않으므로 **변수 `validation` 은 평가하지 않는다**(기본값 99 가 범위를 어겨도 통과). 타입이 틀린 기본값(`"one"` 을 number 에)은 잡는다. `-json` 출력 가능. 1.15 부터 backend 블록도 검사.
- **`validation`**(변수 하나) vs **`precondition`**(리소스/데이터/출력의 lifecycle, 여러 값의 조합) — 둘 다 plan 에서 실패하면 **오류**로 막는다. `postcondition` 은 apply 뒤 `self.속성` 으로 결과를 검사하고 실패하면 apply 가 오류로 끝난다(리소스는 만들어진 뒤).
- **`check "이름" { assert {} }`**: 실패해도 **Warning** 만("Check block assertion failed"), plan JSON `checks[].status = "fail"`. 안에 `data` 를 둬 외부 상태(헬스체크 등)를 읽을 수 있지만 plan 시점엔 값을 몰라 `terraform test` 의 plan run 을 깨뜨린다.
- **`terraform test`**: `tests/*.tftest.hcl` 을 모두 실행. `run "이름" { command = plan|apply(기본), variables {}, assert { condition, error_message }, expect_failures = [var.x | 리소스 | check.x] }`. 같은 파일의 run 들은 **state 를 이어받고**(두 번째 run 은 update), 파일이 끝나면 역순 destroy("tearing down"). 작업 디렉터리의 state 파일은 건드리지 않는다. `output.이름` 으로 출력, 리소스 주소로 계획값을 참조한다.
- **`mock_provider "local" {}`**: 프로바이더 호출 없이 computed 속성을 임의 값으로 채운다(파일이 안 생긴다). `override_resource { target, values }` 로 특정 값을 고정. 설정에 적은 인자는 그대로다. 1.17 부터 ephemeral 리소스도 mock 가능.
- 실패 시 exit 1 과 `Failure! N passed, M failed.`; `-filter=파일`, `-verbose`(plan/state 내용 출력), `-junit-xml=파일`(CI 용).

## 헷갈렸던 점 / 함정
- `validate` 통과 ≠ plan 통과. CI 에는 `plan` 까지 넣어야 변수 규칙이 검사된다.
- `check` 는 `terraform test` 안에서는 **실패로 취급**된다(경고가 아님). 기대되는 실패면 `expect_failures = [check.이름]`.
- `command = plan` run 에서 `fileexists(output.x)` 같은 함수는 apply 전이라 의미가 없다. 파일 검사는 apply run 에서.
- `terraform test` 의 apply run 은 **실제 리소스를 만든다**(클라우드면 비용). 가능하면 plan run + mock 으로 대부분을 덮고 apply run 은 소수로.

## 오해 → 실제
- **오해**: `check` 블록은 어디서나 경고일 뿐이라 `terraform test` 의 plan run 에도 영향이 없다.
  **실제**: test 안에서는 check 실패가 run 실패이고, plan 시점에 값을 모르면("known after apply") 역시 실패다. data source 를 쓰는 check 를 두자 plan run 과 mock run 이 모두 깨졌다. (수동 확인 후 check 를 `var.size <= 8` 로 바꿈)
- (맞은 예측: `fmt -check` exit 3, `validate` 는 validation 미평가, check 는 apply 를 막지 않음, test 의 자동 destroy, mock 은 파일을 안 만듦, `expect_failures`)

## 대응 테스트
- [tests/test_10_testing.py](../tests/test_10_testing.py) / 실습 파일 [configs/10-testing](../configs/10-testing) (`tests/*.tftest.hcl`)

## 참고
- 테스트: https://developer.hashicorp.com/terraform/language/tests , mock: https://developer.hashicorp.com/terraform/language/tests/mocking
- `terraform test` CLI: https://developer.hashicorp.com/terraform/cli/commands/test
- 사용자 정의 조건(validation/precondition/postcondition): https://developer.hashicorp.com/terraform/language/expressions/custom-conditions
- check 블록: https://developer.hashicorp.com/terraform/language/checks
- fmt: https://developer.hashicorp.com/terraform/cli/commands/fmt , validate: https://developer.hashicorp.com/terraform/cli/commands/validate
