# 02. 변수 / 출력 / locals

**한 줄 요약**: 입력 변수는 타입 제약·검증·우선순위 규칙으로 들어오고, 출력은 state 에 저장되며, `sensitive` 는 "사람에게 보여 줄 때만" 가리는 표시일 뿐 state/JSON 에는 평문이다.

## 핵심 개념
- **`variable`**: `type`(string/number/bool/list/map/set/object/tuple), `default`(없으면 필수), `validation { condition, error_message }`, `nullable`(기본 true; false 면 null 을 넘겨도 default), `sensitive`, `deprecated`(1.15, 값을 넘기면 Warning), `description`.
- **값의 우선순위** (낮음 → 높음): `TF_VAR_<이름>` 환경변수 < `terraform.tfvars`(.json) < `*.auto.tfvars`(파일명 순) < `-var`/`-var-file`(명령줄에 적은 순서, **뒤가 이김**). `test_precedence_env_tfvars_auto_cli`.
- **타입 변환**: `-var size=3` 의 "3" 은 number 로 자동 변환된다. 못 바꾸는 값(`abc`)은 "Invalid value for input variable". 복합 타입은 `-var 'settings={port=9000}'` 처럼 HCL 문법으로 넘긴다.
- **`optional(type, default)`**: object 타입의 속성을 생략 가능하게 하고, 생략하면 default 가 **채워져서** 출력에 나타난다 (`{port=8080, debug=false, labels=[]}`).
- **`locals`**: 표현식에 이름 붙이기. `local.이름` 으로 참조. 변수와 달리 밖에서 못 바꾼다.
- **`output`**: `value`, `sensitive`, `description`, `type`(1.15, 선언한 타입으로 변환/검증), `precondition`, `deprecated`(1.15, **자식 모듈 전용**). 출력값은 state 의 `outputs` 에 저장되고 `terraform output [-json|-raw NAME]` 으로 읽는다.
- **sensitive 의 실체**: 사람용 `terraform output`/plan 화면에서만 `<sensitive>`. `output -json`, `output -raw`, state 파일, plan JSON(`after_sensitive: true` 와 함께 값 그대로) 모두 평문이다. 비밀은 state 저장소의 접근 제어로 지켜야 한다 (07장 백엔드, 13장 ephemeral).
- sensitive 값을 `sensitive = true` 없는 출력에 넣으면 오류("Output refers to sensitive values"). 전파(taint)된다.

## 헷갈렸던 점 / 함정
- `-var region=null` 은 string 변수에 **문자열 "null"** 이다. 진짜 null 은 tfvars 파일(HCL) 이나 복합 타입 리터럴에서만 쓸 수 있다.
- `terraform.tfvars` 는 자동으로 읽지만 `custom.tfvars` 는 `-var-file` 로 지정해야 한다. 자동으로 읽히게 하려면 `*.auto.tfvars`.
- 테스트 하네스는 `TF_VAR_*` 를 상속하지 않는다 (셸 환경이 테스트 결과에 섞이지 않도록).

## 오해 → 실제
- **오해**: 루트 모듈 출력에도 `deprecated` 를 붙일 수 있고, 그냥 출력된다.
  **실제**: 오류 "Root module outputs cannot be deprecated, as there is no higher-level module to inform of the deprecation". deprecated 출력은 자식 모듈에서 부모가 참조할 때 경고를 내는 기능이다. (`test_root_output_cannot_be_deprecated`)
- **오해**: `-var region=null` 로 null 을 넘기면 `nullable = false` 의 default 가 쓰인다.
  **실제**: string 변수의 `-var` 값은 항상 문자열이라 `"null"` 이 들어간다. tfvars 파일로 `region = null` 을 주니 default `ap-northeast-2` 가 쓰였다. (`test_nullable_false_and_optional_defaults`)
- (맞은 예측: 우선순위 순서, optional 기본값 채움, sensitive 는 JSON/state 평문, deprecated 변수 Warning, 문자열→number 변환)

## 대응 테스트
- [tests/test_02_variables.py](../tests/test_02_variables.py) / 실습 파일 [configs/02-variables](../configs/02-variables)

## 참고
- 입력 변수: https://developer.hashicorp.com/terraform/language/values/variables (우선순위: `#variable-definition-precedence`)
- 출력: https://developer.hashicorp.com/terraform/language/values/outputs
- locals: https://developer.hashicorp.com/terraform/language/values/locals
- 타입 제약과 optional: https://developer.hashicorp.com/terraform/language/expressions/type-constraints
- `terraform output`: https://developer.hashicorp.com/terraform/cli/commands/output
