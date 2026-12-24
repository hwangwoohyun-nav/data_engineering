# 01. 핵심 워크플로

**한 줄 요약**: `init`(플러그인 준비) → `plan`(현재 state 를 refresh 한 뒤 설정과 비교해 차이 계산) → `apply`(차이만 실행하고 state 갱신) → `destroy`. 같은 설정으로 다시 apply 하면 아무것도 안 한다 (멱등).

## 핵심 개념
- **HCL 블록**: `resource "<타입>" "<이름>" { 인자 = 값 }`. 타입의 접두어(`local_`, `random_`)가 프로바이더다. 주소는 `타입.이름` (`local_file.hello`).
- **참조 = 의존성**: `local_file.hello` 가 `random_pet.name.id` 를 쓰므로 pet 이 먼저 만들어진다. 따로 순서를 적지 않는다 (03장).
- **plan 의 unknown**: 첫 plan 에서는 pet 의 id 도, 그걸 쓰는 파일 이름/내용도 `after_unknown` 이다. apply 해 봐야 아는 값("known after apply").
- **state 파일** `terraform.tfstate`: JSON. `version`(포맷 4), `terraform_version`, `serial`(쓰기마다 증가), `lineage`(state 의 혈통 uuid), `resources[]`(타입/이름/프로바이더/attributes). 설정 ↔ 실제 세계를 잇는 유일한 장부다. random 값도 여기 고정돼 다음 apply 에서 바뀌지 않는다.
- **멱등성**: 변경이 없으면 `plan -detailed-exitcode` 가 0, apply 는 "No changes." 이고 state `serial` 도 그대로다. 변경이 있으면 exit 2, 오류면 1.
- **update 와 replace**: 프로바이더가 "바꿀 수 없는 속성(ForceNew)" 으로 정한 인자를 바꾸면 `update` 가 아니라 `delete`+`create`(replace) 다. `local_file` 은 content 도 그렇다. plan JSON 의 `replace_paths` 가 이유를 가리킨다.
- **refresh**: plan/apply 는 먼저 state 의 각 리소스를 프로바이더로 다시 읽는다. 밖에서 파일을 지우면 state 에서 그 리소스가 "없음" 으로 갱신되고(plan 의 `before: null`) 다시 `create` 를 낸다.
- **destroy**: 역순으로 지우고 빈 state 를 쓴다. 직전 state 는 `terraform.tfstate.backup` 에 남는다. 출력값도 사라진다.

## 헷갈렸던 점 / 함정
- `path.module` 은 루트 모듈에서 `"."` 다. 거기서 상대경로 파일을 만들면 "terraform 을 실행한(또는 `-chdir` 한) 디렉터리" 기준이 되어 테스트 쪽(파이썬 cwd)과 어긋난다. `abspath(path.module)` 로 절대경로를 만들었다.
- `-detailed-exitcode` 없이 plan 은 변경이 있어도 0 을 돌려준다. CI 에서 "변경 있음" 을 감지하려면 반드시 붙인다 (12장).
- apply 가 "No changes" 여도 `apply` 는 refresh 를 한다. 즉 바깥 변경을 state 에 반영하는 쓰기는 일어날 수 있다 (06장 drift).

## 오해 → 실제
- (예측 5개 모두 맞음: unknown/exit 2, 재apply no-op 과 serial 유지, content 변경은 replace, 밖에서 지우면 create, backup 파일)

## 대응 테스트
- [tests/test_01_workflow.py](../tests/test_01_workflow.py) / 실습 파일 [configs/01-workflow](../configs/01-workflow)

## 참고
- 핵심 워크플로: https://developer.hashicorp.com/terraform/intro/core-workflow
- plan: https://developer.hashicorp.com/terraform/cli/commands/plan , JSON 출력 형식: https://developer.hashicorp.com/terraform/internals/json-format
- state 의 목적: https://developer.hashicorp.com/terraform/language/state/purpose
- local_file: https://registry.terraform.io/providers/hashicorp/local/latest/docs/resources/file , random_pet: https://registry.terraform.io/providers/hashicorp/random/latest/docs/resources/pet
