# 03. 의존성과 lifecycle

**한 줄 요약**: 순서는 "값 참조"(암묵) 와 `depends_on`(명시) 으로 그래프가 되고, 리소스 하나의 교체/삭제 정책은 `lifecycle` 블록(`create_before_destroy`, `prevent_destroy`, `destroy = false`, `ignore_changes`, `replace_triggered_by`) 으로 바꾼다.

## 핵심 개념
- **의존성 그래프**: `terraform graph`(DOT) / `graph -format=mermaid`(1.16) 가 설정 수준의 간선을 보여 준다. `a.attr` 를 참조하면 암묵 간선, `depends_on = [..]` 은 참조 없이 간선. 아무도 참조하지 않는 리소스는 간선 없이 병렬로 만들어진다. apply 로그의 "Creation complete" 순서가 간선 순서를 따른다.
- **replace 의 기본 순서**는 `delete → create` (plan JSON actions `["delete","create"]`). `create_before_destroy = true` 면 `["create","delete"]`: 새 객체를 먼저 만들고 옛 객체는 **deposed** 로 표시했다가 지운다 (로그 `local_file.cbd (deposed object xxxx): Destroying...`). 이름이 겹치는 리소스(같은 파일명 등)에서는 쓸 수 없다. 이 config 의 `cbd` 는 파일명에 content 가 들어가서 가능.
- **`replace_triggered_by`**: 다른 리소스(또는 그 속성)가 바뀌면 이 리소스를 교체한다. plan JSON 의 `action_reason` 이 `replace_by_triggers`. `-replace=주소` 로 강제하면 `replace_by_request`. (옛 `terraform taint` 의 대체.)
- **`ignore_changes = [속성]`**: 그 속성에서 state 와 설정의 차이를 무시한다. 만들 때는 설정값을 쓴다.
- **`prevent_destroy = true`**: 삭제가 포함된 plan 자체가 오류("Instance cannot be destroyed"). `terraform destroy` 전체가 막히고 아무것도 지워지지 않는다. lifecycle 인자는 변수를 못 쓰므로, 설정을 고치지 않고 풀려면 **override 파일**(`*_override.tf`, 같은 주소의 블록이 인자 단위로 병합) 로 `prevent_destroy = false` 를 덮는다.
- **`destroy = false`** (1.16): 설정에서 빠지거나 destroy 될 때 실제 객체는 두고 state 에서만 뺀다 (plan actions `["forget"]`). `removed { lifecycle { destroy = false } }` 블록(06장)을 리소스 쪽에 선언해 둔 셈.
- **`terraform_data`**: 프로바이더 없이 쓰는 내장 리소스. `input` 을 넣으면 `output` 으로 그대로 나오고, 다른 리소스의 `depends_on`/`replace_triggered_by` 앵커나 `triggers_replace` 로 쓴다 (옛 `null_resource` 의 대체).

## 헷갈렸던 점 / 함정
- `ignore_changes` 는 "밖에서 바뀐 것을 그대로 두기" 가 아니다. 프로바이더의 refresh 가 객체를 **"없음"** 으로 보고하면(local_file 은 내용 체크섬이 다르면 그렇게 한다) 무시할 차이가 아니라 "객체 없음 → create" 가 된다. 클라우드 리소스(태그 등)는 refresh 가 "있음, 값 다름" 으로 보고하므로 기대대로 무시된다.
- `prevent_destroy` 는 설정에서 리소스 블록을 지우면 소용없다 (lifecycle 블록도 같이 사라지므로). 블록을 남긴 채 destroy 하려는 실수만 막는다.
- `graph` 기본 출력은 설정 관계 요약이다. 실제 실행 그래프는 `-type=plan|apply` 또는 `-plan=tfplan`.

## 오해 → 실제
- **오해**: `ignore_changes = [content]` 면 파일을 밖에서 고쳐도 plan 이 no-op 이다.
  **실제**: `create` 가 난다. local 프로바이더가 체크섬 불일치를 "파일이 사라짐" 으로 보고해 state 에서 지워지기 때문. 변수로 content 를 바꾸는 경우(state ≠ 설정)만 무시된다. (`test_ignore_changes_cannot_save_an_object_the_provider_reports_gone`)
- **오해**: CBD 의 apply 로그는 `local_file.cbd: Creating...` 다음 `local_file.cbd: Destroying...` 이다.
  **실제**: 옛 객체는 `local_file.cbd (deposed object <id>): Destroying...` 으로 찍힌다. 같은 주소에 새 객체와 옛 객체가 잠시 공존하므로 deposed 라는 별도 상태로 구분한다. (`test_create_before_destroy_reverses_replace_order`)
- (맞은 예측: actions 순서, prevent_destroy 오류 + override 로 해제, `destroy = false` 는 forget, replace_triggered_by, mermaid 간선)

## 대응 테스트
- [tests/test_03_lifecycle.py](../tests/test_03_lifecycle.py) / 실습 파일 [configs/03-lifecycle](../configs/03-lifecycle)

## 참고
- 리소스 동작/의존성: https://developer.hashicorp.com/terraform/language/resources/behavior
- lifecycle 메타 인자: https://developer.hashicorp.com/terraform/language/meta-arguments/lifecycle
- `depends_on`: https://developer.hashicorp.com/terraform/language/meta-arguments/depends_on
- `terraform_data`: https://developer.hashicorp.com/terraform/language/resources/terraform-data
- override 파일: https://developer.hashicorp.com/terraform/language/files/override
- `terraform graph`: https://developer.hashicorp.com/terraform/cli/commands/graph
