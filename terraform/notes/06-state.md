# 06. 상태 관리

**한 줄 요약**: state 는 "설정의 주소 ↔ 실제 객체" 를 잇는 장부다. 주소를 바꾸면(`state mv`/`moved`), 장부에서만 빼면(`state rm`/`removed`), 기존 객체를 장부에 올리면(`import`), 실제와 어긋난 것을 장부에 반영하면(`-refresh-only`) 된다. 그 어느 것도 실제 객체를 바꾸지 않는다.

## 핵심 개념
- **읽기**: `state list`(주소 목록), `state show [-json] 주소`(1.16 부터 `-json`), `state pull`(백엔드의 raw state JSON: `serial`, `lineage`, `resources`), `show -json`(전체).
- **주소 바꾸기**: `state mv A B` 는 CLI 로 즉시, `moved {}` 블록(05장)은 설정에 선언. 설정의 이름을 바꾸고 state 를 안 옮기면 plan 이 "A delete + B create" 를 낸다.
- **잊기**: `state rm A` 는 장부에서만 뺀다. 다음 plan 은 A 를 "없는 것" 으로 보고 create 한다 (local_file 은 덮어쓴다; 클라우드면 이름 충돌 오류가 나기 쉽다). 선언형으로는 `removed { from = A  lifecycle { destroy = false } }` (1.7): plan 에 `forget`, 실제 객체는 남는다. `destroy = true` 면 지운다.
- **import 블록** (1.5): `import { to = 주소  id = "프로바이더별 ID" }` + 그 주소의 `resource` 블록. 설정이 아직 없으면 `plan -generate-config-out=파일.tf` 가 초안을 만들어 준다. plan 에서 `importing: {id}` 로 표시되고 변경은 아니다(`1 imported, 0 added`). import 지원 여부는 **프로바이더가 리소스별로** 정한다 — `local_file` 은 "Resource Import Not Implemented".
- **drift 와 refresh**: plan/apply 는 먼저 refresh(실제 읽기)를 한다.
  - `plan -refresh-only` → 밖에서 바뀐 것을 보여 주고, `apply -refresh-only` 는 **state 만** 고친다(지워진 파일을 다시 만들지 않는다).
  - `-refresh=false` 는 refresh 를 건너뛰어 drift 를 못 본다 (빠르지만 위험).
  - `-minimal-refresh` (1.17) 는 **변경이 제안된 리소스만** refresh 한다. 변경 없는 리소스의 drift 는 못 본다.
- **taint**: `terraform taint 주소` 는 state 에 "손상됨" 표시 → 다음 plan 에서 replace(`action_reason: replace_because_tainted`). `untaint` 로 해제. 요즘은 state 를 안 건드리는 `plan -replace=주소`(03장) 를 권장.
- **잠금**: 쓰기 작업 동안 백엔드가 잠근다. 로컬 백엔드는 `.terraform.tfstate.lock.info`(Operation/Who/ID). 동시에 plan 하면 "Error acquiring the state lock" (`-lock-timeout=` 으로 기다릴 수 있다). `-lock=false` 는 무시하고 진행(위험). `console` 은 잠그지 않는다.
- **provisioner `local-exec`**: 리소스 생성 뒤 로컬 명령 실행. 선언형이 아니라서 최후 수단이지만, 여기선 apply 를 일부러 느리게 만드는 데 썼다.

## 헷갈렸던 점 / 함정
- `state rm` 뒤 apply 는 "새로 만들기" 다. 기존 객체를 **다시 장부에 올리려면** import 다. local_file 처럼 import 가 없는 리소스는 되돌릴 길이 없다.
- `-generate-config-out` 은 파일이 이미 있으면 오류. 생성된 파일을 다듬어 main 으로 옮기고 `import` 블록은 지운다(남겨 둬도 되지만 이미 state 에 있으면 no-op).
- `-refresh-only` 는 "실제를 state 에 맞추기" 가 아니라 "state 를 실제에 맞추기" 다. 방향을 헷갈리기 쉽다.

## 오해 → 실제
- (예측 7개 모두 맞음: `state mv` 는 no-op, `state rm` 뒤 create, refresh-only 는 state 만, `-refresh=false`/`-minimal-refresh` 는 drift 를 건너뜀, taint 사유, 잠금 오류와 `-lock=false`, removed 는 forget)

## 대응 테스트
- [tests/test_06_state.py](../tests/test_06_state.py) / 실습 파일 [configs/06-state](../configs/06-state)

## 참고
- state 명령: https://developer.hashicorp.com/terraform/cli/commands/state
- import 블록: https://developer.hashicorp.com/terraform/language/import , 설정 생성: https://developer.hashicorp.com/terraform/language/import/generating-configuration
- removed 블록: https://developer.hashicorp.com/terraform/language/resources/syntax#removing-resources
- refresh-only: https://developer.hashicorp.com/terraform/cli/commands/plan#planning-modes , `-minimal-refresh`: https://developer.hashicorp.com/terraform/cli/commands/plan#minimal-refresh
- taint: https://developer.hashicorp.com/terraform/cli/commands/taint , 잠금: https://developer.hashicorp.com/terraform/language/state/locking
