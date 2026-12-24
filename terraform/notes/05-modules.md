# 05. 모듈

**한 줄 요약**: 모듈은 "변수를 받아 리소스를 만들고 출력을 내는 디렉터리" 이고, 호출할 때마다 `module.이름` 네임스페이스가 하나 생긴다. 리소스를 모듈 안으로 옮길 때는 `moved` 블록으로 state 주소만 바꿔 재생성을 피한다.

## 핵심 개념
- **구조**: 자식 모듈은 `variable`(입력) / `resource` / `output`(출력) 만 가진 평범한 디렉터리. 루트가 `module "이름" { source = ".." 입력 = 값 }` 으로 호출한다. `required_providers` 는 모듈에도 적는다(버전 제약은 교집합).
- **설치**: 모듈은 `terraform init` 이 `.terraform/modules/modules.json` 에 등록한다. 로컬 경로(`./`)도 등록이 필요해서, 모듈 블록을 추가/삭제하면 **다시 init** 해야 한다 ("Module not installed"). `for_each` 모듈도 manifest 에는 항목 하나다 (인스턴스는 plan 때 펼친다).
- **주소**: `module.greet.local_file.this`, `module.many["x"].local_file.this`. state 에는 모듈 안 리소스가 전부 있지만, 루트 output 으로 꺼내지 않으면 `terraform output` 에는 안 보인다.
- **모듈 간 연결**: `module.a.출력` 을 `module.b` 의 입력에 넣으면 의존성이 된다. `for_each` 모듈은 `module.many["x"].path` 또는 `[for m in module.many : m.path]`.
- **출력 속성**: 모듈의 `sensitive` 출력을 받는 루트 출력도 `sensitive = true` 여야 한다. 모듈의 `deprecated` 출력(1.15)은 부모가 **참조할 때** Warning 이 뜬다 (02장: 루트 출력엔 못 붙임).
- **`moved { from = A  to = B }`**: state 의 주소를 바꾼다. plan 은 `no-op` + `previous_address` 로 표시하고 실제 객체(파일 inode/mtime)는 그대로다. 리소스 이름 변경, count→for_each 전환, 루트→모듈 이동에 쓴다. 적용 후 `moved` 블록은 남겨 둬도 된다(이력).
- **source 종류**: 로컬 경로, 레지스트리 `네임스페이스/이름/프로바이더`(+`version`), git(`git::https://..?ref=`), http zip, S3/GCS. 1.15 부터 `source`/`version` 에 변수·locals 를 쓸 수 있다(`local.textfile_src`). 레지스트리/git 모듈은 init 이 `.terraform/modules/` 로 복사한다.

## 헷갈렸던 점 / 함정
- 모듈 입력은 `-var` 로 못 준다. 루트 변수로 받아 모듈 인자에 넘긴다.
- `count`/`for_each`/`depends_on`/`providers` 는 모듈 블록의 메타 인자다. 모듈 안에서 `provider` 블록을 정의하면 `for_each` 를 못 쓴다 (08장에서 `providers =` 전달).
- `moved` 의 `to` 가 이미 state 에 있으면 오류. 모듈 내부 리소스 이름까지 정확히 적는다 (`module.legacy.local_file.this`).

## 오해 → 실제
- (예측 5개 모두 맞음: modules.json 과 "Module not installed", moved 는 no-op + previous_address, deprecated 참조 Warning, locals 로 source, `module.many["x"]` 주소)

## 대응 테스트
- [tests/test_05_modules.py](../tests/test_05_modules.py) / 실습 파일 [configs/05-modules](../configs/05-modules)

## 참고
- 모듈 개요: https://developer.hashicorp.com/terraform/language/modules
- 모듈 호출/메타 인자: https://developer.hashicorp.com/terraform/language/modules/syntax
- 모듈 source: https://developer.hashicorp.com/terraform/language/modules/sources
- moved 블록 (리팩터링): https://developer.hashicorp.com/terraform/language/moved
- 모듈 개발 가이드: https://developer.hashicorp.com/terraform/language/modules/develop
