# 04. 표현식 / 함수 / 반복

**한 줄 요약**: `count` 는 인덱스로, `for_each` 는 키로 인스턴스를 식별하므로 목록 가운데를 지울 때 결과가 다르다. 표현식(조건식/for/splat/dynamic/함수)은 `terraform console` 로 먼저 확인한다.

## 핵심 개념
- **`count`**: 주소 `local_file.by_count[0]`. 목록 `["a","b","c"]` 에서 b 를 빼면 `[1]` 이 b→c 로 **교체**되고 `[2]` 가 지워진다 (인덱스가 밀린다). 동일한 리소스 N 개에만 쓴다.
- **`for_each`**: `toset(list)` 또는 map. 주소 `local_file.by_each["a"]`, `each.key`/`each.value`. b 를 빼면 `["b"]` 만 지워진다. 식별자가 있는 것은 for_each.
- **for 표현식**: `[for n in xs : f(n) if cond]` → list, `{ for k, v in m : k => f(v) }` → map. 함수형 변환의 기본.
- **splat `[*]`**: list 리소스(count)에서 `res[*].attr`. map 리소스(for_each)에는 `values(res)[*].attr` 또는 for 표현식. (`[*]` 를 map 에 쓰면 오류가 "splat 불가" 가 아니라 "Unsupported attribute" 다: map 을 1원소 list 로 감싸서 object 의 키를 찾기 때문.)
- **조건식** `cond ? a : b`, **`dynamic "블록이름"`**: `for_each` 로 중첩 블록을 N 개 생성 (`archive_file` 의 `source` 블록). 인자가 아니라 **블록**을 반복할 때만 쓴다.
- **함수**: 내장만 있고 사용자 정의 함수는 없다(프로바이더 정의 함수는 가능). `templatefile(path, vars)` 는 `${}` 와 `%{ for }`/`%{ if }` 디렉티브(`~` 로 공백 제거). `jsonencode` 는 키를 정렬한다. `try(a, b)` 는 a 가 오류면 b, `can(expr)` 은 bool. `convert(value, type)`(1.15) 은 느슨한 변환("3"→3)도 하고, 불가능하면 오류.
- **`terraform console`**: 설정+state 위에서 표현식을 평가. 파이프 모드(`echo expr | terraform console`)는 **줄마다 평가하되 마지막 줄 결과만 출력**하고, 한 줄이라도 오류면 아무것도 안 찍는다. 출력값(`output.x`)은 참조 못 한다 (리소스/변수/locals/data 만). `-scope=module.x`(1.16) 로 자식 모듈 안을 평가할 수 있다.

## 헷갈렸던 점 / 함정
- `jsonencode` 의 키 정렬, `toset` 의 중복 제거/정렬 때문에 출력 순서가 입력 순서와 다를 수 있다.
- `for_each` 의 키는 apply 전에 알 수 있어야 한다(unknown 불가). 다른 리소스의 생성 결과를 키로 쓰면 `-target` 으로 두 번 나눠 적용해야 한다.
- 템플릿 디렉티브에서 `~` 를 빼면 `%{ for }` 줄의 개행이 그대로 남아 빈 줄이 생긴다.

## 오해 → 실제
- **오해**: for_each 리소스에 `[*]` 를 쓰면 "map 에는 splat 을 쓸 수 없다" 류의 오류가 난다.
  **실제**: `[*]` 는 list 가 아닌 값을 1원소 list 로 감싸므로 map 자체가 원소가 되고, 그 object 에 `filename` 키가 없어 `Unsupported attribute: This object does not have an attribute named "filename"` 가 난다. (`test_splat_on_for_each_resource_is_not_a_map_error`)
- **오해**: `console` 에 여러 줄을 파이프하면 줄마다 결과가 한 줄씩 나온다.
  **실제**: 마지막 줄의 결과만 나온다(`1+1\n2+2\n3+3` → `6`). 오류가 있으면 앞줄 결과도 안 나온다. 표현식 하나 = 호출 하나로 쓰는 게 안전하다. (`test_console_piped_mode_prints_only_last_line`)
- (맞은 예측: count 밀림 vs for_each, convert, dynamic 블록 → zip 파일 목록, console 에서 state 값 평가)

## 대응 테스트
- [tests/test_04_expressions.py](../tests/test_04_expressions.py) / 실습 파일 [configs/04-expressions](../configs/04-expressions)

## 참고
- count: https://developer.hashicorp.com/terraform/language/meta-arguments/count , for_each: https://developer.hashicorp.com/terraform/language/meta-arguments/for_each
- for 표현식: https://developer.hashicorp.com/terraform/language/expressions/for , splat: https://developer.hashicorp.com/terraform/language/expressions/splat
- dynamic 블록: https://developer.hashicorp.com/terraform/language/expressions/dynamic-blocks
- 함수 목록: https://developer.hashicorp.com/terraform/language/functions , templatefile: https://developer.hashicorp.com/terraform/language/functions/templatefile , convert: https://developer.hashicorp.com/terraform/language/functions/convert
- console: https://developer.hashicorp.com/terraform/cli/commands/console
