# 11. 블록과 변수: 설정·자격 증명을 서버에 두기

**한 줄 요약**: 변수(Variable) 는 이름 붙은 **민감하지 않은 JSON 값**, 블록(Block) 은 **타입(스키마) 이 있는 설정 문서**로 `SecretStr` 필드를 가리고 메서드(기능) 를 붙일 수 있다. 둘 다 서버에 저장되어 런타임에 읽으므로 재배포 없이 설정을 바꾼다.

## 핵심 개념

### 변수 (`prefect.variables.Variable`)
- `Variable.set(name, value, tags=, overwrite=False)` / `.get(name, default=)` / `.unset(name)`(True/False). 같은 이름은 `overwrite=True` 없이 ValueError. async 컨텍스트에선 `await Variable.get(...)`.
- 값: str/int/bool/float/None/dict/list (JSON 직렬화 5000자 이하, 422). 이름: 소문자/숫자/`_`/`-`, 255자.
- CLI `prefect variable set <name> <value> [--tag] [--overwrite] | get | ls | inspect | unset`. CLI 값은 JSON 으로 파싱된다(`'{"env":"dev"}'` → dict).
- prefect.yaml 템플릿 `{{ prefect.variables.<name> }}` 는 `prefect.utilities.templating.resolve_variables`(async) 가 풀고, 문자열 안에 끼워 넣을 수 있다. 없는 변수는 빈 문자열.

### 블록 (`prefect.blocks.core.Block`)
세 층: **타입**(슬러그로 식별되는 스키마, `prefect block type ls`) → **문서**(값을 채운 인스턴스, `save(name)`) → **클래스**(문서를 로드한 파이썬 객체 + 메서드).
- 내장 타입: `secret`, `local-file-system`, `remote-file-system`, 각종 webhook… 통합 패키지가 더 제공(`prefect block register --module prefect_aws.credentials`).
- `Secret(value=…).save(name)` / `Secret.load(name).get()` / `Block.load("secret/<name>")`. 같은 이름 save 는 `overwrite=True` 필요, 없는 이름 load 는 ValueError. 블록 이름은 소문자/숫자/대시.
- API/CLI 는 비밀 필드를 `********` 로 가린다(`?include_secrets=true` 면 원문). 저장은 암호화.
- 문서를 API(PATCH `/block_documents/{id}`) 나 UI 로 고치면 다음 `load` 가 새 값을 본다.
- 커스텀 타입: `class X(Block)`(pydantic 모델) + `X.register_type_and_schema()` 또는 `prefect block register --file x.py`. 슬러그 기본은 클래스명 소문자(`learncube`), `_block_type_name/_block_type_slug/_description/_logo_url/_code_example` 은 `ClassVar` 로 바꾼다. `_description` 은 docstring, `_code_example` 은 docstring 의 코드 블록.
- `SecretStr`(pydantic)·`SecretDict`(`prefect.blocks.fields`) 필드는 repr/API 에서 가려지고 `.get_secret_value()` 로 읽는다.
- 블록을 다른 블록의 필드로 두면 문서에 `block_document_references` 로 저장되고 load 때 같이 로드된다.
- 타입에 필드가 늘면 같은 슬러그로 새 스키마(체크섬) 가 추가된다(한 타입에 여러 스키마). 옛 문서는 `load(name, validate=False)` 로 읽어 채우고 `save(overwrite=True)`.
- 커스텀 스키마 `version` 은 `non-versioned`, 내장 타입은 prefect 버전. 내장 타입은 `is_protected` 라 삭제 불가, 커스텀 타입은 `prefect block type delete <slug>`(문서도 함께 삭제).
- 템플릿 `{{ prefect.blocks.<slug>.<name> }}` 은 `resolve_block_document_references`(async) 가 값으로 바꾼다.

## 헷갈렸던 점 / 함정
- `Variable.set(overwrite=True)` 는 통째로 교체라 tags 를 다시 안 주면 사라진다.
- `resolve_variables`/`resolve_block_document_references` 는 async 라 동기 코드에선 `asyncio.run`.
- 테스트를 반복하면 같은 슬러그에 스키마가 여러 개 쌓이므로 `_calculate_schema_checksum()` 으로 내 것을 고른다.
- `prefect block delete`/`type delete`/`variable unset` 은 확인 프롬프트(`y`).

## 오해 → 실제
- **오해**: overwrite 해도 tags 는 유지된다.
  **실제**: 비어 버린다 (`test_variables_crud_and_validation`).
- **오해**: `resolve_variables` 는 동기 함수.
  **실제**: 코루틴 (`test_variables_cli_and_templating`).
- **오해**: 커스텀 블록 스키마 version 은 prefect 버전.
  **실제**: `non-versioned` (`test_custom_block_type_schema_and_documents`).

## 대응 테스트
- [tests/test_11_blocks_variables.py](../tests/test_11_blocks_variables.py), 블록/플로우 정의 [flows/11_blocks_variables.py](../flows/11_blocks_variables.py)

## 참고
- Blocks: https://docs.prefect.io/v3/concepts/blocks , 커스텀 블록: https://docs.prefect.io/v3/advanced/custom-blocks
- Secrets: https://docs.prefect.io/v3/how-to-guides/configuration/store-secrets
- Variables: https://docs.prefect.io/v3/concepts/variables , https://docs.prefect.io/v3/how-to-guides/configuration/variables
