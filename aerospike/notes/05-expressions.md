# 05. Expressions

**한 줄 요약**: 표현식은 서버에서 평가되는 작은 함수식이다. 정책 `expressions` 에 넣으면 **필터**(거짓이면 27 `FilteredOut`, 연산 안 함) 가 되어 조건부 읽기/쓰기/삭제를 클라이언트 if 문 없이 원자적으로 하고, `expression_read/write` 연산으로 넣으면 서버가 **계산한 값**을 돌려주거나 bin 에 쓴다. 8.2 는 ICU 정규식·맵 동등 비교·exp_trace 구조화 오류를, 8.1/19.0 은 경로 표현식을 더했다.

## 핵심 개념
- **필터 표현식** (`test_filter_expression_on_single_record_ops`): `policy={"expressions": exp.GT(exp.IntBin("i"), 10).compile()}`. 거짓이면 `FilteredOut(27)`. 없는 bin/타입이 다른 bin 비교는 **Unknown → 거짓**이라 `Not(BinExists)` 로 먼저 거른다. 상한 카운터: `operate([increment])` 에 `LT(IntBin, 7)` 필터 → 7 에서 멈춘다(02장 오버플로 대책). `compile()` 결과는 4-튜플 리스트, `get_expression_base64()` 로 aql/asadm 에 붙일 base64.
- **메타데이터 표현식** (`test_metadata_expressions`): `TTL()`(초), `LastUpdateTime()`/`VoidTime()`(나노초 epoch, void = lut + ttl), `SinceUpdateTime()`(ms), `RecordSize()`(16B 단위), `SetName()`, `KeyStr()`/`KeyExists()`(SEND 로 저장된 키만), `BinExists()`, `BinType()`(`AS_BYTES_LIST` 20), `DigestMod(n)`(샤딩용 해시, 파티션 ID 와 다름). "30일 이상 안 바뀐 레코드만 지우기" 같은 조건이 서버에서 된다.
- **연산 표현식과 플래그** (`test_expression_write_and_flags`): `expression_write(bin, expr, flags)`/`expression_read(bin, expr, flags)`. `Let/Def/Var/Cond` 로 조건식(등급 매기기). 플래그: `EXP_WRITE_UPDATE_ONLY`(없는 bin 17 `BinNotFound`)/`CREATE_ONLY`, `EVAL_NO_FAIL`(Unknown 이면 조용히 건너뜀, read 는 None), `ALLOW_DELETE`(결과 nil `Val(None)` 이면 bin 삭제; 없으면 26). 없는 bin 참조는 `OpNotApplicable(26)`.
- **CDT/문자열/수치 표현식** (`test_cdt_string_numeric_expressions`): `ListSize/ListGetByIndex/ListGetByValueRange(ctx, return_type, result_type, …, bin)`, `MapGetByKey`, 8.2 `Eq(MapBin, {...})` 맵 동등 비교, `Concat(policy, values, bin)`/`ByteLength`, `Floor/Ceil/Pow/ToInt/ToFloat`. **int 와 float 를 섞으면 `InvalidRequest(4)`** → `ToFloat` 로 맞춘다.
- **정규식** (`test_regex_icu_vs_legacy_posix`): 19.3/8.2 `RegexCompare(pattern, bin, RegexFlags)` 는 ICU(유니코드). 레거시 `CmpRegex(options, pattern, StrBin)` 는 POSIX 라 기본 `REGEX_NONE` 이 **BRE** 여서 `+` 가 리터럴이다(`^hel+o$` 불일치, `REGEX_EXTENDED` 필요). deprecated.
- **구조화 오류 (8.2)** (`test_structured_error_details_with_expression_trace`): `error_detail_verbosity: 3` 이면 메시지에 `exp_trace={phase="eval" op="bin" depth=2 path=["add","bin"] snippet="bin_int(\"nope\")" outcome="absent"}` 가 붙어 어느 노드가 왜 실패했는지 보인다.
- **경로 표현식** (`test_path_expressions_select_and_modify`): ctx 에 `cdt_ctx_all_children()`/`all_children_with_filter(compiled_expr)` 를 넣어 "리스트 안 모든 맵의 v" 를 한 번에 읽고(`operations.select_by_path(bin, ctx, EXP_PATH_SELECT_VALUE|MAP_KEY|MATCHING_TREE)`) 고친다(`modify_by_path(bin, ctx, compiled_expr, flags)`, 현재 원소는 `LoopVarInt(EXP_LOOPVAR_VALUE)`). 표현식판 `SelectByPath(ctx, result_type, flags, bin)`. 필터는 **compile() 한 것**을 넘긴다.

## 헷갈렸던 점 / 함정
- 필터가 Unknown(없는 bin) 이면 오류가 아니라 **조용히 27** 이다. 조건부 쓰기에서 bin 이름 오타가 "항상 필터됨" 으로 나타난다.
- `expression_read` 가 돌려준 `None` 은 EVAL_NO_FAIL 로 건너뛴 것인지 진짜 nil 인지 구분이 안 된다.
- `CmpRegex` 와 `RegexCompare` 는 인자 순서가 다르다(`options, pattern, StrBin` vs `pattern, bin_name, flags`). 후자는 bin **이름**(문자열) 을 받는다.
- `DigestMod` 는 파티션 번호가 아니다. 파티션은 0장처럼 digest 앞 12비트.
- 헬퍼 서명이 제각각이다: `Concat(policy, values, bin)`, `ListGetByIndex(ctx, return_type, value_type, index, bin)`. 인스펙션(`inspect.signature`) 으로 확인하고 쓴다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `DigestMod(4096)` 은 digest 의 파티션 ID 와 같다.
  **실제**: 다르다 (파티션은 앞 12비트 little-endian, DigestMod 는 별도 해시 mod). (`test_metadata_expressions`)
- **오해**: 레거시 `CmpRegex(REGEX_NONE, "^hel+o$")` 는 "hello" 에 매치된다.
  **실제**: POSIX BRE 라 `+` 가 글자여서 불일치. `REGEX_EXTENDED` 또는 ICU `RegexCompare`. (`test_regex_icu_vs_legacy_posix`)
- **오해**: `Add(IntBin, FloatBin)` 은 float 로 승격된다.
  **실제**: `InvalidRequest(4)`. `ToFloat` 로 명시 변환. (`test_cdt_string_numeric_expressions`)
- **오해**: `expression_write` 에 nil 을 쓰면 bin 이 지워진다.
  **실제**: `ALLOW_DELETE` 플래그 없이는 26. (`test_expression_write_and_flags`)
- **오해**: `all_children_with_filter` 에는 표현식 객체를 그대로 준다.
  **실제**: `compile()` 한 리스트를 줘야 한다 (아니면 `ParamError`). (`test_path_expressions_select_and_modify`)

## 대응 테스트
- [tests/test_05_expressions.py](../tests/test_05_expressions.py)

## 참고
- Expressions 개요: https://aerospike.com/docs/database/learn/architecture/data-storage/expressions/
- 필터 표현식 가이드: https://aerospike.com/docs/develop/client/python/usage/expressions/
- Python expressions 모듈: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.expressions.html
- expression_operations: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.operations.html#module-aerospike_helpers.operations.expression_operations
- 경로 표현식(8.1): https://aerospike.com/docs/database/release/8-1
- 8.2 ICU 정규식·맵 비교·구조화 오류: https://aerospike.com/docs/database/release/8-2-0/
- Python 19.3 비호환(RegexCompare/CmpRegex deprecated): https://aerospike.com/docs/develop/client/python/incompatible/
