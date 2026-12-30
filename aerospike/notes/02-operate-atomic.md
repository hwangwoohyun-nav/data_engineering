# 02. operate 와 원자 연산

**한 줄 요약**: `operate` 는 한 레코드에 대한 여러 연산(쓰기+읽기) 을 **한 왕복, 한 레코드 락 안에서** 실행한다. 그래서 `increment` 는 경쟁 없이 정확하고, "바꾼 뒤 값 읽기" 가 왕복 한 번이다. 8.2 는 문자열 연산 35종을 서버 쪽에 추가했고 오류에 `subcode` 를 붙일 수 있다.

## 핵심 개념
- **operate 묶음** (`test_operate_runs_many_ops_in_one_atomic_round_trip`): `[increment, append, read, …]` 가 한 번에 적용되고 gen 은 +1 한 번. 쓰기 연산은 결과가 없고 읽기 연산만 값을 만든다. `operate` 결과는 bin 이름 dict 라 **같은 bin 의 읽기가 하나로 합쳐지고**, `operate_ordered` 는 `(bin, value)` 목록으로 순서를 보존한다(한 연산 안에서 read → increment → read 의 중간값을 볼 수 있다). 정책 `ttl`/`gen` 은 묶음 전체에 걸린다. `operations.touch()` 는 인자가 없고 정책 ttl 을 쓴다. `operations.delete()` 로 "읽고 지우기" 가 한 왕복(응답 meta gen 0). 빈 연산 목록은 `ParamError`.
- **increment/append/prepend** (`test_increment_append_semantics`): 단축 메서드는 **0 을 돌려준다**(새 값 아님). 새 값은 `operate([increment, read])`. 없는 bin/레코드에 increment 하면 0 부터 만들어진다 → 카운터 초기화가 필요 없다. 타입 불일치(문자열에 increment, 정수에 append, 정수 bin 에 float) 는 `BinIncompatibleType(12)`. **64비트 오버플로는 오류 없이 wrap** 한다. `write(bin, aerospike.null())` 은 bin 삭제. 같은 bin 에 쓰기 여러 번 후 read 는 누적값.
- **동시 increment** (`test_concurrent_increments_are_exact`): 8 스레드 × 200 → 정확히 1600, gen 1601. 01장의 read-modify-write(lost update) 의 정답. 서버가 레코드 단위 락으로 연산을 직렬화한다.
- **문자열 연산 (8.2)** (`test_string_operations_server_side`): `aerospike_helpers.operations.string_operations` 의 `strlen/substr/substr_range/find/contains/split_separator/regex_replace(ICU, RegexFlags.GLOBAL)/upper/lower/trim/to_integer/char_at/byte_length …`. 유니코드 **코드포인트** 단위(`strlen("한글abc") == 5`, `byte_length == 9`). 수정 연산(upper/trim/regex_replace) 은 결과 None, 읽기 연산만 값을 준다. 적용 불가(숫자 아닌 문자열 `to_integer`) 는 `OpNotApplicable(26)`. 기존 `operations.append/prepend` 는 문자열에 대해 8.2 부터 deprecated(DeprecationWarning) → `string_operations.append`.
- **구조화 오류 (8.2)**: 정책 `error_detail_verbosity` 0(기본, 코드 이름만) / 1(subcode) / 2(+메시지) / 3(+표현식 추적). 3 이면 `e.subcode == 10`, `msg` 에 `string_to_integer: string is not a valid integer`. 서버 상한은 `error-details-max-verbosity`.
- **비트 연산** (`test_bitwise_operations_on_blob`): blob bin 에 `bit_set/bit_count/bit_get/bit_get_int/bit_lscan …`. 비트 오프셋은 MSB 부터, `bit_set` 값은 MSB 정렬 바이트(비트 하나면 `b"\x80"`). 비트맵/플래그를 레코드 안에서 원자적으로.
- **HLL 연산** (`test_hll_operations`): `hll_init(bin, index_bits)`/`hll_add`(새로 들어간 원소 수 반환)/`hll_get_count`/`hll_get_union_count`/`hll_get_intersect_count`/`hll_get_similarity`/`hll_describe`([index_bits, minhash_bits]). 값은 `aerospike_helpers.HyperLogLog`(12 비트 ≈ 3KB). 10만 유니크의 추정 오차 < 3% (이론 1.6%).

## 헷갈렸던 점 / 함정
- `operate` 에서 같은 bin 을 두 번 읽으면 마지막 값 하나만 남는다. 중간값이 필요하면 `operate_ordered`.
- `client.increment()` 가 0 을 돌려주는 걸 "값이 0 이 됐다" 로 읽으면 안 된다.
- 오버플로가 조용히 wrap 되므로 큰 카운터는 상한 검사를 05장 표현식(조건부 쓰기) 으로 걸어야 한다.
- 오류 `msg` 는 `"127.0.0.1:13000 AEROSPIKE_ERR_…"` 처럼 노드 주소가 앞에 붙는다. `endswith` 로 비교한다.
- `string_operations.substr(bin, start)` 은 start 부터 끝까지, 범위는 `substr_range(bin, start, end)`. `split(bin)` 은 공백 분리, 구분자는 `split_separator`.

## 오해 → 실제 (테스트로 확인)
- **오해**: 정수 bin 이 2^63-1 에서 +1 되면 오류가 날 것이다.
  **실제**: 오류 없이 -2^63 으로 wrap 한다. (`test_increment_append_semantics`)
- **오해**: `client.increment()` 는 증가된 새 값을 돌려줄 것이다.
  **실제**: 0 을 돌려준다. 새 값은 `operate([increment, read])`. (같은 테스트)
- **오해**: `operations.touch(ttl)` 처럼 TTL 을 인자로 준다.
  **실제**: `touch()` 는 인자가 없고 정책 `ttl` 을 쓴다 (`TypeError`). (`test_operate_runs_many_ops_in_one_atomic_round_trip`)
- **오해**: 오류 `msg` 는 코드 이름 문자열 그대로일 것이다.
  **실제**: 노드 주소가 앞에 붙는다. `verbosity 3` 이면 서버 메시지로 바뀐다. (`test_string_operations_server_side`)

## 대응 테스트
- [tests/test_02_operate_atomic.py](../tests/test_02_operate_atomic.py)

## 참고
- operate (Python): https://aerospike-python-client.readthedocs.io/en/latest/client.html#aerospike.Client.operate
- 연산 헬퍼: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.operations.html
- 문자열 연산(8.2): https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/string/ , 릴리스 노트: https://aerospike.com/docs/database/release/8-2-0/
- 비트 연산: https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/blob/
- HLL: https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/hll/
- 오류 코드: https://aerospike.com/docs/database/reference/error-codes/
