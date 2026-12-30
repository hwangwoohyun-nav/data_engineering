# 03. List/Map CDT 와 중첩 컨텍스트

**한 줄 요약**: 리스트/맵 bin 은 서버가 **원소 단위로 연산**(append/insert/pop, 키/값/인덱스/랭크 기준 조회·삭제, 증가) 하는 Collection Data Type 이다. 레코드 하나 안에서 정렬 맵의 rank 연산으로 리더보드·Top-N 이 원자적으로 되고, `ctx` 로 중첩 경로 안의 원소까지 지목한다. 다만 한 연산은 여전히 **레코드 전체를 다시 쓴다**(09장) 는 점과 중첩 64 단계 한도(8.2) 는 기억해야 한다.

## 핵심 개념
- **리스트 연산** (`test_list_operations_index_rank_value`): 세 가지 좌표계 — **index**(위치, 음수는 뒤에서), **rank**(값 순서, -1 이 최대), **value**(값 자체). `list_get_by_*`/`list_remove_by_*` 가 좌표계 × 반환 타입(`LIST_RETURN_VALUE/INDEX/RANK/COUNT/EXISTS/NONE/REVERSE_*`) 조합. `append`/`insert` 는 새 길이, `trim` 은 지운 개수, `pop` 은 값. 범위 밖 단건 index 는 `OpNotApplicable(26)`, 범위 연산은 빈 결과.
- **정렬 리스트와 쓰기 플래그** (`test_ordered_list_and_write_flags`): `list_set_order(LIST_ORDERED)` 또는 `list_create` 로 정렬 리스트를 만들면 append 가 정렬 위치에 들어가고 값 범위 조회가 된다(`[begin, end)`). `LIST_WRITE_ADD_UNIQUE`(중복 24 `ElementExistsError`) + `LIST_WRITE_NO_FAIL`(조용히 무시) / `PARTIAL`. 타입 간 정렬 순서는 **NIL < BOOL < INT < STRING < LIST < MAP < BYTES < DOUBLE**(float 가 bytes 뒤!). `CDTWildcard()`/`CDTInfinite()` 로 "맵의 일부 키만 맞는 원소" 나 열린 범위를 찾는다.
- **맵 연산과 순서** (`test_map_operations_and_order`): `put` 으로 쓴 맵은 `MAP_UNORDERED`, `map_put` 정책/`map_set_policy`/`map_create` 로 `MAP_KEY_ORDERED`(키 정렬) 또는 `MAP_KEY_VALUE_ORDERED`(값 정렬 인덱스도 유지 → rank 연산이 빠름). 읽으면 어느 순서든 Python dict. `MAP_RETURN_KEY_VALUE` 는 평탄한 `[k, v, k, v]`. 쓰기 플래그 `CREATE_ONLY`(24)/`UPDATE_ONLY`(23 `ElementNotFoundError`)/`NO_FAIL`/`PARTIAL`.
- **리더보드** (`test_leaderboard_with_key_value_ordered_map`): `{user: score}` 를 KEY_VALUE_ORDERED 로 두면 `map_get_by_rank_range(-N, N)` 이 Top-N, `map_get_by_key(RETURN_RANK)` 가 내 순위(0 부터), `inverted=True` 가 나머지, `map_remove_by_rank_range(0, 1)` 이 꼴찌 제거, `map_increment` 로 점수 갱신 — 전부 한 레코드 안의 원자 연산. `*_relative` 연산은 "값 70 부터 위로 2개" 같은 상대 범위.
- **ctx 중첩 경로** (`test_ctx_addresses_nested_elements`): `ctx=[cdt_ctx_map_key("users"), cdt_ctx_list_index(1)]` 처럼 경로를 주면 그 안의 맵/리스트에 연산한다. 없는 경로는 26, `cdt_ctx_map_key_create(key, order)`/`cdt_ctx_list_index_create` 는 경로를 만들어 준다. 와일드카드와 조합하면 "리스트 안의 맵 중 id 가 2 인 것의 index" 를 찾는다.
- **중첩 한도** (`test_nesting_depth_limit_64`): 8.2 부터 CDT 중첩 64 단계. 넘는 레코드 전체 쓰기는 일반 `ServerError(1)`, CDT 연산은 `ParamError`. 업그레이드 전 데이터는 읽기는 되지만 읽고-다시쓰기나 백업 복원에서 걸린다(릴리스 노트).
- **레코드 단위 쓰기**: CDT 연산은 전송량과 락 범위를 줄이지만 저장소에는 레코드 전체가 새로 쓰인다(copy-on-write, 09장에서 `used_bytes` 로 확인). 1MB 한도도 레코드 전체 기준이므로 큰 리스트는 14장의 분할 패턴.

## 헷갈렸던 점 / 함정
- `map_get_by_value_rank_range_relative(bin, value, offset, return_type, count)` 처럼 **return_type 이 count 보다 앞**이다. count 자리에 return_type 을 넣으면 오류 없이 다른 반환 타입(정수 2 = REVERSE_INDEX) 으로 해석된다.
- `MAP_RETURN_KEY_VALUE` 가 dict 가 아니라 평탄한 리스트다. `MAP_RETURN_ORDERED_MAP`/`UNORDERED_MAP` 을 주면 맵으로 온다.
- rank 는 오름차순이다. Top-N 은 `rank_start=-N, count=N`.
- `list_append` 의 정책은 `{"write_flags": …}`, 맵은 `{"map_order": …, "map_write_flags": …}` 로 키 이름이 다르다.
- float 가 정렬에서 bytes 보다 뒤라 `[3, 1.5]` 를 정렬하면 `[3, 1.5]` 그대로다 (타입이 먼저, 값은 그 다음).

## 오해 → 실제 (테스트로 확인)
- **오해**: 혼합 타입 리스트를 정렬하면 숫자(int/float) 가 함께 섞여 값 순으로 선다.
  **실제**: 타입 순서가 먼저다. `[None, True, 3, "a", [1], {"x": 1}, b"\x00", 1.5]`. float 는 bytes 뒤. (`test_ordered_list_and_write_flags`)
- **오해**: `*_relative` 연산에 `MAP_RETURN_KEY` 를 주면 키 목록이 온다 (인자 순서를 count 앞에 return_type 으로 생각 안 함).
  **실제**: 인자 순서가 `(…, offset, return_type, count)` 라 바꿔 넣으면 `[1, 2]`(REVERSE_INDEX) 가 조용히 나온다. (`test_leaderboard_with_key_value_ordered_map`)
- **오해**: 중첩 깊이 초과는 명확한 오류 코드(ParamError 4 등) 로 온다.
  **실제**: 레코드 통째 쓰기는 `ServerError(1)` 로 뭉뚱그려진다. (`test_nesting_depth_limit_64`)

## 대응 테스트
- [tests/test_03_cdt_list_map.py](../tests/test_03_cdt_list_map.py)

## 참고
- List 타입: https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/list/
- Map 타입(순서/인덱스): https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/map/
- 타입 간 정렬 순서: https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/#ordering
- 중첩 CDT 와 ctx: https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/#nested-cdts
- Python list_operations: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.operations.html#module-aerospike_helpers.operations.list_operations
- Python map_operations: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.operations.html#module-aerospike_helpers.operations.map_operations
- cdt_ctx: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.cdt_ctx.html
- 8.2 중첩 64 한도: https://aerospike.com/docs/database/release/8-2-0/
