# 01. 레코드 CRUD 와 메타데이터

**한 줄 요약**: `put` 은 bin 단위 upsert 이고, 레코드 메타데이터는 `gen`(쓰기마다 +1) 과 `ttl` 둘뿐이다. 조건부 쓰기는 **정책**(`gen`/`exists`/`ttl`/`key`) 으로 거는데, 특히 TTL 은 **모든 put 이 다시 정하므로** ttl 정책을 안 준 put 하나가 만료를 지워 버린다.

## 핵심 개념
- **put = bin merge upsert** (`test_put_is_upsert_and_merges_bins`): 없으면 생성, 있으면 보낸 bin 만 덮어쓰고 나머지는 유지. bin 타입은 자유롭게 바뀐다(schemaless). `select` 는 일부 bin 만(없는 bin 은 무시), `remove_bin` 또는 값 `aerospike.null()` 로 bin 삭제, 값 `None` 인 bin 은 아예 전송되지 않는다. **마지막 bin 을 지우면 레코드가 사라진다**. `remove` 는 0 을 돌려주고 없는 키는 `RecordNotFound(2)`.
- **bin 타입** (`test_bin_types_and_serializer`): int(64비트 부호, 넘으면 클라이언트 `ParamError`), float, str, bytes/bytearray(둘 다 `bytes` 로 돌아옴), bool(7.0+ 네이티브; `send_bool_as=aerospike.INTEGER` 면 1/0), list, map(키는 str/int/bytes 만, float 키 거부), `aerospike.GeoJSON`(읽으면 `GeoJSON` 객체, `.unwrap()`). tuple/set/임의 객체는 기본 `SERIALIZER_NONE` 이 거부한다. 20.0 엔 `SERIALIZER_JSON`/`SERIALIZER_USER` 만 있고 pickle(`SERIALIZER_PYTHON`) 은 없다.
- **크기 한도** (`test_record_size_limit_and_bin_count`): 레코드 1MB(`max-record-size`, 넘으면 `RecordTooBig(13)`), 네임스페이스당 bin 이름 종류 65535(넘으면 `BinNameError(21)`). bin 1000개는 문제없다.
- **generation** (`test_generation_policies`): 쓰기마다 +1 (touch 포함). `policy={"gen": POLICY_GEN_EQ}` + `meta={"gen": n}` 이면 서버 gen 이 n 일 때만 쓴다(`RecordGenerationError(3)`), `GT` 는 보낸 값이 커야 한다. 성공해도 서버 gen 은 +1 일 뿐 보낸 값이 되지 않는다. 기본 `GEN_IGNORE` 에선 `meta["gen"]` 이 무시된다. `remove` 정책은 키가 `"generation"` 이다.
- **CAS 로 lost update 방지** (`test_cas_with_generation_prevents_lost_updates`): 스레드 4개 × 100번 read-modify-write 를 그냥 put 하면 최종값이 400 에 못 미치고, `GEN_EQ` + 재시도면 정확히 400(gen 401). 재시도가 수백 번 나므로 카운터는 02장의 `operate increment` 가 정답이다.
- **exists 정책** (`test_exists_policies`): `IGNORE`(기본 upsert), `CREATE`(있으면 `RecordExistsError(5)`), `UPDATE`(없으면 2, bin 합치기), `REPLACE`(없으면 2, 다른 bin 삭제), `CREATE_OR_REPLACE`.
- **TTL** (`test_ttl_is_set_per_write_via_policy`): 쓰기 정책 `ttl` 초. 특수값 `TTL_NAMESPACE_DEFAULT`(0), `TTL_NEVER_EXPIRE`(-1 = 4294967295), `TTL_DONT_UPDATE`(-2 = 4294967294). ttl 을 안 준 put 은 0 → 네임스페이스 `default-ttl`(우리는 0 = 영구) 로 **리셋**한다. 기존 TTL 을 지키려면 `TTL_DONT_UPDATE`. `touch(key, ttl)` 은 bin 은 두고 TTL/gen 만 갱신. 20.0 에서 `meta={"ttl": …}` 은 제거됐는데 **오류 없이 무시**된다.
- **사용자 키 저장** (`test_user_key_storage_with_key_send_policy`): 서버는 기본 digest 만 저장. `policy={"key": POLICY_KEY_SEND}` 로 쓴 레코드만 키가 저장돼 스캔/aql 의 PK 열에 보인다(한 번 저장되면 digest 정책 put 에도 남는다). 단건 읽기의 키 튜플은 **클라이언트가 채운다**: `get` 은 읽기 정책 key 가 SEND 가 아니면 `None`, SEND 면 (서버 저장 여부와 무관하게) 요청 키를 넣어 준다. `select`/`exists` 는 요청 키를 그대로 돌려준다.

## 헷갈렸던 점 / 함정
- `put` 에 ttl 정책을 빼먹으면 만료가 사라진다. 캐시 갱신 코드에서 흔한 사고. 메타데이터만 바꿀 땐 `touch`, 값만 바꿀 땐 `TTL_DONT_UPDATE`.
- `remove` 의 gen 조건 키는 `"generation"`, `put` 의 gen 정책은 `"gen"` + `meta={"gen"}`. 이름이 다르다.
- `get` 의 키 튜플에 `None` 이 있다고 "키가 저장 안 됐다" 고 단정할 수 없고, SEND 읽기 정책으로 키가 보인다고 "저장됐다" 고도 할 수 없다. 저장 여부는 스캔/쿼리(aql `select *`) 로만 보인다.
- bytearray 로 쓴 bin 은 bytes 로 돌아온다. 맵 안의 `None` 값은 `None` 으로 유지되지만 최상위 bin 값 `None` 은 전송조차 안 된다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 레코드에 TTL 100 을 줬으면 그 뒤 ttl 없는 `put` 도 남은 TTL 을 유지할 것이다.
  **실제**: ttl 없는 put 은 `TTL_NAMESPACE_DEFAULT`(0) 를 보내 영구(4294967295) 로 리셋된다. 유지하려면 `TTL_DONT_UPDATE`. (`test_ttl_is_set_per_write_via_policy`)
- **오해**: 20.0 에서 제거된 `meta={"ttl": …}` 은 `TypeError` 를 낼 것이다.
  **실제**: 아무 오류 없이 무시돼 TTL 이 기본값으로 리셋된다. (같은 테스트)
- **오해**: `POLICY_KEY_SEND` 로 쓴 레코드는 `get` 에도 사용자 키가 돌아올 것이다.
  **실제**: `get` 은 읽기 정책 key 가 SEND 일 때만 키를 채우고, 그마저도 서버 저장과 무관하게 클라이언트가 요청 키를 넣는다. 저장 여부는 aql 스캔의 PK 열로만 구분된다. (`test_user_key_storage_with_key_send_policy`)
- **오해**: GeoJSON bin 을 읽으면 문자열(JSON) 이 올 것이다.
  **실제**: `aerospike.GeoJSON` 객체. `.unwrap()` 이 dict. (`test_bin_types_and_serializer`)

## 대응 테스트
- [tests/test_01_records_crud_metadata.py](../tests/test_01_records_crud_metadata.py)

## 참고
- 레코드/메타데이터(generation, TTL): https://aerospike.com/docs/database/learn/architecture/data-storage/data-model/#record
- 쓰기 정책(gen/exists/key/ttl): https://aerospike-python-client.readthedocs.io/en/latest/aerospike.html#write-policies
- TTL 특수값: https://aerospike-python-client.readthedocs.io/en/latest/aerospike.html#ttl-constants
- Python 클라이언트 비호환 변경(meta ttl 제거, SERIALIZER): https://aerospike.com/docs/develop/client/python/incompatible/
- 데이터 타입: https://aerospike.com/docs/database/learn/architecture/data-storage/data-types/
- 레코드 크기 한도(max-record-size): https://aerospike.com/docs/database/reference/config/#max-record-size
