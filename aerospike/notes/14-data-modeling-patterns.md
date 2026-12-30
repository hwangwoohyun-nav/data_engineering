# 14. 데이터 모델링 패턴

**한 줄 요약**: Aerospike 모델링의 축은 "레코드 하나 = 원자성의 단위, 1MiB 한도, 키로만 찾는다" 이다. 그래서 큰 집합은 **키에 버킷을 넣어 쪼개고**(`id:버킷`), 집계/순위/최근 N 은 **CDT 맵·리스트를 레코드 안에서 연산**하며(operate 한 번), 여러 레코드가 필요하면 **batch** 로 모으고, 역조회가 필요하면 역방향 레코드 또는 보조 인덱스 중 하나를 고른다.

## 핵심 개념
- **1MiB 한도와 bucket** (`test_record_size_limit_and_buckets`): `max-record-size` 기본 1,048,576(device/memory 공통), 넘으면 `RecordTooBig(13)`. 동적으로 올릴 수 있지만(write block 8MiB 안) 네임스페이스마다. 문자열 키 맵 엔트리는 ~13B 라 8만 개쯤에서 한도 → 팔로워/피드 같은 큰 집합은 `feed:0`, `feed:1` … 로 나눠 `list_append` 하고 `batch_read` 로 재조립한다. `exp.RecordSize()` 로 크기를 잰다.
- **레이트 리미터** (`test_rate_limiter_fixed_and_sliding_window`): 고정 창은 **셋 수준 `default-ttl`**(7.1+, `set-config:…;set=<s>;default-ttl=2`) + `increment` 에 `TTL_DONT_UPDATE` + 필터 표현식 `LT(IntBin("n"), limit)`. 첫 increment 가 레코드를 만들며 셋 TTL 을 받고 이후는 TTL 을 건드리지 않아 창이 밀리지 않고, 한도를 넘으면 `FilteredOut(27)` 로 서버가 거른다(쓰기 없음). 만료 = 창 리셋. 슬라이딩 창은 `{timestamp: 1}` KEY_ORDERED 맵에 `map_remove_by_key_range(0, now-창)` → `map_put` → `map_size` 를 한 operate 로.
- **캐시** (`test_cache_aside`): populate 는 `exists: CREATE`(경쟁해도 하나만 성공, 5 RecordExistsError) + TTL, 읽기는 `read_touch_ttl_percent` 로 TTL 연장(LRU 비슷한 효과). 08장의 nsup/eviction 과 조합.
- **시계열** (`test_time_series_buckets`): 키 = `sensor:시간버킷(ts//3600)`, bin 은 KEY_ORDERED 맵 `{ts: value}`. 범위 조회는 걸치는 버킷 키를 계산해 `batch_operate(keys, [map_get_by_key_range(lo, hi)])` 한 번으로. 버킷 시작은 시간 경계에 맞춘다.
- **리더보드** (`test_leaderboard`): KEY_VALUE_ORDERED 맵 `{user: score}`. 상위 N = `map_get_by_rank_range(-N, N)`, 순위 = `map_get_by_key(user, RETURN_REVERSE_RANK)`(0-based), 점수 갱신+새 순위 = `operate_ordered([map_increment, map_get_by_key(…REVERSE_RANK)])`, 주변 = `map_get_by_value_rank_range_relative(value, offset, return_type, count)`(인자 순서 주의: return_type 이 count 앞), 상위 N 유지 = `map_remove_by_rank_range(0, k)`.
- **유니크 카운트** (`test_unique_count_hll`): 일별 레코드에 `hll_add(…, index_bits=12)`(3KB 고정), 주간 = `hll_get_union_count(bin, [다른 날 HLL bytes])`. 오차 ~2%.
- **위치** (`test_geo_with_filter`): geo2dsphere 인덱스 + `geo_within_radius` 쿼리에 표현식 필터(`Eq(StrBin("cat"), "cafe")`) 를 얹는다. 표현식 안의 geo 리터럴은 `aerospike.GeoJSON` 객체(`CmpGeo(GeoBin, GeoJSON)`) 여야 하고 JSON 문자열은 4 REQUEST_INVALID.
- **다대다** (`test_many_to_many`): 양방향 맵(`u:A.following`, `u:B.followers`) 은 두 레코드를 따로 쓰므로 원자적이지 않다(쓰기 2번, 읽기 1번). 대안은 한쪽만 쓰고 **mapkeys 보조 인덱스**(`p.contains(bin, INDEX_TYPE_MAPKEYS, "B")`) 로 역조회(쓰기 1번, 읽기는 인덱스 쿼리). 피드 조립은 `batch_read` 팬아웃.
- **키 타입** (`test_key_types`): int/str/bytearray 만 키가 된다(float/list/dict 는 `ParamError "key is invalid"`). `42` 와 `"42"` 는 다른 레코드. **bool 키는 int(1/0) 과 같은 digest**. digest-only 키는 `(ns, set, None, bytearray(20))`(bytes 는 "expected a bytearray"). bool bin 은 네이티브 bool(`send_bool_as` 기본 AS_BOOL, aql `true`, `BoolBin` 표현식).

## 헷갈렸던 점 / 함정
- 레코드 없는 상태에서 `LT(IntBin("n"), 3)` 필터 표현식은 쓰기를 막지 않는다(첫 요청이 레코드를 만든다). 존재 여부를 따지고 싶으면 `KeyExists()` 를 명시한다.
- 셋 default-ttl 은 `sets/test` 응답의 `default-ttl=` 로 확인한다. 네임스페이스 `default-ttl` 과 별개이고 `TTL_DONT_UPDATE` 로 만든 레코드에 적용된다(셋 설정이 없으면 네임스페이스 기본 = 영구).
- `RecordSize` 는 데이터보다 수십 바이트 크다(헤더, 셋 이름, bin 이름). 셋 이름 길이에 따라 달라 상수로 단정하지 않는다.
- 시간 버킷 키를 `ts//3600` 으로 만들면 "시작 시각" 이 시간 경계가 아닐 때 첫 버킷이 반 토막난다. 범위 조회의 버킷 목록도 같은 식으로 계산해야 빠짐이 없다.
- 같은 bin 에 여러 연산을 걸면 `operate` 결과 dict 는 마지막 값만 남는다 → `operate_ordered`.
- relative rank 의 음수 offset 은 아래쪽이 없으면 잘린다(결과가 count 보다 적다).

## 오해 → 실제 (테스트로 확인)
- **오해**: 필터 표현식이 bin 을 참조하면 레코드가 없을 때 거부된다.
  **실제**: 통과해 레코드가 만들어진다. (`test_rate_limiter_fixed_and_sliding_window`)
- **오해**: `map_get_by_value_rank_range_relative(bin, value, offset, count, return_type)`.
  **실제**: `(bin, value, offset, return_type, count)`. count 자리에 return_type 을 넣으면 INDEX 가 돌아온다. (`test_leaderboard`)
- **오해**: 표현식의 geo 비교 값은 GeoJSON 문자열이다.
  **실제**: `aerospike.GeoJSON` 객체여야 한다. 문자열은 4. (`test_geo_with_filter`)
- **오해**: `True` 키는 거부되거나 별도 레코드다.
  **실제**: int 1 과 같은 레코드. (`test_key_types`)

## 대응 테스트
- [tests/test_14_data_modeling_patterns.py](../tests/test_14_data_modeling_patterns.py)

## 참고
- 데이터 모델링 개요(키/셋/네임스페이스, 1MB 한도): https://aerospike.com/docs/database/learn/architecture/data-storage/data-model/
- `max-record-size` 설정: https://aerospike.com/docs/database/reference/config/#max-record-size , 셋 `default-ttl`: https://aerospike.com/docs/database/reference/config/#default-ttl
- 맵/리스트 CDT 연산(rank, relative rank, key range): https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.operations.html
- 표현식(필터/`RecordSize`/`CmpGeo`): https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.expressions.html
- HLL: https://aerospike.com/docs/database/learn/data-types/hll/ , Geospatial: https://aerospike.com/docs/database/learn/data-types/geospatial/
- 레이트 리미터/시계열 모델링 글: https://aerospike.com/developer/blog/rate-limiting-with-aerospike/ , https://aerospike.com/developer/blog/time-series-data-modeling/
