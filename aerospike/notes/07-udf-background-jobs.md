# 07. UDF 와 백그라운드 잡

**한 줄 요약**: UDF 는 서버에 등록한 Lua 모듈이다. **record UDF** 는 한 레코드에 원자적으로 적용되는 함수(`apply`), **stream UDF** 는 쿼리 결과 스트림에 map/filter/reduce 를 거는 집계(`query.apply`), 그리고 둘 다 아닌 **백그라운드 잡**(`query_apply`/`scan_apply`/`execute_background`) 은 서버가 레코드를 돌며 UDF 나 쓰기 연산을 적용하고 클라이언트엔 job id 만 돌려준다. CE 에서도 전부 된다.

## 핵심 개념
- **등록** (`test_udf_registry`): `udf_put(path)` 가 `.lua` 파일을 통째로 모든 노드(`/opt/aerospike/usr/udf/lua/`) 에 배포한다. `udf_list()` 는 `{name, hash(sha1), type 0=LUA}`, `udf_get` 은 원문. info `udf-list`. 실행은 서비스 설정 `disable-udf-execution` 으로 끌 수 있다(기본 false). 실습 모듈: [udf/learn.lua](../udf/learn.lua), [udf/agg.lua](../udf/agg.lua).
- **record UDF** (`test_record_udf_apply`): `client.apply(key, module, function, args)`. 함수의 첫 인자 `rec` 는 레코드 핸들로 `rec[bin]` 읽기/쓰기, `aerospike:exists/create/update/remove(rec)`, `record.gen/ttl/setname/digest/key/numbins/set_ttl`. 없는 레코드도 빈 rec 로 들어와 `create` 로 만들 수 있고(읽기만 하면 gen 0, 레코드 생성 안 됨), 리턴값은 Lua 타입이 그대로 Python 으로(int/str/list/map). 인자는 int→number, str→string, list/map→userdata. 오류는 전부 `UDFError(100)`: `error("…")` 는 `learn.lua:36: boom from lua`, 없는 함수 `function not found`, 없는 모듈 `UDF: Execution Error 1`. 샌드박스라 `os/io/loadstring` 이 nil 이고 다른 레코드를 읽는 API 는 없다(한 레코드 = 한 트랜잭션). 통계 `client_udf_complete/error`.
- **stream UDF** (`test_stream_udf_aggregation`): `q.apply(module, fn)` 에서 `fn(stream)` 이 `stream : filter(f) : map(m) : reduce(r)` 를 돌려준다. 각 노드가 자기 파티션에서 reduce 까지 하고 클라이언트가 노드별 결과를 같은 reduce 로 합치므로 **reduce 는 결합법칙**을 만족해야 한다(맵 합치기는 `map.merge(a, b, fn)`). `where` 와 조합하면 인덱스로 좁힌 뒤 집계. 결과는 `results()` 의 원소 하나. 통계 `pi_query_aggr_complete`/`si_query_aggr_complete`.
- **백그라운드 잡** (`test_background_udf_and_ops`): `query_apply(ns, set, predicate, module, fn, args)` → job id(int). `job_info(id, JOB_QUERY)` 가 `{status 2=COMPLETED, progress_pct, records_read}`. UDF 없이 `q.add_ops([increment…])` + `execute_background()` 도 된다(포그라운드 쿼리에 쓰기 연산은 불가). `scan_apply` 는 predicate 없는 query_apply. 완료된 잡은 `query-show[:trid=…]` 에 `job-type=background-udf|background-ops`, `recs-succeeded`, `rps=10000`(`background-query-max-rps`) 로 남는다(`query-max-done` 100 개까지). 옛 `jobs:` info 는 8.x 에 없다. `batch_apply(keys, module, fn, args)` 는 배치로 record UDF 를 돌리고 결과가 `SUCCESS` bin 에 온다.
- **truncate** (`test_truncate_is_lut_based`): `truncate(ns, set, nanos)` 는 그 시각 **이전에 마지막 갱신된** 레코드만 비동기로 지운다(0 = 지금). 셋에 `truncate_lut` 가 남아 복제 지연으로 늦게 도착한 옛 쓰기도 거르고, 미래 시각은 `would truncate in the future` 로 거부.

## 헷갈렸던 점 / 함정
- `record.digest(rec)` 는 Lua 문자열이 아니라 `Bytes` userdata 라 `string.len` 이 실패한다(`bytes.size`). `record.ttl` 은 갱신 전 값을 돌려준다.
- UDF 모듈은 셋/네임스페이스와 무관하게 서버 전역이고 `udf_remove` 해야 사라진다. 같은 이름으로 `udf_put` 하면 덮어쓴다(해시로 확인).
- 백그라운드 잡은 **기본 10000 rps** 로 제한되어 큰 셋은 오래 걸린다(`recs-throttled` 통계). `job_info` 의 status 2 를 기다리지 않고 바로 읽으면 일부만 바뀌어 있다.
- `query-show` 전체 목록은 최근 100 개뿐이라 테스트 중 다른 쿼리가 많으면 밀려난다. `query-show:trid=<id>` 로 콕 집어 본다.
- 8.2 부터 `mod-lua.allow-unsafe-lua` 기본이 false(샌드박스) 인데 info `get-config:context=mod-lua` 는 없다(설정 파일 전용 컨텍스트).

## 오해 → 실제 (테스트로 확인)
- **오해**: 없는 레코드에 `apply` 하면 2(RecordNotFound) 가 난다.
  **실제**: 빈 rec 가 들어와 UDF 가 돌고, `aerospike:create` 를 부르지 않으면 레코드는 만들어지지 않는다(gen 0 반환). (`test_record_udf_apply`)
- **오해**: UDF 오류는 종류마다 코드가 다르다.
  **실제**: Lua 런타임 오류/없는 함수/없는 모듈 모두 100 `UDFError`, 메시지로만 구분. (`test_record_udf_apply`)
- **오해**: 완료된 백그라운드 잡 목록은 `jobs:module=query` 로 본다(옛 문서).
  **실제**: 8.x 에선 `unrecognized command`, `query-show` 다. job-type 문자열은 `background-udf`/`background-ops`. (`test_background_udf_and_ops`)
- **오해**: `truncate` 는 호출 시점 이전의 모든 레코드를 지우는 즉시 연산이다.
  **실제**: 비동기이고, 넘긴 LUT 기준이라 그 뒤에 쓴 레코드는 남는다. (`test_truncate_is_lut_based`)

## 대응 테스트
- [tests/test_07_udf_background_jobs.py](../tests/test_07_udf_background_jobs.py)

## 참고
- UDF 개요: https://aerospike.com/docs/database/learn/architecture/data-management/udf/
- Lua UDF API(record/aerospike/stream 모듈): https://aerospike.com/docs/server/guide/udf/developing_lua_modules
- Python apply/query_apply/scan_apply/job_info/udf_*: https://aerospike-python-client.readthedocs.io/en/latest/client.html#user-defined-functions
- Query.apply / execute_background / add_ops: https://aerospike-python-client.readthedocs.io/en/latest/query.html
- truncate: https://aerospike-python-client.readthedocs.io/en/latest/client.html#aerospike.Client.truncate
- info query-show / udf-list: https://aerospike.com/docs/database/reference/info/
- 8.2 mod-lua.allow-unsafe-lua: https://aerospike.com/docs/database/release/8-2-0/
