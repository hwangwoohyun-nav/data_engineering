# 12. 클라이언트 정책과 오류

**한 줄 요약**: 모든 호출은 정책 dict 로 동작을 바꾸고, 정책은 **C 클라이언트 기본값 → `client(config)["policies"]` → 호출 인자** 순으로 덮인다. 오류는 `aerospike.exception` 계층으로 오며 코드 부호가 출처다(음수 = 클라이언트, 양수 = 서버, 9 = 타임아웃). 쓰기 타임아웃은 `in_doubt=True`, 즉 "적용됐는지 모름" 이다.

## 핵심 개념
- **정책 계층과 기본값** (`test_policy_layers_and_defaults`): `get_policies()` 로 전부 본다. 기본 `total_timeout` 은 read/write 1000(실습 conftest 는 5000 으로 올림), operate/remove/batch 1000, query 0(무제한). **쓰기 계열 `max_retries 0`**(비멱등이라 재시도 안 함), read/batch 2, query 5. `socket_timeout 30000`, `timeout_delay 3000`, `key DIGEST`, `commit_level ALL`, `replica SEQUENCE`, `read_mode_ap ONE`, `info.timeout 1000`. config 의 `policies.write.key = SEND` 를 주면 모든 put 이 키를 저장한다. **모르는 정책 키는 조용히 무시**된다 → `validate_keys: True` 로 만들면 `ParamError`. 타입이 틀리면 `ParamError(-2) "total_timeout is invalid"`.
- **예외 계층** (`test_exception_hierarchy_and_attributes`): `AerospikeError` ← `ClientError(-1)`(ParamError -2, ConnectionError -10, BatchFailed -16, NoResponse -15, MaxRetriesExceeded -12…) / `ServerError(1)`(RecordError: RecordNotFound 2, RecordGenerationError 3, RecordExistsError 5, BinNotFound 17 …, FilteredOut 27, ForbiddenError 22, ServerFull 8, UDFError 100, IndexError 204: IndexNotFound 201, NamespaceNotFound 20, ClusterError 11, AdminError …) / `TimeoutError(9)`. 속성 `code/msg/file/line/in_doubt/subcode(8.2)`, `args[0]` 이 코드. 서버 메시지 앞엔 노드 주소가 붙는다. 서버로 못 보내는 입력 오류(직렬화 불가, 63자 넘는 set 이름) 는 전부 `ParamError`, 네임스페이스 오류는 서버가 20 으로.
- **타임아웃과 in_doubt** (`test_timeouts_and_in_doubt`): `total_timeout 1` 로 큰 쓰기를 하면 `TimeoutError(9)` + `in_doubt True`, 그런데 서버엔 적용돼 있다. in_doubt 인 쓰기는 "다시 쓰면 두 번 적용될 수 있는지" 를 따져 재시도한다(increment 는 위험, put 은 멱등). 서버 오류(2 등) 는 `max_retries`/`sleep_between_retries` 와 무관하게 즉시 돌아온다 — 재시도는 네트워크/타임아웃에만.
- **연결 오류** (`test_connection_errors_and_closed_client`): 닫힌 포트 → `ConnectionError(-10) "Failed to connect"`(`connect_timeout` 안에), `cluster_name` 불일치 → `ClientError "Invalid node"`, `close()` 뒤 호출 → `ClusterError(11) "No connection to aerospike cluster"`. `is_connected()`.
- **CE 에서 EE 전용** (`test_enterprise_only_features_on_ce`): `compress: True`(8.2 wire compression) → 25 `ENTERPRISE_ONLY`, `admin_*` → `SecurityNotSupported(51)`, `durable_delete` → 25(09장). `commit_level MASTER`/`read_mode_ap ALL` 같은 AP 정책은 CE 도 받는다.
- **직렬화** (`test_user_serializer_and_json`): 기본 `SERIALIZER_NONE` 은 int/float/str/bytes/list/dict/bool/GeoJSON/HLL 외 타입을 `ParamError` 로 거부. `aerospike.set_serializer/deserializer` + `put(serializer=SERIALIZER_USER)`(또는 config `serialization=(ser, deser)`) 로 사용자 직렬화 → **serializer 는 str 을 돌려줘야** 하고(bytes 는 `Unable to set as_bytes`) blob 으로 저장된다(aql 은 16진수 덤프). `SERIALIZER_JSON` 은 dict 를 그대로 MAP 으로 둔다. 19.x 에서 `SERIALIZER_PYTHON`(pickle) 은 제거됐다.
- **클라이언트 metrics** (`test_client_metrics`): `enable_metrics(MetricsPolicy(interval=…))` → `get_stats()` 가 `ClusterStats(retry_count, nodes[NodeStats(address, port, name, error_count, timeout_count, conns(opened/closed/in_pool/in_use…))])`. 동기 클라이언트는 요청마다 풀에서 꺼내 쓰고 돌려준다(`in_use 0`).

## 헷갈렸던 점 / 함정
- **저장된 키는 읽기 정책에도 `key: SEND` 가 있어야 돌아온다**. 쓰기만 SEND 로 하고 `get` 하면 `None` 이라 "안 저장됐다" 고 오해하기 쉽다. 반대로 읽기에 SEND 를 주면 저장 안 된 키도 요청의 키를 그대로 돌려주므로 `get` 결과의 키는 저장 증거가 아니다 → `KeyExists()` 표현식이나 aql 로 본다.
- 호출 정책에 `key: POLICY_KEY_DIGEST`(값 0) 를 줘도 config 의 SEND 를 못 되돌린다. 0 이 "미지정" 과 같은 값이기 때문. 상수 값이 0 인 기본값들(DIGEST, GEN_IGNORE, EXISTS_IGNORE, COMMIT ALL …) 은 모두 같은 성질이다.
- 타임아웃 재현은 로컬에선 불안정하다(1ms 안에 끝나기도). 테스트는 날 때까지 반복한다.
- 사용자 serializer 에서 bytes 를 돌려주면 오류 메시지가 재귀적으로 여러 번 찍힌다("During handling of the above exception…"). str 로.
- `enable_metrics()` 는 켜는 순간 `report_dir`(기본 `.`) 에 `metrics-<시각>.log` 를 만들고 interval 마다 쓴다. 테스트는 `report_dir=tmp_path` 로 준다 (처음엔 cwd 에 로그가 쌓여 커밋될 뻔했다).

## 오해 → 실제 (테스트로 확인)
- **오해**: 정책 dict 에 오타가 있으면 바로 오류가 난다.
  **실제**: 무시된다. `validate_keys: True` 일 때만 `ParamError`. (`test_policy_layers_and_defaults`)
- **오해**: `max_retries` 를 주면 `RecordNotFound` 같은 오류도 재시도한다.
  **실제**: 서버가 답한 오류는 재시도하지 않는다. 즉시 반환. (`test_timeouts_and_in_doubt`)
- **오해**: `TimeoutError` 면 쓰기가 적용되지 않았다.
  **실제**: `in_doubt=True` 이고 실제로는 적용돼 있었다. (`test_timeouts_and_in_doubt`)
- **오해**: 사용자 serializer 는 bytes 를 돌려준다.
  **실제**: str 이어야 한다. bytes 는 `Unable to set as_bytes`. (`test_user_serializer_and_json`)
- **오해**: config 에 `write.key = SEND` 를 두면 `get` 이 키를 돌려준다.
  **실제**: 읽기 정책에도 SEND 가 있어야 하고, 그마저도 저장 여부와 무관하게 요청 키를 돌려준다. (`test_policy_layers_and_defaults`)

## 대응 테스트
- [tests/test_12_client_policies_errors.py](../tests/test_12_client_policies_errors.py)

## 참고
- Python 클라이언트 설정과 정책, 직렬화, 예외: https://aerospike-python-client.readthedocs.io/en/latest/aerospike.html
- Client 메서드별 정책(write/read/operate/batch/apply/remove/info): https://aerospike-python-client.readthedocs.io/en/latest/client.html
- 예외 계층: https://aerospike-python-client.readthedocs.io/en/latest/exception.html
- 서버 오류 코드: https://aerospike.com/docs/database/reference/error-codes/
- 정책 개요(timeouts, retries, in-doubt): https://aerospike.com/docs/database/learn/policies/
- Python 클라이언트 비호환 변경(SERIALIZER_PYTHON 제거 등): https://aerospike.com/docs/develop/client/python/incompatible/
