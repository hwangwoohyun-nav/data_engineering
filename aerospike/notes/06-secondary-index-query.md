# 06. 보조 인덱스와 쿼리

**한 줄 요약**: 보조 인덱스(sindex) 는 bin 값(또는 리스트 원소/맵 키·값/ctx 경로/표현식 결과) 에서 레코드로 가는 **메모리 인덱스**이고, `query.where()` 는 그 인덱스 하나로 후보를 좁힌 뒤 필터 표현식으로 더 거른다. 인덱스가 없는 bin 의 where 는 스캔으로 떨어지지 않고 **201** 이며, where 없는 query 가 곧 스캔이다(페이지네이션·파티션 필터·max_records).

## 핵심 개념
- **인덱스 종류** (`test_create_indexes_of_each_kind`): `index_single_value_create(ns, set, bin, INDEX_INTEGER|STRING|BLOB|GEO2DSPHERE, name, ctx=)`(19.1 통합 API), 컬렉션은 `index_list_create`/`index_map_keys_create`/`index_map_values_create`, ctx 로 맵 안 특정 키. `sindex-list:ns=test;v=v2` 가 `type=integer`(v1 은 아직 `numeric`), `indextype=list|mapvalues`, `context=[map_key(…)]`, `state=RW`. 같은 정의로 다시 만들면 0(멱등), 같은 이름 다른 정의는 `IndexFoundError(200)`. `sindex-stat` 에 `entries/load_pct/entries_per_rec`. 인덱스는 **truncate 해도 남는다** → `conftest.sindex` 픽스처가 모듈 끝에 지운다.
- **predicate** (`test_query_predicates`): `equals`, `between`(양끝 포함), `contains(bin, INDEX_TYPE_LIST|MAPKEYS|MAPVALUES, value)`, `geo_within_radius(bin, lon, lat, m)`, `geo_within_geojson_region`, ctx 는 `where(pred, ctx)` 위치 인자. **where 는 하나만**(두 번째는 `ClientError`), 추가 조건은 정책 `expressions` 필터, 열 선택은 `select()`. 인덱스 없는 bin 의 where 는 `IndexNotFound(201)`(노드별 sub-errors). 8.2 서버의 "인덱스 없으면 스캔" 옵티마이저(`allowScansWithWhere`) 는 Python 클라이언트 20.0 정책에 아직 없다. `expected_duration: QUERY_DURATION_SHORT` 는 서버가 `si_query_short_basic_complete` 로 따로 센다(짧은 쿼리는 큐를 안 거친다).
- **스캔/페이지네이션/파티션** (`test_scan_pagination_partitions_and_projection`): where 없는 query 는 스캔(`pi_query_*`). `max_records` + `paginate()` + `is_done()` 으로 7/7/6 페이지, 상태는 `get_partitions_status()` → `partition_filter: {"partition_status": …}` 로 재개. `partition_filter: {"begin", "count"}` 로 4096 파티션을 나눠 읽으면 합이 전체(병렬 덤프의 단위). `nobins` 옵션은 meta 만, `add_ops([read])` 로 프로젝션. Top-K(`order_by` + `top_k`) 는 **8.2.1+** 라 8.2.0 에선 `ParamError`.
- **표현식 인덱스 (8.1)** (`test_expression_index_and_where_with_expr`): `index_expr_create(ns, set, INDEX_TYPE_DEFAULT, INDEX_INTEGER, compiled_expr, name)` — bin 대신 표현식 결과(맵 안의 age) 에 인덱스. 조회는 `where_with_expr(같은 compiled_expr, between(None, a, b))` 또는 `where_with_index_name(name, pred)`. predicate 의 bin 자리는 `None`. sindex-list 에 `bin=null`, `exp=map_get_by_key(…)`.
- **셋 인덱스** (`test_set_index`): `index_set_create(ns, set, name)` → sets 의 `enable-index=true`. 셋이 네임스페이스의 작은 일부일 때 셋 스캔이 전체 PI 를 훑지 않게 한다. 끄기는 `index_remove` 또는 `set-config … enable-index=false`.

## 헷갈렸던 점 / 함정
- 인덱스 생성 직후 `load_pct` 가 100 이 되기 전에 쿼리하면 빈 결과가 나올 수 있다. `sindex-stat` 을 기다린다.
- 이름이 같고 정의가 같은 인덱스를 다시 만들면 오류가 없다. "만들어졌는지" 는 리턴값이 아니라 `sindex-list` 로 본다.
- `where()` 의 ctx 는 키워드 인자가 아니다(`TypeError: takes no keyword arguments`).
- geo region 의 경계점(127.0 과 127.035 근처) 은 부동소수 때문에 포함 여부가 흔들린다. 테스트는 안쪽 점만 단정한다.
- 인덱스는 네임스페이스 메모리(`sindex_used_bytes`, 16MB 단위 arena) 를 쓰고 truncate 로 지워지지 않는다. 실습 중 만든 인덱스를 지우지 않으면 쌓인다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 8.2 서버는 인덱스 없는 where 를 스캔으로 처리한다(릴리스 노트의 옵티마이저).
  **실제**: Python 20.0 에서는 `IndexNotFound(201)`. 그 기능은 클라이언트 정책(`allowScansWithWhere`) 이 켜야 하는데 Python 엔 아직 없다. (`test_query_predicates`)
- **오해**: 같은 이름의 인덱스를 다시 만들면 "이미 있음" 오류가 난다.
  **실제**: 정의가 같으면 0(멱등), 정의가 다를 때만 200. (`test_create_indexes_of_each_kind`)
- **오해**: `order_by`/`top_k` 는 8.2 라면 된다.
  **실제**: 8.2.1 부터. 8.2.0.2 에선 클라이언트가 "not supported by all nodes" 로 거부. (`test_scan_pagination_partitions_and_projection`)
- **오해**: `partition_filter` 는 `results(None, {...})` 의 options 자리에 준다.
  **실제**: 정책 dict 의 `partition_filter` 키다. options 는 `nobins` 뿐. (같은 테스트)

## 대응 테스트
- [tests/test_06_secondary_index_query.py](../tests/test_06_secondary_index_query.py)

## 참고
- 보조 인덱스 개요: https://aerospike.com/docs/database/learn/architecture/data-storage/secondary-index/
- 쿼리(Python Query 클래스, 페이지네이션/파티션 필터): https://aerospike-python-client.readthedocs.io/en/latest/query.html
- 인덱스 API: https://aerospike-python-client.readthedocs.io/en/latest/client.html#index-operations
- predicates: https://aerospike-python-client.readthedocs.io/en/latest/predicates.html
- 표현식 인덱스(8.1): https://aerospike.com/docs/database/release/8-1
- 셋 인덱스: https://aerospike.com/docs/database/learn/architecture/data-storage/set-index/
- sindex-list/sindex-stat info: https://aerospike.com/docs/database/reference/info/#sindex-list
- 8.2 옵티마이저/integer 타입: https://aerospike.com/docs/database/release/8-2-0/
