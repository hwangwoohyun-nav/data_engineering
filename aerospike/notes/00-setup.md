# 00. 환경과 데이터 모델

**한 줄 요약**: Aerospike 는 `(namespace, set, key)` 로 지목한 **레코드**(bin 들의 dict) 를 20바이트 **digest** 로 해시해 4096 파티션 중 하나에 두는 분산 키-값 저장소다. 서버는 키 대신 digest 만 기억하고(그래서 `get` 의 키가 `None`), 네임스페이스마다 저장 엔진(파일/SSD `device` 또는 `memory`) 을 고른다. 모든 운영 정보는 텍스트 **info 프로토콜** (`asinfo -v "namespace/test"`) 로 본다.

## 핵심 개념
- **구성 단위** (`test_record_put_get_shape_and_key_not_stored`): namespace(물리 저장 정책 단위, 설정 파일 전용·동적 추가 불가, CE 최대 2개) ⊃ set(테이블 같은 논리 묶음, 첫 put 때 암묵 생성, 레코드를 다 지워도 이름은 남음, 네임스페이스당 4095개) ⊃ record(키 하나, bin dict, 메타 `gen`/`ttl`) ⊃ bin(열, 이름 15자, 타입 int/float/str/bytes/bool/list/map/GeoJSON/HLL). `get` 은 `(key, meta, bins)`, `exists` 는 없는 키에 예외 대신 `(key, None)`, `get` 은 `RecordNotFound`(code 2).
- **digest** (`test_digest_is_ripemd160_of_set_and_typed_key`): `RIPEMD-160(set + 타입바이트 + 키바이트)`. 문자열 키는 타입 3, 정수 키는 타입 1 + 8바이트 big-endian, `bytearray` 키는 blob 타입 4. **네임스페이스는 안 들어간다** (같은 셋/키면 test 와 mem 에서 digest 가 같다). 정수 `1` 과 문자열 `"1"` 은 다른 레코드. 파티션 ID 는 digest 앞 12비트(little-endian) → 0~4095. `aerospike.calc_digest()` 로 클라이언트에서 계산할 수 있다.
- **키는 기본 저장 안 됨**: 서버 인덱스 엔트리(64B) 엔 digest 만 있다. `get` 이 돌려주는 키 튜플 `(ns, set, None, digest)` 의 세 번째가 `None` 인 이유. 키를 보존하려면 쓰기 정책 `key: aerospike.POLICY_KEY_SEND` (01장). 셋이 `None` 인 레코드(셋 없음) 도 된다.
- **저장 엔진** (`test_two_namespaces_with_different_storage_engines`): `test` 는 `storage-engine device { file … filesize 2G }`(재시작해도 데이터 유지, 09장), `mem` 은 `storage-engine memory { data-size 512M }`(재시작하면 빔). 둘 다 인덱스는 메모리(`index-type mem`). 메모리 엔진도 8개 stripe 로 device 처럼 write block 을 관리한다. 공통 기본값: `max-record-size` 1MB, `stop-writes-used-pct` 70, `stop-writes-sys-memory-pct` 90. 우리는 `nsup-period 5`(만료 스레드, 기본 0=끔) 와 `default-ttl 0` 으로 뒀다.
- **info 프로토콜** (`test_info_protocol_and_node_id`): `명령\t응답` 한 줄 텍스트. `statistics` 는 `k=v;k=v`, `sets` 는 `k=v:k=v;레코드…`. 클라이언트 `info_random_node`/`info_single_node`/`info_all`, 컨테이너 `asinfo -v`, 8.1+ 의 **관리 포트 3003** 은 `proto-fd-max` 한도 밖이라 클라이언트 연결이 꽉 차도 운영 명령이 된다. `get-config:context=service` 로 설정 조회, `set-config:` 로 동적 변경(13장).
- **노드 ID**: fabric 포트(3001 = `0xBB9`) + MAC 6바이트 → `BB9…` 15자리 hex. 설정 `node-id a1` 처럼 바꿀 수 있다(클러스터 설정). 단일 노드면 자기가 principal(`cluster_principal == paxos_principal`).
- **광고 주소**: `service` 는 컨테이너 IP, `service-clear-alt` 는 `alternate-access-address/port` 로 광고한 `127.0.0.1:13000`. bridge 네트워크에서 호스트 클라이언트는 `use_services_alternate: True` 로 후자를 써야 한다 (안 쓰면 seed 에만 붙고 다른 노드엔 못 간다, 10장).
- **CE 피처 플래그** (`test_versions_edition_and_features`): `features` 에 `cdt-list;cdt-map;cdt-index;geo;float;udf;batch-any;pquery;pscans;sindex-exists;…`. CE 에 **없는 것**: Strong Consistency, 트랜잭션(8.0), ACL/TLS, XDR, rack awareness, durable delete, fast restart, 압축. 네임스페이스 2개·8 노드·2.5TB 한도.
- **기본 정책** (`test_default_policies`): 읽기 `max_retries 2`, 쓰기 `0`(멱등이 아니므로), 쿼리 `total_timeout 0`(무한)·`max_retries 5`, `socket_timeout 30000`, `key DIGEST`, `exists IGNORE`(upsert), `gen IGNORE`, `replica SEQUENCE`, `commit_level ALL`. `client.get_policies()` 로 확인한다. `aerospike.__version__` 은 없고 `importlib.metadata.version("aerospike")`.
- **도구**: 서버 이미지엔 `asinfo`/`asadm`, tools 이미지(`docker compose run --rm tools`) 엔 `aql`(SQL 비슷한 조회), `asbackup/asrestore`, `asbench`. `aql` 로 같은 레코드를 본다 (`test_aql_tool_sees_the_same_record`).

## 실습 순서
```bash
cd aerospike
docker compose up -d --wait                               # 단일 노드 127.0.0.1:13000
uv sync && uv run pytest tests/test_00_setup.py -v
docker exec learn-aerospike asinfo -v build               # 8.2.0.2
docker exec learn-aerospike asinfo -v "namespace/test" | tr ';' '\n' | grep storage-engine=
docker exec learn-aerospike asadm -e "info"               # 클러스터/네임스페이스 요약
docker compose run --rm tools aql -h aerospike -c "show sets"
docker compose --profile cluster up -d --wait             # 10~11장용 3 노드 (13010/13020/13030)
docker compose --profile cluster down -v
```

## 헷갈렸던 점 / 함정
- 공식 이미지 entrypoint 는 `/etc/aerospike/aerospike.template.conf` 를 평가해 `/etc/aerospike/aerospike.conf` 를 **다시 쓴다**. 그 경로에 설정을 `:ro` 로 마운트하면 `Read-only file system` 으로 죽는다. 다른 경로(`/opt/aerospike/etc/`) 에 마운트하고 `asd --foreground --config-file …` 로 띄웠다.
- 기동 로그의 best-practice WARNING(`max-map-count`, `min-free-kbytes`, THP, swappiness) 은 커널 파라미터라 컨테이너 안에서 못 고친다. 학습엔 무해하다.
- 8.1 에서 info 포트 3003(telnet) 이 없어지고 **관리 포트** 3003 이 됐다. 설정에 `network { info { … } }` 를 넣으면 거부된다. `admin { port 3003 }`.
- 셋 이름 64자는 서버가 아니라 **클라이언트**가 `ParamError(-2) key is invalid` 로 거른다. bin 이름 16자는 서버 `BinNameError(21)`. 셋 63자/bin 15자가 한도.
- `sets` 응답은 레코드 구분이 `;`, 필드 구분이 `:` 라 `statistics` 와 파서가 다르다 (`conftest.parse_info(sep=":")`).
- Python `bytes` 키는 문자열 키로 취급된다 (`put((ns, set, b"1"))` 이 `"1"` 과 같은 레코드, `calc_digest` 는 `TypeError`). blob 키는 `bytearray` 로 준다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `get` 이 돌려주는 키 튜플엔 내가 넣은 사용자 키가 그대로 있을 것이다.
  **실제**: `(ns, set, None, digest)`. 서버는 digest 만 저장하고 사용자 키는 `key: POLICY_KEY_SEND` 로 보내야 저장된다. (`test_record_put_get_shape_and_key_not_stored`)
- **오해**: Python `bytes` 키는 blob 키(타입 4) 로 해시될 것이다.
  **실제**: `bytes` 는 문자열 키와 같은 digest 로 저장되고 `calc_digest` 는 `TypeError`. blob 키 타입은 `bytearray` 다. (`test_digest_is_ripemd160_of_set_and_typed_key`)
- **오해**: 셋 이름이 63자를 넘으면 서버가 오류 코드를 돌려줄 것이다.
  **실제**: 클라이언트가 보내기 전에 `ParamError(-2)` 로 거른다. 서버까지 가는 건 bin 이름 한도(21) 다. (`test_name_limits`)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 아키텍처 개요: https://aerospike.com/docs/database/learn/architecture/
- 데이터 모델(namespace/set/record/bin): https://aerospike.com/docs/database/learn/architecture/data-storage/data-model/
- 레코드 digest 와 파티션: https://aerospike.com/docs/database/learn/architecture/data-distribution/
- 네임스페이스 설정 레퍼런스: https://aerospike.com/docs/database/reference/config/
- info 명령 레퍼런스: https://aerospike.com/docs/database/reference/info/
- Database 8.1 릴리스 노트(관리 포트 3003): https://aerospike.com/docs/database/release/8-1
- Database 8.2 릴리스 노트: https://aerospike.com/docs/database/release/8-2-0/
- 에디션 비교표: https://aerospike.com/products/product-matrix/
- Docker 이미지: https://hub.docker.com/r/aerospike/aerospike-server
- Python 클라이언트 API: https://aerospike-python-client.readthedocs.io/en/latest/client.html , 정책: https://aerospike-python-client.readthedocs.io/en/latest/aerospike.html
- Python 클라이언트 릴리스(20.0.0): https://github.com/aerospike/aerospike-client-python/releases
