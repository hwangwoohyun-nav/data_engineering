# 11. Presto C++ (Prestissimo) 워커

**한 줄 요약**: Presto C++ 워커는 Java coordinator 가 짠 계획을 Velox 엔진으로 실행한다. coordinator 에 네 줄(`native-execution-enabled=true` 등) 을 더하고 워커는 `prestodb/presto-native` 이미지로 띄우면 같은 SQL·같은 HMS 를 쓰면서 Java 워커가 메모리 한도로 죽던 집계/정렬을 몇 초 만에 끝낸다. 대신 `char(n)` 같은 일부 타입·함수가 없고 Hive 쓰기는 Parquet/DWRF 만 된다.

## 핵심 개념
- **클러스터 구성**: Java 워커와 C++ 워커는 한 클러스터에 못 섞는다(coordinator 설정이 다르다). 이 실습은 `--profile native` 로 **별도 coordinator(18091) + C++ 워커** 를 띄우고 HMS/S3 는 공유한다.
  - coordinator `config.properties`: `native-execution-enabled=true`, `optimizer.optimize-hash-generation=false`, `regex-library=RE2J`, `use-alternative-function-signatures=true` (문서가 "그대로" 요구).
  - 워커 `config.properties`: `discovery.uri`, **`presto.version` 이 coordinator 의 `/v1/info` nodeVersion(`0.300-01f660f`) 과 같아야 등록된다**, `http-server.http.port=7777`, `system-memory-gb`/`query-memory-gb`(기본 57/38GB 라 줄였다). `node.properties` 엔 `node.internal-address`(compose 서비스 이름).
  - 워커 이미지의 entrypoint 는 `presto_server --etc-dir=/opt/presto-server/etc` 하나다. 플러그인 디렉터리를 읽지 않으므로 커넥터는 코드에 내장된 것(hive, iceberg, tpch 등) 만 된다.
- **카탈로그 차이**: 워커 쪽 Hive 커넥터 이름은 `hive` (Java 는 `hive-hadoop2`). coordinator 쪽은 그대로 `hive-hadoop2` 다. S3 키는 `${AWS_S3_ACCESS_KEY}` 처럼 **환경 변수 치환** 으로 넣는다. tpch 는 C++ 쪽이 표준 열 이름(`l_extendedprice`) 만 알아서 coordinator 카탈로그에 `tpch.column-naming=STANDARD` 를 줘야 한다 — 안 주면 `Column 'extendedprice' not found on TPC-H table` 로 실행 단계에서 죽는다.
- **등록 확인**: `system.runtime.nodes` 에 `http://presto-native-worker:7777`, 버전은 coordinator 와 같은 문자열. `SHOW SESSION LIKE 'native_%'` 로 C++ 전용 세션 속성(spill, dynamic filter 등) 이 보인다.
- **성능/메모리**: Java 워커(한도 1GB) 에서 `EXCEEDED_LOCAL_MEMORY_LIMIT` 로 죽던 sf3 `DISTINCT l_comment`(12M 그룹) 가 3초, sf2 윈도우 정렬(12M 행) 이 9초에 끝났다. C++ 엔진은 OOM killer/reserved pool 이 없고 Velox 의 memory arbitration 으로 관리한다 (문서).
- **타입 차이**: `char(n)` 은 `NOT_SUPPORTED: Failed to parse type [char(5)]`. `varchar(n)` 은 길이를 무시한다 — `typeof(CAST(x AS varchar(2)))` 가 Java 는 `varchar(2)`, C++ 은 `varchar` (값은 둘 다 잘린다; 잘라내기는 coordinator 의 cast 의미).
- **쓰기**: Hive 테이블에 ORC 로 INSERT 하면 `Unsupported file format in TableWrite: "ORC"`. `format = 'PARQUET'` CTAS 는 되고 파일 이름이 `<query_id>.<stage>.<task>...parquet` 꼴. Iceberg INSERT 는 된다 (새 스냅샷).
- **상호 운용**: HMS 를 공유하므로 Java 가 만든 ORC 테이블을 C++ 이 읽고, C++ 이 만든 Parquet 테이블을 Java 가 읽는다.

## 헷갈렸던 점 / 함정
- `presto.version` 이 다르면 워커가 announcement 는 성공해도 coordinator 가 무시한다. 버전 문자열은 `/v1/info` 로 확인한다.
- 상수 식(`SELECT TIME '12:00:00'`) 은 coordinator 가 접어 버려 C++ 미지원 여부를 못 본다. 테이블 열에 cast 해야 워커에서 평가된다.
- `EXPLAIN` 은 coordinator 가 만들므로 두 클러스터가 거의 같다 (함수 이름이 `presto.default.count` 로 찍히는 건 둘 다). 어느 엔진이 실행했는지는 `system.runtime.nodes` 로 본다.
- 첫 Hive 읽기는 메타스토어/S3 캐시 준비로 몇 초 걸릴 수 있다.

## 오해 → 실제
- **오해**: Java 와 C++ 워커가 tpch 커넥터를 같은 열 이름으로 본다.
  **실제**: C++ 은 STANDARD 이름만 안다. coordinator 카탈로그에 `tpch.column-naming=STANDARD` 가 필요하고, 그러면 `extendedprice` 는 `SYNTAX_ERROR` 다 (`test_tpch_uses_standard_column_names_on_native`).
- **오해**: C++ 워커도 Hive 기본 포맷(ORC) 으로 쓴다.
  **실제**: ORC 쓰기는 `NOT_SUPPORTED`, Parquet 만 된다 (`test_shared_metastore_lets_both_engines_read_each_other`).
- 맞은 예측: `char(n)` 미지원, `varchar(n)` 길이 무시, Java 에서 OOM 나던 쿼리가 C++ 에서 완주, Iceberg 읽기/쓰기 가능.

## 대응 테스트
- [tests/test_11_native_worker.py](../tests/test_11_native_worker.py) (`docker compose --profile native up -d` 가 없으면 skip)

## 참고
- Presto C++ 설치(docker compose): https://prestodb.io/docs/current/presto_cpp/installation.html
- Presto C++ 속성(coordinator 4줄, 워커 메모리): https://prestodb.io/docs/current/presto_cpp/properties.html
- Presto C++ 한계(타입/함수/메모리): https://prestodb.io/docs/current/presto_cpp/limitations.html
- Velox: https://github.com/facebookincubator/velox
