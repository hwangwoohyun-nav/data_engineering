# 00. 환경: coordinator + worker + 메타스토어

**한 줄 요약**: Presto 는 **coordinator 가 계획·스케줄링을, worker 가 실행을** 맡는 MPP 엔진이고, 노드는 coordinator 에 내장된 discovery 서비스로 서로를 찾는다. 서버는 docker(`prestodb/presto:0.300`), 클라이언트는 `presto-python-client`(모듈 `prestodb`) 로 붙는다.

## 핵심 개념
- **Presto 와 Trino**: 2012 년 Facebook 에서 시작한 PrestoDB 가 원조다. 2019 년 창시자들이 PrestoSQL 로 갈라졌고 2020 년 말 Trino 로 이름을 바꿨다. 이후 PrestoDB(Linux Foundation 산하 Presto Foundation, Meta·Uber·IBM 등) 는 **Presto C++ (Prestissimo, Velox 기반 네이티브 워커)** 로, Trino 는 Java 안에서 장애 허용 실행·동적 카탈로그 등으로 갔다. 그래서 설정 키·함수·헤더(`X-Presto-*` vs `X-Trino-*`)·클라이언트 패키지가 조금씩 다르다. 이 주제는 그 차이를 짚어 가며 PrestoDB 를 배운다.
- **노드 역할**: `coordinator=true` 노드가 SQL 파싱·계획·스케줄링과 클라이언트 응답을 맡고, worker 가 split 을 실제로 처리한다. `node-scheduler.include-coordinator=false` 면 coordinator 는 실행에 참여하지 않는다 (학습용으로 둘을 분리해 "어느 노드가 실행하나" 를 볼 수 있게 했다).
- **discovery**: worker 는 `discovery.uri` 로 coordinator 에 등록한다. Presto 는 coordinator 의 `config.properties` 에 **`discovery-server.enabled=true`** 를 명시해야 내장 discovery 서버가 뜬다 (Trino 는 자동). 등록된 노드는 `system.runtime.nodes` 로 본다 (`node_id`, `http_uri`, `node_version`, `coordinator`, `state`).
- **node.properties**: `node.id` 는 노드마다 달라야 한다. 공식 docker 이미지는 `node.id=${ENV:HOSTNAME}` 로 컨테이너 hostname 을 쓰므로 compose 에서 `hostname:` 을 주면 그 이름이 `node_id` 가 된다 (`presto`, `presto-worker`). `node.environment` 는 클러스터 안 모든 노드가 같아야 하고 `/v1/info` 의 `environment` 로 노출된다.
- **설정 파일 위치**: 이미지 안 `/opt/presto-server/etc/{config.properties, jvm.config, node.properties, catalog/*.properties}`. 이 주제는 `etc/` 를 볼륨으로 덮어쓴다. jvm.config 의 `-Xmx` 가 힙이고 이미지 기본은 1G 라 3G 로 올렸다 (`mem_limit: 4g`).
- **카탈로그 = `etc/catalog/<이름>.properties`**: 파일 이름이 카탈로그 이름, `connector.name` 이 커넥터다. `system.metadata.catalogs` 로 둘을 같이 볼 수 있다. Presto 의 Hive 커넥터 이름은 **`hive-hadoop2`** 다 (Trino 는 `hive`). 카탈로그 파일의 `${ENV:VAR}` 는 컨테이너 환경 변수로 치환된다 (자격 증명을 파일에 적지 않으려고 `.env` → compose `environment` → `${ENV:...}` 로 넘긴다).
- **주변 서비스**: Hive Metastore(Thrift 9083, Derby 내장) 는 Hive/Iceberg/Delta 커넥터의 테이블 메타데이터를, RustFS(S3 호환) 는 데이터 파일을, PostgreSQL 은 05장 페더레이션 원본을 맡는다. HMS 는 S3 경로를 검증하므로 HMS 쪽에도 s3a 설정(`metastore-site.xml`) 이 필요하다.
- **클라이언트**: `prestodb.dbapi.connect(host, port, user, catalog, schema)`. 인증이 없으면 `X-Presto-User` 헤더의 이름을 그대로 믿는다. `/v1/info` 는 인증 없이 JSON 으로 버전·coordinator 여부·`starting` 을 돌려주므로 healthcheck 에 쓴다.

## 헷갈렸던 점 / 함정
- `version()` 함수가 없다. 버전은 `system.runtime.nodes.node_version` 이나 `GET /v1/info` 의 `nodeVersion.version` 으로 본다. 값은 `0.300-01f660f` 처럼 **릴리스-커밋** 꼴이라 정확히 `0.300` 과 비교하면 틀린다.
- coordinator 에 `discovery-server.enabled=true` 를 빼먹으면 worker 가 등록되지 않아 쿼리가 영원히 큐에 머문다. `conftest` 는 active 노드가 2개가 될 때까지 기다린 뒤 테스트를 시작한다.
- `rustfs/rustfs` 이미지의 쉘은 busybox 라 `bash -c 'exec 3<>/dev/tcp/...'` healthcheck 가 실패한다 (`bash: not found`). 이미지에 들어 있는 `curl` 로 바꿨다.
- 공식 문서 사이트(prestodb.io) 는 자동 조회를 403 으로 막는다. 같은 내용의 소스는 GitHub `presto-docs/src/main/sphinx` (태그 0.300) 에 있다.
- docker 이미지엔 `hostname` 바이너리가 없다 (`docker exec ... hostname` 실패). 노드 이름은 SQL 로 본다.

## 오해 → 실제
- **오해**: Trino 처럼 `SELECT version()` 이 `'0.300'` 을 돌려줄 것이다.
  **실제**: `Function version not registered` (SYNTAX_ERROR). Presto 엔 `version()` 이 없고 `SHOW FUNCTIONS LIKE '%version%'` 도 비어 있다. 버전은 `system.runtime.nodes.node_version` = `/v1/info` 의 `nodeVersion.version` = `0.300-01f660f` 로, `0.300` 뒤에 git 커밋이 붙는다 (`test_no_version_function_unlike_trino`, `test_server_version_from_nodes_table_and_info`).

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 배포(설정 파일, discovery): https://prestodb.io/docs/current/installation/deployment.html
- Docker 배포: https://prestodb.io/docs/current/installation/deploy-docker.html
- system 커넥터(`runtime.nodes`, `metadata.catalogs`): https://prestodb.io/docs/current/connector/system.html
- REST `/v1/info` 등: https://prestodb.io/docs/current/rest.html
- Python 클라이언트: https://github.com/prestodb/presto-python-client
- Presto Foundation / Trino 분리 배경: https://prestodb.io/blog/2019/09/23/presto-foundation , https://trino.io/blog/2020/12/27/announcing-trino.html
