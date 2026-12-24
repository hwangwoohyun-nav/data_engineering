# 00. 환경: coordinator + worker + 메타스토어

**한 줄 요약**: Trino 는 **coordinator 가 SQL 을 계획·스케줄하고 worker 가 실행하는** 클러스터다. 클라이언트는 coordinator 의 HTTP 포트 하나만 알고, 데이터는 커넥터가 각 저장소(S3·PostgreSQL·…)에서 읽어 온다.

## 핵심 개념
- **노드 역할**: `coordinator=true` 노드가 파싱·분석·계획·스케줄링을 맡고, `coordinator=false` 노드(worker)가 task 를 실행한다. 둘은 `discovery.uri`(coordinator 주소)로 서로를 찾는다. `system.runtime.nodes` 에 두 노드가 `active` 로 보인다 (`test_two_nodes_one_coordinator`).
- **`node-scheduler.include-coordinator=false`**: coordinator 는 task 를 받지 않는다. 테이블을 읽지 않는 `SELECT 1` 조차 worker 의 task 하나로 실행된다 (`test_even_select_one_runs_on_worker`). 단일 노드 실습(이미지 기본 설정)은 이 값이 `true` 라 coordinator 가 둘 다 한다.
- **카탈로그 = 커넥터 인스턴스**: `etc/catalog/<이름>.properties` 한 파일이 카탈로그 하나. `connector.name` 이 어떤 플러그인을 쓸지 정한다. 이 환경은 `tpch`(내장 생성기), `memory`, `jmx`, `system`(항상 있음), `postgres`(PostgreSQL 커넥터), `hive`/`iceberg`/`delta`(S3 + Hive Metastore) 8개 (`test_all_catalogs_loaded`).
- **레이크 커넥터의 두 축**: 테이블 "정의" 는 Hive Metastore(Thrift, 9083) 에, "데이터" 는 S3(RustFS) 에 있다. Trino 484 는 레거시 Hadoop S3 지원이 빠졌고(481) 네이티브 S3 파일시스템(`fs.s3.enabled=true`, `s3.endpoint`, `s3.path-style-access`)만 쓴다. 메타스토어 자체도 S3 위치를 확인하므로 HMS 컨테이너에 hadoop-aws classpath 와 `fs.s3.impl` 설정을 넣었다 (06장에서 검증).
- **설정 파일의 비밀**: 카탈로그 속성 값에 `${ENV:LEARN_PG_PASSWORD}` 처럼 쓰면 컨테이너 환경 변수에서 읽는다. 실제 값은 `.env` 에만 있고 compose 와 테스트가 같은 파일을 읽는다.
- **클라이언트**: `trino` 패키지는 HTTP 로 coordinator 의 `/v1/statement` 에 쿼리를 보내고 결과를 받는다 (04장). `/v1/info` 로 버전·역할을 알 수 있다 (`test_client_talks_only_to_coordinator`).

## 헷갈렸던 점 / 함정
- **JVM 힙은 컨테이너 메모리 한도로 정해진다**: 이미지의 `jvm.config` 가 `-XX:MaxRAMPercentage=80` 이라 `mem_limit` 을 안 주면 호스트 메모리(124GB)의 80% 를 힙으로 잡는다. compose 에 `mem_limit` 을 꼭 둔다 (`LEARN_TRINO_MEM_LIMIT`, 기본 4g).
- **포트 충돌**: 18080/18090/19000 이 이 머신의 다른 컨테이너와 겹쳐 18180/19010 을 썼다. 겹치면 `docker compose up` 이 "port is already allocated" 로 멈춘다.
- **RustFS 이미지엔 bash 가 없다**: healthcheck 를 `curl` 로 썼다. 루트 경로는 인증 없이 403 이 돌아오는데, 응답이 온다는 것 자체가 살아 있다는 뜻이다.
- **worker 가 붙기 전**: coordinator 는 health 가 되어도 worker 가 아직 없으면 쿼리가 실행되지 않고 기다린다. conftest 는 active 노드가 2개가 될 때까지 기다린다.

## 오해 → 실제
- **오해**: 네이티브 S3 파일시스템을 켜는 속성은 `fs.native-s3.enabled` 다 (예전 문서 기억).
  **실제**: 현재 문서와 484 는 `fs.s3.enabled` 다. 레거시 Hadoop 기반 S3 가 481 에서 제거되면서 "native" 수식어가 빠졌다. 이 이름으로 카탈로그 8개가 모두 로드된 것이 증거다 (`test_all_catalogs_loaded`).
- **예측 (맞음)**: "`SELECT 1` 은 worker 가 실행한다" → 맞다. coordinator 가 스케줄링에서 빠져 있으면 테이블 없는 쿼리도 worker 의 task 가 된다 (`test_even_select_one_runs_on_worker`).

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 공식 문서: https://trino.io/docs/current/overview/concepts.html (coordinator/worker/catalog)
- 배포 설정: https://trino.io/docs/current/installation/deployment.html , Docker: https://trino.io/docs/current/installation/containers.html
- S3 파일시스템: https://trino.io/docs/current/object-storage/file-system-s3.html , 메타스토어: https://trino.io/docs/current/object-storage/metastores.html
- 릴리스 노트(481, 레거시 S3 제거): https://trino.io/docs/current/release/release-481.html
