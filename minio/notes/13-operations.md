# 13. 운영: 설정·헬스·메트릭·감사·트레이스·쿼터

**한 줄 요약**: 운영 면은 전부 `mc admin` 과 HTTP 엔드포인트 몇 개로 돈다. 설정은 서브시스템별 key=value(`mc admin config get/set/reset/export`, 대부분 동적이고 알림/감사 타깃만 재시작), 헬스는 `/minio/health/{live,ready,cluster,cluster/read}`, 메트릭은 Prometheus v2/v3(JWT bearer 토큰, `mc admin prometheus generate`), 감사는 `audit_webhook`(요청마다 JSON 한 건), 실시간은 `mc admin trace`, 용량 제한은 `mc quota`(하드 한도, 스캐너 집계 기준).

## 핵심 개념
- **설정** (`test_config_subsystems_and_export`): `mc admin config get local api` 처럼 서브시스템 단위. `set` 은 즉시 저장되고 대부분(api, storage_class, scanner, ilm…) 즉시 적용되며, 재시작이 필요한 키(notify_*, audit_*, identity_*) 는 응답에 안내가 붙는다. `reset` 으로 기본값, `export` 로 전체를 한 줄 형식(`api requests_max=0 …`) 으로 뽑아 `import` 로 복원한다. **환경 변수(`MINIO_SCANNER_SPEED`) 가 저장된 설정보다 우선** 하고 export 엔 `# MINIO_SCANNER_SPEED=fastest` 주석으로만 보인다(저장값은 `default`). 모르는 키/서브시스템은 거부.
- **헬스** (`test_health_endpoints_and_admin_info`): `live`(프로세스), `ready`(요청 가능), `cluster`(쓰기 쿼럼, 헤더 `X-Minio-Write-Quorum`), `cluster/read`(읽기 쿼럼). `cluster?maintenance=true` 는 "이 노드를 내려도 쿼럼이 남는가" 로 단일 노드는 412. `mc admin info` 는 모드/버킷·객체 수/사용량/드라이브 상태/풀 — 사용량은 스캐너 집계라 지연이 있고 `mc du` 는 즉시(목록 스캔). `mc admin service restart` 는 1~2초(연결은 끊긴다). `mc admin scanner status` 는 TTY 가 필요해 스크립트에선 못 쓴다.
- **메트릭** (`test_prometheus_metrics_need_bearer_token`): `/minio/v2/metrics/{cluster,bucket,node,resource}` 와 v3 `/minio/metrics/v3[/<그룹>]`(`api/requests`, `cluster/erasure-set`, `system/drive`, `bucket/api?buckets=`…). 기본은 JWT 필요(`MINIO_PROMETHEUS_AUTH_TYPE=public` 이면 공개) — `mc admin prometheus generate <alias> [cluster|bucket|node]` 가 scrape_config 조각과 토큰(`iss: prometheus, sub: <access key>`, 만기 100년) 을 만들어 준다. 주요 지표: `minio_cluster_usage_total_bytes`, `minio_cluster_drive_total/offline`, `minio_api_requests_total{name,type}`, `minio_cluster_erasure_set_health`, `minio_bucket_objects_size_distribution`. 이 레포의 prometheus-grafana 주제 스크레이프 설정에 그대로 쓸 수 있다.
- **감사 로그** (`test_audit_webhook_records_every_request`): `mc admin config set audit_webhook:<이름> endpoint= auth_token= queue_dir= batch_size=` + 재시작. **요청마다** JSON 한 건: `version, deploymentid, time, trigger(incoming), api{name,bucket,object,status,statusCode,rx,tx,timeToFirstByte,timeToResponse}, remotehost, requestID, userAgent, requestPath, requestHeader, responseHeader, tags(내부 호출·pool/set), accessKey`. `Authorization` 헤더는 토큰 그대로(Bearer 접두사 없음, 이벤트 webhook 과 다르다). 수신기가 죽어 있던 동안은 `queue_dir` 에 쌓였다가 **순서대로** 재전송되므로 백로그가 먼저 온다. 관리 API 호출(`SetConfigKV`) 도 기록된다. Kafka 타깃(`audit_kafka`) 도 있다.
- **트레이스** (`test_admin_trace_streams_requests`): `mc admin trace <alias> [--call s3|internal|storage|os|…] [--errors] [--response-threshold]` 가 실시간 스트림. JSON 은 여러 줄이라 스트림 파서로 읽는다(`conftest.json_stream`). 항목: `api(s3.PutObject), path, statusCode, duration, callStats{rx,tx,timeToFirstByte}, client`. 감사 로그보다 가볍고 필터가 많아 "지금 누가 느린가" 를 볼 때 쓴다. 14장에서 Parquet 읽기 패턴 진단에 사용했다.
- **쿼터** (`test_bucket_quota_is_hard_limit`): `mc quota set <alias/bucket> --size 1MiB`(hard 만 남았다, FIFO 는 제거됨). 판정은 "스캐너가 집계한 현재 사용량 + 이번 객체 크기 > 한도" 라 한도보다 큰 단일 객체는 즉시 거부되지만, 막 넘긴 직후의 작은 쓰기는 집계가 따라올 때까지(수 초) 통과할 수 있다. 오류 코드 `XMinioAdminBucketQuotaExceeded`.
- **로그**: `mc admin logs <alias> [--last N] [--type minio|application|all]` 로 서버 오류 로그(타깃 전송 실패 등) 를 본다. `logger_webhook` 으로 외부 전송.

## 헷갈렸던 점 / 함정
- `api requests_max` 는 거부가 아니라 **대기열**(`cluster_deadline` 안에 차례가 오면 처리) 이라 작은 부하로는 효과가 안 보인다(테스트에서 16개 동시 PUT 전부 OK). 노트엔 검증된 것만: 설정은 동적으로 바뀐다.
- 감사 webhook 테스트는 백로그 때문에 "내 요청" 이 늦게 온다. 버킷 이름으로 걸러 원하는 두 건이 올 때까지 기다린다.
- 감사 로그는 비밀 값은 없지만 `Authorization` 서명·메타데이터·사용자 에이전트가 다 들어간다. 저장소 접근 통제가 필요하다.
- `mc admin top locks` 는 `mc support top locks` 로 옮겨 갔다(일부 support 명령은 SUBNET 없이 동작).

## 오해 → 실제 (테스트로 확인)
- **오해**: `config export` 는 지금 적용 중인 값을 보여 준다.
  **실제**: 저장된 값이다. 환경 변수로 덮은 값은 주석으로만 표시된다. (`test_config_subsystems_and_export`)
- **오해**: 쿼터를 넘긴 뒤의 모든 쓰기는 즉시 거부된다.
  **실제**: 한도보다 큰 단일 객체는 즉시, 그 밖엔 스캐너 집계가 따라온 뒤. (`test_bucket_quota_is_hard_limit`)
- **오해**: 감사 webhook 도 이벤트 webhook 처럼 `Authorization: Bearer <token>` 을 보낸다.
  **실제**: 토큰 문자열 그대로 보낸다. (`test_audit_webhook_records_every_request`)
- **오해**: 메트릭 엔드포인트는 인증 없이 열려 있다.
  **실제**: 기본은 403, JWT 가 필요하다. (`test_prometheus_metrics_need_bearer_token`)

## 대응 테스트
- [tests/test_13_operations.py](../tests/test_13_operations.py) (audit webhook 은 첫 실행 때 설정 + 재시작)

## 참고
- 설정 레퍼런스(아카이브 문서): https://github.com/minio/docs/tree/main/source/reference/minio-server/settings , mc admin config: https://github.com/minio/docs/blob/main/source/reference/minio-mc-admin/mc-admin-config.rst
- 헬스체크: https://github.com/minio/docs/blob/main/source/operations/monitoring/healthcheck-probe.rst
- 메트릭 v2/v3: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/metrics/README.md , https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/metrics/v3.md
- 감사 로그: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/logging/README.md
- trace/quota: https://github.com/minio/docs/blob/main/source/reference/minio-mc-admin/mc-admin-trace.rst , https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-quota-set.rst
