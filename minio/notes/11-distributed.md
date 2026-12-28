# 11. 분산 클러스터: 노드 장애와 heal

**한 줄 요약**: `minio server http://minio{1...4}/data{1...2}` 처럼 **모든 노드가 같은 명령줄** 로 뜨면 8 드라이브가 erasure set 하나(기본 EC:4) 가 되고, 어느 노드로 요청해도 같은 데이터·설정·IAM 을 본다(`.minio.sys` 도 EC 로 저장되므로). 노드 하나(2 드라이브) 가 죽어도 읽기/쓰기 모두 정상, 둘(4 드라이브) 이 죽으면 읽기 전용이 된다(`/minio/health/cluster` 503; 쓰기는 바로 `SlowDownWrite` 로 거부되기도 하지만 대개 죽은 노드를 기다리며 멈춘다). 복귀한 노드는 **자동으로** 빠진 샤드를 채운다(MRF). 클라이언트는 죽은 노드에 직접 붙으면 그냥 실패하므로 로드밸런서/DNS 라운드로빈이 필요하다.

## 핵심 개념
- **구성** (`test_cluster_layout`): 노드 수 × 드라이브 수가 erasure set 으로 나뉜다(4~16 드라이브/셋, 여기선 8 → 셋 1개, 패리티 4 = `standardSCParity 4`, 쓰기 쿼럼 5). 모든 드라이브의 `.minio.sys/format.json` 이 같은 `id`(deployment) 와 같은 `xl.sets`(드라이브 uuid 배열) 를 갖고 `this` 만 자기 uuid 다 — 이 파일로 드라이브가 어느 셋의 몇 번째인지 알고, 섞여 꽂혀도 찾는다. 객체는 8 드라이브 모두에 샤드가 하나씩(`EcDist` 1~8) 가고, 노드 1에 쓰고 노드 4에서 읽어도 같다. 쓰기는 쿼럼만 채우면 성공하므로 막 복귀한 노드에는 샤드가 잠시 뒤에 생길 수 있다.
- **전역 상태** (`test_config_and_iam_are_cluster_wide`): `mc admin config set` 과 IAM(사용자/정책) 은 한 노드에 하면 다른 노드에서 바로 보인다. `.minio.sys/config/` 를 EC 로 공유하고 변경을 노드 간에 알리기 때문. `mc admin info` 의 `deploymentID` 도 하나.
- **노드 장애** (`test_node_failure_quorum_and_auto_heal`): 노드 1 다운 = 드라이브 2개 offline → `offlineDisks 2`, 읽기/쓰기 정상(쿼럼 5 ≤ 6). 노드 2개 다운 = 4 offline → 읽기(쿼럼 4) 와 목록은 되지만 쓰기는 성공하지 않는다. 다만 **빨리 실패하지 않는다**: 가끔 `SlowDownWrite` 가 바로 오고, 대개는 grid 가 죽은 노드에 재접속(`no route to host`) 을 반복하는 동안 요청이 멈춰 있다가 서버 쪽 5분 한도에서 `RequestTimeout` 이 난다(테스트는 "20초 안에 성공하지 않음" 만 확인). 클라이언트 타임아웃과 LB 헬스체크(`/minio/health/cluster`) 가 없으면 쓰기 경로가 조용히 막힌다. `GET /minio/health/cluster` 는 쓰기 쿼럼이 깨지면 503(헤더 `X-Minio-Write-Quorum: 5`), `/minio/health/cluster/read` 는 읽기 쿼럼 기준이라 200 — 로드밸런서 헬스체크에 쓴다. 죽은 노드의 포트는 connection refused: 클라이언트 측 failover 는 없다.
- **자동 heal(MRF)**: 장애 중 쓴 객체는 산 드라이브에만 있다. 노드가 돌아오면 서버가 "못 쓴 샤드" 목록(MRF) 과 백그라운드 heal 로 몇 초 안에 채운다 — `mc admin heal` 없이도. `mc admin heal <alias>` 는 전체 상태, `mc admin heal <alias>/<bucket> --recursive` 는 즉시 스캔. 드라이브를 **교체**(빈 디스크) 했을 때도 format.json 을 보고 자동 heal 이 돈다.
- **클러스터 확장**: 같은 셋에 노드를 추가할 수는 없고 **서버 풀** 을 더한다(`minio server http://a{1...4}/data{1...2} http://b{1...4}/data{1...2}`). 새 객체는 빈 공간 비율로 풀에 배치되고 기존 데이터는 안 옮긴다. 풀을 빼려면 `mc admin decommission start`(데이터를 다른 풀로 옮긴 뒤 제거). 이 장에선 풀 추가는 다루지 않았다(컨테이너 재구성이 필요).
- **요구 사항**: 모든 노드의 루트 자격 증명·버전·시각(NTP) 이 같아야 하고, 노드 사이는 9000 포트로 서로 붙는다(`MINIO_SERVER_URL`, 내부 grid). 호스트 이름은 `{1...4}` 확장 문법으로 **순서가 안정적** 이어야 한다(순서가 바뀌면 format.json 과 어긋나 기동 거부).

## 헷갈렸던 점 / 함정
- 테스트가 노드를 kill 한 뒤 바로 다음 테스트가 쓰면 샤드가 일부 드라이브에 늦게 생긴다. 샤드 배치 단정은 `wait_for` 로.
- `mc admin top locks` 는 "Deprecated, use `mc support top locks`" (mc 의 support 명령은 SUBNET 없이도 일부는 된다).
- 노드 2개를 죽였다 살리는 동안 버킷을 지우면 `BucketNotEmpty` 가 날 수 있다(복귀 heal 중 목록 불일치). 모든 노드가 online 이 된 뒤 정리한다.
- compose 의 `minio{1...4}` 는 컨테이너 호스트명이라 재생성해도 이름이 같아 format.json 과 맞는다. 데이터 디렉터리(`.minio/cluster/nXdY`) 를 지우면 그 드라이브는 "새 디스크" 로 heal 대상이 된다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 객체를 쓰면 응답 시점에 모든 드라이브에 샤드가 있다.
  **실제**: 쿼럼(여기선 5/8) 만 채우면 200 이고 나머지는 곧 채워진다. (`test_cluster_layout`)
- **오해**: 쓰기 쿼럼이 깨지면 `/minio/health/cluster/read` 도 실패한다.
  **실제**: 읽기 쿼럼이 살아 있으면 200. `/cluster` 만 503. (`test_node_failure_quorum_and_auto_heal`)
- **오해**: 복귀한 노드의 빠진 샤드는 `mc admin heal` 을 돌려야 채워진다.
  **실제**: 자동으로(수 초) 채워진다. (`test_node_failure_quorum_and_auto_heal`)

- **오해**: 쓰기 쿼럼이 깨지면 쓰기는 즉시 `SlowDownWrite` 로 거부된다.
  **실제**: 즉시 거부는 가끔이고, 대개는 죽은 노드를 기다리며 수 분간 멈춘다(쓰기가 즉시 거부되지 않는다). 읽기 전용 판단은 health 503 으로. (`test_node_failure_quorum_and_auto_heal`)

## 대응 테스트
- [tests/test_11_distributed.py](../tests/test_11_distributed.py) (`scripts/up.sh --profile cluster`, 없으면 skip; 노드를 kill/start 한다)

## 참고
- 분산 모드(소스 README): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/distributed/README.md , 확장(서버 풀): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/distributed/DESIGN.md
- 아카이브 문서: https://github.com/minio/docs/blob/main/source/operations/concepts/architecture.rst , 헬스체크: https://github.com/minio/docs/blob/main/source/operations/monitoring/healthcheck-probe.rst , decommission: https://github.com/minio/docs/blob/main/source/operations/install-deploy-manage/decommission-server-pool.rst
- heal: https://github.com/minio/docs/blob/main/source/reference/minio-mc-admin/mc-admin-heal.rst
- format.json: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/format-erasure.go
