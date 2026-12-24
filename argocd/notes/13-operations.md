# 13. 운영: 리소스 추적, 설정 반영, 메트릭, 백업/복원

**한 줄 요약**: Argo CD 가 "이 리소스는 내 것" 을 아는 방법(추적 방식) 과 설정을 바꿨을 때 재시작이 필요한지 여부, Prometheus 메트릭 포트, `argocd admin export/import` 로 하는 백업·복원, `admin cluster stats/shards` 로 보는 컨트롤러 부하를 확인했다.

## 핵심 개념
### 리소스 추적 (`application.resourceTrackingMethod`)
- 기본값 `annotation`: 리소스에 `argocd.argoproj.io/tracking-id: <앱>:<group>/<kind>:<ns>/<name>` 만 붙고 `app.kubernetes.io/instance` 라벨은 **붙지 않는다**. core 그룹은 `<앱>:/ConfigMap:...` 처럼 group 이 빈 문자열이다.
- `annotation+label`: 애노테이션 + 정보용 라벨(추적에는 안 씀, 63자 잘림). `label`: 라벨만 (다른 도구와 충돌·63자 한계·같은 클러스터의 Argo CD 둘 구분 불가).
- `installationID: <id>` 를 두면 리소스마다 `argocd.argoproj.io/installation-id` 애노테이션이 더 붙어, 한 클러스터에 Argo CD 가 여럿이어도 이름이 같은 앱이 서로의 리소스를 빼앗지 않는다.
- 추적 방식/installationID 변경은 **재시작 없이** 다음 비교부터 반영되지만, 라이브 리소스는 바뀌지 않으므로 앱이 OutOfSync 가 되고 **sync 해야** 라벨/애노테이션이 바뀐다. `label` 로 바꾼 뒤 sync 하면 apply 가 last-applied 기준으로 tracking-id 애노테이션을 지운다.

### 설정 반영: 핫리로드 vs 재시작
| 설정 | 반영 |
|---|---|
| `argocd-cm`: `application.resourceTrackingMethod`, `installationID`, `resource.exclusions`, (10장 RBAC, 12장 알림 cm) | 변경 감지 → 다음 reconcile 부터 |
| `argocd-cm`: `timeout.reconciliation`(기본 180s), `timeout.reconciliation.jitter` | **컨트롤러(와 repo-server) 재시작** 후 (기동 시 환경 변수로 읽음) |
| `argocd-cmd-params-cm` 전부 (`controller.metrics.application.labels`, `controller.resource.health.persist`, processors, sharding ...) | 파드 env 로 주입되므로 **재시작** 후 |

- 바꾸고 45초 지켜봐도 `status.reconciledAt` 이 그대로였고, 재시작 뒤엔 refresh 없이 20초(±jitter 0) 간격으로 저절로 reconcile 됐다.
- `resource.exclusions` 에 걸린 kind 는 `status.resources` 에서 사라지고 조건 `ExcludedResourceWarning: Resource /ConfigMap ops-config is excluded in the settings` 가 붙는다. 비교 대상에서 빠지므로 앱은 Synced 그대로이고 **라이브 리소스는 지우지 않는다**. 되돌리면 조건도 사라진다.
- `controller.resource.health.persist: "true"` 면 Application CR 의 `status.resources[].health` 에 리소스별 health 가 저장된다 (기본 false 는 CR 크기를 줄이려고 생략하고 `resourceHealthSource: appTree` 로 표시).

### Prometheus 메트릭
| Service | 포트 | 주요 메트릭 |
|---|---|---|
| `argocd-metrics` (application-controller) | 8082 | `argocd_app_info{name,project,sync_status,health_status,dest_server,dest_namespace,...}`, `argocd_app_sync_total{phase}`, `argocd_app_reconcile`, `argocd_cluster_api_resources{server}` |
| `argocd-server-metrics` | 8083 | gRPC(`grpc_server_handled_total`), `argocd_redis_request_total` |
| `argocd-repo-server` | 8084 | `argocd_git_request_total{request_type=ls-remote|fetch}` |
| `argocd-applicationset-controller` | 8080, `argocd-notifications-controller-metrics` 9001 | |
- 앱 라벨을 메트릭으로 내보내려면 `controller.metrics.application.labels: team`(재시작) → `argocd_app_labels{name, label_team="learn"}`.

### 백업/복원 (`argocd admin export/import`)
- `admin` 명령은 API 서버가 아니라 **kube API** 로 동작한다 (`--context`, `-n argocd`; 네임스페이스가 틀려도 에러 없이 빈 결과).
- export 에 들어가는 것: `argocd-cm`, `argocd-rbac-cm`, `argocd-ssh-known-hosts-cm`, `argocd-tls-certs-cm`, `argocd-secret`, `secret-type` 라벨 Secret(저장소/클러스터), AppProject, Application, ApplicationSet. **`argocd-notifications-cm`, `argocd-cmd-params-cm` 은 안 들어간다** (따로 백업). `uid`/`managedFields` 는 제거되고 Application 은 `status`(history 포함) 까지 포함 → `--strip-status` 로 깨끗한 매니페스트.
- import: `--dry-run` 은 `... created (dry run)` 만 출력하고 만들지 않는다. 실제 import 는 바뀐 것만 출력(`--verbose` 면 unchanged 도). 삭제한 앱을 백업에서 되살리면 spec 과 history 가 그대로 돌아오고, 남아 있던 리소스를 sync 없이 입양한다 (08장). `--prune` 은 백업에 없는 앱/프로젝트/Secret 을 지운다 (시험하지 않음).

### 컨트롤러 부하 보기
- `argocd admin cluster stats`: 클러스터별 SHARD / CONNECTION / NAMESPACES COUNT / APPS COUNT / RESOURCES COUNT(캐시한 오브젝트 수). `admin cluster shards`: 샤드별 리소스 분포 (replica 1 이면 shard 0 이 100%). 샤딩은 클러스터 단위라 클러스터가 하나면 replica 를 늘려도 분산되지 않는다.

## 헷갈렸던 점 / 함정
- `argocd-cmd-params-cm` 은 "설정 파일" 처럼 보이지만 실체는 파드 환경 변수다. 바꿔도 아무 일이 없으면 재시작을 잊은 것.
- 추적 방식을 바꾸면 모든 앱이 OutOfSync 가 된다(라벨/애노테이션 차이). 자동 sync 앱은 일제히 sync 된다.
- `resource.exclusions` 기본값에 이미 events/metrics 등이 들어 있다. 덧붙일 때 기존 값을 보존해야 한다.
- admin import 는 백업의 `status` 가 있을 때만 라이브 status 를 덮는다 (`--strip-status` 백업으로 import 해도 기존 status 는 유지).

## 오해 → 실제
- **오해**: `argocd admin export` 는 argocd 네임스페이스의 Argo CD 설정 ConfigMap 을 모두(알림, cmd-params 포함) 내보낸다.
  **실제**: 네 개의 ConfigMap 만. (`test_export_and_import`)
- **오해**: `ExcludedResourceWarning` 메시지에 네임스페이스가 들어간다.
  **실제**: `Resource /ConfigMap ops-config is excluded in the settings` 처럼 이름만. (`test_resource_exclusions_hot_reload`)
- **오해**: `admin cluster shards` 는 클러스터 서버 주소별로 보여 준다.
  **실제**: 샤드 번호별 리소스 수/비율 표만 (클러스터 → 샤드 매핑은 `stats` 의 SHARD 열). (`test_admin_cluster_stats_and_shards`)

## 대응 테스트
- [tests/test_13_operations.py](../tests/test_13_operations.py) — 기본 추적 애노테이션, 추적 방식·installationID 전환, exclusions 핫리로드, 메트릭 3 종, reconciliation timeout/cmd-params 재시작 필요, export/import(dry-run, strip-status), cluster stats/shards.
- 실습 파일: [manifests/13-operations](../manifests/13-operations)

## 참고
- 리소스 추적: https://argo-cd.readthedocs.io/en/stable/user-guide/resource_tracking/
- argocd-cm 전체 키: https://argo-cd.readthedocs.io/en/stable/operator-manual/argocd-cm-yaml/ , argocd-cmd-params-cm: https://argo-cd.readthedocs.io/en/stable/operator-manual/argocd-cmd-params-cm-yaml/
- 메트릭: https://argo-cd.readthedocs.io/en/stable/operator-manual/metrics/
- 재해 복구: https://argo-cd.readthedocs.io/en/stable/operator-manual/disaster_recovery/
- 고가용성/샤딩: https://argo-cd.readthedocs.io/en/stable/operator-manual/high_availability/
