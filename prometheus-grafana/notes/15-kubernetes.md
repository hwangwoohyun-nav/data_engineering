# 15. Kubernetes: kubernetes_sd 와 Prometheus Operator

한 줄 요약: Kubernetes 에서 Prometheus 는 **API 서버를 watch 해서 타깃을 찾는다**(`kubernetes_sd_configs`, role pod/service/endpoints/endpointslice/node/ingress). 흔히 보는 `prometheus.io/scrape` 애노테이션 규약은 Prometheus 기능이 아니라 `__meta_kubernetes_*` 레이블을 **relabel 로 직접 조립** 한 관례다. Prometheus Operator 는 그 설정을 CRD(Prometheus/ServiceMonitor/PodMonitor/PrometheusRule) 로 대신 써 주는 것이라, 타깃이 안 보이면 Operator 가 **생성한 설정(Secret)** 과 Prometheus 의 **dropped 타깃** 을 보면 답이 나온다.

## 핵심 개념

### kubernetes_sd_configs (Operator 없음, `manifests/15-kubernetes/sd-prometheus.yaml`)
- Pod 안의 Prometheus 는 ServiceAccount 토큰으로 API 서버를 본다. 네임스페이스 하나만 보면(`namespaces: {own_namespace: true}`) **Role** 로 충분하다(pods/services/endpoints/endpointslices list·watch). 클러스터 전체는 ClusterRole.
- `role: pod` 는 **Pod 의 컨테이너 포트마다** 타깃 후보를 만든다(`__address__ = podIP:containerPort`). 메타 레이블: `__meta_kubernetes_namespace`, `_pod_name`, `_pod_ip`, `_pod_node_name`, `_pod_ready`, `_pod_phase`, `_pod_controller_kind`(ReplicaSet), `_pod_label_<k>`/`_pod_labelpresent_<k>`, `_pod_annotation_<k>`/`_pod_annotationpresent_<k>`, `_pod_container_name`, `_pod_container_port_name`. 애노테이션 규약은 이렇게 만든다:
```yaml
relabel_configs:
  - {source_labels: [__meta_kubernetes_pod_annotation_prometheus_io_scrape], regex: "true", action: keep}
  - {source_labels: [__meta_kubernetes_pod_annotation_prometheus_io_path], regex: (.+), target_label: __metrics_path__}
  - {source_labels: [__meta_kubernetes_pod_ip, __meta_kubernetes_pod_annotation_prometheus_io_port], regex: (.+);(\d+), replacement: $1:$2, target_label: __address__}
  - {action: labelmap, regex: __meta_kubernetes_pod_label_(.+)}      # Pod 레이블 → 시계열 레이블
  - {source_labels: [__meta_kubernetes_namespace], target_label: namespace}
  - {source_labels: [__meta_kubernetes_pod_name], target_label: pod}
```
  keep 에 걸린 Pod(애노테이션 없음, Prometheus 자신, Operator 의 Pod …) 은 `/api/v1/targets?state=dropped` 에 **`discoveredLabels` 와 `scrapePool` 만** 가진 채 남고(`labels` 키 없음), `droppedTargetCounts` 로 풀별 개수를 준다.
- `role: service` 는 **Service 당 포트 하나** 를 `svc.ns.svc:port` DNS 이름으로 긁는다(ClusterIP 뒤의 Pod 하나가 응답하므로 up 이지만 어느 Pod 인지 모른다 → blackbox 용). `role: endpoints`/`endpointslice` 는 Service 뒤의 **준비된 Pod 각각** 을 긁고 `__meta_kubernetes_service_name`, `__meta_kubernetes_endpoint(slice)_port_name`, Pod 메타까지 함께 준다 → 포트 이름으로 keep 하는 게 Operator 방식이다.

### Prometheus Operator v0.96 (`manifests/15-kubernetes/install.sh`, `operator.yaml`)
- 설치: 공식 `bundle.yaml`(CRD 10개 + Deployment, 기본 네임스페이스 `default` → `prometheus-operator` 로 치환, `--server-side` 필수: CRD 가 커서 client-side annotation 한도를 넘는다). 이미지는 호스트에서 받아 `kind load`.
- `Prometheus` CR → Operator 가 만드는 것: StatefulSet `prometheus-<name>`(Pod `prometheus-<name>-0`, 컨테이너 `prometheus` + `config-reloader`, init `init-config-reloader`), Secret `prometheus-<name>` 의 `prometheus.yaml.gz`(**생성된 전체 설정**), 규칙 ConfigMap `prometheus-<name>-rulefiles-{0,1,2}`(3 개로 샤딩, 키 `<ns>-<PrometheusRule 이름>-<uid>.yaml`), headless Service `prometheus-operated`(ClusterIP None). `spec.image` 로 이미지를 바꿀 수 있다. `status.conditions` 는 `Available`/`Reconciled`, `status.selector` 로 Pod 를 찾는다.
- 생성된 설정의 모양: `external_labels: {prometheus: <ns>/<name>, prometheus_replica: $(POD_NAME)}`(config-reloader 가 envsubst 해 `prometheus-learn-0` 이 된다, HA 중복 제거용), `rule_files: /etc/prometheus/rules/prometheus-<name>-rulefiles-*/*.yaml`, **retention 은 플래그가 아니라 `storage.tsdb.retention.time: 1h` 설정 블록**(Prometheus 3.x; `/api/v1/status/flags` 에도 반영된다). Prometheus 컨테이너 인자는 `--config.file=/etc/prometheus/config_out/prometheus.env.yaml --web.enable-lifecycle --web.config.file=…` 뿐이다.
- `ServiceMonitor` → 잡 `serviceMonitor/<ns>/<name>/<endpoint idx>`: `kubernetes_sd_configs: role: endpoints`(v0.96 기본; `serviceDiscoveryRole: EndpointSlice` 로 전환 가능), `namespaces: {names: [<ns>]}`, relabel keep 두 개 = **Service 레이블 셀렉터**(`__meta_kubernetes_service_label_app;__meta_kubernetes_service_labelpresent_app = (learn-app);true`) 와 **포트 이름**(`__meta_kubernetes_endpoint_port_name = metrics`). 결과 레이블: `job = Service 이름`, `namespace`, `service`, `pod`, `container`, `endpoint = 포트 이름`, `instance = podIP:port`. Pod/Service 레이블은 **기본적으로 안 옮긴다** (`podTargetLabels`/`targetLabels` 로 지정).
- `PodMonitor` → 잡 `podMonitor/<ns>/<name>/0`, `role: pod`, Pod 레이블 셀렉터 + 컨테이너 포트 이름. **`job` 레이블은 `<ns>/<PodMonitor 이름>`** 이고 `service` 레이블이 없다.
- `PrometheusRule` → ConfigMap 에 들어가 `/api/v1/rules` 에 그룹이 보인다(`file` 경로가 rulefiles 디렉터리). CRD 스키마 검증이 admission 에서 돈다: `interval: 5sec` 는 `Invalid value` 로 **생성 자체가 거부** 된다.

### "ServiceMonitor 를 만들었는데 타깃이 안 보인다" 체크리스트 (테스트로 재현)
1. **Prometheus CR 의 셀렉터**: `serviceMonitorSelector: {matchLabels: {learn: "15"}}` 에 안 맞는 ServiceMonitor(`learn-nolabel`) 는 생성된 설정(Secret) 에 **잡 자체가 없다**. 셀렉터를 아예 안 적으면(nil) 아무것도 안 고르고, `{}` 여야 전부다. `serviceMonitorNamespaceSelector` 도 같다(nil = 자기 네임스페이스만).
2. **Service 레이블 vs Pod 레이블**: ServiceMonitor 의 `selector` 는 **Service** 의 레이블이다(PodMonitor 만 Pod 레이블).
3. **포트 이름**: `endpoints[].port` 는 Service 포트의 **이름** 이다. 이름이 다르면(`learn-wrongport`: Service 포트는 `http`) 잡(scrape pool) 은 생기지만 활성 타깃이 0 이고 후보는 전부 dropped 에 있다 → `/api/v1/targets?state=dropped` 에서 `__meta_kubernetes_endpoint_port_name` 을 본다.
4. Pod 가 Ready 가 아니면 Endpoints 에 안 들어간다. RBAC 이 없으면 Prometheus 로그에 `forbidden` 과 함께 타깃이 0 이다.

### kube-prometheus-stack / Grafana sidecar (개요, 테스트 없음)
- kube-prometheus-stack(helm) = Operator + Prometheus/Alertmanager CR + node-exporter(DaemonSet) + kube-state-metrics(오브젝트 상태를 메트릭으로: `kube_pod_status_phase`, `kube_deployment_status_replicas_available`) + Grafana + 기본 ServiceMonitor/PrometheusRule/대시보드 묶음. 자기 ServiceMonitor 를 Prometheus 가 고르게 하려면 차트의 `serviceMonitorSelector`(기본 `release=<릴리스>` 레이블) 에 맞추거나 `serviceMonitorSelectorNilUsesHelmValues: false`.
- Grafana sidecar: `grafana_dashboard: "1"` 레이블이 붙은 ConfigMap 의 JSON 을 watch 해 대시보드 디렉터리에 쓰고 10장의 파일 프로비저닝이 읽는다. 데이터소스도 `grafana_datasource: "1"` ConfigMap/Secret 로 같은 방식.

## 헷갈렸던 점 / 함정
- 네임스페이스를 지우는 중(Terminating) 에 같은 이름을 만들면 `object is being deleted` 다. 픽스처는 사라질 때까지 기다린 뒤 만든다.
- Operator 는 CR 을 고친 뒤 Secret 을 다시 쓰고 config-reloader 가 `/-/reload` 하는데 kubelet 의 Secret 볼륨 갱신(최대 1분) 이 끼므로 변경 반영에 1~2 분 걸릴 수 있다. 테스트는 모든 CR 을 처음에 한 번에 만들어 기다림을 한 번으로 줄였다.
- `role: pod` 의 dropped 목록엔 Prometheus 자신과 Operator 가 만든 Pod 도 들어간다. "내 Pod 가 dropped 에 있다" 는 relabel 의 keep/drop 어디서 걸렸는지 `discoveredLabels` 로 따져야 한다.

## 오해 → 실제
- **오해**: v0.96 의 ServiceMonitor 는 `role: endpointslice` 로 디스커버리한다.
  **실제**: 기본은 아직 `role: endpoints`, 메타 레이블도 `__meta_kubernetes_endpoint_port_name` (`test_operator_generates_statefulset_secret_and_config`).
- **오해**: PodMonitor 의 `job` 레이블은 PodMonitor 이름.
  **실제**: `<namespace>/<이름>` (`test_operator_targets_and_labels`).
- **오해**: `retention: 1h` 는 `--storage.tsdb.retention.time=1h` 플래그로 나간다.
  **실제**: 플래그 없이 설정 파일의 `storage.tsdb.retention.time` 로 들어가고 flags API 에도 그 값이 보인다 (같은 테스트들).
- **오해**: 생성된 job relabel 은 `replacement: learn-app` 리터럴이다.
  **실제**: `source_labels: [__meta_kubernetes_service_name] → job` 으로 Service 이름을 복사한다.
- **오해**: `role: service` 타깃은 down 이다 / dropped 타깃에도 `labels: {}` 가 있다.
  **실제**: Service DNS 로 긁어 up 이고, dropped 엔 `labels` 키가 아예 없다 (`test_service_and_endpointslice_roles`, `test_pod_role_annotation_relabel`).
- 나머지(애노테이션 relabel 과 `__meta_kubernetes_*`, 셀렉터 불일치 ServiceMonitor 는 설정에 없음, 포트 이름 불일치는 잡만 있고 타깃 0, CRD 검증 거부, `external_labels` 의 `prometheus`/`prometheus_replica`, StatefulSet/Secret/ConfigMap/headless Service 생성, 규칙 로드) 는 예측대로였다.

## 대응 테스트
- [tests/test_15_kubernetes.py](../tests/test_15_kubernetes.py) — kind `kind-learn` + Operator CRD 가 없으면 skip. 네임스페이스 `learn-prom-15` 를 만들고 지운다. 실습 파일은 [manifests/15-kubernetes/](../manifests/15-kubernetes/) (`install.sh` 로 Operator 설치).

## 참고
- kubernetes_sd_configs: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#kubernetes_sd_config
- Prometheus Operator: https://prometheus-operator.dev/docs/getting-started/introduction/ , 설계(CRD): https://prometheus-operator.dev/docs/getting-started/design/ , 트러블슈팅(타깃이 안 보일 때): https://prometheus-operator.dev/docs/platform/troubleshooting/
- API 레퍼런스(Prometheus/ServiceMonitor/PodMonitor/PrometheusRule 필드): https://prometheus-operator.dev/docs/api-reference/api/
- 릴리스 v0.96.0: https://github.com/prometheus-operator/prometheus-operator/releases/tag/v0.96.0
- kube-prometheus-stack: https://github.com/prometheus-community/helm-charts/tree/main/charts/kube-prometheus-stack , kube-state-metrics: https://github.com/kubernetes/kube-state-metrics
- Grafana sidecar(k8s-sidecar): https://github.com/grafana/helm-charts/tree/main/charts/grafana#sidecar-for-dashboards
