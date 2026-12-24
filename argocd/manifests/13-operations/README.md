# 13 운영 실습 파일

- `app/` — 추적 방식·제외 규칙·메트릭을 관찰할 Deployment + ConfigMap
- `exclude-configmaps.yaml` — `argocd-cm` 의 `resource.exclusions` 에 추가하는 항목 (테스트가 기존 값 뒤에 덧붙이고 되돌린다)

테스트가 바꾸는 설정 (끝나면 원래대로 되돌리고 컨트롤러를 재시작한다):

| ConfigMap | 키 | 반영 방식 |
|---|---|---|
| argocd-cm | `application.resourceTrackingMethod`, `installationID`, `resource.exclusions` | 재시작 없이 다음 reconcile 부터 |
| argocd-cm | `timeout.reconciliation`, `timeout.reconciliation.jitter` | 컨트롤러(와 repo-server) 재시작 필요 |
| argocd-cmd-params-cm | `controller.metrics.application.labels`, `controller.resource.health.persist` | 컨트롤러 재시작 필요 (환경 변수로 주입) |
