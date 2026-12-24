# 03. Health 와 Diff: 상태 평가, 커스텀 health, ignoreDifferences

**한 줄 요약**: health 는 "리소스 종류별 내장 규칙(또는 Lua)" 으로 계산해 가장 나쁜 것을 앱 상태로 올리고, diff 는 "Git 이 말한 필드만" 비교하므로 서버 기본값이나 라이브에만 추가한 필드는 OutOfSync 가 아니다.

## 핵심 개념
- **health 상태 6가지**: `Healthy` < `Suspended` < `Progressing` < `Degraded` < `Unknown` 순으로 나쁘고, `Missing` 은 라이브가 없을 때. 앱 health 는 관리 리소스 중 가장 나쁜 것 (Missing 은 제외, 01장).
- **내장 규칙으로 확인한 것** (`manifests/03-health-diff/health/`):
  | 리소스 | 관찰 | 이유 |
  |---|---|---|
  | Deployment(없는 이미지) | `Progressing` → `progressDeadlineSeconds`(15초) 뒤 `Degraded` ("exceeded its progress deadline") | 갱신된 replicas 가 안 뜨는 동안은 진행 중으로 본다 |
  | Deployment(`paused: true`) | `Suspended` ("Deployment is paused") | |
  | Service(`type: LoadBalancer`) | `Progressing` | kind 에 LB 가 없어 `status.loadBalancer.ingress` 가 비어 있다 |
  | PVC(WaitForFirstConsumer) | `Progressing` | `status.phase` 가 Pending |
  | Job 실패(`backoffLimit: 0`) / 성공 | `Degraded` ("Job has reached the specified backoff limit") / `Healthy` | |
  | CronJob(`suspend: true`) | **`Healthy`** | CronJob 규칙은 마지막 Job 이 실패/실행 중인지만 본다. `suspend` 는 Job 에만 반영된다 |
  | ConfigMap | **health 없음(None)** | 내장 규칙이 없는 종류는 health 가 아예 없고 앱 집계에도 안 들어간다 |
- **집계에서 빼기**: 리소스에 `argocd.argoproj.io/ignore-healthcheck: "true"` 를 달면 그 리소스는 Degraded 여도 앱은 Healthy 다 (리소스 자신의 health 표시는 그대로).
- **커스텀 health(Lua)**: `argocd-cm` 의 `resource.customizations.health.<group>_<kind>`(core 그룹은 `<kind>` 만) 에 `obj` 를 받아 `{status, message}` 를 돌려주는 Lua 를 넣는다. 재시작 없이 다음 refresh 부터 적용된다 (몇 초). 모든 앱의 그 종류에 적용되므로 범위를 잘 잡는다.
- **diff 의 의미**: 렌더링한 desired 를 라이브에 "apply 했다고 가정한 결과" 와 라이브를 비교한다 (kubectl 의 3-way merge 와 같은 의미). 그래서
  - 서버가 채우는 기본값(`strategy`, `terminationGracePeriodSeconds`, `clusterIP`, …) 은 diff 가 아니다.
  - 라이브에만 추가한 라벨, Git 에 아예 없는 `env` 리스트도 diff 가 아니고, sync(apply) 해도 남는다.
  - Git 이 정한 필드(이미지, replicas) 를 라이브에서 바꾸면 diff 다.
- **ignoreDifferences**(앱 `spec.ignoreDifferences`): `jsonPointers`(`/spec/replicas`), `jqPathExpressions`(리스트 항목 선택: `.spec.template.spec.containers[] | select(.name=="web") | .image`), `managedFieldsManagers`. 시스템 전체는 `argocd-cm` 의 `resource.customizations.ignoreDifferences.<group>_<kind>` / `.all`.
- **ignoreDifferences 는 비교만 바꾼다.** sync 는 여전히 Git 값을 적용해 라이브 값(replicas 3) 을 덮어쓴다. sync 때도 라이브 값을 지키려면 sync 옵션 `RespectIgnoreDifferences=true` 가 필요하다 (HPA 가 조절하는 replicas 의 전형적인 설정).

## 헷갈렸던 점 / 함정
- 생성 직후 몇 초는 캐시가 따라오지 못해 방금 만든 리소스가 `OutOfSync/Missing` 으로 잠깐 보인다 (CronJob 이 그랬다). "모두 Missing 이 아님" 을 기다린 뒤 판정해야 한다.
- `kubectl scale`/`set image` 뒤 ignoreDifferences 로 `Synced` 가 돼도 새 Pod 가 뜨는 동안 health 는 `Progressing` 이다. sync 상태와 health 를 따로 기다린다.
- 앱의 `status.health` 에는 원인 리소스가 적히지 않는다. 어떤 리소스 때문인지는 `argocd app get` 의 리소스 표(HEALTH/MESSAGE) 로 본다.

## 오해 → 실제
- **오해**: `suspend: true` CronJob 은 Deployment `paused` 처럼 `Suspended` 다.
  **실제**: `Healthy`. CronJob 규칙은 마지막 Job 상태만 본다. (`test_builtin_health_statuses`)
- **오해**: ConfigMap 처럼 규칙 없는 리소스는 `Healthy` 로 표시된다.
  **실제**: health 가 없다(None). Lua 규칙을 넣어야 비로소 생긴다. (`test_custom_lua_health_hot_reload`)
- **오해**: 라이브에만 `env` 항목을 추가하면 리스트가 달라졌으니 OutOfSync 다.
  **실제**: Git 에 `env` 키가 없으면 비교 대상이 아니다. Synced 이고 sync 해도 남는다. (`test_server_defaults_are_not_diffs`)
- **오해**: Degraded 리소스의 메시지는 Progressing 때부터 "progress deadline" 을 말한다.
  **실제**: Progressing 동안은 "Waiting for rollout to finish: 0 of 1 updated replicas are available...", 기한이 지나야 "exceeded its progress deadline". (`test_health_messages_explain_why`)

## 대응 테스트
- [tests/test_03_health_diff.py](../tests/test_03_health_diff.py) — 내장 health 7종, 메시지, ignore-healthcheck, Lua 커스텀 health 핫리로드, 서버 기본값/라이브 전용 필드, ignoreDifferences vs RespectIgnoreDifferences, jq 경로, 시스템 수준 ignoreDifferences.
- 실습 파일: [manifests/03-health-diff](../manifests/03-health-diff)

## 참고
- health 평가 규칙과 커스텀 health: https://argo-cd.readthedocs.io/en/stable/operator-manual/health/
- diff 커스터마이징: https://argo-cd.readthedocs.io/en/stable/user-guide/diffing/
- sync 옵션(RespectIgnoreDifferences): https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/#respect-ignore-difference-configs
- 내장 health Lua 스크립트 모음(gitops-engine): https://github.com/argoproj/gitops-engine/tree/master/pkg/health
