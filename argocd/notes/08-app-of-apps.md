# 08. App of Apps 와 삭제: finalizer, cascade, 소유권

**한 줄 요약**: 부모 Application 이 Git 의 Application 매니페스트들을 apply 해 자식 앱을 만드는 패턴이며, 자식 앱은 부모의 "리소스" 일 뿐이라 **삭제가 어디까지 번지는지는 전적으로 각 앱의 finalizer 에 달려 있다**.

## 핵심 개념
- **구조**: 부모 앱의 `path` 에 `Application` YAML 들을 두고 destination 을 `argocd` 네임스페이스로 잡는다. 부모를 sync 하면 자식 Application CR 이 생기고(`tracking-id` 애노테이션은 부모를 가리킴), 자식은 자기 syncPolicy 대로 자기 리소스를 sync 한다. 부모의 `status.resources` 에는 `kind: Application` 셋만 보인다.
- **자식의 health**: `Application` 종류의 내장 health 평가는 1.8 에서 제거됐다. 자식 health 가 비어 있으니 부모는 그냥 Healthy 이고, **wave 도 기다리지 않는다** (wave 0 child-a 와 wave 1 child-b 가 거의 동시에 생성됨). 자식 상태를 반영하려면 `argocd-cm` 에 `resource.customizations.health.argoproj.io_Application` Lua(문서 예제: `obj.status.health.status` 를 그대로 돌려줌) 를 넣는다. 그러면 wave 1 자식은 wave 0 자식이 Healthy 가 된 뒤에 만들어진다 (child-a 롤아웃 중 sync → child-b 생성 시각 ≥ child-a Available 시각).
- **finalizer 가 전부다** (`resources-finalizer.argocd.argoproj.io`):
  | 상황 | finalizer 있음 | finalizer 없음 |
  |---|---|---|
  | `kubectl delete app` | 컨트롤러가 리소스를 지운 뒤 앱 삭제 | 앱만 사라지고 리소스는 남는다(추적 애노테이션도 그대로) |
  | `argocd app delete`(기본 `--cascade`) | 삭제 직전에 finalizer 를 붙여 준다 → 리소스 삭제 | 같음 (CLI 가 붙인다). `--cascade=false` 면 안 붙인다 |
  | 부모가 Git 에서 빠진 자식을 **prune** | 자식 앱 + 자식 리소스 삭제 | 자식 앱만 삭제, 리소스는 고아 |
  | 부모를 cascade 삭제 | 자식 앱 → 자식 리소스까지 연쇄 삭제 | 자식 앱만 삭제 |
  `--propagation-policy background` 를 주면 finalizer 이름이 `resources-finalizer.argocd.argoproj.io/background` 가 된다 (기본 foreground).
- **입양(adoption)**: finalizer 없이 지워져 남은 리소스는 `tracking-id` 가 그대로다. 부모가 같은 이름의 앱을 다시 만들면 비교 결과가 곧바로 Synced 라 **sync 를 한 번도 돌지 않는다** (`operationState`/`history` 없음). 자동 sync 는 OutOfSync 일 때만 동작하므로.
- **ApplicationSet 과 비교**: 07장의 ApplicationSet 은 ownerReference 로 앱을 소유하고 템플릿으로 찍어 내지만, App of Apps 는 그냥 매니페스트라 자식마다 자유롭게 쓰되 삭제/health 를 직접 설계해야 한다. 문서는 클러스터 부트스트랩에 ApplicationSet(cluster generator) 을 권하고 App of Apps 를 대안으로 둔다. 부모 저장소에 push 할 수 있는 사람은 사실상 관리자다.

## 헷갈렸던 점 / 함정
- 자식 앱에 wave 를 줘도 Application health Lua 가 없으면 의미가 없다 (문서 "health.md#argocd-app" 이 이 얘기다).
- 삭제 중인 앱의 finalizer 는 아주 잠깐만 보인다 (컨트롤러가 리소스를 지우자마자 뗀다). 0.2초 폴링으로도 이미 사라진 경우가 있어 테스트는 "보였거나 이미 사라짐" 을 허용한다.
- 부모가 finalizer 없는 자식을 prune 하면 리소스가 고아가 된다. 06장의 `orphanedResources.warn` 이 이런 것을 잡아 준다.
- 같은 wave 안의 `syncResult.resources` 순서는 이름순이 아니었다(child-c 가 child-a 보다 먼저). wave 간 순서만 믿는다.

## 오해 → 실제
- **오해**: 입양된 자식 앱도 한 번은 sync(`unchanged`) 를 돈다.
  **실제**: 생성 즉시 Synced 라 sync 자체가 없다(`operationState` 없음). (`test_delete_without_finalizer_leaves_resources_then_parent_adopts`)
- **오해**: 부모 sync 의 소요 시간이 child-a 의 `minReadySeconds`(5초) 이상이다.
  **실제**: 롤아웃은 refresh 시점부터 이미 진행 중이라 sync 는 3초 만에 끝났다. 대기의 증거는 시간이 아니라 "child-b 생성 시각 ≥ child-a Available 시각" 이다. (`test_waves_wait_with_application_health_lua`)

## 대응 테스트
- [tests/test_08_app_of_apps.py](../tests/test_08_app_of_apps.py) — 부모 sync 와 자식 생성/추적, health 없는 wave, Lua 추가 후 wave 대기, finalizer 없는 삭제와 입양, CLI 삭제의 finalizer/propagation policy, Git prune 과 고아, 부모 cascade 삭제.
- 실습 파일: [manifests/08-app-of-apps](../manifests/08-app-of-apps)

## 참고
- App of Apps(클러스터 부트스트랩): https://argo-cd.readthedocs.io/en/stable/operator-manual/cluster-bootstrapping/
- 앱 삭제와 finalizer: https://argo-cd.readthedocs.io/en/stable/user-guide/app_deletion/
- Application health 복원 Lua: https://argo-cd.readthedocs.io/en/stable/operator-manual/health/#argocd-app
