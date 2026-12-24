# 01. Application: 소스/목적지/수동 sync

**한 줄 요약**: Application 은 "Git 의 어느 경로(source) 를 어느 클러스터의 어느 네임스페이스(destination) 에" 라는 선언 하나이며, 만들기만 하면 비교(OutOfSync/Missing) 만 하고 sync 를 눌러야 적용된다.

## 핵심 개념
- **spec 의 세 가지**: `project`(소속 AppProject, 기본 `default`), `source`(`repoURL`, `path`, `targetRevision`; 생략하면 HEAD = 기본 브랜치), `destination`(`server` 또는 `name`, `namespace`). CLI `argocd app create` 와 `kubectl apply` 로 만든 Application 은 같은 객체다 (`argocd app get -o json` 과 `kubectl get app -o json` 의 spec 이 동일).
- **비교 결과 = sync 상태**: 컨트롤러가 repo-server 로 매니페스트를 렌더링해 라이브와 비교한다. 결과가 `status.sync.status`(`Synced`/`OutOfSync`), `status.sync.revision`(비교한 커밋), `status.resources[]`(리소스별 sync 상태) 에 들어간다. **sync 를 안 해도 비교는 되어 있다.**
- **health 는 별개 축**: `status.health.status` 는 리소스 종류별 health check(Deployment 는 readyReplicas 등) 를 모은 것. 리소스별 health 는 기본 설정에서 CR 에 저장하지 않고(`status.resourceHealthSource: appTree`, `controller.resource.health.persist=false`) UI/CLI 가 리소스 트리에서 가져와 보여 준다. `kubectl get app -o json` 의 `status.resources[].health` 가 없는 이유.
- **수동 sync**: `argocd app sync <app>` = 렌더링된 매니페스트를 `kubectl apply`(3-way merge, `last-applied-configuration` 애노테이션 남김). `--resource <group>:<kind>:<name>` 으로 일부만 적용할 수 있고, `--dry-run` 도 된다. 결과는 `status.operationState`(phase, syncResult.resources[].message = `created`/`configured`/`unchanged`) 에 남는다.
- **드리프트**: 클러스터에서 직접 바꾸면(`kubectl scale`) 다음 비교에서 `OutOfSync` 가 되고 `argocd app diff` 가 live(3) vs desired(2) 를 보여 준다. sync 하면 Git 값으로 돌아간다. 리소스를 지우면 그 리소스는 `OutOfSync` + health `Missing` 이 된다.
- **리소스 추적(annotation 방식, 3.x 기본)**: 적용된 리소스에는 `argocd.argoproj.io/tracking-id: <앱>:<group>/<kind>:<ns>/<name>` 애노테이션이 붙는다. 예전 기본이던 `app.kubernetes.io/instance` 라벨은 붙지 않는다. 트리(ReplicaSet/Pod) 는 ownerReference 로 따라간다.
- **history**: 성공한 **전체** sync 마다 `status.history[]` 에 `{id, revision, deployedAt, initiatedBy, source}` 가 쌓인다 (09장 롤백의 근거). 같은 커밋을 다시 sync 해도 새 항목이다.
- **refresh 와 폴링**: 컨트롤러는 기본 3분(`timeout.reconciliation`) 마다 Git 을 다시 본다. `argocd app get --refresh` 는 즉시 다시 비교, `--hard-refresh` 는 매니페스트 캐시까지 버린다. 테스트는 push 뒤 항상 refresh 한다 (12장 webhook 이 이것을 자동화).
- **diff 의 종료코드**: `argocd app diff` 는 차이가 있으면 1, 없으면 0 — CI 에서 "배포 전 미리보기" 로 쓸 수 있다.

## 헷갈렸던 점 / 함정
- CLI `app create` 는 `--revision` 을 안 주면 `spec.source.targetRevision` 자체를 넣지 않는다 (`app get` 의 `Target:` 이 빈칸). 의미는 HEAD 와 같다.
- CLI `app create` 는 `resources-finalizer.argocd.argoproj.io` finalizer 를 붙이지 않는다. 그래서 `kubectl delete app` 하면 배포된 리소스가 남는다 (08장). `argocd app delete` 는 삭제 직전에 finalizer 를 붙여 cascade 한다.
- 같은 리소스를 두 Application 이 가리키면 두 번째 앱에 `SharedResourceWarning` 조건이 붙고, 라이브 리소스의 tracking-id 가 다른 앱 이름이라 영원히 `OutOfSync` 다. 그 상태에서 sync 하면 소유권을 빼앗는다.
- Deployment 컨트롤러는 Deployment 의 애노테이션을 ReplicaSet 에 복사하므로 ReplicaSet 에도 `tracking-id` 가 보인다. 값이 `apps/Deployment:...` 라서 Argo CD 는 ReplicaSet 을 관리 대상으로 오인하지 않는다 (라벨 방식에서는 `app.kubernetes.io/instance` 라벨이 복사돼 "label 방식의 알려진 문제" 였다). Pod 에는 복사되지 않는다.

## 오해 → 실제
- **오해**: 하위 리소스(ReplicaSet/Pod) 에는 추적 애노테이션이 없다.
  **실제**: ReplicaSet 에는 Deployment 의 애노테이션이 복사돼 들어 있다(값은 Deployment 를 가리킴). Pod 에는 없다. (`test_resources_are_tracked_by_annotation`)
- **오해**: `--resource` 로 리소스 하나만 sync 해도 history 가 1 늘어난다.
  **실제**: 부분 sync 는 history 에 남지 않는다 (컨트롤러는 `dry-run 아님 && 리소스 지정 없음 && 성공` 일 때만 기록). 같은 커밋을 다시 전체 sync 한 것은 기록된다. (`test_deleted_resource_is_missing_and_recreated`, `test_history_grows_per_sync`)
- **오해**: Service 를 지우면 그 리소스가 Missing 이니 앱 health 도 Missing 이 된다 (가장 나쁜 리소스를 따르므로).
  **실제**: 앱은 `OutOfSync` 이지만 health 는 `Healthy` 다. 3.x 컨트롤러는 "없어진 리소스는 OutOfSync 가 이미 알려 주므로 앱 health 에 반영하지 않는다". 앱 전체가 `Missing` 인 경우는 라이브 리소스가 하나도 없을 때(생성 직후) 뿐이다. (`test_create_app_does_not_deploy_anything`, `test_deleted_resource_is_missing_and_recreated`)
- **오해**: 이미 배포된 리소스를 가리키는 두 번째 Application 을 만들면 첫 앱처럼 `OutOfSync`/`Missing` 이다.
  **실제**: 리소스가 살아 있으므로 `Healthy`, 추적 애노테이션이 다른 앱이라 `OutOfSync`, 그리고 `SharedResourceWarning` 조건. (`test_declarative_application_yaml`)

## 대응 테스트
- [tests/test_01_application.py](../tests/test_01_application.py) — 생성 직후 상태, diff 종료코드와 수동 sync, 추적 애노테이션, 드리프트, 리소스 삭제/부분 sync, Git 변경 후 sync, history, 선언적 YAML.
- 실습 파일: [manifests/01-application](../manifests/01-application) (`guestbook/` Deployment+Service, `application.yaml`)

## 참고
- Application 스펙 전체: https://argo-cd.readthedocs.io/en/stable/user-guide/application-specification/
- 리소스 추적 방식(annotation/label): https://argo-cd.readthedocs.io/en/stable/user-guide/resource_tracking/
- health 평가: https://argo-cd.readthedocs.io/en/stable/operator-manual/health/
- `argocd app` CLI: https://argo-cd.readthedocs.io/en/stable/user-guide/commands/argocd_app/
- 컨트롤러 health 집계 코드(3.6.7): https://github.com/argoproj/argo-cd/blob/v3.6.7/controller/health.go
