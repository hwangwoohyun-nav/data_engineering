# 14. 종합: Kustomize + ApplicationSet 으로 dev/prod, 태그 변경 → 자동 배포

**한 줄 요약**: `apps/web/{base,overlays/<env>}` + `envs/<env>/config.yaml` 로 짜인 GitOps 저장소 하나에서 ApplicationSet 이 환경별 Application 을 만들고, overlay 의 `images.newTag` 커밋이 Git webhook → 자동 sync → 롤링 업데이트 → PostSync smoke test 로 이어진다. 잘못된 태그는 Degraded 로 sync 가 실패하고 `git revert` 로 되돌리지만, **자동 sync 의 기본 재시도(5회) 가 끝나기 전엔 고친 커밋도 기다린다**.

## 핵심 개념
### 저장소 구조와 역할 분리
- `base/`: Deployment(`progressDeadlineSeconds: 30`, readinessProbe) + Service + PostSync 훅 Job(`smoke-test`, `BeforeHookCreation`). overlay 는 `images`(태그) 와 `replicas` 만 바꾼다 → "배포 = overlay 한 줄 커밋".
- `envs/<env>/config.yaml`(`env`, `namespace`) 가 ApplicationSet git **파일 생성기** 의 입력. 환경 추가/삭제는 파일 하나 추가/삭제다 (`learn-14-web-stage` 가 생겼다 사라짐).
- AppProject `learn-14`: 이 저장소만, `NS_PREFIX-*` 네임스페이스만, 클러스터 리소스는 Namespace 만(`CreateNamespace=true` 가 네임스페이스를 만들 수 있게).
- 템플릿: `automated: {prune, selfHeal}` + `CreateNamespace=true` + `resources-finalizer`. 첫 sync 로그에 `namespace/... created` 가 찍히지만 **Namespace 는 `status.resources` 에 없다** (만들어 주되 관리하지 않음 → 앱을 지워도 네임스페이스는 남는다).

### 배포 흐름 (테스트로 본 것)
1. ApplicationSet 적용 → dev(1 replica)/prod(2) 앱 생성 → 자동 sync (`initiatedBy: {automated: true}`) → Healthy → PostSync Job 성공. history 1개.
2. dev overlay `newTag: 1.28-alpine` 커밋 → Gitea webhook(12장) → 수십 초 안에 history 에 새 리비전 → Deployment 이미지 교체, Job 이 새로 돌아 성공. prod 는 overlay 가 안 바뀌어 그대로.
3. prod overlay 커밋 = 승격. 2 replica 모두 새 이미지.
4. 존재하지 않는 태그 커밋 → apply 는 되니 **Synced**, 30초 뒤 Deployment **Degraded** → 작업 phase `Failed`, 메시지 `one or more synchronization tasks completed unsuccessfully. Retrying attempt #1 at ...`. 롤링 업데이트라 옛 파드가 계속 서비스하고(readyReplicas 1), PostSync 훅은 Healthy 를 기다리므로 돌지 않으며, 실패한 sync 는 history 에 남지 않는다.
5. `git revert` 를 push 해도 **60초 뒤에도 그대로**: 컨트롤러 로그 `Skipping auto-sync: another operation is in progress`. `argocd app terminate-op` 로 재시도를 끊으면 바로 고친 리비전으로 sync 된다.
6. `envs/stage/config.yaml` 삭제 → (appset refresh) → 앱 삭제 → finalizer 가 Deployment/Service 까지 지운다. 네임스페이스는 남는다.

### Synced/Healthy 와 "sync 가 끝남" 은 다르다
- PostSync 훅은 리소스가 Healthy 가 된 **뒤** 에 만들어진다. 앱이 Synced/Healthy 라고 훅 Job 이 이미 있다고 생각하면 NotFound 가 난다. "끝났다" 는 `operationState.phase == Succeeded` 로 본다 (테스트의 `wait_synced`).

## 헷갈렸던 점 / 함정
- **자동 sync 기본 재시도**: 3.x 자동 sync 작업에는 `operation.retry.limit: 5` 가 기본으로 붙고 백오프가 지수적으로 늘어난다 (이번 실행에서 재시도 간격 10·20·40·80·160초). 그 동안 새 커밋은 "다른 작업 진행 중" 으로 밀린다. 한 실행에서 revert 가 반영되기까지 326초 걸렸다. 빨리 되돌려야 하면 `terminate-op`, 또는 `syncPolicy.retry` 를 명시해 줄인다.
- Deployment 는 `progressDeadlineSeconds`(기본 600초) 가 지나야 Degraded 가 된다. 기본값이면 10분 동안 Progressing 으로 "실패" 가 안 보인다.
- 05장의 hook-finalizer: `BeforeHookCreation` 으로 다시 만들어진 Job 에 `argocd.argoproj.io/hook-finalizer` 가 남아 있으면 앱(과 ApplicationSet) 삭제가 `1 objects remaining for deletion` 에서 멈춘다. 테스트 정리는 30초 뒤 finalizer 를 뗀다.
- Gitea → ApplicationSet webhook 은 안 되므로(12장) 환경 추가/삭제는 `application-set-refresh` 애노테이션이나 3분 주기를 기다린다.

## 오해 → 실제
- **오해**: 실패한 자동 sync 는 같은 리비전을 다시 시도하지 않고 다음 커밋을 기다린다.
  **실제**: 기본 5회 재시도하고, 그동안 다음 커밋도 막힌다. (`test_bad_tag_fails_sync_and_git_revert_recovers`)
- **오해**: 앱이 Synced/Healthy 면 PostSync 훅도 끝나 있다.
  **실제**: 훅은 그 뒤에 만들어진다. operation phase 를 봐야 한다. (`test_applicationset_bootstraps_dev_and_prod`)
- **오해**: 작업 실패 메시지에 "Degraded" 가 들어간다.
  **실제**: `one or more synchronization tasks completed unsuccessfully. Retrying attempt #N at <시각>.` 이고 원인은 리소스별 결과/health 에서 봐야 한다.

## 대응 테스트
- [tests/test_14_end_to_end.py](../tests/test_14_end_to_end.py) — ApplicationSet 부트스트랩(네임스페이스 생성, 훅, history), webhook 자동 배포, prod 승격, 잘못된 태그 → Degraded/재시도/revert 차단 → terminate-op, 환경 파일 추가/삭제.
- 실습 파일: [manifests/14-end-to-end](../manifests/14-end-to-end) (`repo/` 가 Gitea 에 올라가는 내용)

## 참고
- 자동 sync 와 retry: https://argo-cd.readthedocs.io/en/stable/user-guide/auto_sync/ , https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/
- Kustomize 지원: https://argo-cd.readthedocs.io/en/stable/user-guide/kustomize/
- ApplicationSet git 파일 생성기: https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/Generators-Git/
- 훅: https://argo-cd.readthedocs.io/en/stable/user-guide/resource_hooks/
- Deployment health 평가: https://argo-cd.readthedocs.io/en/stable/operator-manual/health/
