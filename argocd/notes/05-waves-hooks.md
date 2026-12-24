# 05. Sync 순서: sync wave 와 리소스 훅

**한 줄 요약**: 한 번의 sync 는 `PreSync → Sync → PostSync`(실패 시 `SyncFail`) 단계로 나뉘고, 각 단계 안에서는 `sync-wave` 숫자 순으로 적용하되 **앞 wave 가 Synced+Healthy 가 될 때까지 기다린다**. 훅은 Job 같은 일회성 리소스를 단계에 끼워 넣는 방법이다.

## 핵심 개념
- **wave** (`argocd.argoproj.io/sync-wave: "N"`, 기본 0, 음수 가능): 낮은 수부터 적용. 한 wave 를 적용한 뒤 그 wave 의 리소스가 모두 Synced+Healthy 가 되고 지연(`controller.sync.wave.delay` 기본 2초) 이 지나야 다음 wave 로 간다. 확인: wave 0 Deployment(`minReadySeconds: 3`) 가 Available 이 된 뒤에야 wave 1 ConfigMap 이 생성됐고, `syncResult.resources` 는 wave 순서로 기록된다.
- **앞 wave 가 Healthy 가 못 되면** 뒤 wave 는 시작도 안 하고 operation 은 `Running`("waiting for healthy state ...") 으로 남는다. `argocd app sync --timeout N` 은 CLI 만 돌아오고, 끝내려면 `argocd app terminate-op` (phase `Failed`, "terminated"). 이런 앱은 영원히 Progressing 으로 남을 수 있다.
- **훅 단계** (`argocd.argoproj.io/hook`): `PreSync`(매니페스트 적용 전), `Sync`(본 적용과 같은 단계), `PostSync`(모두 Healthy 가 된 뒤), `SyncFail`(실패했을 때만), `Skip`(적용하지 않음), `PreDelete`/`PostDelete`(앱 삭제 전/후). Helm 차트의 `helm.sh/hook` 은 자동 변환된다 (`pre-install`/`pre-upgrade` → PreSync, `post-*` → PostSync, `hook-delete-policy: hook-succeeded` → HookSucceeded, `hook-weight` → sync-wave).
- **훅 실패의 의미**: PreSync Job 이 실패하면 Sync 단계는 시작도 안 하고(본 리소스 미생성) operation 은 `Failed`, SyncFail 훅만 돈다. 실패한 훅 Job 은 조사용으로 남는다.
- **삭제 정책** (`argocd.argoproj.io/hook-delete-policy`): `HookSucceeded`(성공하면 삭제), `HookFailed`, `BeforeHookCreation`(기본: 남겨 두고 다음 sync 때 지운 뒤 새로 만든다 → uid 가 바뀐다). `ttlSecondsAfterFinished` 는 Argo CD 가 결과를 읽기 전에 지워질 수 있으니 쓰지 말라고 문서가 경고한다.
- **훅은 관리 리소스가 아니다**: diff/prune 대상이 아니고 history 에도 영향이 없다. 다만 클러스터에 남아 있는 훅은 `status.resources` 에 `hook: true`(sync 상태 없음) 로 보이고, `Skip` 리소스도 상태 없이 나열된다. `argocd app manifests` 는 훅을 빼고 보여 준다 (Skip 은 포함).
- **PostDelete**: `argocd app delete --cascade` 때 관리 리소스가 모두 지워진 뒤 Job 이 만들어져 돌고, 끝나야 Application CR 이 사라진다. 삭제 정책이 없으면 끝난 Job 은 남는다 (`HookSucceeded` 를 달면 정리됨).

## 헷갈렸던 점 / 함정
- **hook-finalizer 와 삭제 멈춤 (3.6.7 관찰)**: BeforeHookCreation 으로 다시 만들어진 훅에는 `argocd.argoproj.io/hook-finalizer` 가 붙는 경우가 있다 (첫 sync 의 Job 엔 없고 두 번째엔 있었다). 그 상태에서 앱을 cascade 삭제하면 Argo CD 가 Job 삭제를 요청하지만 finalizer 를 떼지 않아 앱 삭제가 끝나지 않고, 네임스페이스 삭제도 `Terminating` 에 머문다. finalizer 를 떼면 2초 안에 끝난다. 테스트 공용 `delete_app` 은 20초 뒤에도 안 지워지면 대상 네임스페이스의 훅 finalizer 를 뗀다.
- `argocd app sync --timeout` 은 operation 을 멈추지 않는다. 멈추는 것은 `terminate-op`.
- 훅 Job 에 `generateName` 을 써도 되지만, `BeforeHookCreation` 은 `metadata.name` 이 있어야 "이전 것" 을 찾아 지울 수 있다.

## 오해 → 실제
- **오해**: 훅은 `status.resources` 에 전혀 나타나지 않는다.
  **실제**: 클러스터에 남아 있는 훅(PostSync Job) 은 `hook: true` 로, `Skip` 리소스는 상태 없이 들어간다. 지워진 PreSync Job 은 없다. (`test_hook_phases_and_delete_policies`)
- **오해**: `argocd app manifests` 로 Helm 훅이 PreSync 로 변환된 애노테이션을 미리 볼 수 있다.
  **실제**: 미리보기는 훅을 제외한다. 변환은 sync 결과(`syncResult.resources[].hookType == PreSync`, weight -5 라 첫 번째) 로 확인했다. (`test_helm_hooks_are_mapped`)
- **오해**: PostDelete 훅은 문서대로 성공하면 자동으로 정리된다.
  **실제**: 삭제 정책이 없으면 `Complete` 상태 Job 이 남는다. `hook-delete-policy: HookSucceeded` 를 달아야 사라진다. (`test_postdelete_hook_runs_on_app_deletion`)
- **오해**: 앱을 cascade 삭제하면 남아 있던 훅까지 깨끗이 지워진다.
  **실제**: finalizer 가 붙은 훅이 있으면 삭제가 멈춘다. (`test_leftover_hook_finalizer_blocks_cascade_delete`)

## 대응 테스트
- [tests/test_05_waves_hooks.py](../tests/test_05_waves_hooks.py) — wave 순서/health 대기, unhealthy wave 가 뒤를 막음 + terminate-op, 훅 단계와 삭제 정책, PreSync 실패 + SyncFail, Helm 훅 매핑, hook-finalizer 삭제 멈춤, PostDelete(정책 유무).
- 실습 파일: [manifests/05-waves-hooks](../manifests/05-waves-hooks)

## 참고
- Sync 단계·wave·훅: https://argo-cd.readthedocs.io/en/stable/user-guide/sync-waves/
- Helm 훅 변환: https://argo-cd.readthedocs.io/en/stable/user-guide/helm/#helm-hooks
- wave 지연 등 컨트롤러 파라미터: https://argo-cd.readthedocs.io/en/stable/operator-manual/argocd-cmd-params-cm.yaml
