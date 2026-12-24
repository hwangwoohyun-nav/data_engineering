# 09. 리비전 / 히스토리 / 롤백

**한 줄 요약**: `targetRevision` 은 브랜치·태그·커밋 SHA·semver 범위를 받아 매 refresh 때 SHA 로 해석되고, 성공한 전체 sync 는 `status.history` 에 쌓이며(`revisionHistoryLimit`, 기본 10), `argocd app rollback` 은 그 항목의 리비전으로 다시 sync 하는 것뿐이라 spec 은 바뀌지 않고 곧바로 OutOfSync 가 된다.

## 핵심 개념
- **targetRevision 해석** (`status.sync.revision` 에 해석된 SHA 가 들어간다):
  | 지정 | 동작 | 재배포 방법 |
  |---|---|---|
  | 브랜치 / `HEAD` | 끝 커밋을 계속 따라간다 | push |
  | 태그(`release`) | 태그가 가리키는 커밋. 새 push 는 영향 없음 | 태그를 옮기면(`tag -f` + `push -f`) refresh 뒤 OutOfSync |
  | 커밋 SHA | 완전 고정. push 해도 Synced 그대로 | spec 의 SHA 를 바꾼다 |
  | semver 범위(`1.*`, `>=1.0.0`) | 범위에 맞는 **태그** 중 가장 높은 것(`1.*` → `1.1.0`, `>=1.0.0` → `2.0.0`). 브랜치 이름은 범위로 해석하지 않는다 | 더 높은 태그를 push |
  `argocd app set --revision` 으로 바꾸면 spec.source 변경이라 다음 reconcile 에 바로 비교된다 (02장의 syncPolicy 변경과 다름).
- **history**: 전체 sync 가 성공할 때마다 `{id, revision, deployStartedAt, deployedAt, source}` 가 추가된다. `id` 는 0 부터 단조 증가하고, `revisionHistoryLimit`(여기선 2) 을 넘으면 오래된 항목이 잘린다 (id 는 재사용 안 함). `argocd app history` 로 본다.
- **rollback** (`argocd app rollback APP [ID]`): history 항목의 `source`/`revision` 으로 sync operation 을 건다. ID 를 생략하면 직전 항목. 결과:
  - 롤백도 history 에 새 항목으로 쌓인다 (롤백 두 번 = 항목 두 개).
  - `spec.source.targetRevision` 은 그대로(main) 라서 refresh 하면 main 끝과 비교해 **OutOfSync**. 진짜로 되돌리려면 Git 에서 revert 커밋을 push 해야 한다 (GitOps 의 "Git 이 진실" 원칙). 롤백은 응급 처치다.
  - **자동 sync 가 켜져 있으면 거부**: `rollback cannot be initiated when auto-sync is enabled`. 같은 이유로 `app sync --revision <sha>` 도 `Cannot sync to <sha>: auto-sync currently set to main` 으로 거부된다. 자동 sync 를 끄고 롤백한 뒤, 다시 켜면 selfHeal/자동 sync 가 main 으로 되돌린다.
- **`app sync --revision <sha>`**: 롤백과 같은 효과를 history 에 없는 임의 커밋으로 낸다. 인자 없는 `app sync` 는 targetRevision 으로 돌아간다.
- **특정 리비전 보기**: `argocd app manifests APP --revision <sha>` 가 그 커밋의 렌더 결과, `--source live` 가 클러스터의 실제 객체(`last-applied-configuration`, `managedFields` 포함). 인자 없는 `app manifests` 는 **컨트롤러가 마지막으로 비교한 목표 상태(캐시)** 라 refresh 전이면 옛 값을 보여 줄 수 있다. `argocd app diff APP [--revision]` 는 live 와 목표의 차이를 `=====` 구분자로 출력하고 차이가 있으면 종료 코드 1.

## 헷갈렸던 점 / 함정
- history limit 이 작으면 롤백 대상이 사라진다: `does not have deployment id '2' in history`. 롤백을 두 번 하면 limit 2 에서는 원래 항목이 모두 밀려난다.
- 롤백/`--revision` sync 뒤 자동 sync 를 켜면 즉시 main 으로 되돌아간다 (CLI 가 거부하는 이유).
- semver 범위는 태그에만 맞춘다. `1.*` 를 쓰면서 `1.x` 브랜치를 기대하면 안 된다. `tagPrefix` 로 `app1/v1.*` 같은 모노레포 태그도 가능(문서).
- `app manifests` 의 기본이 Git 의 끝이 아니라 캐시다. 첫 실행에서 `>=1.0.0`→`main` 으로 바꾼 뒤 기대한 v9 대신 v8 이 나왔고 refresh 뒤에야 v9 가 됐다.

## 오해 → 실제
- **오해**: `argocd app manifests APP` 은 targetRevision 의 끝 커밋을 즉시 렌더한다.
  **실제**: ManagedResources(컨트롤러의 마지막 비교 결과) 의 target 객체다. refresh 하지 않으면 옛 비교 결과가 나온다. (`test_manifests_and_diff_at_revision`)
- 나머지 예측(history 증가/잘림, 자동 sync 롤백 거부, 롤백 뒤 OutOfSync, 태그/SHA/semver 해석, `set --revision` 즉시 반영, `sync --revision` 의 history) 은 맞았다. 추가로 알게 된 것: 자동 sync 중엔 `sync --revision` 도 거부된다.

## 대응 테스트
- [tests/test_09_revision_rollback.py](../tests/test_09_revision_rollback.py) — history 증가와 limit, ID 롤백, ID 생략 롤백과 자동 sync 거부, `sync --revision`, SHA 고정, 태그 추적과 태그 이동, semver 범위, `manifests`/`diff --revision`.
- 실습 파일: [manifests/09-revision-rollback](../manifests/09-revision-rollback)

## 참고
- 추적 전략(브랜치/태그/semver/tagPrefix): https://argo-cd.readthedocs.io/en/stable/user-guide/tracking_strategies/
- `argocd app rollback`: https://argo-cd.readthedocs.io/en/stable/user-guide/commands/argocd_app_rollback/
- Application 스펙(`revisionHistoryLimit`): https://argo-cd.readthedocs.io/en/stable/operator-manual/application.yaml
