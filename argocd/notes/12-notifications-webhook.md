# 12. 알림과 webhook

**한 줄 요약**: 나가는 쪽(알림) 은 `argocd-notifications-cm` 의 **서비스(어디로) + 템플릿(무엇을) + 트리거(언제)** 를 앱/프로젝트의 구독 애노테이션(또는 cm 의 기본 구독) 이 잇는 구조이고, 들어오는 쪽(Git webhook) 은 `argocd-server` 의 `/api/webhook` 이 push 이벤트를 받아 3분 폴링을 기다리지 않고 바로 refresh 한다. 둘 다 클러스터 안의 작은 HTTP sink 로 관찰했다.

## 핵심 개념
### 알림 (notifications controller)
- **서비스**: `service.webhook.<이름>: {url, headers, basicAuth, ...}` (Slack/email/PagerDuty 등도 같은 자리). 이름이 구독 애노테이션의 마지막 토막이 된다.
- **템플릿**: `template.<이름>` 아래 `webhook.<서비스 이름>: {method, path, body}` — Go 템플릿으로 `.app`(Application 객체 전체) 과 `.context`, `.secrets` 를 쓴다. 같은 템플릿에 서비스별 섹션을 여러 개 둘 수 있다.
- **트리거**: `trigger.<이름>: - when: <expr 조건> / oncePer: <필드> / send: [템플릿...]`. 조건은 [expr](https://expr-lang.org) 언어 (`app.status.operationState != nil and ...`, 옵셔널 체이닝 `?.`).
- **구독**: 앱(또는 AppProject) 애노테이션 `notifications.argoproj.io/subscribe.<트리거>.<서비스>: <수신자>` — webhook 서비스는 수신자가 없으니 빈 문자열. cm 의 `subscriptions:` 로 **기본 구독**(`recipients: ["<서비스>:<수신자>"]`, `triggers`, 라벨 `selector`) 을 두면 애노테이션 없는 앱도 라벨이 맞으면 받는다 (`team=learn` 앱만 받고 라벨 없는 앱은 안 받음).
- **중복 방지 상태**: 보낸 기록은 앱 애노테이션 `notified.notifications.argoproj.io` 에 `"<oncePer 값>:<트리거>:[조건 번호].<조건 해시>:<서비스>:<수신자>": <timestamp>` 로 남는다. 같은 리비전을 다시 sync 해도 다시 보내지 않는다.
- **`oncePer` 의 기준 필드가 중요하다**: `app.status.sync.revision` 은 *비교 대상* 리비전이라 **push 만 해도(배포 전에) 지난 sync 의 phase=Succeeded 로 "배포 성공" 알림이 또 나간다**. 배포 단위로 한 번이면 catalog 의 `on-deployed` 처럼 `app.status.operationState?.syncResult?.revision` 을 써야 한다 (테스트: 깨진 커밋을 push + refresh 만 했을 때 naive 트리거는 발사, syncResult 기준은 조용).
- **phase 와 health 의 시차**: `operationState.phase == 'Succeeded'` 가 되는 순간 `health` 는 아직 `Missing`/이전 값일 수 있다. "배포되고 건강함" 을 원하면 조건에 `and app.status.health.status == 'Healthy'` 를 더한다 (문서 on-deployed).
- **실패 알림**: `phase in ['Error','Failed']` 트리거 + `{{.app.status.operationState.message | toJson}}` 로 원인(`Bad_Name is invalid`) 을 싣는다. 실패 트리거도 **따로 구독**해야 한다 (succeeded 구독만 있으면 안 온다).
- **전달 보장**: webhook 서비스는 네트워크 오류/5xx 에 재시도(`retryMax` 3, 1~5초) 한다. 상태 기록은 "보내기로 한 결정" 기준이라 수신 측엔 **같은 알림이 두 번 올 수 있다**(at-least-once). sink 쪽에서 본문 기준으로 중복을 제거했다.
- **CLI**: `argocd admin notifications template notify <템플릿> <앱> --recipient <서비스>:` 는 트리거와 무관하게 즉시 렌더·발송하고, `trigger run <트리거> <앱>` 은 조건 평가 결과(true/false) 를 보여 준다. **CLI 가 직접 보내므로** 실행하는 곳에서 목적지에 닿아야 한다 (호스트에선 클러스터 내부 Service 에 못 가서 argocd-server 파드 안에서 실행).

### Git webhook (들어오는 쪽)
- Gitea 는 push 이벤트에 **Gitea/Gogs/GitHub 헤더를 모두** 붙인다 (`X-Gitea-Event`, `X-Gogs-Event`, `X-GitHub-Event` = push, 서명 `X-Gitea-Signature`/`X-Gogs-Signature`(HMAC-SHA256 hex)/`X-Hub-Signature-256`). `argocd-server` 는 Gogs 파서를 GitHub 보다 먼저 시도하므로 Gitea → **gogs 형식** 으로 받고, 공유 비밀은 `argocd-secret` 의 `webhook.gogs.secret`. 서버는 secret 변경을 감지해 파서를 다시 만든다(`gogs secret modified. restarting`).
- push 가 오면 로그 `Received push event repo: ..., revision: main, touchedHead: true` 와 함께 그 저장소를 쓰는 앱들을 `refreshing app from webhook` → 수 초 안에 OutOfSync. 서명이 틀리면 `Gogs webhook HMAC verification failed` 로 400 을 돌려주고 앱은 폴링 때까지 모른다.
- `/api/webhook` 은 인증이 없으므로 secret 을 꼭 두고 payload 크기 제한(`webhook.maxPayloadSizeMB`) 을 고려한다 (문서).
- **ApplicationSet 컨트롤러의 webhook(:7000) 은 GitHub/GitLab/Azure DevOps 파서만 있다**. Gitea 의 GitHub 헤더로 보내면 서명은 통과해도 payload 의 `repository.created_at` 이 문자열이라 `cannot unmarshal string into Go struct field PushPayload.repository.created_at` 로 실패한다 → git 생성기는 여전히 `requeueAfterSeconds`(180초) 나 `application-set-refresh` 애노테이션(07장) 에 의존한다.

## 헷갈렸던 점 / 함정
- **Gitea → argocd-server 로 webhook 이 안 갔던 이유 둘**: (1) `http://argocd-server...` 는 HTTPS 로 리다이렉트되고 자체 서명 인증서라 Gitea 가 거부 → `GITEA__webhook__SKIP_TLS_VERIFY=true`(00 의 gitea.yaml 에 추가) 와 `https://` URL. (2) ApplicationSet 컨트롤러가 설치 직후 `server.secretkey is missing ... failed to create webhook handler` 로 webhook 서버 없이 떠 있었다(argocd-server 가 키를 만들기 전에 기동) → `install.sh` 끝에 재시작을 넣었다 (`Starting webhook server :7000`).
- Gitea 의 hook **PATCH 는 `config.secret` 을 바꾸지 않는다** (서명이 그대로 옛 secret 으로 나옴). 다른 secret 을 시험하려면 hook 을 새로 만든다.
- 기본 구독의 recipient 는 `"<서비스 이름>:"` 이다. `webhook:sink` 라고 쓰면 `notification service 'webhook' is not supported` 가 난다 (서비스 종류가 아니라 이름).
- 테스트 중 CLI `app sync` 를 subprocess 로 직접 부를 때 `--config` 를 빼먹으면 `Unauthenticated: no session information` 으로 "실패한 sync" 처럼 보인다. 실패 알림이 안 오는 게 아니라 sync 가 안 된 것이었다.
- 알림 본문에 `health` 를 넣었더니 첫 알림은 `Missing` 이었다 (위의 시차).

## 오해 → 실제
- **오해**: `oncePer: app.status.sync.revision` 이면 "리비전마다 한 번 배포 성공 알림".
  **실제**: 비교 리비전이 바뀌는 순간(push + refresh) 지난 성공 phase 로 또 발사된다. `operationState.syncResult.revision` 을 써야 배포 단위가 된다. (`test_once_per_sync_revision_fires_on_push_before_deploy`)
- **오해**: ApplicationSet 컨트롤러도 같은 webhook 을 받아 git 생성기를 즉시 재조정한다.
  **실제**: Gitea/Gogs 는 파서가 없어 실패한다. (`test_applicationset_webhook_cannot_parse_gitea`)
- **오해**: 서명이 틀린 webhook 은 조용히 무시된다.
  **실제**: 400 + `HMAC verification failed` 로그를 남긴다 (앱은 refresh 되지 않는다). (`test_git_webhook_refreshes_without_polling`)
- **오해**: 알림은 정확히 한 번 전달된다.
  **실제**: 결정은 한 번이지만 전달은 재시도로 중복될 수 있다. (`notifications()` 헬퍼가 중복 제거)

## 대응 테스트
- [tests/test_12_notifications_webhook.py](../tests/test_12_notifications_webhook.py) — 구독 애노테이션과 webhook 수신/기록 애노테이션, oncePer, sync.revision 기준의 조기 발사, 실패 트리거, 라벨 기본 구독, CLI notify/trigger run, Gitea push 헤더, Git webhook 즉시 refresh 와 서명 검증, ApplicationSet webhook 의 Gitea 미지원.
- 실습 파일: [manifests/12-notifications-webhook](../manifests/12-notifications-webhook) (sink 서버, notifications-cm 조각, appset)

## 참고
- 알림 개요/트리거/템플릿/구독: https://argo-cd.readthedocs.io/en/stable/operator-manual/notifications/ , .../notifications/triggers/ , .../notifications/templates/ , .../notifications/subscriptions/
- webhook 서비스: https://argo-cd.readthedocs.io/en/stable/operator-manual/notifications/services/webhook/
- 트리거 catalog(on-deployed 등): https://argo-cd.readthedocs.io/en/stable/operator-manual/notifications/catalog/
- Git webhook 설정: https://argo-cd.readthedocs.io/en/stable/operator-manual/webhook/
- ApplicationSet webhook: https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/Generators-Git/#webhook-configuration
