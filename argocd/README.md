# Argo CD

**한 줄 요약**: Git 에 적어 둔 상태를 쿠버네티스에 계속 맞춰 주는 GitOps 컨트롤러 Argo CD 를, 로컬 kind 클러스터 + 클러스터 안 Gitea(Git 서버) 로 실습한다.

- 버전: Argo CD v3.6.7 (서버·CLI 동일), Gitea 28.5 (학습용 Git 서버), kind 클러스터 k8s v1.37 ([k8s/manifests/00-cluster](../k8s/manifests/00-cluster))
- 테스트: `uv sync && uv run pytest` (컨텍스트 `kind-learn` 에 Argo CD/Gitea 가 없거나 `argocd` CLI 가 없으면 skip)
- 공식 문서: https://argo-cd.readthedocs.io/en/stable/ , 소스: https://github.com/argoproj/argo-cd

## 설치
```bash
# 1) argocd CLI (서버와 같은 버전) → ~/.local/bin
curl -sSL -o /tmp/argocd https://github.com/argoproj/argo-cd/releases/download/v3.6.7/argocd-linux-amd64
curl -sSL https://github.com/argoproj/argo-cd/releases/download/v3.6.7/cli_checksums.txt | grep linux-amd64   # sha256 대조
install -m 755 /tmp/argocd ~/.local/bin/argocd

# 2) kind 클러스터(k8s 주제의 learn) 에 Argo CD + Gitea 설치 (여러 번 실행해도 된다)
manifests/00-setup/install.sh

# 3) 로그인 (CLI 는 port-forward 로 argocd-server 에 붙는다; 설정은 .argocd/config 에 둔다)
PW=$(kubectl --context kind-learn -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d)
argocd --config .argocd/config login --port-forward --port-forward-namespace argocd --insecure --username admin --password "$PW"
argocd --config .argocd/config --port-forward --port-forward-namespace argocd app list

# UI: kubectl --context kind-learn -n argocd port-forward svc/argocd-server 18083:443 → https://localhost:18083 (admin / 위 PW)
# Gitea: kubectl --context kind-learn -n gitea port-forward svc/gitea 13000:3000 → http://localhost:13000 (learn / learn-gitea-pw0)
```

## 노트 (번호 순서대로)

| 번호 | 노트 | 실습 파일 | 테스트 |
|---|---|---|---|
| 00 | [설치와 구성 요소](notes/00-setup.md) | [manifests/00-setup](manifests/00-setup) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [Application: 소스/목적지/수동 sync](notes/01-application.md) | [manifests/01-application](manifests/01-application) | [test_01_application.py](tests/test_01_application.py) |
| 02 | [Sync 정책: 자동 sync, prune, selfHeal, sync 옵션](notes/02-sync-policy.md) | [manifests/02-sync-policy](manifests/02-sync-policy) | [test_02_sync_policy.py](tests/test_02_sync_policy.py) |
| 03 | [Health 와 Diff: 상태 평가, 커스텀 health, ignoreDifferences](notes/03-health-diff.md) | [manifests/03-health-diff](manifests/03-health-diff) | [test_03_health_diff.py](tests/test_03_health_diff.py) |
| 04 | [매니페스트 도구: Kustomize / Helm / 디렉터리 / 다중 소스](notes/04-tools.md) | [manifests/04-tools](manifests/04-tools) | [test_04_tools.py](tests/test_04_tools.py) |
| 05 | [Sync 순서: sync wave, 리소스 훅(PreSync/PostSync/SyncFail)](notes/05-waves-hooks.md) | [manifests/05-waves-hooks](manifests/05-waves-hooks) | [test_05_waves_hooks.py](tests/test_05_waves_hooks.py) |
| 06 | [AppProject: 소스/목적지/리소스 제한, 역할, sync window](notes/06-project.md) | [manifests/06-project](manifests/06-project) | [test_06_project.py](tests/test_06_project.py) |
| 07 | [ApplicationSet: 생성기(list/git/matrix) 와 템플릿](notes/07-applicationset.md) | [manifests/07-applicationset](manifests/07-applicationset) | [test_07_applicationset.py](tests/test_07_applicationset.py) |
| 08 | [App of Apps 와 삭제: finalizer, cascade, 소유권](notes/08-app-of-apps.md) | [manifests/08-app-of-apps](manifests/08-app-of-apps) | [test_08_app_of_apps.py](tests/test_08_app_of_apps.py) |
| 09 | [리비전/히스토리/롤백: targetRevision, history, rollback, refresh 캐시](notes/09-revision-rollback.md) | [manifests/09-revision-rollback](manifests/09-revision-rollback) | [test_09_revision_rollback.py](tests/test_09_revision_rollback.py) |
| 10 | [사용자와 RBAC: 로컬 계정, policy.csv, 토큰](notes/10-rbac.md) | [manifests/10-rbac](manifests/10-rbac) | [test_10_rbac.py](tests/test_10_rbac.py) |
| 11 | [저장소/클러스터 자격 증명: repo secret, credential template, cluster secret](notes/11-credentials.md) | [manifests/11-credentials](manifests/11-credentials) | [test_11_credentials.py](tests/test_11_credentials.py) |
| 12 | [알림과 webhook: Notifications(트리거/템플릿), Git webhook 으로 즉시 refresh](notes/12-notifications-webhook.md) | [manifests/12-notifications-webhook](manifests/12-notifications-webhook) | [test_12_notifications_webhook.py](tests/test_12_notifications_webhook.py) |
| 13 | [운영: 리소스 추적 방식, 메트릭, 설정 핫리로드, export/import, 성능 설정](notes/13-operations.md) | [manifests/13-operations](manifests/13-operations) | [test_13_operations.py](tests/test_13_operations.py) |
| 14 | [종합: dev/prod 환경을 Kustomize + ApplicationSet 으로, 이미지 태그 변경 → 자동 배포](notes/14-end-to-end.md) | [manifests/14-end-to-end](manifests/14-end-to-end) | [test_14_end_to_end.py](tests/test_14_end_to_end.py) |

## 테스트 동작 방식
- 세션 시작 때 admin 초기 비밀번호로 CLI 로그인하고(`.argocd/config`), Gitea 로 `port-forward` 하나를 띄운다.
- 모듈마다 Gitea 저장소 `learn-NN-<uuid>` 와 네임스페이스 `learn-argocd-NN` 을 만들고, `manifests/NN-*/` 의 파일을 저장소에 push 한 뒤 Application 으로 동기화해 검증한다. 끝나면 Application(cascade)·네임스페이스·저장소를 지운다.
- Argo CD 는 저장소를 클러스터 내부 주소 `http://gitea.gitea.svc.cluster.local:3000/learn/<repo>.git` 으로 읽는다.
- 한 파일 안의 테스트는 순서대로 실행되고 상태를 공유한다. Git 폴링 주기(3분)를 기다리지 않도록 테스트는 `argocd app get --refresh` 로 명시적으로 refresh 한다.
