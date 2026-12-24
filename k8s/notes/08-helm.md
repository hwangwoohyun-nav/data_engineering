# 08. Helm

**한 줄 요약**: Helm 은 YAML 묶음(차트)에 값(values)을 끼워 렌더링하고, 그 결과를 릴리스라는 이름으로 설치·업그레이드·롤백하는 패키지 매니저다.

## 핵심 개념
- **Chart**: `Chart.yaml`(이름표) + `values.yaml`(기본값) + `templates/`(Go 템플릿 YAML). `version` 은 차트 버전, `appVersion` 은 안에 든 앱 버전.
- **Release**: 차트를 어떤 이름으로 어떤 네임스페이스에 설치한 인스턴스. 같은 차트를 `demo`, `prod` 로 여러 번 설치할 수 있다.
  릴리스 상태는 그 네임스페이스의 Secret `sh.helm.release.v1.<release>.v<revision>` 에 저장된다.
- **Revision**: install=1, upgrade 마다 +1. **rollback 도 새 revision 을 만든다** (되감기가 아니라 "옛 값으로 다시 배포").
- **values 우선순위**: `--set` > `-f 파일` > 차트의 `values.yaml`. `helm get values` 는 사용자가 준 값만 보여 준다 (`--all` 로 전체).
- 템플릿 기본 객체: `.Values`, `.Release.Name/Namespace/Revision`, `.Chart.Name/Version/AppVersion`. `_helpers.tpl` 의 `define` 을 `include` 로 재사용.
- **checksum 패턴**: ConfigMap 내용의 해시를 Pod 어노테이션에 넣으면 설정만 바꿔도 Pod 가 롤링된다 (02장의 "ConfigMap 바꿔도 env 는 그대로" 문제의 해법).
- **hook**: `helm.sh/hook: test` Pod 는 `helm test` 때만 실행된다. 그 외 `pre-install`, `pre-upgrade` 등으로 마이그레이션 Job 을 끼운다.

## 실습 순서
```bash
cd k8s/manifests/08-helm

helm lint hello                                        # 문법 검사
helm template demo hello | less                        # 클러스터 없이 렌더링 결과 보기
helm template demo hello -f custom-values.yaml --set message=hi | grep -E 'replicas|<h1>'   # 우선순위

helm install demo hello -n team-a --create-namespace --wait
helm list -n team-a; helm status demo -n team-a
kubectl get all,cm,secret -n team-a                    # sh.helm.release.v1.demo.v1 가 보인다
kubectl -n team-a port-forward svc/demo-hello 18082:80 # 다른 터미널: curl localhost:18082

helm upgrade demo hello -n team-a --set replicaCount=2 --set message=Upgraded --wait
helm get values demo -n team-a                         # 사용자가 준 값만
helm history demo -n team-a                            # revision 1, 2

helm rollback demo 1 -n team-a --wait
helm history demo -n team-a                            # revision 3 "Rollback to 1"
helm test demo -n team-a                               # templates/tests/ 의 Pod 실행

helm package hello                                     # hello-0.1.0.tgz (배포용)
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx   # 공개 저장소
helm search repo ingress-nginx; helm show values ingress-nginx/ingress-nginx | head -40

helm uninstall demo -n team-a
```

## 헷갈렸던 점 / 함정
- `helm upgrade` 에 `--set` 으로 준 값은 다음 upgrade 때 사라진다 (기본은 "이번에 준 값으로 전부 교체"). 유지하려면 `--reuse-values` 를 쓰거나, 처음부터 값 파일을 git 에 두고 항상 `-f` 로 넘긴다.
- `helm get values` 가 비어 있다고 값이 없는 게 아니다. 차트 기본값은 `--all` 로 본다.
- `helm uninstall` 은 차트가 만든 리소스만 지운다. StatefulSet 의 PVC 처럼 차트 밖에서 생긴 것은 남는다.
- `helm repo add` 는 `~/.config/helm/repositories.yaml` 을 바꾼다. 테스트는 `--repository-config/--repository-cache` 로 임시 디렉터리에 격리했다.
- helm 4 에서도 위 명령은 그대로다 (`helm version` v4.3.3 에서 확인).

## 오해 → 실제 (테스트로 확인)
- **오해**: rollback 은 revision 번호를 되돌린다.
  **실제**: revision 3 이 새로 생기고 설명이 "Rollback to 1" 이다. 1, 2 는 `superseded`. (`test_rollback_creates_a_new_revision_with_old_values`)
- **오해**: `helm get values` 는 적용된 모든 값을 보여 준다.
  **실제**: 사용자가 `--set`/`-f` 로 준 값만. install 직후(기본값만)는 빈 결과. (`test_upgrade_with_set_bumps_revision_and_rolls_pods`, rollback 뒤 `{}`)
- **오해**: 릴리스 정보는 helm 이 로컬 어딘가에 저장한다.
  **실제**: 클러스터의 Secret 으로 저장된다. 그래서 다른 PC 에서도 `helm list` 가 같은 결과를 낸다. (`test_install_creates_release_stored_as_secret_and_labeled_resources`)
- **오해**: ConfigMap 값만 바꾼 upgrade 는 Pod 를 건드리지 않는다.
  **실제**: checksum 어노테이션 덕분에 Pod 가 롤링되어 새 페이지가 바로 나온다. (`test_upgrade_with_set_bumps_revision_and_rolls_pods`)

## 스스로 답해볼 질문
1. `helm upgrade --install` 은 무엇이고 CI/CD 에서 왜 이 형태를 쓰나?
2. 차트 안에 다른 차트(DB 등)를 넣으려면? (`Chart.yaml` 의 `dependencies`, `helm dependency update`)
3. `helm template` + `kubectl apply` 와 `helm install` 의 차이는 무엇이고, 무엇을 잃나?

## 대응 테스트
- [tests/test_08_helm.py](../tests/test_08_helm.py) (helm CLI 가 없으면 skip, 저장소 테스트는 네트워크가 없으면 skip)

## 참고
- Helm 문서: https://helm.sh/docs/
- 차트 작성 가이드: https://helm.sh/docs/chart_template_guide/
- values 우선순위: https://helm.sh/docs/chart_template_guide/values_files/
- Hooks: https://helm.sh/docs/topics/charts_hooks/
- 차트 테스트: https://helm.sh/docs/topics/chart_tests/
- checksum 패턴: https://helm.sh/docs/howto/charts_tips_and_tricks/#automatically-roll-deployments
