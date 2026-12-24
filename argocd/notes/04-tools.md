# 04. 매니페스트 도구: Kustomize / Helm / 디렉터리 / 다중 소스

**한 줄 요약**: repo-server 는 경로의 파일로 도구를 자동 판별해(`kustomization.yaml` → Kustomize, `Chart.yaml` → Helm, 그 외 → Directory) 매니페스트를 **렌더링만** 하고, 결과 YAML 을 컨트롤러가 apply 한다. Helm 도 `helm install` 이 아니라 `helm template` 이다.

## 핵심 개념
- **판별 결과는 `status.sourceType`** (다중 소스는 `sourceTypes[]`). 렌더링 결과는 sync 전에 `argocd app manifests <app>` 으로 볼 수 있다. 앱의 도구 파라미터(`spec.source.kustomize/helm/directory`) 도 desired 의 일부라 바꾸면 OutOfSync 가 되고 history 의 `source` 에 같이 기록된다.
- **Kustomize**: 오버레이 경로를 `path` 로 준다. `namePrefix`, `labels(includeSelectors)`, `patches` 가 렌더링에 반영된다. 앱에서 덮어쓰기: `argocd app set --kustomize-image nginx=nginx:1.28-alpine`, `--kustomize-namespace`, `--nameprefix` 등 → `spec.source.kustomize.images[]` 등에 저장. repo-server 에 내장된 kustomize(v5.8) 가 쓰인다.
- **Helm**:
  - `.Release.Name` 은 기본이 **앱 이름**, `.Release.Namespace` 는 destination namespace. `--release-name` 으로 바꾸면 리소스 이름이 바뀌므로 `--prune` 이 필요하다.
  - 값 우선순위(낮→높): `values.yaml` < `helm.valueFiles`(차트 디렉터리 기준 상대 경로) < `helm.valuesObject`/`values`(인라인) < `helm.parameters`(`--helm-set`). 확인: `--helm-set replicaCount=3` 이 valueFiles 를 이기고, `valuesObject.greeting` 이 `values-dev.yaml` 을 이겼다.
  - 릴리스 Secret(`sh.helm.release.v1.*`) 이 생기지 않고 `app.kubernetes.io/managed-by: Helm` 라벨도 없다. `helm list` 로는 보이지 않으며 롤백은 Argo CD history 로 한다 (09장).
  - Helm 훅(`helm.sh/hook`) 은 Argo CD 훅으로 변환된다 (05장). `lookup` 함수는 템플릿 시점에 클러스터를 못 보므로 빈 값.
- **Directory(순수 YAML/JSON)**: 다중 문서 YAML, `.json` 모두 읽고 비-매니페스트 파일(README) 은 무시. **하위 디렉터리는 기본적으로 읽지 않는다** → `directory.recurse: true`(`--directory-recurse`). `directory.include`/`exclude` 글롭으로 거를 수 있다(`*.json` 제외 확인). jsonnet 도 이 모드에서 처리한다.
- **다중 소스(`spec.sources[]`)**: 소스마다 `path`/`chart` 로 매니페스트를 만들고, `ref: <이름>` 만 있는 소스는 매니페스트를 만들지 않고 다른 소스가 `$<이름>/경로` 로 파일을 참조하게 해 준다 (`helm.valueFiles: [$values/env/dev-values.yaml]`). 전형적 용도: 공개 차트 + 사내 values 저장소. `status.sync.revisions[]` 에 소스별 커밋이 들어가고, values 저장소만 바뀌어도 OutOfSync 다.
- **비교 대상의 리비전**: 다중 소스의 `revisions` 는 `sources` 순서와 같다. ref 소스의 `sourceTypes` 항목은 빈 문자열.

## 헷갈렸던 점 / 함정
- `helm.valueFiles` 는 차트 디렉터리 안(또는 같은 저장소 안 상대 경로)만 된다. 차트 밖·다른 저장소의 values 는 다중 소스 `$ref` 로만 가능하다.
- `--release-name` 을 바꾸면 Release.Name 기반 이름이 모두 바뀌어 옛 리소스가 prune 대상이 된다. 자동 prune 이 꺼진 앱은 수동 `--prune` 을 줘야 한다.
- Kustomize 5 에서 `commonLabels` 는 deprecated 라 `labels: [{pairs, includeSelectors}]` 를 썼다 (selector 에도 넣으려면 `includeSelectors: true`).
- `directory.exclude` 는 `recurse` 와 별개다. 둘 다 `spec.source.directory` 에 쌓인다.

## 오해 → 실제
- **오해**: 다중 소스의 `status.sourceTypes` 는 ref 소스도 `Directory` 로 표시한다.
  **실제**: ref 소스는 매니페스트를 만들지 않으므로 `""`(빈 문자열) 이다 → `["Helm", ""]`. (`test_multi_source_values_from_another_repo`)

## 대응 테스트
- [tests/test_04_tools.py](../tests/test_04_tools.py) — Kustomize 오버레이 판별/렌더링/파라미터, Helm 템플릿(릴리스 Secret 없음)/parameters/valueFiles/releaseName/valuesObject, Directory 비재귀/recurse/exclude, 다중 소스 `$values`.
- 실습 파일: [manifests/04-tools](../manifests/04-tools)

## 참고
- 도구 판별과 디렉터리 소스: https://argo-cd.readthedocs.io/en/stable/user-guide/tool_detection/ , https://argo-cd.readthedocs.io/en/stable/user-guide/directory/
- Kustomize: https://argo-cd.readthedocs.io/en/stable/user-guide/kustomize/
- Helm: https://argo-cd.readthedocs.io/en/stable/user-guide/helm/
- 다중 소스: https://argo-cd.readthedocs.io/en/stable/user-guide/multiple_sources/
