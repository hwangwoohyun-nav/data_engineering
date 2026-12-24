# 07. ApplicationSet: 생성기(list / git / matrix) 와 템플릿

**한 줄 요약**: ApplicationSet 은 "파라미터 집합을 만드는 생성기 + Application 템플릿" 으로 Application 들을 찍어 내는 컨트롤러이며, 만들어진 앱은 ApplicationSet 이 **소유** 한다 (지우면 다시 만들고, 손으로 고치면 되돌리고, 파라미터가 사라지면 앱을 지운다).

## 핵심 개념
- **구조**: `spec.generators[]` 가 파라미터 맵의 목록을 만들고, `spec.template` 의 문자열 필드에 `{{.key}}` 를 채워 Application 을 만든다. `goTemplate: true` 면 Go text/template + Sprig, `goTemplateOptions: ["missingkey=error"]` 를 켜면 없는 키 참조가 조용히 빈 문자열이 되는 대신 에러가 된다 (권장).
- **생성기** (확인한 것):
  | 생성기 | 파라미터 | 비고 |
  |---|---|---|
  | `list.elements[]` | 원소의 키 그대로 (`.env`) | 가장 단순. 원소를 빼면 앱 삭제 |
  | `git.directories[]` | `.path.path`, `.path.basename`, `.path.basenameNormalized`, `.path.segments` | 글롭(`dir-envs/*`) + `exclude: true` 항목으로 제외. 새 디렉터리 = 새 앱 |
  | `git.files[]` | 파일 내용의 키(`.env`, `.owner`) + `.path.path`(디렉터리), `.path.filename` | YAML/JSON 파일 하나 = 앱 하나 |
  | `matrix.generators[2]` | 두 생성기의 파라미터를 합친 데카르트 곱 | list(tier) × git(component) = 2×2 앱 |
  | 그 외(문서) | `clusters`(등록 클러스터마다), `scmProvider`/`pullRequest`(Git 호스팅 API), `merge`, `plugin`, `clusterDecisionResource` | Gitea 는 scmProvider 가 지원하지만 이 장에선 다루지 않음 |
- **소유권**: 생성된 앱의 `ownerReferences` 가 ApplicationSet 을 가리킨다. 앱을 `kubectl delete` 하면 즉시 다시 만들어지고(uid 변경), spec/label 을 손으로 바꾸면 템플릿대로 돌아간다. `status.resources[]` 와 `conditions[ResourcesUpToDate]` 로 상태를 본다.
- **삭제 정책**: 파라미터가 사라지면 앱을 삭제하고, 앱에 finalizer 가 있으므로 리소스도 cascade 삭제된다. `spec.syncPolicy.preserveResourcesOnDeletion: true` 면 앱에 finalizer 를 붙이지 않아 리소스는 남는다. `applicationsSync: create-only|create-update|create-delete` 로 컨트롤러가 앱을 갱신/삭제하는 것을 막을 수 있다 (`create-only` 때 손으로 바꾼 라벨이 유지됨). 일부 필드만 손대도록 두려면 `ignoreApplicationDifferences`.
- **Git 생성기의 갱신 주기**: 저장소를 다시 읽는 간격은 `requeueAfterSeconds`(기본 180초) 다. push 직후엔 새 디렉터리를 모르며, `argocd.argoproj.io/application-set-refresh=true` 애노테이션을 달면 즉시 재조정한다 (12장 webhook 이 자동화).
- **에러 격리**: 파일 하나가 템플릿 키를 빠뜨리면(`missingkey=error`) ApplicationSet 에 `ErrorOccurred` 조건("no entry for key owner") 이 붙고 **그 앱만 안 만든다**. 기존 앱은 그대로다.
- **Progressive Sync(RollingSync)**: 라벨로 앱을 묶어 순서대로 sync 하는 실험 기능. `argocd-cmd-params-cm` 의 `applicationsetcontroller.enable.progressive.syncs: "true"` 가 필요하고 생성 앱의 자동 sync 를 끈다 (이 장에선 켜지 않았다).

## 헷갈렸던 점 / 함정
- 생성된 앱들이 같은 네임스페이스를 공유하면 리소스 이름이 겹쳐 `SharedResourceWarning` 이 난다. 디렉터리마다 다른 이름을 쓰거나(이 장의 list/dir/files), 템플릿으로 네임스페이스를 나눈다(matrix: `DEST_NS-{{.tier}}` + `CreateNamespace=true`).
- ApplicationSet 을 지우면 소유한 앱이 모두 cascade 삭제된다. `preserveResourcesOnDeletion` 이 없으면 리소스까지 사라지므로 운영 ApplicationSet 삭제는 신중해야 한다.
- `kubectl apply` 로 ApplicationSet 을 고친 뒤 즉시 반영되는 것은 list 생성기뿐이다. git 생성기는 refresh 애노테이션 없이는 최대 3분 기다린다.
- 템플릿은 문자열 필드에만 적용된다. 숫자/불리언 필드(`replicas` 등)는 템플릿으로 못 채운다 (`templatePatch` 로 우회).

## 오해 → 실제
- 이 장의 예측 6개는 모두 실행 결과와 일치했다 (소유권·재생성·되돌림, 원소 제거 시 cascade 삭제와 preserveResourcesOnDeletion, create-only, refresh 애노테이션, missingkey=error 의 에러 조건, matrix 곱).

## 대응 테스트
- [tests/test_07_applicationset.py](../tests/test_07_applicationset.py) — list 생성기와 소유권, 재생성/되돌림, 원소 제거와 preserveResourcesOnDeletion, create-only, git 디렉터리(exclude, refresh), git 파일(missingkey=error), matrix.
- 실습 파일: [manifests/07-applicationset](../manifests/07-applicationset)

## 참고
- ApplicationSet 개요: https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/
- 생성기: https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/Generators/ (Git: .../Generators-Git/, Matrix: .../Generators-Matrix/)
- Go 템플릿: https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/GoTemplate/
- 앱 수정/삭제 제어: https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/Controlling-Resource-Modification/
- Progressive Syncs: https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/Progressive-Syncs/
