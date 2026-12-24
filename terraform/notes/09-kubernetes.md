# 09. Kubernetes / Helm 프로바이더

**한 줄 요약**: `kubectl apply` 는 "이 YAML 을 서버에 반영" 이고 Terraform 은 "state 와 설정과 실제를 비교해 차이만 반영 + 밖에서 바뀐 것(drift)도 되돌림 + 다른 프로바이더 값과 연결" 이다. 프로바이더 리소스 타입(`kubernetes_*_v1`)은 스키마 검증을 해 주고, `kubernetes_manifest` 는 어떤 종류든(CRD 포함) 받지만 plan 때 API 서버가 필요하다.

## 핵심 개념
- **프로바이더 설정**: `kubernetes { config_path, config_context }`. helm 3.x 는 `kubernetes = { ... }` **속성**(블록 아님). 컨텍스트는 변수로 받되 기본값 `kind-learn` 을 두고 항상 명시한다.
- **리소스 타입**: `kubernetes_namespace_v1`, `kubernetes_config_map_v1`, `kubernetes_deployment_v1`(`wait_for_rollout = true` 면 apply 가 롤아웃 완료까지 기다린다), `kubernetes_service_v1`. 인자 구조는 YAML 과 거의 같고 `metadata[0].name` 처럼 블록은 list 로 참조한다.
- **`kubernetes_manifest`**: HCL 객체를 그대로 매니페스트로 보낸다. plan 단계에서 **서버의 OpenAPI 스키마로 검증**하므로 클러스터에 못 붙으면 `validate` 는 통과해도 plan 이 실패한다. CRD 를 같은 apply 에서 만들고 바로 쓰는 것도 같은 이유로 안 된다(두 단계).
- **drift**: `kubectl scale` 로 바꾼 replicas 를 plan 이 `"2" -> "1"` update 로 되돌린다. HPA 처럼 밖에서 바뀌는 게 정상인 필드는 `ignore_changes = [spec[0].replicas]` (03장).
- **ConfigMap 변경 → Pod 롤링**: Kubernetes 는 ConfigMap 이 바뀌어도 Pod 를 재시작하지 않는다. Pod 템플릿 annotation 에 `sha256(ConfigMap 데이터)` 를 넣으면 Terraform 의 참조 그래프로 Deployment 가 in-place update 되고 새 ReplicaSet 이 생긴다(generation +1).
- **helm_release**: 차트 경로(로컬/레포/OCI), `set = [{name, value}]`(3.x 는 list 속성), `wait = true`. Helm 은 자기 장부(`sh.helm.release.v1.<이름>.vN` Secret)를 따로 두고, Terraform state 는 release 의 메타(status 등)만 가진다.
- **destroy**: 의존성 역순(helm_release → … → namespace). namespace 삭제는 비동기(Terminating)라 다음 생성 전 기다려야 한다.

## 헷갈렸던 점 / 함정
- Deployment 의 `generation` 은 spec 변경마다 오른다. drift 복구(replicas) 도 spec 변경이라 올라간다 — 테스트에서 절대값(2) 대신 상대값(+1) 으로 비교해야 했다.
- `kubernetes_deployment_v1` 의 replicas 는 state 에 **문자열** `"1"` 로 들어온다.
- 이미지 pull 이 없도록 `kind load docker-image nginx:1.27-alpine --name learn` 으로 미리 넣었다 (루트 디스크가 빠듯하다).

## 오해 → 실제
- (예측 4개 모두 맞음: drift 복구 update, ConfigMap 해시로 in-place 롤링, manifest 는 plan 때 API 필요, helm 객체까지 destroy)

## 대응 테스트
- [tests/test_09_kubernetes.py](../tests/test_09_kubernetes.py) / 실습 파일 [configs/09-kubernetes](../configs/09-kubernetes) (컨텍스트 `kind-learn` 없으면 skip, 네임스페이스 `learn-tf-09`)

## 참고
- kubernetes 프로바이더: https://registry.terraform.io/providers/hashicorp/kubernetes/latest/docs , `kubernetes_manifest`: https://registry.terraform.io/providers/hashicorp/kubernetes/latest/docs/resources/manifest
- helm 프로바이더 3.x: https://registry.terraform.io/providers/hashicorp/helm/latest/docs , `helm_release`: https://registry.terraform.io/providers/hashicorp/helm/latest/docs/resources/release
- ConfigMap 변경 시 롤링 패턴: https://registry.terraform.io/providers/hashicorp/kubernetes/latest/docs/resources/deployment_v1 (template annotations)
