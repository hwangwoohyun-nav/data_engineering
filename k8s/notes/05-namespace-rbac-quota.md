# 05. Namespace / RBAC / ResourceQuota

**한 줄 요약**: Namespace 는 이름·권한·자원의 경계다. RBAC 로 "누가 무엇을" 을 네임스페이스 단위로 묶고, ResourceQuota 로 네임스페이스 합계를, LimitRange 로 컨테이너 기본값을 정한다.

## 핵심 개념
- **Namespace**: 가상 클러스터. 같은 이름의 리소스가 네임스페이스마다 따로 존재한다. Service DNS 는 `<svc>.<namespace>.svc.cluster.local`, 같은 네임스페이스에서는 `<svc>` 만으로 풀린다.
  - 네임스페이스에 속하지 않는 것: Node, PersistentVolume, StorageClass, Namespace 자체, ClusterRole (`kubectl api-resources --namespaced=false`).
- **RBAC**: 누가(Subject) · 무엇을(Role) · 묶기(Binding).
  - Subject: ServiceAccount(Pod 의 신원) / User / Group
  - Role 은 네임스페이스 안, ClusterRole 은 클러스터 전체(또는 여러 네임스페이스에 재사용). RoleBinding / ClusterRoleBinding 도 같은 관계.
  - 기본은 전부 거부. Role 에 적은 `resources × verbs` 만 허용된다. `kubectl auth can-i <verb> <resource> --as=system:serviceaccount:<ns>:<sa>` 로 미리 확인, `--as` 로 실제 요청도 가장(impersonate)할 수 있다.
- **ResourceQuota**: 네임스페이스 전체의 합계 상한 (Pod 개수, requests/limits 합, PVC 개수 …). 넘으면 스케줄 대기(Pending)가 아니라 **생성 시점에 403 Forbidden** 으로 거부된다.
- **LimitRange**: 컨테이너 하나하나의 기본값(default / defaultRequest)과 상한. requests/limits 를 생략한 컨테이너에 값을 채워 넣는다.
- 두 개는 짝이다: compute 쿼터(`requests.cpu` 등)가 걸린 네임스페이스에서는 requests 를 안 적은 Pod 가 거부되므로, LimitRange 로 기본값을 줘야 평범한 매니페스트가 돌아간다.

## 실습 순서
```bash
cd k8s/manifests/05-namespace-rbac-quota
kubectl apply -f 01-namespaces.yaml
kubectl api-resources --namespaced=false | head           # 네임스페이스 밖에 사는 것들

# 1) 같은 이름, 다른 네임스페이스
kubectl apply -f 02-web.yaml -n team-a
kubectl apply -f 02-web.yaml -n team-b
kubectl get pod web -n team-a; kubectl get pod web -n team-b
kubectl run tmp --rm -it --image=busybox:1.36 --restart=Never -n team-a -- \
  sh -c 'wget -qO- http://web | head -1; wget -qO- http://web.team-b.svc.cluster.local | head -1'

# 2) RBAC: dev-sa 는 team-a 의 Pod 만 읽을 수 있다
kubectl apply -f 03-rbac.yaml -n team-a
SA=system:serviceaccount:team-a:dev-sa
kubectl auth can-i list pods   -n team-a --as=$SA     # yes
kubectl auth can-i delete pods -n team-a --as=$SA     # no  (verb 없음)
kubectl auth can-i list pods   -n team-b --as=$SA     # no  (다른 네임스페이스)
kubectl delete pod web -n team-a --as=$SA             # Error: forbidden

# 3) 쿼터만 걸면 평범한 Pod 가 거부된다
kubectl delete -f 02-web.yaml -n team-a
kubectl apply -f 04-resourcequota.yaml -n team-a
kubectl apply -f 02-web.yaml -n team-a                # Error: must specify requests.cpu ...
kubectl apply -f 05-limitrange.yaml -n team-a
kubectl apply -f 02-web.yaml -n team-a                # 이제 됨
kubectl get pod web -n team-a -o jsonpath='{.spec.containers[0].resources}'   # 기본값이 채워짐
kubectl delete -f 02-web.yaml -n team-a

# 4) replicas=5 인데 Pod 는 3개
kubectl apply -f 06-deploy-many.yaml -n team-a
kubectl get deploy,quota -n team-a                    # READY 3/5, pods 3/3
kubectl get events -n team-a --field-selector reason=FailedCreate | tail -3   # exceeded quota

# 5) 쿼터를 넘는 Pod 는 Pending 조차 안 된다
kubectl apply -f 07-big-pod.yaml -n team-a            # Error: exceeded quota

kubectl delete ns team-a team-b
```

## 헷갈렸던 점 / 함정
- **Pod 가 Ready 여도 Service 로 바로 접속하면 connection refused 가 날 수 있다.** EndpointSlice 가 kube-proxy 에 반영되기까지 몇 초 걸린다. 테스트는 EndpointSlice 의 `ready` 조건을 기다린 뒤 접속한다. (2026-12-23 테스트 첫 실행에서 실패)
- 쿼터 초과는 이벤트로만 남는다. `kubectl get deploy` 는 READY 3/5 로 조용하고, 이유는 `kubectl get events --field-selector reason=FailedCreate` 나 `kubectl describe rs` 에 있다.
- `kubectl auth can-i` 는 권한 여부만 보고 리소스 존재 여부는 보지 않는다. 테스트/디버깅용으로 가볍게 쓰기 좋다.
- kind 는 admin 이라 `--as` 가 그냥 된다. 실제 클러스터에서는 impersonate 권한이 따로 필요하다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 쿼터를 넘는 Pod 는 Pending 으로 기다린다.
  **실제**: API 서버가 생성 자체를 403 으로 거부한다. Pod 객체가 아예 안 생긴다. (`test_pod_over_quota_is_rejected_at_creation_not_pending`)
- **오해**: ResourceQuota 만 걸면 된다.
  **실제**: `requests.cpu` 쿼터가 있으면 requests 를 안 적은 Pod 는 `must specify requests.cpu` 로 거부된다. LimitRange 가 기본값을 채워 줘야 한다. (`test_quota_rejects_pod_without_requests`, `test_limitrange_fills_default_resources`)
- **오해**: Deployment 가 replicas=5 인데 Pod 가 3개면 Deployment 가 에러 상태가 된다.
  **실제**: Deployment 는 3/5 로 계속 시도할 뿐이고, 실패 이유는 ReplicaSet 의 `FailedCreate` 이벤트에만 남는다. (`test_quota_caps_pod_count_and_rest_wait_in_replicaset_events`)
- **오해**: Role 을 주면 그 ServiceAccount 가 클러스터 어디서든 Pod 를 읽을 수 있다.
  **실제**: Role + RoleBinding 은 그 네임스페이스에서만 유효하다. 다른 네임스페이스는 `no`. 전체가 필요하면 ClusterRole + ClusterRoleBinding. (`test_role_limits_verbs_and_is_confined_to_its_namespace`)

## 스스로 답해볼 질문
1. ClusterRole 을 RoleBinding 으로 묶으면 어떤 범위가 되나? (힌트: 공식 문서의 "ClusterRole + RoleBinding" 패턴)
2. Pod 안에서 실행되는 프로그램은 어떤 신원으로 API 서버에 접근하나? 토큰은 어디에 마운트되나?
3. `limits.memory` 쿼터와 `requests.memory` 쿼터는 무엇이 다른가? 어느 쪽이 "실제 사용량" 에 가까운가?

## 대응 테스트
- [tests/test_05_namespace_rbac_quota.py](../tests/test_05_namespace_rbac_quota.py)

## 참고
- Namespaces: https://kubernetes.io/docs/concepts/overview/working-with-objects/namespaces/
- DNS for Services and Pods: https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/
- RBAC: https://kubernetes.io/docs/reference/access-authn-authz/rbac/
- ResourceQuota: https://kubernetes.io/docs/concepts/policy/resource-quotas/
- LimitRange: https://kubernetes.io/docs/concepts/policy/limit-range/
