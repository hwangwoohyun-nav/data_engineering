# 01. Pod / Deployment / Service

**한 줄 요약**: Pod 는 1회용, Deployment 가 Pod 를 N개로 유지·교체하고, Service 가 라벨로 Pod 를 찾아 고정 주소를 준다.

## 핵심 개념
- **Pod**: 컨테이너를 담는 최소 단위. 직접 만들면 죽었을 때 아무도 되살리지 않는다.
- **Deployment**: "이 Pod 를 N개 유지해라" 선언. 내부적으로 ReplicaSet 을 만들고, ReplicaSet 이 Pod 를 만든다
  (Deployment → ReplicaSet → Pod, `ownerReferences` 로 연결). 이미지를 바꾸면 새 ReplicaSet 을 만들어 롤링 업데이트하고, 옛 ReplicaSet 은 replicas=0 으로 남겨 롤백에 쓴다.
- **Service**: `selector` 라벨과 일치하는 Pod 들의 IP 를 EndpointSlice 로 모아 고정 이름/IP + 로드밸런싱을 제공한다.
  클러스터 안에서는 Service 이름이 DNS 로 풀린다 (`http://hello-svc`).
- type: `ClusterIP`(내부 전용, 기본) / `NodePort`(노드 포트로 외부 노출) / `LoadBalancer`(클라우드 LB, kind 는 기본 미지원).

## 실습 순서
```bash
cd k8s/manifests/01-pod-deploy-service

# 1) Pod 하나 띄우기
kubectl apply -f 01-pod.yaml
kubectl get pods -o wide            # 어느 노드에 떴는지
kubectl describe pod hello-pod      # 이벤트 (Scheduled -> Pulled -> Started)
kubectl delete pod hello-pod        # 지우면 끝. 되살아나지 않음.

# 2) Deployment: 3개 유지
kubectl apply -f 02-deployment.yaml
kubectl get deploy,rs,pods          # Deployment -> ReplicaSet -> Pod 계층
kubectl delete pod -l app=hello-deploy --wait=false   # 일부러 죽이기
kubectl get pods -w                 # 자동으로 다시 생기는 것 관찰 (Ctrl+C)

# 3) 스케일
kubectl scale deploy hello-deploy --replicas=5

# 4) 롤링 업데이트 / 롤백
kubectl set image deploy/hello-deploy web=nginx:1.28-alpine
kubectl rollout status deploy/hello-deploy
kubectl rollout history deploy/hello-deploy
kubectl rollout undo deploy/hello-deploy

# 5) Service 로 접근
kubectl apply -f 03-service.yaml
kubectl get svc hello-svc
kubectl get endpointslice -l kubernetes.io/service-name=hello-svc   # 실제 Pod IP 목록
kubectl run tmp --rm -it --image=busybox:1.36 --restart=Never -- wget -qO- http://hello-svc

# 6) 내 PC 에서 바로 접근
kubectl port-forward svc/hello-svc 18081:80    # 다른 터미널에서 curl localhost:18081

kubectl delete -f .
```

## 헷갈렸던 점 / 함정
- `kubectl get endpoints` 는 v1.33 부터 deprecated. `kubectl get endpointslice -l kubernetes.io/service-name=<svc>` 를 쓴다.
- Service 의 `selector` 와 Deployment 의 `template.metadata.labels` 가 다르면 에러 없이 조용히 "엔드포인트 없음" 이 된다. 504/연결 거부가 나면 먼저 라벨을 의심한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: Pod 를 지우면 쿠버네티스가 알아서 다시 띄운다.
  **실제**: 직접 만든 Pod 는 지우면 끝이다. 되살리는 건 Deployment(정확히는 ReplicaSet) 다. (`test_bare_pod_is_gone_for_good_after_delete`, `test_deployment_self_heals_when_a_pod_is_deleted`)
- **오해**: 죽은 Pod 가 "복구" 된다.
  **실제**: 같은 Pod 가 돌아오는 게 아니라 새 이름의 Pod 가 새로 생긴다. Pod 는 1회용이다.
- **오해**: 롤링 업데이트 후 옛 ReplicaSet 은 사라진다.
  **실제**: replicas=0 으로 남는다. `rollout undo` 가 그것을 다시 키운다. (`test_rolling_update_and_undo`)
- **오해**: EndpointSlice 의 IP 는 Service 의 IP 다.
  **실제**: selector 로 고른 Pod 들의 IP 다. selector 를 틀리면 비어 있다. (`test_service_endpoints_are_pod_ips_selected_by_label`, `test_service_with_mismatched_selector_has_no_endpoints`)

## 스스로 답해볼 질문
1. Pod 를 지웠을 때 Deployment 가 있는 경우와 없는 경우의 차이는?
2. Service 의 `selector` 와 Deployment 의 `template.metadata.labels` 가 왜 일치해야 하나?
3. EndpointSlice 에 나오는 IP 는 무엇의 IP 인가?

## 대응 테스트
- [tests/test_01_pod_deploy_service.py](../tests/test_01_pod_deploy_service.py)

## 참고
- Pod: https://kubernetes.io/docs/concepts/workloads/pods/
- Deployment: https://kubernetes.io/docs/concepts/workloads/controllers/deployment/
- Service: https://kubernetes.io/docs/concepts/services-networking/service/
- EndpointSlice: https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/
