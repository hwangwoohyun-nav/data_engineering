# 06. Probes / Resources / HPA

**한 줄 요약**: liveness 는 죽이고 다시 띄우고, readiness 는 트래픽에서 뺄 뿐이며, startup 은 느린 앱을 보호한다. requests 는 스케줄링 기준·limits 는 상한이고, HPA 는 CPU 사용률(usage/requests)로 replicas 를 조절한다.

## 핵심 개념
- **Probe 3종** (kubelet 이 컨테이너마다 실행; exec / httpGet / tcpSocket / grpc)
  - `livenessProbe`: 실패하면 컨테이너를 죽이고 재시작. Pod 객체는 그대로, `restartCount` 만 오른다.
  - `readinessProbe`: 실패하면 Pod 의 Ready 조건이 False 가 되어 Service 엔드포인트에서 빠진다. 재시작하지 않는다.
  - `startupProbe`: 성공할 때까지 liveness/readiness 를 시작하지 않는다. 뜨는 데 오래 걸리는 앱이 liveness 에 맞아 죽는 것을 막는다.
- **resources**
  - `requests`: 스케줄러가 노드를 고르는 기준. 어느 노드에도 안 들어가면 Pending (`Insufficient cpu`).
  - `limits`: 상한. CPU 는 throttle, 메모리는 초과 시 커널이 프로세스를 죽인다 (`OOMKilled`).
  - **QoS 클래스**는 조합으로 자동 결정되고 노드 메모리 부족 시 쫓겨나는(evict) 순서가 된다: `Guaranteed`(requests == limits) → `Burstable` → `BestEffort`(아무것도 없음) 순으로 늦게 쫓겨난다.
- **HPA (autoscaling/v2)**: metrics-server 가 모은 사용률을 보고 `scaleTargetRef` 의 replicas 를 min~max 사이에서 조절.
  사용률 = 실제 사용량 / `requests` 이므로 requests 가 없으면 동작하지 않는다. scale-down 은 기본 300초 안정화 창(`behavior.scaleDown.stabilizationWindowSeconds`)이 있다.

## 실습 순서
```bash
cd k8s/manifests/06-probes-resources-hpa
../00-cluster/install-metrics-server.sh          # 0) HPA 용 (한 번만). kubectl top nodes 가 되면 OK

kubectl apply -f 01-liveness.yaml                # 1) liveness: 30초쯤 뒤 RESTARTS 가 1 이 된다
kubectl get pod liveness-demo -w                 #    (Ctrl+C)
kubectl describe pod liveness-demo | tail -8     #    Unhealthy: Liveness probe failed → Killing

kubectl apply -f 02-readiness.yaml               # 2) readiness
POD=$(kubectl get pod -l app=ready-demo -o jsonpath='{.items[0].metadata.name}')
kubectl exec $POD -- rm /usr/share/nginx/html/index.html
kubectl get pod,endpointslice -l app=ready-demo  #    READY 0/1 인데 RESTARTS 는 0, 엔드포인트 1개
kubectl exec $POD -- sh -c 'echo ok > /usr/share/nginx/html/index.html'   # 복구

kubectl apply -f 03-startup.yaml                 # 3) startup: 15초 뒤 Ready, RESTARTS 0
kubectl get pod startup-demo -w

kubectl apply -f 04-qos.yaml                     # 4) QoS
kubectl get pod -o custom-columns='NAME:.metadata.name,QOS:.status.qosClass'

kubectl apply -f 05-oom.yaml                     # 5) OOMKilled
kubectl get pod oom-demo                         #    STATUS OOMKilled
kubectl apply -f 06-too-big.yaml                 # 6) Pending
kubectl describe pod too-big | grep -A2 Events   #    Insufficient cpu

kubectl apply -f 07-hpa.yaml                     # 7) HPA
kubectl get hpa -w                               #    TARGETS 0%/50% 가 보일 때까지 (<unknown> 이면 metrics 대기)
kubectl apply -f 08-load.yaml                    #    부하 시작 → 1~2분 뒤 REPLICAS 증가
kubectl delete pod load --now                    #    부하 중단 → 1~3분 뒤 1 로 감소

kubectl delete -f .
```

## 헷갈렸던 점 / 함정
- kind 의 kubelet 은 자체 서명 인증서라 metrics-server 에 `--kubelet-insecure-tls` 가 필요하다. 없으면 `kubectl top` 이 `Metrics API not available`. 운영 클러스터에서는 쓰지 말 것.
- HPA 를 만든 직후 `TARGETS` 가 `<unknown>` 인 것은 정상이다. metrics-server 가 첫 샘플을 모으기까지 수십 초, HPA 의 `ScalingActive` 조건이 True 가 된 뒤부터 동작한다.
- liveness 와 readiness 에 같은 검사를 쓰면 트래픽만 빼면 될 상황에서 재시작까지 해버린다. 의존 서비스(DB 등) 상태는 readiness 에만 넣는다.
- `restartPolicy: Never` 가 아니면 OOMKilled 된 컨테이너는 재시작되고 `lastState.terminated.reason` 에만 흔적이 남는다. `kubectl get pod` 의 STATUS 가 Running 이라고 안심하지 말고 RESTARTS 를 본다.
- `kubectl describe` 없이 Pending 이유를 보려면 `status.conditions[PodScheduled].message` 에 있다.

## 오해 → 실제 (테스트로 확인)
- **오해**: liveness 가 실패하면 Pod 가 지워지고 새 Pod 가 뜬다.
  **실제**: Pod uid 는 그대로이고 컨테이너만 재시작된다 (`restartCount` 증가). (`test_liveness_failure_restarts_the_container_not_the_pod`)
- **오해**: readiness 가 실패해도 결국 재시작된다.
  **실제**: 재시작하지 않는다. Ready=False 로 엔드포인트에서 빠지고 Running 인 채로 남는다. 복구되면 다시 들어온다. (`test_readiness_failure_removes_pod_from_service_without_restart`)
- **오해**: startupProbe 는 readiness 와 같은 것이다.
  **실제**: startupProbe 가 성공하기 전에는 liveness 가 아예 실행되지 않는다. failureThreshold 1 짜리 liveness 가 있어도 15초 걸리는 컨테이너가 죽지 않았다. (`test_startup_probe_protects_slow_starting_container`)
- **오해**: 메모리 limit 을 넘으면 Pending 이 되거나 느려진다.
  **실제**: 커널이 즉시 죽인다. `OOMKilled`, Pod 는 Failed. (`test_memory_limit_is_enforced_by_oom_kill`)
- **오해**: 쿼터 초과(05장)처럼 노드에 안 들어가는 Pod 도 생성이 거부된다.
  **실제**: 생성은 되고 Pending 으로 남는다. 쿼터는 API 서버가, 노드 용량은 스케줄러가 판단한다. (`test_pod_requesting_more_than_any_node_stays_pending`)
- **오해**: 부하를 없애면 HPA 가 바로 줄인다.
  **실제**: 기본 300초 안정화 창이 있다. 실습에서는 0 으로 두어 1~3분 안에 줄어드는 것을 확인했다. (`test_hpa_scales_up_under_load_and_down_when_idle`)

## 스스로 답해볼 질문
1. DB 연결이 끊긴 웹 서버에 liveness 로 DB 핑을 넣으면 어떤 일이 벌어지나? 어디에 넣어야 하나?
2. CPU limit 과 memory limit 을 넘었을 때 동작이 왜 다른가?
3. HPA 의 목표가 50% 이고 Pod 2개가 평균 120% 를 쓰고 있다면 몇 개로 늘리나? (공식: ceil(현재 × 현재사용률 / 목표))

## 대응 테스트
- [tests/test_06_probes_resources_hpa.py](../tests/test_06_probes_resources_hpa.py) (HPA 테스트는 metrics-server 가 없으면 skip)

## 참고
- Probes: https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/
- Resource management: https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/
- QoS classes: https://kubernetes.io/docs/concepts/workloads/pods/pod-qos/
- HPA: https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/
- HPA walkthrough: https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale-walkthrough/
- metrics-server: https://github.com/kubernetes-sigs/metrics-server
