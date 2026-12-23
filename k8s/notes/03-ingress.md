# 03. Ingress

**한 줄 요약**: Ingress 는 "이 호스트/경로는 이 Service 로" 라는 L7 라우팅 규칙이고, 규칙을 실제로 동작시키는 건 Ingress Controller 다.

## 핵심 개념
- **Ingress**: 호스트(Host 헤더)/경로 기준으로 요청을 Service 에 배분하는 규칙. 리소스 자체는 아무 일도 안 한다.
- **Ingress Controller**: 규칙을 읽어 프록시(nginx 등)를 설정하는 프로그램. 없으면 Ingress 는 종이 조각. `ingressClassName` 으로 어느 컨트롤러가 처리할지 고른다.
- 왜 쓰나: Service 마다 NodePort/LB 를 따로 여는 대신 진입점 하나(80/443)로 여러 앱 노출 + TLS 종료 + 경로 재작성.
- 요청 흐름: 브라우저 → 호스트 18080 → (kind 포트매핑) → ingress-nginx Pod:80 → 규칙 매칭 → Service → Pod
- `rewrite-target: /$2` + `path: /shop(/|$)(.*)`: `/shop/items` 로 들어온 요청을 백엔드에는 `/items` 로 전달한다 (ingress-nginx 전용 annotation).

## 실습 순서
```bash
cd k8s/manifests/03-ingress
../00-cluster/install-ingress.sh          # 0) 컨트롤러 설치 (한 번만)

kubectl apply -f .                        # 1) 앱 2개 + Ingress 규칙
kubectl describe ingress demo             #    규칙이 어떻게 해석됐는지

curl localhost:18080/shop                 # 2) 경로 기반
curl localhost:18080/blog
curl -i localhost:18080/nothing           #    404

curl -H 'Host: shop.local' localhost:18080/          # 3) 호스트 기반
curl -H 'Host: blog.local' localhost:18080/anything

curl localhost:18080/echo/items           # 4) rewrite: 백엔드가 받은 path 는 /items
kubectl logs -n ingress-nginx -l app.kubernetes.io/component=controller --tail=5

kubectl delete -f .                       # 컨트롤러는 남겨둠
```

## 헷갈렸던 점 / 함정 (2026-12-22)
- **컨트롤러가 worker 노드에 떠서 `localhost:18080` 접속 거부.** 호스트 포트 매핑은 control-plane 컨테이너에만 걸려 있는데, kind 예제 매니페스트가 더 이상 `ingress-ready=true` nodeSelector 를 넣지 않는다. `install-ingress.sh` 가 patch 로 고정한다.
  진단 순서: `kubectl get pod -n ingress-nginx -o wide`(어느 노드?) → `docker port learn-control-plane`(매핑은 어디?) → 불일치 발견.
- **Ingress 생성 시 webhook `connection refused`.** 컨트롤러 Pod 는 Ready 인데 admission 서비스 엔드포인트가 아직 없던 타이밍. 몇 초 뒤 재시도하면 된다. `install-ingress.sh` 가 엔드포인트가 생길 때까지 기다린다.
- Ingress 를 apply 한 직후에는 nginx 리로드가 끝나지 않아 404 가 날 수 있다. 몇 초 기다린다 (테스트는 200 이 나올 때까지 폴링).
- **(2026-12-23) 다른 네임스페이스에 같은 host+path 의 Ingress 가 있으면 생성 자체가 거부된다.** 처음엔 "경고만 내고 먼저 만들어진 쪽을 쓴다" 고 생각했는데, 실제로는 ingress-nginx 의 validating webhook 이 막는다:
  `admission webhook "validate.nginx.ingress.kubernetes.io" denied the request: host "_" and path "/echo(/|$)(.*)" is already defined in ingress default/echo`.
  테스트는 이 경우 지우지 않고 skip 한다 (`apply_or_skip`). 호스트 없는 규칙(host `_`)은 클러스터 전체에서 경로가 유일해야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `path: /shop` 이면 `/shop/items` 는 안 잡힌다.
  **실제**: 정규식 `/shop(/|$)(.*)` + `ImplementationSpecific` 이라 하위 경로도 잡히고, `$2` 로 재작성된다. (`test_path_based_routing`, `test_rewrite_target_strips_prefix`)
- **오해**: 호스트 기반 라우팅을 쓰려면 DNS 가 필요하다.
  **실제**: 컨트롤러는 Host 헤더만 본다. `curl -H 'Host: shop.local'` 로 충분하다. (`test_host_based_routing`)

## 스스로 답해볼 질문
1. Ingress 와 Service(NodePort/LoadBalancer) 의 역할 차이는? 왜 둘 다 필요한가?
2. Ingress 리소스만 만들고 컨트롤러가 없으면 어떻게 되나?
3. `/shop/items` 요청이 백엔드에는 어떤 경로로 도착하나?

## 대응 테스트
- [tests/test_03_ingress.py](../tests/test_03_ingress.py) (ingress-nginx 가 없으면 skip)

## 참고
- Ingress: https://kubernetes.io/docs/concepts/services-networking/ingress/
- Ingress Controllers: https://kubernetes.io/docs/concepts/services-networking/ingress-controllers/
- ingress-nginx rewrite: https://kubernetes.github.io/ingress-nginx/examples/rewrite/
- kind Ingress 설정: https://kind.sigs.k8s.io/docs/user/ingress/
