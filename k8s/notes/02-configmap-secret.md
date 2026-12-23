# 02. ConfigMap / Secret

**한 줄 요약**: 설정은 ConfigMap, 민감 정보는 Secret 에 두고 환경변수나 파일로 Pod 에 주입한다. Secret 은 base64 일 뿐 암호화가 아니다.

## 핵심 개념
- **ConfigMap**: 평문 설정. 이미지는 그대로 두고 설정만 바꿔 dev/prod 를 구분하는 게 목적.
- **Secret**: 쓰임새는 같지만 base64 로 저장되고(`stringData` 로 평문을 적어도 서버가 변환), etcd 암호화·tmpfs 마운트 등 취급이 조금 다르다. 보호의 핵심은 RBAC 다.
- 주입 방법 3가지:
  1. `env.valueFrom.configMapKeyRef / secretKeyRef` — 키 하나를 환경변수로
  2. `envFrom.configMapRef / secretRef` — 모든 키를 환경변수로 한꺼번에
  3. `volumes.configMap / secret` + `volumeMounts` — 키 이름 = 파일 이름으로 마운트. `items` 로 특정 키만 고를 수 있다.

## 실습 순서
```bash
cd k8s/manifests/02-configmap-secret
kubectl apply -f .
kubectl get secret db-secret -o jsonpath='{.data.DB_PASSWORD}' | base64 -d; echo   # 누구나 디코딩 가능

POD=$(kubectl get pod -l app=config-demo -o jsonpath='{.items[0].metadata.name}')
kubectl exec $POD -- env | grep -E 'APP_ENV|LOG_LEVEL|DB_'   # 1) 환경변수
kubectl exec $POD -- ls -l /etc/db /usr/share/nginx/html     # 2) 파일
kubectl exec $POD -- wget -qO- localhost                     #    ConfigMap 의 index.html 이 서빙됨

# 3) ConfigMap 을 바꾸면?
kubectl patch cm app-config -p '{"data":{"index.html":"<h1>Updated!</h1>"}}'
sleep 70; kubectl exec $POD -- wget -qO- localhost   # 볼륨은 1분쯤 후 자동 반영
kubectl exec $POD -- env | grep APP_ENV               # 환경변수는 Pod 재시작 전까지 그대로
kubectl rollout restart deploy/config-demo            # 재시작해야 env 반영

# 4) YAML 없이 만드는 법
kubectl create configmap from-file-demo --from-file=01-configmap.yaml --dry-run=client -o yaml | head
kubectl create secret generic tls-demo --from-literal=token=abc123 --dry-run=client -o yaml

kubectl delete -f .
```

## 헷갈렸던 점 / 함정
- 볼륨 마운트의 자동 갱신은 kubelet 의 sync 주기(기본 1분) + 캐시 TTL 때문에 수십 초에서 2분까지 걸린다. 바로 안 바뀐다고 당황하지 말 것.
- `subPath` 로 마운트하면 자동 갱신이 안 된다 (이번 실습에는 없음, 공식 문서 참고).
- 볼륨으로 마운트하면 마운트 경로의 기존 파일이 모두 가려진다. nginx 문서 루트를 덮어쓴 것이 그 예.

## 오해 → 실제 (테스트로 확인)
- **오해**: Secret 은 암호화되어 저장된다.
  **실제**: base64 인코딩일 뿐이다. `kubectl get secret` 권한이 있으면 누구나 디코딩한다. (`test_secret_is_base64_not_encrypted`)
- **오해**: ConfigMap 을 수정하면 Pod 의 환경변수도 바뀐다.
  **실제**: 볼륨 파일은 자동 갱신되지만 환경변수는 Pod 시작 시 고정된다. `rollout restart` 로 새 Pod 를 만들어야 반영된다. (`test_volume_mount_updates_but_env_does_not`)
- **오해**: ConfigMap 을 볼륨으로 마운트하면 모든 키가 파일로 생긴다.
  **실제**: `items` 를 지정하면 고른 키만 생긴다. (`test_configmap_and_secret_arrive_as_files`)

## 스스로 답해볼 질문
1. Secret 은 왜 "안전하지 않다" 고 말하나? 실무에서는 어떻게 보완하나? (RBAC, etcd 암호화, 외부 시크릿 매니저)
2. ConfigMap 수정 시 볼륨 마운트와 환경변수의 반영 방식이 왜 다른가?
3. 같은 이미지로 dev/prod 를 운영하려면 무엇을 바꾸면 되는가?

## 대응 테스트
- [tests/test_02_configmap_secret.py](../tests/test_02_configmap_secret.py)

## 참고
- ConfigMap: https://kubernetes.io/docs/concepts/configuration/configmap/
- Secret: https://kubernetes.io/docs/concepts/configuration/secret/
- 마운트된 ConfigMap 자동 갱신: https://kubernetes.io/docs/concepts/configuration/configmap/#mounted-configmaps-are-updated-automatically
