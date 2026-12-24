# Kubernetes

**한 줄 요약**: 로컬 kind 클러스터(`learn`: control-plane 1 + worker 2)에서 Kubernetes 기본 리소스를 하나씩 띄워 보며 배운다.

- 도구: kubectl v1.38, kind v0.33, helm v4.3 (`~/.local/bin`), 클러스터 k8s v1.37
- 테스트: `uv sync && uv run pytest` (컨텍스트 `kind-learn`이 없으면 skip)
- 공식 문서: https://kubernetes.io/docs/ , kind: https://kind.sigs.k8s.io/

## 클러스터 만들기 / 지우기
```bash
cd manifests/00-cluster
kind create cluster --config kind-config.yaml     # 생성 (호스트 18080/18443 → 클러스터 80/443)
./install-ingress.sh                              # ingress-nginx 설치 (03 이후 필요)
./install-metrics-server.sh                       # metrics-server 설치 (06 HPA, kubectl top)
kind delete cluster --name learn                  # 삭제 (처음부터 다시)
```

## 자주 쓰는 명령
```bash
kind get clusters                       # 클러스터 목록
kubectl get nodes                       # 노드 확인
kubectl get pods -A                     # 모든 네임스페이스의 Pod
kubectl apply -f <파일|폴더>             # 리소스 생성/갱신
kubectl delete -f <파일|폴더>            # 리소스 삭제
kubectl describe <종류> <이름>           # 상세 + 이벤트 (디버깅 1순위)
kubectl logs <pod> [-c 컨테이너] [-f]    # 로그
kubectl exec -it <pod> -- sh            # 컨테이너 접속
```

## 노트 (번호 순서대로)

| 번호 | 노트 | 실습 파일 | 테스트 |
|---|---|---|---|
| 00 | 클러스터 생성 (위 참고) | [manifests/00-cluster](manifests/00-cluster) | - |
| 01 | [Pod / Deployment / Service](notes/01-pod-deploy-service.md) | [manifests/01-pod-deploy-service](manifests/01-pod-deploy-service) | [test_01_pod_deploy_service.py](tests/test_01_pod_deploy_service.py) |
| 02 | [ConfigMap / Secret](notes/02-configmap-secret.md) | [manifests/02-configmap-secret](manifests/02-configmap-secret) | [test_02_configmap_secret.py](tests/test_02_configmap_secret.py) |
| 03 | [Ingress](notes/03-ingress.md) | [manifests/03-ingress](manifests/03-ingress) | [test_03_ingress.py](tests/test_03_ingress.py) |
| 04 | [Volume / PVC](notes/04-volume-pvc.md) | [manifests/04-volume-pvc](manifests/04-volume-pvc) | [test_04_volume_pvc.py](tests/test_04_volume_pvc.py) |
| 05 | [Namespace / RBAC / ResourceQuota](notes/05-namespace-rbac-quota.md) | [manifests/05-namespace-rbac-quota](manifests/05-namespace-rbac-quota) | [test_05_namespace_rbac_quota.py](tests/test_05_namespace_rbac_quota.py) |
| 06 | [Probes / Resources / HPA](notes/06-probes-resources-hpa.md) | [manifests/06-probes-resources-hpa](manifests/06-probes-resources-hpa) | [test_06_probes_resources_hpa.py](tests/test_06_probes_resources_hpa.py) |
| 07 | [StatefulSet / DaemonSet / Job / CronJob](notes/07-statefulset-daemonset-job-cronjob.md) | [manifests/07-statefulset-daemonset-job-cronjob](manifests/07-statefulset-daemonset-job-cronjob) | [test_07_statefulset_daemonset_job_cronjob.py](tests/test_07_statefulset_daemonset_job_cronjob.py) |
| 08 | [Helm](notes/08-helm.md) | [manifests/08-helm](manifests/08-helm) | [test_08_helm.py](tests/test_08_helm.py) |
| 09 | [종합: 프론트+백엔드+DB](notes/09-app.md) | [manifests/09-app](manifests/09-app) | [test_09_app.py](tests/test_09_app.py) |

## 테스트 동작 방식
- 모듈마다 전용 네임스페이스 `learn-test-NN`을 만들어 `manifests/NN-*/`의 YAML을 apply 하고, 끝나면 네임스페이스를 지운다.
- `default` 네임스페이스는 건드리지 않으므로 직접 실습 중인 리소스와 충돌하지 않는다.
- 한 파일 안의 테스트는 순서대로 실행되고 상태를 공유한다.
