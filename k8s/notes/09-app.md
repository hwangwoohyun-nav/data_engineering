# 09. 종합: 프론트 + 백엔드 + DB

**한 줄 요약**: 01~08 에서 배운 조각을 Helm 차트 하나로 묶어 3-tier 앱을 띄운다. 요청은 Ingress → nginx(프론트) → PostgREST(백엔드) → PostgreSQL(DB, PVC) 로 흐른다.

## 구성 (어느 장에서 배운 것인지)
| 계층 | 리소스 | 배운 장 |
|---|---|---|
| 진입 | Ingress (호스트 `todo.local`) | 03 |
| 프론트 | Deployment ×2 + Service, nginx 설정/HTML 은 ConfigMap(subPath 마운트), checksum 롤링 | 01, 02, 08 |
| 백엔드 | Deployment ×2 + Service, PostgREST, Secret 에서 비밀번호, initContainer 로 DB 대기, readinessProbe, resources | 01, 02, 06 |
| DB | StatefulSet ×1 + PVC(volumeClaimTemplates) + Service, 초기화 SQL ConfigMap | 04, 07 |
| 패키징 | Helm 차트, values 로 replicas/이미지/호스트, `helm test` hook | 08 |

- 이미지를 직접 만들지 않는다. "백엔드" 는 PostgREST 가 DB 테이블(`todos`)을 REST API 로 자동 노출한 것이다.
- 비밀번호는 Secret 에만 있고, 백엔드는 `$(POSTGRES_PASSWORD)` 참조로 접속 문자열을 만든다. Pod 스펙 어디에도 평문이 없다.

## 실습 순서
```bash
cd k8s/manifests/09-app
helm install todo todo -n team-a --create-namespace --wait
kubectl get all,pvc,ingress -n team-a

curl -H 'Host: todo.local' localhost:18080/                 # 프론트 HTML
curl -H 'Host: todo.local' localhost:18080/api/todos        # 백엔드 -> DB
curl -H 'Host: todo.local' -H 'Content-Type: application/json' -d '{"task":"hello"}' localhost:18080/api/todos
kubectl -n team-a exec todo-db-0 -- psql -U postgres -c 'select * from todos'

kubectl -n team-a delete pod todo-db-0                      # DB 재시작 → 데이터 유지, 백엔드 자동 재연결
helm upgrade todo todo -n team-a --set backend.replicas=3 --wait
helm test todo -n team-a
helm uninstall todo -n team-a; kubectl get pvc -n team-a    # PVC 는 남는다
kubectl delete ns team-a
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) checksum 어노테이션이 자기 파일을 include 하면 무한 재귀.** ConfigMap 과 Deployment 를 한 파일에 두고 `include (print $.Template.BasePath "/frontend.yaml")` 을 썼더니 `helm lint` 가 수백 KB 의 재귀 에러를 냈다. ConfigMap 은 반드시 별도 파일(`frontend-configmap.yaml`)로 분리한다.
- postgres 이미지의 `/docker-entrypoint-initdb.d/*.sql` 은 **데이터 디렉터리가 비어 있을 때 한 번만** 실행된다. 재설치 뒤 "초기 데이터가 안 들어간다" 면 남아 있는 PVC 가 원인이다.
- 볼륨 루트에 `lost+found` 가 생기는 스토리지에서는 `PGDATA` 를 하위 디렉터리로 잡아야 postgres 가 "directory not empty" 로 죽지 않는다.
- nginx `proxy_pass http://backend:3000/;` 의 끝 `/` 가 `/api/` 접두사를 떼어 준다. 없으면 백엔드에 `/api/todos` 가 그대로 간다.
- ConfigMap 을 `subPath` 로 마운트하면 자동 갱신이 안 된다 (02장). 대신 checksum 어노테이션으로 Pod 를 롤링한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: DB Pod 를 지우면 백엔드도 다시 띄워야 한다.
  **실제**: PostgREST 는 끊긴 연결을 스스로 다시 맺는다. DB 가 Ready 된 뒤 수 초 안에 `/api/todos` 가 3건을 돌려줬다. (`test_data_survives_db_pod_restart`)
- **오해**: 프론트 Pod 하나를 지우면 잠깐이라도 503 이 난다.
  **실제**: 삭제 직후 5번 연속 요청이 모두 200. Ready 가 아닌 Pod 는 엔드포인트에서 빠지고 남은 replica 가 받는다. (`test_frontend_pod_loss_is_invisible_through_ingress`)
- **오해**: `helm uninstall` 하면 깨끗이 사라진다.
  **실제**: StatefulSet 이 만든 PVC `data-todo-db-0` 은 Bound 로 남는다. 07장과 같은 이유(데이터 보호). (`test_uninstall_keeps_the_database_volume`)
- **오해**: 백엔드 Pod 에 비밀번호가 환경변수 평문으로 들어 있다.
  **실제**: `secretKeyRef` 참조만 있고 Pod 스펙 JSON 어디에도 평문이 없다. 컨테이너 안에서는 보인다. (`test_backend_reads_from_db_via_service_env_and_secret`)

## 스스로 답해볼 질문
1. DB 를 replicas=2 로 늘리면 무엇이 깨지나? (PostgreSQL 복제는 StatefulSet 만으로 안 된다. Operator 가 필요한 이유)
2. 이 차트를 dev/prod 에 각각 설치하려면 values 파일을 어떻게 나누나? 비밀번호는 어디에 두나?
3. 프론트가 백엔드를 `todo-backend` 라는 이름으로 찾을 수 있는 이유를 01, 05장 개념으로 설명해 보자.

## 대응 테스트
- [tests/test_09_app.py](../tests/test_09_app.py) (helm, ingress-nginx 가 없으면 skip)

## 참고
- PostgREST: https://docs.postgrest.org/
- postgres 이미지 초기화 스크립트: https://hub.docker.com/_/postgres ("Initialization scripts")
- nginx proxy_pass: https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass
- Helm 자동 롤링(checksum): https://helm.sh/docs/howto/charts_tips_and_tricks/#automatically-roll-deployments
