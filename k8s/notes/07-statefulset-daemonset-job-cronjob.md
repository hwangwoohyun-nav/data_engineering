# 07. StatefulSet / DaemonSet / Job / CronJob

**한 줄 요약**: Deployment 가 안 맞는 워크로드 4종. 이름과 디스크가 고정돼야 하면 StatefulSet, 노드마다 하나면 DaemonSet, 끝나는 작업이면 Job, 주기적이면 CronJob.

## 핵심 개념
- **StatefulSet**: Pod 이름이 `web-0, web-1, …` 로 고정되고, `volumeClaimTemplates` 로 Pod 마다 PVC(`data-web-N`)가 생긴다.
  - 순서대로 생성(앞 번호가 Ready 된 뒤 다음), 역순으로 삭제.
  - Pod 가 교체돼도 같은 이름·같은 PVC 를 다시 붙인다. scale-down 해도 PVC 는 남긴다 (데이터 보호. 직접 지워야 함).
  - **headless Service**(`clusterIP: None`)와 짝: `web-1.web` 처럼 Pod 별 DNS 이름이 생기고, `web` 은 Pod IP 전체(A 레코드 여러 개)로 풀린다.
- **DaemonSet**: 노드마다 Pod 하나. 노드가 추가되면 자동으로 뜬다. control-plane 의 `NoSchedule` taint 에는 toleration 이 필요하다.
- **Job**: `completions` 번 성공할 때까지 Pod 를 만들고 `parallelism` 개까지 동시 실행. Pod 의 `restartPolicy` 는 `Never` / `OnFailure` 만 가능. 실패하면 `backoffLimit` 번까지 재시도 후 `Failed`(reason `BackoffLimitExceeded`). 끝난 Pod 는 로그용으로 남는다 (`ttlSecondsAfterFinished` 로 자동 정리).
- **CronJob**: 스케줄마다 Job 을 만든다 (CronJob → Job → Pod). `successfulJobsHistoryLimit` 만큼만 남긴다. `kubectl create job <이름> --from=cronjob/<cronjob>` 으로 즉시 실행.

## 실습 순서
```bash
cd k8s/manifests/07-statefulset-daemonset-job-cronjob

kubectl apply -f 01-statefulset.yaml
kubectl get pods -l app=web -w                     # web-0 → web-1 → web-2 순서로 (Ctrl+C)
kubectl get pvc                                    # data-web-0..2
kubectl exec web-0 -- nslookup web                 # headless: Pod IP 3개
kubectl exec web-1 -- sh -c 'echo keep-me > /data/note.txt'
kubectl delete pod web-1; kubectl get pod web-1 -w # 같은 이름으로 돌아옴
kubectl exec web-1 -- cat /data/note.txt           # 데이터 유지
kubectl scale sts web --replicas=1; kubectl get pvc # Pod 는 줄어도 PVC 3개 그대로

kubectl apply -f 02-daemonset.yaml
kubectl get pods -l app=node-agent -o wide         # 노드마다 하나 (control-plane 포함)

kubectl apply -f 03-job.yaml
kubectl get jobs,pods -w                           # 2개씩 돌다가 3/3 완료
kubectl logs job/batch
kubectl apply -f 04-job-fail.yaml
kubectl get job always-fail -o jsonpath='{.status.conditions[*].reason}'   # BackoffLimitExceeded

kubectl apply -f 05-cronjob.yaml
kubectl create job hello-manual --from=cronjob/hello
kubectl logs job/hello-manual
kubectl get jobs -w                                # 1분 안에 hello-<타임스탬프> 생성

kubectl delete -f . ; kubectl delete pvc -l app=web   # StatefulSet 의 PVC 는 따로 지워야 한다
```

## 헷갈렸던 점 / 함정
- StatefulSet 을 지워도 PVC 는 남는다. 다시 만들면 옛 데이터가 그대로 붙으므로, 깨끗이 시작하려면 PVC 를 직접 지운다.
- `kubectl run --rm -i` 임시 Pod 에서 `nslookup` 처럼 금방 끝나는 명령은 attach 가 늦어 `container is in CONTAINER_EXITED state` 로 실패할 수 있다. 이미 떠 있는 Pod 에 `kubectl exec` 하는 편이 안정적이다. busybox `nslookup` 은 종료 코드도 불안정해 출력만 본다. (2026-12-23 테스트 첫 실행에서 실패)
- Job 의 `restartPolicy: Always` 는 거부된다. `OnFailure` 는 같은 Pod 안에서 컨테이너 재시작, `Never` 는 새 Pod 로 재시도(실패 Pod 가 남아 로그를 볼 수 있다).
- DaemonSet 은 `replicas` 가 없다. 개수는 노드 수(와 nodeSelector/toleration)가 정한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `kubectl create job --from=cronjob/hello` 로 만든 수동 Job 은 CronJob 과 무관한 독립 Job 이다.
  **실제**: CronJob 의 ownerReference 가 붙어 CronJob 이 소유한다. CronJob 을 지우면 같이 지워지고 history limit 에도 포함된다. 다만 스케줄러가 만든 게 아니라 `status.lastScheduleTime` 은 갱신되지 않는다. (`test_cronjob_can_be_triggered_manually_and_fires_on_schedule`)
- **오해**: StatefulSet 의 Pod 를 지우면 Deployment 처럼 새 이름으로 뜬다.
  **실제**: 같은 이름 `web-1` 로 돌아오고 같은 PVC `data-web-1` 이 붙는다. uid 만 바뀐다. (`test_replaced_pod_keeps_its_name_and_its_data`)
- **오해**: scale-down 하면 PVC 도 같이 정리된다.
  **실제**: Pod 만 역순으로 지우고 PVC 는 3개 그대로 남는다. (`test_scale_down_deletes_pods_but_keeps_pvcs`)
- **오해**: DaemonSet 은 worker 노드에만 뜬다.
  **실제**: toleration 을 주면 control-plane 에도 뜬다. 노드 수 == Pod 수. (`test_daemonset_runs_exactly_one_pod_per_node`)
- **오해**: `backoffLimit: 1` 이면 1번 시도한다.
  **실제**: 최초 1회 + 재시도 1회 = Pod 2개 (`status.failed == 2`). (`test_job_gives_up_after_backoff_limit`)

## 스스로 답해볼 질문
1. StatefulSet 의 `podManagementPolicy: Parallel` 은 무엇을 바꾸고, 언제 써도 되나?
2. DaemonSet 의 Pod 는 어떻게 스케줄되나? (스케줄러가 하나, DaemonSet 컨트롤러가 하나?)
3. CronJob 의 `concurrencyPolicy` 3가지(Allow/Forbid/Replace)는 앞 Job 이 안 끝났을 때 각각 어떻게 하나?

## 대응 테스트
- [tests/test_07_statefulset_daemonset_job_cronjob.py](../tests/test_07_statefulset_daemonset_job_cronjob.py)

## 참고
- StatefulSet: https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/
- Headless Service: https://kubernetes.io/docs/concepts/services-networking/service/#headless-services
- DaemonSet: https://kubernetes.io/docs/concepts/workloads/controllers/daemonset/
- Job: https://kubernetes.io/docs/concepts/workloads/controllers/job/
- CronJob: https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/
