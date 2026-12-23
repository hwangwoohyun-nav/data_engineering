# 04. Volume / PVC

**한 줄 요약**: 컨테이너 파일시스템은 사라진다. 임시 공유는 emptyDir, 영속 저장은 PVC → (StorageClass 가 만든) PV → 실제 디스크.

## 핵심 개념
- **emptyDir**: Pod 수명과 같은 임시 공간. 같은 Pod 안의 컨테이너끼리 파일 공유, 캐시용. 컨테이너 재시작에는 살아남지만 Pod 삭제 시 사라진다.
- **PersistentVolume(PV)**: 실제 디스크(클라우드 디스크, NFS, 로컬 경로). 관리자 영역.
- **PersistentVolumeClaim(PVC)**: "디스크 주세요" 요청서. 개발자 영역. Pod 는 PVC 이름만 참조한다.
- **StorageClass**: PVC 를 보고 PV 를 자동으로 만들어 주는 템플릿(dynamic provisioning). kind 의 기본 `standard` 는 `local-path` (노드의 디렉토리).
- `volumeBindingMode: WaitForFirstConsumer`: PVC 만 만들면 Pending, Pod 가 붙을 때 그 Pod 가 뜰 노드에 PV 를 만든다.
- `reclaimPolicy: Delete`: PVC 를 지우면 PV 와 데이터도 지운다 (`Retain` 이면 남긴다).

## 실습 순서
```bash
cd k8s/manifests/04-volume-pvc
kubectl get storageclass                   # standard (default) = local-path, WaitForFirstConsumer

# 1) emptyDir: 컨테이너 2개가 같은 디렉토리 공유
kubectl apply -f 01-emptydir.yaml
kubectl logs emptydir-demo -c reader --tail=3   # writer 가 쓴 걸 reader 가 읽음
kubectl delete pod emptydir-demo                # 삭제하면 데이터도 끝

# 2) PVC → PV 자동 생성
kubectl apply -f 02-pvc.yaml
kubectl get pvc,pv                              # Pending (Pod 가 붙기 전)
kubectl apply -f 03-pod-with-pvc.yaml
kubectl get pvc,pv                              # Bound

# 3) 데이터 쓰고, Pod 삭제 후 재생성 → 데이터 유지
kubectl exec pvc-demo -- sh -c 'echo "saved at $(date)" > /data/hello.txt'
kubectl delete pod pvc-demo
kubectl apply -f 03-pod-with-pvc.yaml
kubectl exec pvc-demo -- cat /data/hello.txt    # 살아있음

# 4) PV 가 실제로 어디 있나 (local-path = 노드의 디렉토리)
kubectl get pv -o custom-columns='NAME:.metadata.name,NODE:.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0],PATH:.spec.hostPath.path'
docker exec learn-worker ls /var/local-path-provisioner/ 2>/dev/null || docker exec learn-worker2 ls /var/local-path-provisioner/

# 5) PVC 삭제 → PV 도 삭제 (reclaimPolicy: Delete)
kubectl delete -f 03-pod-with-pvc.yaml -f 02-pvc.yaml
kubectl get pv
```

## 헷갈렸던 점 / 함정
- PVC 가 Pending 이라고 고장이 아니다. `WaitForFirstConsumer` 면 Pod 가 생길 때까지 원래 Pending 이다. `kubectl describe pvc` 의 이벤트에 "waiting for first consumer" 가 보이면 정상.
- local-path PV 는 특정 노드의 디렉토리라서 PV 에 `nodeAffinity` 가 박힌다. 그 노드가 죽으면 Pod 는 다른 노드로 못 가고 Pending 이 된다. 실제 운영에서는 네트워크 스토리지를 쓴다.
- `sleep infinity` 같은 컨테이너는 SIGTERM 을 무시해서 삭제에 30초(기본 grace period) 걸린다. 실습에서는 `kubectl delete pod --now` 로 줄인다.
- PVC 를 쓰는 Pod 가 살아 있으면 PVC 삭제가 `pvc-protection` finalizer 때문에 끝나지 않는다. Pod 를 먼저 지운다.

## 오해 → 실제 (테스트로 확인)
- **오해**: PVC 를 만들면 바로 PV 가 생기고 Bound 가 된다.
  **실제**: `WaitForFirstConsumer` 라서 Pod 가 마운트할 때까지 Pending. (`test_pvc_stays_pending_until_a_pod_uses_it`, `test_pv_is_created_and_bound_when_pod_mounts_pvc`)
- **오해**: Pod 를 다시 만들면 스케줄러가 아무 노드에나 띄운다.
  **실제**: local-path PV 의 `nodeAffinity` 때문에 같은 노드에 뜬다. 데이터도 그대로다. (`test_data_survives_pod_recreation_and_pod_is_pinned_to_the_pv_node`)
- **오해**: PVC 를 지워도 PV(디스크)는 남는다.
  **실제**: `reclaimPolicy: Delete` 면 PV 도 같이 지워진다. 남기려면 `Retain`. (`test_deleting_pvc_deletes_pv_because_reclaim_policy_is_delete`)

## 스스로 답해볼 질문
1. PV 와 PVC 를 왜 둘로 나눴나? (누가 무엇을 책임지나)
2. ReadWriteOnce PVC 를 쓰는 Pod 를 replicas=3 Deployment 로 띄우면 어떻게 되나?
3. local-path PV 에 데이터를 쓴 Pod 가 죽은 뒤 다른 노드에 다시 뜨면 데이터는 어떻게 되나?

## 대응 테스트
- [tests/test_04_volume_pvc.py](../tests/test_04_volume_pvc.py)

## 참고
- Volumes: https://kubernetes.io/docs/concepts/storage/volumes/
- Persistent Volumes: https://kubernetes.io/docs/concepts/storage/persistent-volumes/
- Storage Classes (volumeBindingMode): https://kubernetes.io/docs/concepts/storage/storage-classes/#volume-binding-mode
- local-path-provisioner: https://github.com/rancher/local-path-provisioner
