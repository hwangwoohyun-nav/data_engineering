# 13. 객체 저장소 (S3 호환): storage_options, conditional put, 자격 증명

**한 줄 요약**: 경로를 `s3://bucket/table` 로 바꾸고 `storage_options`(또는 `AWS_*` 환경변수)만 주면 01~12장이 그대로 객체 저장소 위에서 돈다. 로컬 파일시스템과 다른 점은 "rename 원자성이 없다" 는 것뿐이고, delta-rs 는 **conditional put(If-None-Match)** 으로 같은 버전 파일을 두 번 못 만들게 해 03장의 낙관적 동시성을 S3 에서도 지킨다. 과거의 DynamoDB 락은 사라졌다.

## 핵심 개념
- **storage_options**: `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ALLOW_HTTP`(http 엔드포인트일 때). 같은 키를 환경변수로 줘도 된다 — 테스트에서 `storage_options` 없이 `DeltaTable(uri)` 가 열렸다.
- **레이아웃 동일**: 버킷 안에 `part-*.parquet` 와 `_delta_log/0000…json`. `file_uris()` 는 `s3://` 로 시작. 체크포인트(`_last_checkpoint`), vacuum 도 그대로.
- **커밋 원자성**: 로컬에서는 `N.json` 을 rename 으로 "있으면 실패" 를 보장했다(03장). S3 에는 rename 이 없어 PUT 에 `If-None-Match: *` 를 붙인다(object_store 의 conditional put). 20개 스레드가 동시에 append → 오류 0, 버전 정확히 +20, 행 21.
- **재시도가 충돌을 숨긴다**: `CommitProperties(max_commit_retries=0)` 이면 8개 중 1개만 성공하고 나머지는 `CommitFailedError`. 기본 15회 재시도가 "다시 읽고 다시 커밋" 을 해 주는 것. 반대로 writer 가 많으면 15회가 모자란다 — 20개 동시 append 에서 3개가 `Failed to commit transaction: 15` 로 떨어진 적이 있다(숫자가 소진된 재시도 횟수). 동시 writer 수에 맞춰 `max_commit_retries` 를 올리거나 writer 를 줄인다.
- **학습용 저장소**: MinIO 이미지가 공개 레지스트리에서 내려가(2025) **RustFS 1.1.0**(MinIO 호환 API, Apache-2.0) 을 kind 에 띄운다. `manifests/13-object-store/rustfs.yaml` + `.env` 로 만든 Secret. `up.sh`/`down.sh` 는 수동 실습용, 테스트는 `learn-deltalake-13` 네임스페이스를 스스로 만들고 지운다.
- **자격 증명 분리**: 키는 `.env`(gitignore) 에, `.env.example` 만 커밋. 매니페스트는 Secret 을 `secretKeyRef` 로 참조하므로 YAML 에 키가 없다. 틀린 키는 "lacked the necessary privileges" 로 거부.
- **다른 엔진도 같은 옵션**: `pl.scan_delta(uri, storage_options=opts)`.

## 실습 순서
```bash
cd deltalake && cp -n .env.example .env   # 값 수정
uv run pytest tests/test_13_object_store.py -v          # kind-learn 에 RustFS 를 띄우고 돌린 뒤 정리
# 수동으로 들여다보기
manifests/13-object-store/up.sh
kubectl --context kind-learn -n learn-deltalake port-forward svc/rustfs 19000:9000 &
LEARN_S3_ENDPOINT=http://localhost:19000 uv run pytest tests/test_13_object_store.py -q   # 기존 저장소 재사용
manifests/13-object-store/down.sh
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) `AWS_S3_LOCKING_PROVIDER=dynamodb` 는 끝났다.** 지정하면 "delta-rs no longer supports S3DynamoDBLogStores" 로그만 찍힌다(delta-rs discussions #4482). `AWS_S3_ALLOW_UNSAFE_RENAME=true` 도 더는 필요 없다(주면 동작은 하지만 의미 없음). conditional put 을 지원하는 저장소(S3, RustFS, SeaweedFS, MinIO 최신)면 옵션 없이 안전하다. 지원하지 않는 오래된 S3 호환 저장소에서는 동시 writer 가 **조용히 서로 덮어쓴다** — 저장소 호환성을 먼저 확인할 것.
- `docker pull minio/minio` 가 Docker Hub, quay.io, ghcr.io 모두에서 거부됐다. k8s 쪽 예제들이 MinIO 를 전제하므로 대체 이미지를 쓸 때 환경변수 이름이 다르다(`RUSTFS_ACCESS_KEY`/`RUSTFS_SECRET_KEY`).
- 버킷 생성은 delta-rs 가 못 한다. pyarrow `fs.S3FileSystem(..., allow_bucket_creation=True).create_dir("bucket")` 로 만들었다.
- 루트 `.gitignore` 의 `.env.*` 가 `.env.example` 까지 무시해서 `!.env.example` 을 추가했다.
- `kubectl port-forward` 는 Pod 가 Ready 여도 첫 요청이 몇 초 늦다. 테스트는 HTTP 응답(403 포함) 을 기다린 뒤 시작한다.
- 이 장은 kind 가 필요해 CI 의 deltalake job 에서는 skip 된다. `LEARN_S3_ENDPOINT` 로 외부 저장소를 주면 kind 없이도 돈다 — 단 운영 버킷은 절대 금지.

## 오해 → 실제 (테스트로 확인)
- **오해**: S3 는 rename 이 없어 동시 쓰기에 외부 락(DynamoDB)이 필요하다.
  **실제**: conditional put 만으로 20개 동시 append 가 모두 정확히 한 번 커밋된다. (`test_b_concurrent_appends_all_commit_exactly_once`)
- **오해**: 동시 쓰기가 전부 성공했으니 충돌이 없었다.
  **실제**: 재시도가 숨겼을 뿐. `max_commit_retries=0` 이면 승자 하나 외엔 `CommitFailedError`. (`test_c_without_retries_the_losers_get_commit_failed`)
- **오해**: 객체 저장소에서는 체크포인트/vacuum 같은 유지보수가 다르게 동작한다.
  **실제**: 같은 객체 키가 생기고 같은 파일이 지워진다. (`test_f_checkpoint_and_vacuum_work_on_s3`)

## 스스로 답해볼 질문
1. S3 의 PUT 이 "조건부" 라는 것은 어떤 HTTP 헤더이고, 그걸 지원 안 하는 저장소에서 delta-rs 는 무엇을 잃나?
2. 같은 테이블에 Spark(DynamoDB 락 방식)와 delta-rs(conditional put)가 동시에 쓰면 안전한가?
3. 버킷 정책으로 `_delta_log/` 만 쓰기 가능하게 하고 parquet 은 읽기 전용으로 하면 어떤 작업이 깨지나? (vacuum, OPTIMIZE)

## 대응 테스트
- [tests/test_13_object_store.py](../tests/test_13_object_store.py) · [manifests/13-object-store/](../manifests/13-object-store/)

## 참고
- delta-rs S3 설정 (storage options, conditional put): https://delta-io.github.io/delta-rs/usage/working-with-s3/
- object_store AWS 설정 키 목록: https://docs.rs/object_store/latest/object_store/aws/enum.AmazonS3ConfigKey.html
- DynamoDB 락 제거 공지: https://github.com/delta-io/delta-rs/discussions/4482
- RustFS: https://github.com/rustfs/rustfs
- S3 conditional writes (If-None-Match): https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
