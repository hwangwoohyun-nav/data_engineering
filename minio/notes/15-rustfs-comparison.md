# 15. RustFS 와 비교: 같은 포맷, 같은 API, 다른 구석

**한 줄 요약**: RustFS 1.1.0 은 MinIO 의 **디스크 포맷(xl.meta XL2, 버킷/객체 디렉터리 배치) 과 S3·admin API 를 그대로 따라 만든 Rust 구현** 이라, 이 레포의 S3 검사(멀티파트·조건부 쓰기·체크섬·presigned·익명 정책·버저닝·수명 주기·Object Lock·STS) 와 `mc admin`(info/user/policy/svcacct) 이 코드 수정 없이 둘 다에 통과한다. 다른 점은 가장자리에 있다: SSE-C 를 HTTP 로 허용(MinIO 는 TLS 강제), SSE-KMS 는 외부 KMS 필수, `mc admin config` 서브시스템 이름이 다르고, 거부 오류 코드가 일부 다르다. 단일 노드 지연은 같은 자릿수다.

## 핵심 개념
| 항목 | MinIO (RELEASE.2025-10-15) | RustFS 1.1.0 | 테스트 |
|---|---|---|---|
| S3 데이터 경로 (PUT/GET/Range/멀티파트/복사/태그/목록 delimiter) | 동일 | 동일 (ETag 도 md5 / `-N`) | `test_same_s3_surface` |
| 조건부 쓰기 `If-None-Match: *` / `x-amz-checksum-sha256` / presigned / 익명 버킷 정책 | 동일 | 동일 | 〃 |
| 버저닝·삭제 마커·수명 주기·Object Lock COMPLIANCE·STS AssumeRole | 동일 | 동일 (거부 코드만 다름: MinIO `InvalidRequest` "WORM protected", RustFS `AccessDenied`) | 〃 |
| 디스크 포맷 | `<bucket>/<key>/xl.meta`(XL2 v1.3), `.minio.sys/` | 같은 xl.meta 헤더·배치, 시스템 디렉터리 `.rustfs.sys/`(+`.rustfs/`) | `test_same_on_disk_format` |
| `mc admin info/user add/policy attach/svcacct` | 동일 | 동일 (mc 가 그대로 붙는다) | `test_mc_admin_api_compatibility` |
| `mc admin heal` (단일 드라이브) | `XMinioAdminVersionMismatch`(xl-single 모드는 heal 없음) | 빈 성공 | 〃 |
| `mc admin config get <subsystem>` | `api`, `scanner`, `notify_*`… | `api` 없음 (서브시스템 체계가 다르다) | 〃 |
| SSE-S3 | `MINIO_KMS_SECRET_KEY` | `RUSTFS_SSE_S3_MASTER_KEY`(base64 32바이트, 없으면 `InvalidRequest`) | `test_differences_in_encryption_and_integrations` |
| SSE-KMS (`aws:kms`) | 내장 키로 동작 | 외부 KMS 필요(`InvalidRequest`) | 〃 |
| SSE-C over HTTP | `InvalidRequest`(TLS 강제) | 허용 | 〃 |
| 이벤트 타깃 없이 알림 설정 | `InvalidArgument` | `InvalidArgument`/`InternalError`(ARN 형식에 따라) | 〃 |
| `/minio/v2/metrics/cluster` 무인증 | 403 | 403 | 〃 |
| 1 KiB 200개 순차 PUT/GET (같은 호스트, 단일 노드) | 약 0.33 s / 0.16 s | 약 0.38 s / 0.16 s | `test_single_node_latency_same_order` |

- **왜 호환되는가**: RustFS 는 MinIO 의 아키텍처(erasure set, xl.meta, `.sys` 버킷, admin REST 경로 `/minio/admin/v3/...`) 를 포팅했다. 그래서 `mc`, Console, 기존 S3 SDK 설정이 그대로 쓰이고, 이 레포 01~08장의 개념(xl.meta 인라인, 버전 디렉터리, IAM 저장 위치) 도 대체로 적용된다. 이론상 같은 디스크를 읽을 수도 있지만 지원되는 마이그레이션 경로는 아니다(복제/`mc mirror` 로 옮긴다).
- **왜 비교하는가**: MinIO 커뮤니티 에디션은 2025-10 릴리스로 저장소가 아카이브되어(00장) 새 설치의 대안이 필요하다. RustFS 는 Apache-2.0 이고 활발히 개발 중이지만 1.x 초기라 운영 기능(복제, 티어링, 감사, 배치) 의 성숙도는 아직 MinIO 에 못 미친다. 이 장은 "S3 데이터 경로는 바로 바꿔 끼울 수 있고, 운영 면은 하나씩 확인해야 한다" 는 결론을 테스트로 남긴다.
- **설정 차이**: 환경 변수 접두사 `RUSTFS_`(`RUSTFS_ACCESS_KEY/SECRET_KEY/VOLUMES/CONSOLE_ENABLE`), 콘솔 포트 9001 은 같다. compose `--profile rustfs` 가 `learn-minio-rustfs`(`:19630`/`:19631`) 로 띄운다.

## 헷갈렸던 점 / 함정
- 테스트 파라미터화: 같은 테스트를 `params=["minio","rustfs"]` 로 돌리면 "같은 점" 은 한 코드로, "다른 점" 은 `target.name` 분기 한 줄로 남아 차이가 눈에 띈다.
- RustFS 의 SSE-S3 키는 compose 에 기본값을 넣어 두었다(`LEARN_RUSTFS_SSE_S3_MASTER_KEY`). 실 환경에선 `.env` 로 바꾼다.
- Object Lock 테스트는 보존이 끝나야 버킷을 지울 수 있다(20초 보존 → 끝에 `sleep`). 실패하면 보존 만료 뒤 수동 purge.
- 지연 비교는 호스트 한 대의 단일 노드·작은 객체·순차 호출이라 "같은 자릿수" 이상의 의미가 없다. 처리량/EC/분산 성능은 별도 벤치가 필요하다.

## 오해 → 실제 (테스트로 확인)
- **오해**: RustFS 는 S3 API 만 호환이고 디스크 포맷·admin API 는 다르다.
  **실제**: xl.meta(XL2) 포맷과 `mc admin` 사용자/정책/서비스 계정까지 그대로 동작한다. (`test_same_on_disk_format`, `test_mc_admin_api_compatibility`)
- **오해**: Object Lock 으로 막힌 삭제는 둘 다 `AccessDenied` 다.
  **실제**: MinIO 는 `InvalidRequest`(WORM protected), RustFS 는 `AccessDenied`. 클라이언트가 코드로 분기하면 깨진다. (`test_same_s3_surface`)
- **오해**: SSE-C 는 어디서나 TLS 가 필요하다.
  **실제**: MinIO 만 강제한다. RustFS 는 HTTP 로 받는다(키가 평문으로 지나간다). (`test_differences_in_encryption_and_integrations`)

## 대응 테스트
- [tests/test_15_rustfs_comparison.py](../tests/test_15_rustfs_comparison.py) (`scripts/up.sh --profile rustfs` 가 없으면 skip)

## 참고
- RustFS: https://github.com/rustfs/rustfs , 문서 https://docs.rustfs.com/
- RustFS 환경 변수/SSE: https://docs.rustfs.com/installation/ , https://github.com/rustfs/rustfs/blob/main/docs/ (SSE-S3 마스터 키는 서버 오류 메시지로 확인)
- MinIO 아카이브 공지(00장): https://github.com/minio/minio
- xl.meta 포맷(01장): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/versioning/DESIGN.md
