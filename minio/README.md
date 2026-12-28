# MinIO

한 줄 요약: **S3 API 호환 객체 저장소**. 버킷/키 아래에 불변 객체를 넣고 HTTP(S3 API) 로 읽는다. 데이터 레이크(Iceberg/Delta/Hudi/Parquet) 와 Trino/Spark/ClickHouse 같은 엔진이 "S3" 라고 부르는 자리를 온프레미스/로컬에서 채우는 대표 구현이라 배운다. 서버 쪽 개념(erasure coding, 버저닝, Object Lock, ILM, IAM/정책, 이벤트, 복제) 과 클라이언트 쪽 S3 동작(multipart, ETag, 조건부 요청, presigned URL) 을 함께 본다.

> **2026 년 기준 상황**: MinIO 커뮤니티 에디션(AGPLv3) 은 2025-10-15 릴리스를 끝으로 개발이 멈췄고 `minio/minio`·`minio/mc` 저장소는 2026 년에 아카이브됐다. 공식 Docker 이미지(Docker Hub/quay.io) 와 `dl.min.io` 바이너리는 내려갔고(410), 상용 **AIStor** 만 유지보수된다. 이 주제는 마지막 커뮤니티 릴리스를 **GitHub 태그 소스에서 직접 빌드**(`Dockerfile`) 해 배운다. Python SDK(`minio-py`) 는 아직 활성 저장소다. 2026 년에 보고된 CVE 는 커뮤니티 빌드에 패치되지 않았으므로 **학습 전용** 이고 운영에 쓰지 않는다. 대안 비교는 15장.

- 버전: 서버 `RELEASE.2025-10-15T17-29-55Z`(마지막 커뮤니티 릴리스, 소스 빌드), `mc RELEASE.2025-08-13T08-35-41Z`(마지막 릴리스, 같은 이미지 안), 클라이언트 `minio 7.2.20`(minio-py) + `boto3 1.45.8`, 14장 `pyarrow 27`/`duckdb 2.0`/`polars 2.2`/`pyiceberg 0.12`, 09장 `confluent-kafka 2.16`, 15장 비교 `rustfs/rustfs:1.1.0` (`pyproject.toml`/uv.lock 으로 고정), Python 3.12
- 서버 띄우기: `scripts/up.sh` (처음 한 번 `scripts/build-image.sh` 로 `learn-minio:<RELEASE>` 이미지를 소스에서 빌드, 2~5분). S3 `http://127.0.0.1:19600`, 콘솔(객체 브라우저만 남은 커뮤니티 콘솔) `http://127.0.0.1:19601`. 계정은 `.env`(`.env.example` 참고) 또는 기본 `learn`/`learn-minio-pw0`. 데이터는 바인드 마운트 `.minio/data`(gitignore, 컨테이너가 호스트 uid 로 돈다). 내리기: `scripts/down.sh`
- 프로필 (해당 장만 필요, 없으면 그 장 skip): `scripts/up.sh --profile ec`(10장 4 드라이브 `:19605`), `--profile cluster`(11장 4 노드 `:19610~19613`), `--profile site2`(06/12장 티어·복제 대상 `:19620`), `--profile tls`(08장 HTTPS 노드 `:19640`, 자체 서명 인증서는 `scripts/make-certs.sh` 가 `.minio/certs/` 에 만든다), `--profile rustfs`(15장 `:19630`)
- mc: 호스트에 설치하지 않고 컨테이너 안의 것을 쓴다. `docker exec learn-minio mc alias set local http://127.0.0.1:9000 learn learn-minio-pw0` 뒤 `docker exec learn-minio mc admin info local`
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 테스트는 `learn-` 접두어 + uuid 버킷을 만들고 끝나면 버전까지 지운다.
- 공식 문서(커뮤니티 문서는 내려가고 AIStor 문서로 리다이렉트된다): https://docs.min.io/community/minio-object-store/ (아카이브: https://github.com/minio/docs), S3 API: https://docs.aws.amazon.com/AmazonS3/latest/API/ , minio-py: https://minio-py.min.io/ , mc: https://github.com/minio/mc , 서버 소스: https://github.com/minio/minio/tree/RELEASE.2025-10-15T17-29-55Z

## 목차

네 묶음으로 간다. **S3 객체 모델** (00~03: 환경, 객체/디스크 레이아웃, 업로드·다운로드 경로, 복사·삭제·mc) → **데이터 보호 기능** (04~06: 버저닝, Object Lock, ILM/티어링) → **접근 제어와 이벤트** (07~09: IAM, 버킷 정책/STS/암호화, 이벤트 알림) → **분산·운영·연계** (10~15: erasure coding, 클러스터, 복제, 운영/모니터링, 데이터 엔지니어링 연계, RustFS 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: 소스 빌드와 단일 노드](notes/00-setup.md) | 커뮤니티 에디션 종료 상황(아카이브·이미지 삭제·410), Makefile 과 같은 플래그로 소스 빌드, `minio server` 기동/루트 계정/`.minio.sys`, 헬스 엔드포인트(live/ready/cluster 와 quorum 헤더), `mc alias`/`mc admin info`, minio-py 와 boto3 연결(path-style, region, 서명 오류 종류), 콘솔 | "S3 호환" 은 정확히 무엇이 같은가? | ✅ |
| 01 | [객체 모델과 디스크 레이아웃](notes/01-object-model.md) | 버킷/키/플랫 네임스페이스, prefix·delimiter 로 "폴더" 흉내(CommonPrefixes), 버킷 이름 규칙, 객체 = 데이터+메타데이터(Content-Type/`x-amz-meta-*`/태그), ETag=MD5, 덮어쓰기 원자성, `<bucket>/<key>/xl.meta`(xl-meta 로 디코딩), 작은 객체 인라인 vs `part.1`, 0 바이트 "폴더" 객체 | 폴더는 존재하나? ETag 는 항상 MD5 인가? | ✅ |
| 02 | [업로드·다운로드 경로](notes/02-upload-download.md) | 단일 PUT vs multipart(5MiB 최소 파트, ETag `-N`, 파트 목록/abort, 미완료 업로드 목록), SDK 의 자동 분할(part_size), 범위 GET(206), 조건부 GET(If-Match/If-None-Match → 304/412) 과 조건부 PUT(If-None-Match: * → 412), 체크섬(CRC32C/SHA256), presigned URL(GET/PUT, 만료 뒤 403), POST policy 업로드 | multipart 로 올린 객체의 ETag 는 왜 다른가? | ✅ |
| 03 | [복사·삭제·일괄 작업과 mc](notes/03-copy-delete-mc.md) | CopyObject(서버 측, 메타데이터 COPY/REPLACE, 5GiB 넘으면 compose), DeleteObjects(최대 1000, Quiet), 없는 키 삭제도 204, 목록 페이지네이션(MaxKeys/ContinuationToken/StartAfter, 사전순), `mc cp/mirror/rm --recursive`, `mc find/du/stat/tree`, `mc` 의 멱등 재실행 | 없는 객체를 지우면 404 인가? | ✅ |
| 04 | [버전 관리](notes/04-versioning.md) | 버저닝 Enabled/Suspended, VersionId, delete marker(DELETE 는 지우지 않는다), 특정 버전 GET/DELETE(영구 삭제), null 버전, `list_object_versions`(IsLatest), 접두어 제외(ExcludedPrefixes, MinIO 확장), 디스크의 버전 저장(xl.meta 안 Versions), 용량 | 버저닝 버킷에서 DELETE 하면 데이터가 사라지나? | ✅ |
| 05 | [Object Lock 과 보존(WORM)](notes/05-object-lock.md) | Object Lock 은 버킷 생성 시(버저닝 자동), 기본 보존 설정, GOVERNANCE vs COMPLIANCE, 보존 중 삭제/덮어쓰기(새 버전은 되고 버전 삭제는 거부), `x-amz-bypass-governance-retention` 권한, legal hold, 보존 연장만 가능, 보존 만료 뒤 삭제 | COMPLIANCE 는 루트도 못 지우나? | ✅ |
| 06 | [수명 주기(ILM) 와 티어링](notes/06-lifecycle-tiering.md) | Expiration(Days/Date), NoncurrentVersionExpiration(일수/보관 개수), ExpiredObjectDeleteMarker, AbortIncompleteMultipartUpload, 필터(Prefix/Tag/크기), 스캐너 주기(`MINIO_SCANNER_SPEED`), 원격 티어(`mc ilm tier add` → site2) 로 Transition 과 투명 읽기, `x-amz-storage-class`, 티어 쪽 객체 이름 | 만료 규칙은 즉시 지우나? | ✅ |
| 07 | [IAM: 사용자·그룹·정책·서비스 계정](notes/07-iam.md) | 루트 vs IAM 사용자, 정책 JSON(Action/Resource/Condition), 내장 정책(readonly/readwrite/diagnostics/consoleAdmin), 그룹, 평가 순서(명시 deny > allow > 기본 deny), 정책 변수(`${aws:username}`), 서비스 계정(인라인 정책은 부모와 교집합), 사용자 비활성화, `mc admin policy/user/group` | 서비스 계정에 넓은 정책을 주면 부모보다 커지나? | ✅ |
| 08 | [버킷 정책, 익명 접근, STS, 암호화](notes/08-bucket-policy-sts-sse.md) | 버킷 정책(Principal `*`, `mc anonymous`), 버킷 정책과 IAM 정책의 합집합, STS AssumeRole(임시 자격 증명, DurationSeconds, 세션 정책), SSE-C(클라이언트 키, 키 없이 GET 400), SSE-S3/SSE-KMS(`MINIO_KMS_SECRET_KEY`, 디스크엔 암호문), 암호화 객체 복사, 버킷 기본 암호화 | 익명 읽기 버킷은 목록도 익명인가? | ✅ |
| 09 | [버킷 이벤트 알림](notes/09-events.md) | webhook 타깃(`mc admin config set notify_webhook` + restart, ARN), `mc event add`(ObjectCreated/Removed, prefix/suffix 필터), 이벤트 payload(Records/s3 스키마, userMetadata, versionId, eventName 접미사), multipart/copy/delete 가 내는 이벤트 이름, Kafka 타깃(kafka 주제 브로커), 타깃 다운 시 큐잉(queue_dir) | DELETE 한 번에 이벤트는 몇 개인가? | ✅ |
| 10 | [Erasure coding: 단일 노드 다중 드라이브](notes/10-erasure-coding.md) | `server /data{1...4}`, erasure set/parity 기본값(EC:N), STANDARD/REDUCED_REDUNDANCY, 드라이브별 `xl.meta`+`part.1` 샤드, 드라이브 삭제 뒤에도 읽기(read quorum), 쓰기 quorum, `mc admin heal`, bitrot(샤드 변조 → 체크섬 검출·복구), `mc admin info` 드라이브 상태, 용량 계산 | 4 드라이브 중 2개를 잃어도 읽히나? | ✅ |
| 11 | [분산 클러스터: 노드 장애, heal, 확장](notes/11-distributed.md) | 4 노드×2 드라이브(`http://minio{1...4}/data{1...2}`), 같은 자격 증명/시계, 노드 1 kill → 읽기/쓰기 계속, 2 kill → 쓰기 실패(quorum) 와 읽기, 복귀 뒤 heal, 어느 노드로든 접속, 서버 풀 확장(재시작 필요) 와 `mc admin decommission`, rebalance | 노드 2개가 죽으면 무엇이 되고 무엇이 안 되나? | ✅ |
| 12 | [버킷 복제와 사이트 복제](notes/12-replication.md) | main ↔ site2, `mc replicate add`(버저닝 필수, 원격 ARN), `x-amz-replication-status`(PENDING/COMPLETED/REPLICA), delete marker/버전 삭제 복제 옵션, 기존 객체 복제(`mc replicate resync`), 양방향 active-active 와 충돌, 사이트 복제(`mc admin replicate add`: IAM/버킷/정책 동기화) | 복제된 객체를 원본에서 지우면 대상도 지워지나? | ✅ |
| 13 | [운영: 설정·모니터링·감사·쿼터](notes/13-operations.md) | `mc admin config get/set`(env vs config, 재시작 필요 여부), `mc admin service restart`, 헬스 체크(`/minio/health/*`), Prometheus 메트릭(v2 cluster/bucket, v3, `mc admin prometheus generate` 토큰), `mc admin trace`, 감사 로그 webhook(요청마다 JSON), 버킷 쿼터(hard), 사용량 집계와 스캐너 | 설정을 바꾸면 바로 반영되나? | ✅ |
| 13 | [운영: 설정·헬스·메트릭·감사·트레이스·쿼터](notes/13-operations.md) | [test_13_operations.py](tests/test_13_operations.py) (audit webhook 첫 실행 때 재시작) |
| 14 | [데이터 엔지니어링 연계](notes/14-data-engineering.md) | pyarrow `S3FileSystem`(endpoint_override) 로 parquet 읽고 쓰기, DuckDB httpfs(`CREATE SECRET`, `url_style=path`), polars `scan_parquet` storage_options, pyiceberg(SQL 카탈로그 + MinIO 웨어하우스) 쓰기/읽기와 메타데이터 파일 레이아웃, 파티션 디렉터리와 prefix 목록, Iceberg 커밋이 쓰는 조건부 PUT | 도구마다 path-style 설정은 어디에 두나? | ✅ |
| 15 | [RustFS 와 비교, 마이그레이션, 선택 기준](notes/15-rustfs-comparison.md) | 같은 테스트를 RustFS 1.1 에 돌려 차이 보기(버저닝/잠금/ILM/이벤트/정책/admin API/오류 코드), `mc mirror` 로 데이터 이전, S3 호환 표면 vs 운영 표면, AIStor 와 커뮤니티 종료 뒤 선택지(RustFS/Garage/SeaweedFS/Ceph RGW) | "S3 호환" 만 보면 충분한가? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경: 소스 빌드와 단일 노드](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [객체 모델과 디스크 레이아웃](notes/01-object-model.md) | [test_01_object_model.py](tests/test_01_object_model.py) |
| 02 | [업로드·다운로드 경로](notes/02-upload-download.md) | [test_02_upload_download.py](tests/test_02_upload_download.py) |
| 03 | [복사·삭제·일괄 작업과 mc](notes/03-copy-delete-mc.md) | [test_03_copy_delete_mc.py](tests/test_03_copy_delete_mc.py) |
| 04 | [버전 관리](notes/04-versioning.md) | [test_04_versioning.py](tests/test_04_versioning.py) |
| 05 | [Object Lock 과 보존(WORM)](notes/05-object-lock.md) | [test_05_object_lock.py](tests/test_05_object_lock.py) (보존 만료 대기 ~15초) |
| 06 | [수명 주기(ILM) 와 티어링](notes/06-lifecycle-tiering.md) | [test_06_lifecycle_tiering.py](tests/test_06_lifecycle_tiering.py) (스캐너 대기, 티어는 `--profile site2`) |
| 07 | [IAM: 사용자·그룹·정책·서비스 계정](notes/07-iam.md) | [test_07_iam.py](tests/test_07_iam.py) |
| 08 | [버킷 정책·STS·서버 측 암호화](notes/08-bucket-policy-sts-sse.md) | [test_08_bucket_policy_sts_sse.py](tests/test_08_bucket_policy_sts_sse.py) (SSE-C 는 `--profile tls`) |
| 09 | [이벤트 알림](notes/09-events.md) | [test_09_events.py](tests/test_09_events.py) (webhook 수신기는 bridge 게이트웨이에 바인딩, Kafka 는 kafka 주제 브로커 없으면 skip) |
| 10 | [Erasure Coding 과 드라이브 장애](notes/10-erasure-coding.md) | [test_10_erasure_coding.py](tests/test_10_erasure_coding.py) (`--profile ec`, 드라이브 권한 chmod) |
| 11 | [분산 클러스터: 노드 장애와 heal](notes/11-distributed.md) | [test_11_distributed.py](tests/test_11_distributed.py) (`--profile cluster`, 노드 kill/start) |
| 12 | [버킷 복제와 양방향 복제](notes/12-replication.md) | [test_12_replication.py](tests/test_12_replication.py) (`--profile site2`, site2 kill/start) |
| 13 | [운영: 설정·헬스·메트릭·감사·트레이스·쿼터](notes/13-operations.md) | [test_13_operations.py](tests/test_13_operations.py) (audit webhook 첫 실행 때 재시작) |
| 14 | [데이터 엔지니어링 연계](notes/14-data-engineering.md) | [test_14_data_engineering.py](tests/test_14_data_engineering.py) |
| 15 | [RustFS 와 비교](notes/15-rustfs-comparison.md) | [test_15_rustfs_comparison.py](tests/test_15_rustfs_comparison.py) (`--profile rustfs`) |
