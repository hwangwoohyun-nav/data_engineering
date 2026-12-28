# 00. 환경: 소스 빌드와 단일 노드

**한 줄 요약**: MinIO 는 S3 API 를 말하는 객체 저장소 서버 하나(`minio server <드라이브…>`) 다. 커뮤니티 에디션은 2025-10-15 릴리스에서 멈췄고 공식 바이너리/이미지는 모두 내려갔으므로 GitHub 태그를 **공식 Makefile 과 같은 플래그로 직접 빌드** 해 쓴다. 단일 드라이브도 요즘은 FS 모드가 아니라 **erasure 백엔드(xl-single, 패리티 0)** 이고, 객체마다 `xl.meta` 가 생긴다. 클라이언트는 minio-py(`Minio`), boto3, 컨테이너 안의 `mc` 셋으로 같은 서버를 본다.

## 핵심 개념
- **커뮤니티 에디션의 상태(2026-12 기준)**: `minio/minio` 저장소는 아카이브(마지막 릴리스 `RELEASE.2025-10-15T17-29-55Z`, 커밋 `9e49d5e7…`), `minio/mc` 도 아카이브(마지막 `RELEASE.2025-08-13T08-35-41Z`). `dl.min.io` 는 410 Gone, Docker Hub `minio/minio`·quay.io 는 pull 거부. GitHub 릴리스엔 서버 바이너리가 애초에 없었고(mc 만 있다), 소스 태그는 남아 있다. 그래서 `Dockerfile` 이 `golang:1.24-bookworm` 에서 `git clone --branch <태그>` 후 `go build -tags kqueue -trimpath -ldflags "$(go run buildscripts/gen-ldflags.go <시각>)"` 로 빌드한다. `MINIO_RELEASE=RELEASE` 환경 변수를 줘야 버전 문자열이 `DEVELOPMENT.…` 가 아니라 `RELEASE.…` 가 된다 (`test_versions_are_pinned`). `docs/debugging/xl-meta` 도 같이 빌드해 두면 디스크의 `xl.meta` 를 JSON 으로 읽을 수 있다 (01장).
- **서버 기동**: `minio server /data --console-address :9001`. 루트 계정은 `MINIO_ROOT_USER/PASSWORD`(비밀번호 8자 이상). 데이터 디렉터리 최상위에 버킷 디렉터리가 생기고, 시스템 메타데이터는 `.minio.sys/`(`format.json`, `buckets/<bucket>/.metadata.bin`, `config/`, `multipart/`, `tmp/`) 에 둔다 (`test_single_drive_is_still_erasure_backend`, `test_sdk_boto3_mc_see_the_same_bucket`). 컨테이너는 호스트 uid 로 돌려(`user:`) 바인드 마운트 `.minio/data` 를 호스트에서 그대로 읽고 지운다. HOME 이 없으면 뜨지 않으므로 `HOME=/tmp`.
- **xl-single**: `format.json` 의 `"format":"xl-single"`, `mc admin info` 의 `backendType: Erasure`, 세트 1개·드라이브 1개·`standardSCParity 0`(EC:0). 즉 단일 드라이브도 erasure 코드 경로를 그대로 타되 패리티가 0 이다. 2022 년 이전의 "FS 모드" 는 없어졌다 (버저닝/Object Lock/ILM 이 단일 드라이브에서도 되는 이유).
- **헬스 엔드포인트**(인증 없음, 본문 없음): `/minio/health/live`(프로세스), `/minio/health/ready`(요청 가능), `/minio/health/cluster`(쓰기 quorum 충족, 헤더 `X-Minio-Write-Quorum`), `/minio/health/cluster/read`(`X-Minio-Read-Quorum`). 단일 드라이브는 둘 다 1 (`test_health_endpoints`). compose healthcheck 는 live 를 쓴다.
- **포트 둘**: S3 API(9000 → 호스트 19600) 와 콘솔(9001 → 19601). 커뮤니티 콘솔은 2025-05 이후 객체 브라우저만 남았다(관리 기능은 `mc admin`). S3 포트의 `/` 를 브라우저로 열면 익명 ListBuckets 라 `403 AccessDenied` XML 이 온다 (`test_console_is_separate_port`).
- **인증 오류의 종류**: 비밀번호가 틀리면 `SignatureDoesNotMatch`, access key 자체가 없으면 `InvalidAccessKeyId`(둘 다 403). 루트 계정은 IAM 사용자 목록(`mc admin user list`) 에 나오지 않는다 (`test_root_credentials_and_signature_errors`). minio-py 는 `S3Error.code`, boto3 는 `ClientError.response["Error"]["Code"]` 로 같은 코드를 준다.
- **region 은 느슨하다**: `region name` 설정이 비어 있으면 GetBucketLocation 은 빈 `LocationConstraint`(= us-east-1) 를 주고, minio-py 는 region 을 안 주면 이 호출로 알아낸다. 다른 region(eu-west-1) 으로 SigV4 서명해도, SigV2 로 서명해도 받아 준다 (`test_region_is_lenient_without_config`). AWS 라면 각각 `AuthorizationHeaderMalformed`/거부다. "S3 호환" 은 **API 표면** 의 호환이지 서버 정책(region 검증, 기본값) 까지 같지는 않다.
- **클라이언트 셋**: minio-py `Minio("host:port", access_key, secret_key, secure=False)` 는 고수준(스트림 업로드/자동 multipart), boto3 는 S3 API 전체 표면(조건부 요청, Object Lock, 정책, STS). endpoint 가 IP 라 boto3 는 자동으로 path-style 을 쓰지만 명시적으로 `s3={"addressing_style": "path"}` 를 둔다(virtual-host 는 `MINIO_DOMAIN` 이 필요). `mc` 는 호스트에 설치하지 않고 컨테이너 안의 것을 `docker exec … mc --json` 으로 돌려 JSON 라인을 파싱한다 (`conftest.mc`, alias `local` = 자기 자신 `http://127.0.0.1:9000`). `mc admin config get <subsystem>` 은 `{"config":[{"subSystem":…,"kv":[{key,value}…]}]}` 구조 (`conftest.config_get`).
- **api 설정 기본값** (`test_api_config_defaults`): `root_access=on`(루트의 API 접근, 끄면 IAM 만), `list_quorum=strict`, `requests_max=0`(자동), `stale_uploads_expiry=24h`(미완료 multipart 정리, 02장), `object_max_versions`(사실상 무제한, 04장).

## 실습 순서
```bash
cd minio
scripts/build-image.sh                       # 소스 빌드 (처음 한 번, 2~5분) → learn-minio:RELEASE.2025-10-15T17-29-55Z
scripts/up.sh                                # 단일 노드 (healthcheck 통과까지 대기)
uv sync && uv run pytest tests/test_00_setup.py -v
docker exec learn-minio mc alias set local http://127.0.0.1:9000 learn learn-minio-pw0
docker exec learn-minio mc admin info local
open http://127.0.0.1:19601                  # 콘솔(객체 브라우저) learn / learn-minio-pw0
cat .minio/data/.minio.sys/format.json
scripts/down.sh                              # 컨테이너 + 데이터 삭제
```

## 헷갈렸던 점 / 함정
- `MINIO_KMS_SECRET_KEY` 는 `<이름>:<base64 32바이트>` 다. 34바이트를 넣으면 `FATAL Failed to connect to KMS: kms: invalid key length 34` 로 뜨지 않는다. 정적 키라도 `mc admin info` 의 `kmsStatus` 는 `online`.
- `docker compose up` 이 바인드 마운트 디렉터리를 root 로 만들면 host uid 로 도는 컨테이너가 못 쓴다. `scripts/up.sh` 가 먼저 `mkdir` 한다.
- `mc --json admin info` 처럼 `--json` 은 전역 옵션이라 서브커맨드 **앞** 에 둔다. `mc --version` 은 `--json` 을 줘도 텍스트다. `mc ls` 가 빈 결과면 출력 없이 exit 0.
- `mc admin config get local storage_class` 는 `unknown subsystem` 이다 — 단일 드라이브는 storage_class 서브시스템이 없다 (10장 4 드라이브에서 본다).
- 공식 문서 사이트(min.io/docs) 는 AIStor 문서로 바뀌어 커뮤니티 기능 설명이 섞여 있다. 아래 참고의 GitHub `minio/docs` 아카이브와 소스 태그가 기준이다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 다른 region(eu-west-1) 으로 SigV4 서명하면 AWS 처럼 `AuthorizationHeaderMalformed` 로 거부된다.
  **실제**: `region name` 이 비어 있으면 어떤 region 서명도, SigV2 도 받아 준다. region 을 설정해야 검증한다. (`test_region_is_lenient_without_config`)
- **오해**: `mc admin config get --json` 은 `key=value` 문자열 한 줄을 준다.
  **실제**: `config[].kv[]` 의 key/value 객체 목록이다 (텍스트 모드만 `api requests_max=0 …` 형식). (`test_api_config_defaults`, `conftest.config_get`)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 서버 소스(마지막 커뮤니티 태그): https://github.com/minio/minio/tree/RELEASE.2025-10-15T17-29-55Z (Makefile `build`, `buildscripts/gen-ldflags.go`, `docs/debugging/xl-meta`)
- mc 소스: https://github.com/minio/mc/tree/RELEASE.2025-08-13T08-35-41Z
- 커뮤니티 문서 아카이브: https://github.com/minio/docs , 현재 문서(AIStor): https://docs.min.io/
- 헬스 체크: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/metrics/healthcheck/README.md
- 환경 변수/설정(`mc admin config`): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/config/README.md
- minio-py API: https://minio-py.min.io/ , boto3 S3: https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html
- 콘솔 관리 기능 제거(2025-05): https://www.blocksandfiles.com/ai-ml/2025/06/19/minio-users-complain-after-admin-ui-removed-from-community-edition/1610856
