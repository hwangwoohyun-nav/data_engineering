# Terraform

한 줄 요약: Terraform 1.17 로 "원하는 상태를 선언하면 도구가 현재 상태와의 차이(plan)를 계산해 맞춘다(apply)" 는 IaC 모델을 배운다. 클라우드 계정 없이 **로컬 프로바이더(local/random) → Docker → Kubernetes(kind) → AWS(moto 서버)** 순으로 진짜 리소스에 가까워진다.

- 버전: Terraform **1.17.3** (`~/.local/bin/terraform`), Python 3.12 + pytest (`pyproject.toml`, uv.lock 으로 고정). 프로바이더 버전은 각 `configs/NN-*/.terraform.lock.hcl` 에 고정.
- 설치: 
  ```bash
  V=1.17.3; cd /tmp && curl -sSO https://releases.hashicorp.com/terraform/$V/terraform_${V}_linux_amd64.zip \
    && curl -sSO https://releases.hashicorp.com/terraform/$V/terraform_${V}_SHA256SUMS \
    && grep linux_amd64.zip terraform_${V}_SHA256SUMS | sha256sum -c - \
    && unzip -oq terraform_${V}_linux_amd64.zip && install -m 755 terraform ~/.local/bin/terraform
  ```
- 테스트: `uv sync && uv run pytest` (terraform 이 없으면 전체 skip, docker/kind 가 없으면 해당 장만 skip). AWS 가 필요한 장(07/11/13)은 `moto[server]`(pyproject) 를 테스트가 띄운다 — LocalStack `latest` 는 2026.12 부터 라이선스 토큰이 필요해 쓰지 않는다.
- 수동 실습: `cd configs/01-workflow && terraform init && terraform plan && terraform apply` (산출물 `.terraform/`, `*.tfstate` 는 gitignore)
- 공식 문서: https://developer.hashicorp.com/terraform/docs , 언어: https://developer.hashicorp.com/terraform/language , CLI: https://developer.hashicorp.com/terraform/cli , 레지스트리: https://registry.terraform.io/

## 목차

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경 설정](notes/00-setup.md) | 바이너리 설치/버전, `TF_PLUGIN_CACHE_DIR` 플러그인 캐시, `-chdir`, 테스트 하네스(configs 를 tmp 로 복사해 실행, lock 파일 커밋) | 테스트가 레포와 네트워크를 어떻게 아끼나? | ✅ |
| 01 | [핵심 워크플로](notes/01-workflow.md) | init/plan/apply/destroy, HCL 블록 구조, `local_file`+`random_pet`, 상태 파일 구조, 두 번째 apply 는 no-op, `show -json`, `plan -detailed-exitcode` | apply 를 두 번 하면 무슨 일이 생기나? | ✅ |
| 02 | [변수 / 출력 / locals](notes/02-variables.md) | 타입 제약·default·nullable·validation, 값의 우선순위(`-var` > `-var-file` > `*.auto.tfvars` > `terraform.tfvars` > `TF_VAR_`), sensitive, output 의 type(1.15)·deprecated(1.15), locals | 같은 변수를 네 곳에 두면 누가 이기나? | ✅ |
| 03 | [의존성과 lifecycle](notes/03-lifecycle.md) | 암묵/명시(`depends_on`) 의존성, `graph -format=mermaid`, `create_before_destroy`, `prevent_destroy`, `destroy = false`(1.16), `ignore_changes`, `replace_triggered_by`, `-replace`, `terraform_data` | 값을 참조하지 않는 두 리소스의 순서는 어떻게 정하나? | ✅ |
| 04 | [표현식 / 함수 / 반복](notes/04-expressions.md) | `count` vs `for_each`, for 표현식, splat, `dynamic` 블록, 조건식, 함수(`templatefile`/`jsonencode`/`merge`/`try`/`convert` 1.15), `terraform console` | `count` 목록에서 가운데 원소를 지우면? | ✅ |
| 05 | [모듈](notes/05-modules.md) | 로컬 모듈 작성, 입력/출력, `module` 의 `for_each`, 모듈 간 값 전달, `moved` 블록으로 리팩터링, 레지스트리 모듈 소스/버전 | 리소스를 모듈 안으로 옮기면 재생성되나? | ✅ |
| 06 | [상태 관리](notes/06-state.md) | `state list/show/mv/rm/pull`, `import` 블록(+`-generate-config-out`), `removed` 블록, drift 와 `-refresh-only`, `-refresh=false`/`-minimal-refresh`(1.17), `taint` vs `-replace`, 상태 잠금 | 밖에서 지워진 리소스를 terraform 은 어떻게 알아채나? | ✅ |
| 07 | [백엔드와 원격 상태](notes/07-backend.md) | local vs `s3` 백엔드(moto), `use_lockfile` 잠금, workspace(`list -json`), `terraform_remote_state`, `init -migrate-state`/`-reconfigure`, `-backend-config` | 백엔드를 바꾸면 state 는 따라오나? | ✅ |
| 08 | [프로바이더와 Docker](notes/08-providers.md) | `required_providers` source/version 제약, `.terraform.lock.hcl`(h1/zh 해시, `providers lock`), `alias` 다중 설정, `init -upgrade`, Docker 프로바이더로 이미지/네트워크/컨테이너 | lock 파일은 무엇을 고정하고 무엇을 안 하나? | ✅ |
| 09 | [Kubernetes / Helm 프로바이더](notes/09-kubernetes.md) | kind-learn 에 namespace/configmap/deployment/service, `kubernetes_manifest`, `helm_release`, 밖에서 바꾼 값(drift) 되돌리기, destroy | `kubectl apply` 와 무엇이 다른가? | ✅ |
| 10 | [검증과 테스트](notes/10-testing.md) | `fmt -check`/`validate`, `precondition`/`postcondition`, `check` 블록, `terraform test`(`.tftest.hcl` run/assert/`expect_failures`/`command = plan`/`mock_provider`/`override_resource`), JUnit 출력 | 테스트가 실제 리소스를 만드나? | ✅ |
| 11 | [AWS 프로바이더 (moto)](notes/11-aws.md) | `AWS_ENDPOINT_URL`/`skip_*` 설정, S3 버킷·버전관리·정책, `aws_s3_object`, IAM, SQS, data source, 리소스 간 참조로 데이터 파이프라인 인프라 | 실제 AWS 와 mock 은 어디까지 같은가? | ✅ |
| 12 | [운영 패턴](notes/12-operations.md) | 환경 분리(디렉터리 vs workspace vs tfvars), plan 파일(`-out` → `apply tfplan`), `-detailed-exitcode`, `-target`, `-parallelism`, `TF_IN_AUTOMATION`/`-input=false`, `TF_LOG`, 민감값이 state 에 남는 문제 | CI 에서 plan 과 apply 를 분리하려면? | ✅ |
| 13 | [최신 기능](notes/13-modern.md) | `ephemeral` 리소스/변수(1.10), write-only 인자(1.11), `terraform_data` `store`(1.16), list 리소스와 `terraform query`(1.14), `action` 블록(1.14) | state 에 남지 않는 값은 무엇인가? | ✅ |

## 노트

| 번호 | 노트 | 실습 파일 | 테스트 |
|---|---|---|---|
| 00 | [환경 설정](notes/00-setup.md) | [configs/00-setup](configs/00-setup) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [핵심 워크플로](notes/01-workflow.md) | [configs/01-workflow](configs/01-workflow) | [test_01_workflow.py](tests/test_01_workflow.py) |
| 02 | [변수 / 출력 / locals](notes/02-variables.md) | [configs/02-variables](configs/02-variables) | [test_02_variables.py](tests/test_02_variables.py) |
| 03 | [의존성과 lifecycle](notes/03-lifecycle.md) | [configs/03-lifecycle](configs/03-lifecycle) | [test_03_lifecycle.py](tests/test_03_lifecycle.py) |
| 04 | [표현식 / 함수 / 반복](notes/04-expressions.md) | [configs/04-expressions](configs/04-expressions) | [test_04_expressions.py](tests/test_04_expressions.py) |
| 05 | [모듈](notes/05-modules.md) | [configs/05-modules](configs/05-modules) | [test_05_modules.py](tests/test_05_modules.py) |
| 06 | [상태 관리](notes/06-state.md) | [configs/06-state](configs/06-state) | [test_06_state.py](tests/test_06_state.py) |
| 07 | [백엔드와 원격 상태](notes/07-backend.md) | [configs/07-backend](configs/07-backend) | [test_07_backend.py](tests/test_07_backend.py) |
| 08 | [프로바이더와 Docker](notes/08-providers.md) | [configs/08-providers](configs/08-providers) | [test_08_providers.py](tests/test_08_providers.py) |
| 09 | [Kubernetes / Helm 프로바이더](notes/09-kubernetes.md) | [configs/09-kubernetes](configs/09-kubernetes) | [test_09_kubernetes.py](tests/test_09_kubernetes.py) |
| 10 | [검증과 테스트](notes/10-testing.md) | [configs/10-testing](configs/10-testing) | [test_10_testing.py](tests/test_10_testing.py) |
| 11 | [AWS 프로바이더 (moto)](notes/11-aws.md) | [configs/11-aws](configs/11-aws) | [test_11_aws.py](tests/test_11_aws.py) |
| 12 | [운영 패턴](notes/12-operations.md) | [configs/12-operations](configs/12-operations) | [test_12_operations.py](tests/test_12_operations.py) |
| 13 | [최신 기능](notes/13-modern.md) | [configs/13-modern](configs/13-modern) | [test_13_modern.py](tests/test_13_modern.py) |
