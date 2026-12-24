# 00. 환경 설정

**한 줄 요약**: Terraform 은 단일 바이너리 + 프로바이더 플러그인(별도 다운로드) 구조라서, 플러그인 캐시(`TF_PLUGIN_CACHE_DIR`)와 lock 파일(`.terraform.lock.hcl`)을 함께 써야 반복 실행이 빠르고 재현 가능하다.

## 핵심 개념
- **바이너리**: `releases.hashicorp.com` 의 zip 하나. `terraform version -json` 으로 버전/플랫폼을 기계 판독할 수 있고, 1.17 부터 `format_version` 필드가 붙는다 (README 설치 명령 참고, SHA256 검증 포함).
- **프로바이더는 플러그인**: `terraform init` 이 `required_providers` 를 보고 레지스트리에서 받아 `.terraform/providers/<host>/<ns>/<name>/<ver>/<os_arch>/` 에 둔다. 작업 디렉터리마다 받으면 느리므로 `TF_PLUGIN_CACHE_DIR` 를 지정하면 거기에 한 번 받고 작업 디렉터리에는 **심링크**를 건다 (`test_init_links_provider_from_plugin_cache`).
- **lock 파일 `.terraform.lock.hcl`**: init 이 고른 정확한 버전과 해시(`h1:` 패키지 해시, `zh:` zip 해시)를 기록한다. 커밋해야 다른 머신/다음 실행에서 같은 프로바이더를 쓴다. **lock 파일이 없으면 캐시에 같은 버전이 있어도 레지스트리에서 다시 받아 검증**한다 (1.4 부터, 캐시된 파일이 lock 의 해시 출처가 되는 걸 막기 위해). 그래서 이 레포는 `configs/*/.terraform.lock.hcl` 을 커밋한다.
- **`-chdir=DIR`**: 다른 디렉터리의 설정을 실행한다. `path.root`/`path.module` 은 그 디렉터리 기준(`.`) 이 되지만 `path.cwd` 는 **원래 셸의 cwd** 를 유지한다.
- **테스트 하네스** (`tests/conftest.py`): `configs/NN-*/` 을 `tmp_path` 로 복사(`.terraform/`, state 제외, lock 파일 포함)한 뒤 `terraform -chdir=<tmp>` 로 돌린다. `TF_IN_AUTOMATION=1`, `TF_INPUT=0`, `NO_COLOR=1` 을 넣고, `TF_VAR_*` 는 상속하지 않는다. 결과는 `show -json`/`output -json`/`state list` 로 읽어 assert 한다.

## 헷갈렸던 점 / 함정
- `TF_PLUGIN_CACHE_DIR` 디렉터리는 **미리 만들어 두어야** 한다. 없으면 조용히 캐시를 안 쓴다.
- 캐시만 두고 lock 파일을 gitignore 하면 매 실행마다 다운로드한다. 캐시 + lock 파일이 한 세트다. (lock 없이도 캐시를 쓰게 하려면 CLI 설정 `plugin_cache_may_break_dependency_lock_file = true` 가 있지만, 이름 그대로 lock 파일의 보증을 깨므로 쓰지 않는다.)
- `.terraform/` 안의 심링크는 절대 경로라서 작업 디렉터리를 복사하면 깨진다. 복사본에서는 `init` 을 다시 한다 (하네스가 `.terraform/` 을 복사 대상에서 빼는 이유).

## 오해 → 실제
- (예측 3개 모두 맞음: 캐시 심링크, lock 없으면 재다운로드, `path.cwd` 는 원래 cwd)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py) / 실습 파일 [configs/00-setup](../configs/00-setup)

## 참고
- 설치: https://developer.hashicorp.com/terraform/install
- 프로바이더 플러그인 캐시: https://developer.hashicorp.com/terraform/cli/config/config-file#provider-plugin-cache
- lock 파일: https://developer.hashicorp.com/terraform/language/files/dependency-lock
- `-chdir`: https://developer.hashicorp.com/terraform/cli/commands#switching-working-directory-with-chdir
- `path.*` 참조: https://developer.hashicorp.com/terraform/language/expressions/references#filesystem-and-workspace-info
