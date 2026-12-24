# 08. 프로바이더와 Docker

**한 줄 요약**: 프로바이더는 `required_providers` 의 source(레지스트리 주소) + version(제약) 으로 고르고, 실제로 고른 버전과 해시는 `.terraform.lock.hcl` 이 고정한다. 같은 프로바이더를 여러 설정(`alias`)으로 쓰고 모듈에 넘길 수 있으며, 1.8 부터 프로바이더가 함수도 제공한다.

## 핵심 개념
- **source**: `<호스트>/<네임스페이스>/<이름>`, 호스트 생략 시 `registry.terraform.io`. hashicorp 가 아닌 네임스페이스(`kreuzwerker/docker`)는 반드시 적어야 한다. 모듈도 자기 `required_providers` 를 적는다(`terraform providers` 트리에 모듈별로 나온다).
- **version 제약**: `~> 4.7`(4.7 ≤ v < 5.0), `>= 1.0, < 2.0`, `= 2.9.0`. 제약은 "허용 범위", lock 파일은 "실제 선택".
- **lock 파일**: 프로바이더마다 `version`, `constraints`, `hashes`. `h1:` 은 **설치된 플랫폼 패키지의 디렉터리 해시**(플랫폼마다 하나), `zh:` 은 레지스트리가 공개한 **모든 플랫폼 zip 의 SHA256**. 다른 OS 팀원을 위해 `terraform providers lock -platform=darwin_arm64 ...` 로 h1 을 미리 추가한다.
- **제약과 lock 의 충돌**: 설정의 제약을 바꿨는데 lock 의 버전이 범위 밖이면 `init` 이 오류("locked provider ... does not match configuration"). `init -upgrade` 가 제약 안에서 가장 새 버전을 다시 골라 lock 을 갱신한다.
- **`provider` 블록과 `alias`**: 같은 프로바이더의 두 번째 설정은 `alias = "other"`, 리소스에서 `provider = docker.other`. 모듈에는 `providers = { docker = docker.other }` 로 넘기고, 모듈은 `configuration_aliases = [docker]` 로 "받는다" 고 선언한다. plan JSON 의 `provider_config_key` 에 `docker.other` 로 보이지만 state 의 `provider_name` 은 alias 없는 주소다.
- **프로바이더 함수** (1.8+): `provider::time::rfc3339_parse(...)`. `providers schema -json` 의 `functions` 에 목록이 있다.
- **Docker 프로바이더**: `docker_image`(`keep_locally = true` 면 destroy 때 이미지 유지), `docker_network`, `docker_container`(`ports { internal = 80 }` 만 주면 호스트 포트를 임의 배정 → `ports[0].external`, `networks_advanced`, `env`). 컨테이너를 밖에서 지우면 refresh 가 알아채 create 한다.

## 헷갈렸던 점 / 함정
- lock 파일에 h1 이 내 플랫폼 것만 있으면 다른 OS 에서 `init` 이 실패한다("doesn't match any of the checksums"). `providers lock` 으로 미리 넣거나, 그쪽에서 `init` 후 lock 을 커밋한다.
- `init -upgrade` 는 lock 을 바꾸는 명령이다. CI 에서는 `-upgrade` 없이 `init` 해야 "lock 과 설정이 어긋났다" 는 걸 잡는다.
- `provider` 블록이 있는 모듈은 `count`/`for_each` 를 못 쓴다. 모듈은 프로바이더를 **받기만** 하는 게 원칙.

## 오해 → 실제
- (예측 5개 모두 맞음: 제약 변경 시 lock 충돌과 `-upgrade`, `providers lock` 으로 h1 추가, alias 는 설정 쪽에만, 임의 호스트 포트, `keep_locally`)

## 대응 테스트
- [tests/test_08_providers.py](../tests/test_08_providers.py) / 실습 파일 [configs/08-providers](../configs/08-providers) (docker 가 없으면 skip)

## 참고
- 프로바이더 요구사항: https://developer.hashicorp.com/terraform/language/providers/requirements
- 프로바이더 설정/alias: https://developer.hashicorp.com/terraform/language/providers/configuration , 모듈에 넘기기: https://developer.hashicorp.com/terraform/language/modules/develop/providers
- lock 파일: https://developer.hashicorp.com/terraform/language/files/dependency-lock , `providers lock`: https://developer.hashicorp.com/terraform/cli/commands/providers/lock
- 프로바이더 함수: https://developer.hashicorp.com/terraform/language/functions#provider-defined-functions
- Docker 프로바이더: https://registry.terraform.io/providers/kreuzwerker/docker/latest/docs
