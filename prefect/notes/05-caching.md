# 05. 캐싱: cache_policy, 키, 만료, 격리

**한 줄 요약**: 캐시 키 = 결과 파일 이름. 태스크가 시작할 때 정책으로 키를 계산해 결과 저장소에 그 파일이 있으면(만료 전) 실행하지 않고 읽어 `Cached` 상태가 된다. 그래서 캐시는 **결과 영속화가 켜져 있을 때만** 동작한다.

## 핵심 개념

### 정책(`prefect.cache_policies`)
| 정책 | 키 재료 |
|---|---|
| `DEFAULT` = `INPUTS + TASK_SOURCE + RUN_ID` | 입력 + 태스크 소스 줄 + flow run id(없으면 task run id). 같은 flow run 안에서 같은 입력의 두 번째 호출만 캐시 |
| `INPUTS` | 입력만. flow run 이 달라도, **세션/프로세스가 달라도** 같은 입력이면 캐시. `INPUTS - "debug"` 로 특정 파라미터 제외 |
| `TASK_SOURCE` | 태스크 함수의 소스 줄(`def` 줄 포함 → 함수 이름이 다르면 다른 키, `with_options(name=)` 는 무관) |
| `FLOW_PARAMETERS` | 부모 플로우의 파라미터 |
| `RUN_ID` | flow run id |
| `NO_CACHE` | 키 None → 캐시도 영속화도 안 함 (영속화 기본값이 켜져 있어도) |
| `cache_key_fn=f(context, parameters) -> str` (`CacheKeyFnPolicy`) | 돌려준 문자열이 곧 키. 다른 태스크와도 공유된다 |
- 정책은 `+` 로 합치고(`CompoundCachePolicy`), `policy.compute_key(task_ctx, inputs, flow_parameters)` 로 직접 계산해 볼 수 있다.
- `cache_policy` 를 주면 영속화가 켜지지만 `persist_result=False` 가 있으면 캐시는 없다.

### 만료, 갱신
- `cache_expiration=timedelta(...)`: 결과 레코드에 만료 시각을 같이 저장(상태 `data.expiration`). 같은 키를 쓰는 다른 태스크에도 적용.
- `refresh_cache=True`: 항상 실행하고 캐시를 덮어쓴다. `PREFECT_TASKS_REFRESH_CACHE=true` 는 전체 기본을 갱신으로 바꾸고, 그때 `refresh_cache=False` 인 태스크는 읽기만 한다.

### 저장과 격리
- 기본은 결과 파일 자체가 캐시 레코드다. `policy.configure(key_storage=dir|block)` 면 캐시 레코드(결과 위치 메타데이터) 를 따로 두고 결과 파일엔 값만 쓴다. 여러 머신이 공유하려면 S3 같은 블록.
- `isolation_level`: 기본 `READ_COMMITTED` 는 같은 키의 실행이 동시에 여러 개 돌 수 있다(둘 다 Completed). `SERIALIZABLE` + `lock_manager`(스레드 `MemoryLockManager`, 프로세스 `FileSystemLockManager`, 분산 `RedisLockManager`) 면 하나만 돌고 나머지는 Cached.
- 여러 태스크의 캐시를 "모두 또는 전무" 로 쓰려면 트랜잭션(08장).

## 헷갈렸던 점 / 함정
- `INPUTS` 정책 캐시는 로컬 저장소 파일이라 **테스트 세션을 넘어 살아남는다**. 같은 입력(`x=1`) 으로 다시 돌리면 첫 호출부터 Cached 가 돼 "실행 횟수" 단정이 깨진다 → 테스트는 시각 기반 입력값을 쓴다.
- `INPUTS` 는 태스크가 달라도 입력만 같으면 키가 같다(격리 테스트에서 READ_COMMITTED 태스크와 SERIALIZABLE 태스크가 캐시를 공유해 버렸다). 태스크별로 나누려면 `+ TASK_SOURCE`.
- task run 레코드의 `cache_key`/`cache_expiration` 필드는 3.x 에서 채워지지 않는다(None). 키는 상태 `data.storage_key` 의 파일 이름으로 본다.
- 캐시 히트 task run 은 miss 와 같은 `storage_key` 를 가리킨다.

## 오해 → 실제
- **오해**: `TASK_SOURCE` 는 함수 본문만 봐서 이름만 다른 두 태스크는 같은 키다.
  **실제**: `def` 줄까지 소스라 함수 이름이 다르면 다른 키. 태스크 `name` 옵션은 영향 없음 (`test_compute_keys_directly`).
- **오해**: task run 의 `cache_key` 필드에 키가 기록된다.
  **실제**: None 이다 (`test_cache_key_is_the_result_filename`).
- **오해**: 격리 테스트에서 두 태스크에 같은 `x=1` 을 줘도 서로 독립이다.
  **실제**: `INPUTS` 키가 같아 두 번째 태스크가 첫 태스크의 캐시를 읽었다 (`test_isolation_levels`, 입력을 분리해 고쳤다).

## 대응 테스트
- [tests/test_05_caching.py](../tests/test_05_caching.py), 플로우 정의 [flows/05_caching.py](../flows/05_caching.py)

## 참고
- Caching 개념: https://docs.prefect.io/v3/concepts/caching
- 캐시 커스터마이즈(key_storage/격리/트랜잭션): https://docs.prefect.io/v3/advanced/caching
- How-to: https://docs.prefect.io/v3/how-to-guides/workflows/cache-workflow-steps
