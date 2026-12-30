# 08. TTL, 만료, eviction, stop-writes

**한 줄 요약**: 레코드마다 void-time(만료 시각) 이 있고 읽기는 그걸 보고 바로 2 를 준다. 실제 삭제는 **nsup** 스레드가 `nsup-period` 마다 인덱스를 돌며 한다. 저장소가 `evict-used-pct` 를 넘으면 같은 nsup 가 **void-time 이 가까운 레코드부터**(TTL 0 은 절대 아님) 지우는 것이 eviction 이고, `stop-writes-*` 를 넘으면 쓰기만 8 `ServerFull` 로 거부된다(읽기/삭제는 됨).

## 핵심 개념
- **TTL 주는 법** (`test_ttl_expiration_and_nsup`): write policy `{"ttl": N}`. 클라이언트 20 에서 `meta={"ttl"}` 는 **조용히 무시**된다. 특수값은 부호 없는 32비트: `TTL_NEVER_EXPIRE`(-1=4294967295), `TTL_DONT_UPDATE`(-2, 갱신해도 남은 TTL 유지), `TTL_NAMESPACE_DEFAULT`(0), `TTL_CLIENT_DEFAULT`(-3, 정책 기본). `operate([touch()])` 는 bin 없이 TTL 만 다시 건다. 셋 단위 `set-config … set=X;default-ttl=7` 이 네임스페이스 `default-ttl` 보다 우선. void-time 은 초 단위라 TTL 2 의 실제 수명은 2~3초.
- **만료와 nsup**: void-time 이 지나면 nsup 전이라도 `get` 은 `RecordNotFound(2)`. nsup(`nsup-period 5`) 가 돌면 `objects` 가 줄고 `expired_objects` 가 는다. 만료 뒤 다시 쓰면 gen 1 의 새 레코드. **`nsup-period 0`(기본!) 이면 TTL 쓰기 자체가 22 `Forbidden`**(`allow-ttl-without-nsup` 로 풀 수 있지만 테스트 전용) (`test_ttl_requires_nsup_and_set_stop_writes_count`).
- **read-touch (7.1)** (`test_read_touch_and_ttl_reductions`): read policy `read_touch_ttl_percent`(또는 네임스페이스/셋 `default-read-touch-ttl-pct`): 남은 수명이 그 % 아래로 떨어진 레코드를 읽으면 원래 TTL 로 다시 건다(응답의 ttl 은 touch 전 값). 캐시 패턴을 읽기만으로 유지. 100 이면 항상, -1(셋) 이면 절대 안 함.
- **apply-ttl-reductions (8.1)**: false 면 TTL 을 **줄이는** 쓰기는 bin 만 바꾸고 void-time 은 유지한다(늘리기는 됨). never-expire 로 바꾸는 것도 무시된다. 콜드 스타트 때 줄어든 TTL 의 옛 복사본이 되살아나는 좀비 방지용. 문서엔 enterprise 태그지만 CE 8.2 에서도 set-config 가 되고 동작한다.
- **eviction** (`test_eviction_and_stop_writes`): 네임스페이스 `evict-used-pct`(storage-engine, 기본 0=끔) 에 닿으면 `hwm_breached=true`, nsup 가 void-time 히스토그램(`evict-hist-buckets`) 으로 `evict_void_time` 을 정해 그보다 가까운 레코드를 지운다. 한 바퀴에 `evict-tenths-pct`(기본 5 = 0.5%) 까지. TTL 0 레코드(`non_expirable_objects`) 와 `disable-eviction=true` 셋은 제외. **대상 레코드를 전부 지워야 임계 아래가 되는 계산이면 안 지운다**(로그 `would evict all N records eligible - not evicting!`). 통계 `evicted_objects`(누적), `evict_ttl`.
- **stop-writes**: `stop-writes-used-pct`(기본 70)/`stop-writes-avail-pct`(5)/`stop-writes-sys-memory-pct`(90)/`indexes-memory-budget` 중 하나라도 넘으면 `stop_writes=true` → 생성/갱신/touch 가 8 `ServerFull`, 읽기·삭제·복제 쓰기는 된다. 셋 단위 `stop-writes-count` 는 레코드 수 상한으로 **새 레코드만** 22 `Forbidden`(갱신 허용), `stop-writes-size` 는 바이트.

## 헷갈렸던 점 / 함정
- **`set-config` 는 한 호출에 키 하나**: `a=1;b=2` 를 주면 응답은 ok 인데 첫 키만 바뀐다 (`test_set_config_applies_only_first_key`). 이걸 몰라서 mem 네임스페이스가 nsup-period 0 인 채로 남아 다음 실험이 22 로 죽었다. `conftest.set_config` 도 키마다 호출하도록 쓴다.
- 서버 기본 `nsup-period` 가 0 이라 설정 없이 TTL 을 쓰면 22 가 난다. 실습 설정은 `nsup-period 5`.
- `evicted_objects`/`expired_objects` 는 네임스페이스 누적이라 테스트는 차이로 본다. `evict_ttl` 은 버킷 경계라 정확히 떨어지지 않는다(50 개 목표 → 49~51).
- eviction 실험은 `evict-tenths-pct` 를 크게(500) 올려야 몇 초 안에 끝난다. 기본 0.5%/5초면 하루 걸린다.
- `data_used_pct` 는 정수라 임계 비교(`>=`) 가 거칠다. 12MB/512MB = 2% 에 `evict-used-pct=2` 로 바로 걸린다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `meta={"ttl": 2}` 로 TTL 을 준다(옛 예제).
  **실제**: 클라이언트 20 은 무시한다(TTL never). write policy `ttl`. (`test_ttl_expiration_and_nsup`)
- **오해**: `TTL_NEVER_EXPIRE` 는 -1 이다.
  **실제**: 4294967295(부호 없는 표현). get 의 `ttl` 도 그 값. (`test_ttl_expiration_and_nsup`)
- **오해**: `evict-used-pct` 를 넘으면 임계 아래가 될 때까지 무조건 지운다.
  **실제**: 대상 전부를 지워야 하면 지우지 않고 경고만 남긴다. `evict-tenths-pct` 한도도 있다. (`test_eviction_and_stop_writes`)
- **오해**: stop-writes 상태에선 삭제도 막힌다.
  **실제**: 삭제·읽기는 되고 touch 도 쓰기라 8. (`test_eviction_and_stop_writes`)
- **오해**: `apply-ttl-reductions=false` 에서 never-expire(-1) 는 TTL 을 늘리는 것이니 적용된다.
  **실제**: 무시된다(void-time 유지). (`test_read_touch_and_ttl_reductions`)
- **오해**: `set-config` 에 여러 키를 `;` 로 이어 줄 수 있다.
  **실제**: 첫 키만. (`test_set_config_applies_only_first_key`)

## 대응 테스트
- [tests/test_08_ttl_expiration_eviction.py](../tests/test_08_ttl_expiration_eviction.py)

## 참고
- 네임스페이스 데이터 보존(만료/eviction/stop-writes): https://aerospike.com/docs/database/manage/namespace/retention/
- 설정 레퍼런스(default-ttl, nsup-period, allow-ttl-without-nsup, apply-ttl-reductions, default-read-touch-ttl-pct, evict-*, stop-writes-*, 셋 disable-eviction/stop-writes-count): https://aerospike.com/docs/database/reference/config/
- 메트릭(expired_objects, evicted_objects, evict_ttl, hwm_breached, stop_writes): https://aerospike.com/docs/database/reference/metrics/
- Python write policy ttl / read policy read_touch_ttl_percent: https://aerospike-python-client.readthedocs.io/en/latest/client.html#write-policies
- 8.1 apply-ttl-reductions: https://aerospike.com/docs/database/release/8-1
