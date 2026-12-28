# 13. Asset 과 @materialize (데이터 계보)

**한 줄 요약**: `@materialize("s3://…")` 는 "이 태스크가 그 자산을 만든다" 는 선언이고, 태스크 그래프/`asset_deps` 로 상류 자산이 추론되어 **자산 이벤트**(`prefect.asset.materialization.succeeded|failed`, `prefect.asset.referenced`) 로 남는다. 셀프호스트 서버엔 자산 API 가 없고 이벤트만 있다 (자산 화면/건강 상태는 Cloud).

## 핵심 개념
- **Asset**: `Asset(key, properties=AssetProperties(name, description, owners, url))`. key 는 **`scheme://` 가 있는 URI** 여야 하고(없으면 `Key must be a valid URI`), 공백·`#`·`?`·`&`·`%`·따옴표·괄호·`|`·`\`·`^`·백틱·제어문자 금지, 512자 제한. frozen 이고 key 로 해시/비교된다. scheme 으로 묶이고 경로로 계층이 생긴다(UI).
- **`@materialize(*assets, by=None, **task_kwargs)`** → `MaterializingTask`(Task 하위: retries/cache/submit 다 됨). `.assets`, `.asset_deps`, `.materialized_by`. 자산 없이 쓰면 TypeError. `with_options(assets=[…], asset_deps=[…])` 로 런타임에 키를 바꾼다(환경/날짜 파티션).
- **의존 추론**: 태스크 런의 `task_inputs`(인자로 넘긴 결과/future) 를 따라 상류 태스크의 자산을 모은다. 일반 `@task` 를 거쳐도 전파된다(일반 태스크는 자기 상류 자산을 그대로 하류에 넘긴다). `asset_deps=[…]` 는 명시 상류(외부 시스템, 다른 플로우의 자산). `@task(asset_deps=…)` 도 된다.
- **이벤트 규칙**(task 종료 상태 기준, `AssetContext.emit_events`):
  - Completed → 상류 자산마다 `prefect.asset.referenced`, 하류 자산마다 `prefect.asset.materialization.succeeded`
  - Failed → `…materialization.failed` + 상류 `referenced` (실패해도 참조는 남는다)
  - Cached → 아무 것도 없음. 재시도 중(AwaitingRetry/Retrying) 도 없음 → 최종 상태 이벤트 하나만.
  - resource: `prefect.resource.id`=key, properties 는 `prefect.resource.name`, `prefect.asset.description`, `prefect.asset.url`, `prefect.asset.owners`(JSON 문자열). related: 상류 자산(role `asset`), `by`(role `asset-materialized-by`, id 가 "dbt" 같은 문자열), 그리고 이벤트 워커가 붙이는 task-run/flow-run/flow.
  - 자산 여러 개를 한 데코레이터에 주면 각각 이벤트가 난다(payload 는 자산별).
- **런타임 메타데이터**: 태스크 안에서 `asset.add_metadata({...})` / `add_asset_metadata(key, {...})` → materialization 이벤트 `payload`. 여러 번 부르면 dict merge(같은 키 덮어씀). 그 `@materialize` 의 자산이 아닌 키면 ValueError, 태스크 밖이면 RuntimeError.
- 조회: `POST /events/filter` 에 `event.prefix=["prefect.asset."]`, `resource.id_prefix=[…]`.

## 헷갈렸던 점 / 함정
- 이벤트 저장은 비동기라 테스트는 `wait_for`. 키를 실행마다 유니크하게 만들어야 이전 실행 이벤트와 섞이지 않는다.
- 플로우가 Failed 상태를 반환하면 플로우도 Failed 가 되고 `flow()` 호출이 예외를 던진다 → `return_state=True`.
- 캐시된 런은 이벤트가 없으므로 "최근 materialization" 으로 신선도를 판단하면 캐시 히트가 보이지 않는다.

## 오해 → 실제
- **오해**: 키의 scheme 은 검사하지 않는다(`"not-a-uri"` 허용).
  **실제**: `scheme://` 가 없으면 `Key must be a valid URI` (`test_asset_key_rules`).

## 대응 테스트
- [tests/test_13_assets.py](../tests/test_13_assets.py), 플로우 [flows/13_assets.py](../flows/13_assets.py)

## 참고
- Assets 개념: https://docs.prefect.io/v3/concepts/assets
- 사용법: https://docs.prefect.io/v3/how-to-guides/workflows/assets
- 메타데이터: https://docs.prefect.io/v3/advanced/assets
