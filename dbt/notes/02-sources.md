# 02. sources 와 seeds

**한 줄 요약**: dbt 는 데이터를 적재하지 않는다. 바깥(EL 도구)이 적재한 테이블은 `sources.yml` 에 **선언**만 하고 `source('raw','events')` 로 참조하며, 예외적으로 아주 작은 정적 CSV 만 `seed` 로 dbt 가 직접 테이블로 만든다. 둘 다 모델처럼 DAG 의 시작점이 된다.

## 핵심 개념
- **seed**: `seeds/*.csv` → `dbt seed` 가 테이블로 적재 (`main.raw_orders`). 모델에서 `ref('raw_orders')` 로 참조. 국가 코드표, 매핑표 같은 수십~수백 행용이지 데이터 로딩 도구가 아니다 (CSV 가 git 에 들어간다).
  - 타입은 CSV 에서 **추론**된다. `01234` 는 `INTEGER 1234` 가 되어 앞 0 이 사라진다. `seeds/_seeds.yml` 의 `config: column_types: {postal_code: varchar}` 로 고정한다. 날짜/시각 문자열은 `DATE`/`TIMESTAMP` 로 추론된다.
  - 다시 `dbt seed` 하면 행이 쌓이지 않고 교체된다.
- **source**: `models/**/*.yml` 의 `sources:` 에 `name`(소스 묶음), `schema`, `tables` 를 선언. `source('raw','events')` → `"learn"."raw"."events"`. **dbt 는 이 테이블을 만들지 않는다**. 없으면 `dbt run` 이 Catalog Error 로 실패한다.
  - 이름을 한 곳에 모으는 이유: 원본 스키마가 바뀌면 yml 한 줄만 고친다, 문서/lineage 에 원본이 나온다, freshness 와 테스트(04장)를 걸 수 있다.
- **source freshness**: 테이블에 `loaded_at_field` 를 주고 `freshness: {warn_after, error_after}` 를 선언하면 `dbt source freshness` 가 `max(loaded_at_field)` 와 현재 시각의 차이(`age`, 초)로 `pass`/`warn`/`error` 를 판정한다. 결과는 `target/sources.json`. error 면 명령 자체가 실패(`success=False`)한다. 파이프라인 앞단에서 "원본이 아직 안 들어왔는데 변환을 돌리는" 사고를 막는 용도.
- **staging 관례**: 원본을 바로 쓰지 않고 `stg_<source>` 모델에서 이름/타입만 정리한 뒤 하류가 그것을 ref 한다. 원본 변경의 영향 범위가 stg 한 곳으로 좁아진다.

## 실습 순서
```bash
uv run pytest tests/test_02_sources.py -v
cd project && uv run dbt seed && uv run dbt show --inline "select * from raw_zip_inferred"   # 0 이 사라진 것 확인
uv run dbt source freshness     # raw.events 가 없으면 runtime error
```

## 헷갈렸던 점 / 함정
- seed 의 정수 추론 타입은 DuckDB 에서 `INTEGER` 다 (`BIGINT` 로 예측했었다). 어댑터마다 다르므로 중요한 열은 `column_types` 로 못 박는다.
- source 는 `ref()` 가 아니라 `source()` 로 참조한다. `ref('events')` 는 "모델 events 없음" 으로 파싱 단계에서 실패한다.
- seed 를 다시 적재할 때 **열 타입/열 구성이 바뀌면** 교체만으로는 안 되고 `dbt seed --full-refresh` 가 필요하다 (문서 기준, 이 장에서는 행 교체만 확인).
- 테스트 helper 가 dbt 보다 먼저 `duckdb.connect(path)` 로 파일을 열어 raw 테이블을 만들어도 괜찮았다. 01장의 충돌은 `read_only=True` 처럼 **설정이 다를 때**만 난다.

## 오해 → 실제 (테스트로 확인)
- **오해**: seed 의 `01234` 는 CSV 그대로 문자열로 들어간다.
  **실제**: `INTEGER 1234` 로 들어간다. `column_types` 를 준 seed 만 `VARCHAR '01234'`. (`test_seed_type_inference_drops_leading_zeros_unless_column_types_is_set`)
- **오해**: `source()` 를 선언하면 dbt 가 빈 테이블이라도 만들어 준다.
  **실제**: 아무것도 만들지 않는다. 테이블이 없으면 그 모델만 `error`, 바깥에서 만들어 주면 바로 성공. (`test_source_is_only_a_declaration_so_run_fails_until_someone_loads_it`)
- **오해**: freshness 는 데이터가 오래됐는지 알려줄 뿐 명령은 성공한다.
  **실제**: `error_after` 를 넘기면 `success=False`. warn 은 성공. (`test_source_freshness_compares_max_loaded_at_with_now`)

## 스스로 답해볼 질문
1. 원본 테이블이 매일 수백만 행씩 늘면 `stg_events` 를 매번 view/table 로 다시 만드는 비용은? (03장 incremental)
2. 원본에 `event_id` 중복이 들어왔을 때 어디서 잡나? (04장 source 테스트)

## 대응 테스트
- [tests/test_02_sources.py](../tests/test_02_sources.py)

## 참고
- Sources: https://docs.getdbt.com/docs/build/sources
- Seeds: https://docs.getdbt.com/docs/build/seeds
- Source freshness: https://docs.getdbt.com/reference/resource-properties/freshness
- seed column_types: https://docs.getdbt.com/reference/resource-configs/column_types
