# 12. 문서와 메타데이터: description, docs generate, persist_docs, exposures

**한 줄 요약**: dbt 문서는 코드와 같은 파일(yml 의 `description`, `docs.md` 의 `{% docs %}` 블록)에 살고, `dbt docs generate` 가 manifest(선언) + **catalog(웨어하우스에서 읽은 실제 열/타입)** 로 사이트를 만든다. `persist_docs` 는 같은 설명을 DB 의 COMMENT 로 내려보내고, `exposures` 는 "이 모델을 쓰는 대시보드/앱" 을 DAG 의 **끝 노드**로 등록해 lineage 를 바깥까지 잇는다.

## 핵심 개념
- **description 과 doc 블록**: yml 의 `description` 은 모델/열/소스/seed 어디든. 긴 설명이나 여러 곳에서 재사용할 설명은 `models/**/*.md` 에 `{% docs order_status %}...{% enddocs %}` 로 두고 `description: "{{ doc('order_status') }}"`. parse 때 렌더링되어 manifest `description` 에 본문이 들어가고, 블록 자체는 `manifest.docs` 에 남는다. 마크다운 그대로.
- **dbt docs generate**: `target/manifest.json` + `target/catalog.json` + `index.html`. catalog 는 `information_schema` 를 읽어 relation 의 **실제** 열 이름/타입/통계를 담는다 (모델이 DB 에 없으면 빠진다). `--static` 이면 둘을 inline 한 `static_index.html` 한 파일 (S3 정적 호스팅용). `dbt docs serve` 는 로컬 서버.
- **persist_docs**: `config: persist_docs: {relation: true, columns: true}` → run 때 `COMMENT ON TABLE/COLUMN`. DuckDB 에서는 `duckdb_tables().comment`, `duckdb_columns().comment` 로 보인다. description 없는 열은 null, 안 켠 모델은 null. BI 도구가 DB 의 코멘트를 읽어 보여줄 때 유용.
- **meta / docs config**: `meta: {owner:, pii:}` 자유 dict 는 manifest 에 그대로. `docs: {show: false}` 는 사이트에서 숨김, `node_color` 는 DAG 그림 색.
- **exposures**: `exposures: - name, type(dashboard|notebook|analysis|ml|application), owner, depends_on: [ref(...)], url, maturity`. manifest `exposures` 에 들어가고 `child_map` 이 빈 leaf. `dbt ls --select +exposure:weekly_revenue_dashboard` 로 "이 대시보드가 의존하는 모든 모델", `orders+ --resource-type exposure` 로 "이 모델이 바뀌면 영향받는 대시보드" 를 찾는다. `dbt build --select +exposure:x` 로 대시보드용만 갱신.
- 원칙: 문서가 코드와 **같은 PR** 에서 바뀌게 한다. contract(11장) 의 `columns` 와 description 이 한 yml 에 있으니 열을 추가하면 설명도 같이 요구된다.

## 실습 순서
```bash
uv run pytest tests/test_12_docs.py -v
cd project && uv run dbt run --select +documented_orders && uv run dbt docs generate && uv run dbt docs serve   # http://localhost:8080
uv run dbt show --inline "select table_name, comment from duckdb_tables() where comment is not null"
uv run dbt ls --select +exposure:weekly_revenue_dashboard
```

## 헷갈렸던 점 / 함정
- `description: "{{ doc('x') }}"` 는 따옴표로 감싸야 YAML 이 `{` 를 맵으로 읽지 않는다.
- 같은 모델을 두 yml 파일에서 `models: - name:` 으로 선언하면 parse 에러(duplicate patch). 그래서 `orders` 에 문서를 붙이지 않고 `documented_orders` 를 따로 만들었다. 한 모델의 속성은 한 yml 에.
- catalog 는 docs generate **시점의 DB** 다. 모델을 안 만들었으면 열 정보가 없고, 타입을 바꾸고 run 을 안 하면 옛 타입이 보인다.
- `static_index.html` 은 1MB 가 넘는다 (manifest/catalog inline). git 에는 넣지 않는다 (`target/` gitignore).
- persist_docs 의 relation 코멘트는 모델 description 의 **렌더링된** 본문이다. 마크다운 기호가 그대로 DB 코멘트에 들어간다.

## 오해 → 실제 (테스트로 확인)
실행 전 예측(catalog 의 출처, doc() 렌더링, COMMENT ON, exposure 가 leaf)이 맞았다. 추가로 확인한 것:
- **오해**: `dbt docs generate` 는 manifest 만 다시 만들고 DB 는 안 읽는다.
  **실제**: catalog.json 을 만들기 위해 information_schema 를 읽는다. seed 도 catalog 에 들어간다. (`test_docs_generate_writes_a_catalog_from_the_warehouse`)
- **오해**: `--static` 은 index.html 을 조금 바꾼 것이다.
  **실제**: manifest/catalog 를 통째로 inline 한 별도 파일 `static_index.html` (1MB+). (`test_static_site_is_a_single_html_file`)

## 스스로 답해볼 질문
1. 대시보드 갱신 직전에 `+exposure:weekly_revenue_dashboard` 만 build 하는 스케줄을 어디에 두나? (13장 Airflow)
2. 문서 사이트를 누가 호스팅하나? dbt Cloud 가 없으면 `static_index.html` 을 S3/GitHub Pages 에 올리는 CI 태스크가 필요하다.

## 대응 테스트
- [tests/test_12_docs.py](../tests/test_12_docs.py)

## 참고
- Documentation: https://docs.getdbt.com/docs/build/documentation
- doc 블록: https://docs.getdbt.com/reference/dbt-jinja-functions/doc
- dbt docs generate: https://docs.getdbt.com/reference/commands/cmd-docs
- catalog.json: https://docs.getdbt.com/reference/artifacts/catalog-json
- persist_docs: https://docs.getdbt.com/reference/resource-configs/persist_docs
- Exposures: https://docs.getdbt.com/docs/build/exposures
