# 09. 데이터 스키핑 인덱스

한 줄 요약: 스키핑 인덱스는 **granule(또는 그 묶음) 마다 요약값**(min/max, 값 집합, 블룸 필터, 토큰 블룸, 역색인) 을 적어 두고 조건에 맞을 리 없는 granule 을 건너뛰는 보조 인덱스다. 행을 찾는 B-tree 가 아니라 "이 8192행 덩어리에 답이 있을 수 있나" 만 답하므로, 효과는 인덱스 종류보다 **값이 granule 단위로 몰려 있느냐(국소성)** 에 달려 있다. 측정할 땐 26.x 의 **query condition cache** 가 결과를 왜곡하니 끄고 본다.

## 핵심 개념

### 측정의 함정: query condition cache
- `use_query_condition_cache = 1` 기본. 같은 (파트, 조건) 을 한 번 평가하면 어느 mark 가 맞았는지 비트맵으로 기억해(`system.query_condition_cache`) **인덱스가 없어도 두 번째 실행부터는 맞는 granule 만 읽는다**(200만 → 131,072). 인덱스 효과를 재려면 `use_query_condition_cache = 0`. 파트가 바뀌면(머지/mutation) 무효화된다.

### 만들기: ADD 는 정의, MATERIALIZE 는 데이터
- `ALTER TABLE e ADD INDEX name expr TYPE … GRANULARITY n` 은 정의만 추가한다. 기존 파트에 인덱스 데이터를 채우려면 `MATERIALIZE INDEX`(mutation). 새 INSERT 파트에는 자동으로 만들어진다(`materialize_skip_indexes_on_insert = 1`).
- 디스크: 작은 인덱스(minmax/set) 는 `skp_idx.packed` 하나에, 큰 것(bloom/tokenbf) 은 `skp_idx_<name>.idx` 로 따로. `system.data_skipping_indices` 에 종류/크기, `system.parts.secondary_indices_compressed_bytes` 에 파트별 크기.
- `GRANULARITY n` 은 "인덱스 한 항목이 granule n 개를 요약" 이다. 크게 잡으면 인덱스가 작아지지만 건너뛰는 단위도 커진다.

### 종류별 결과 (200만 행, granule 245개)
| 인덱스 | 조건 | 읽은 granule | 왜 |
|---|---|---|---|
| `minmax` on ts (k 와 같이 증가) | `ts BETWEEN 하루` | 11/245 | 값이 연속 → min/max 가 좁다 |
| `minmax` on rnd (무작위) | `rnd = 777` | 242/245 | 모든 granule 의 min/max 가 거의 전 범위 → **쓸모없음** |
| `set(10)` on status, GRANULARITY 4 | `status = 'fatal'` | 84/245 | 드문 값이 없는 블록을 뺀다 |
| `bloom_filter(0.01)` on email | `email = …`, `IN (…)` | 40/245 | 동등/IN 만. `LIKE 'user123@%'` 는 245/245 |
| `tokenbf_v1` on msg | `LIKE '%timeout%'` | 245/245 | 토큰 경계가 없는 부분 문자열은 못 쓴다 |
| `tokenbf_v1` on msg | `LIKE 'request 5000 %'` | 1/245 | 완전한 토큰 |
| `tokenbf_v1` on msg | `hasToken(msg, 'timeout')` | 244/245 | 쓰긴 하지만 5000행마다 있어 **모든 granule 에 존재** |
| `text` on msg | `hasAnyTokens` count | 데이터 0 | 역색인 posting list 로 센다(`ReadFromTextIndexCount`) |
- 결론: 인덱스가 "쓰였는지"(`EXPLAIN indexes = 1` 의 `Skip` 항목) 와 "효과가 있는지"(Granules a/b) 는 다르다. 흔한 값·무작위 열엔 어떤 스키핑 인덱스도 소용없다. 정렬 키를 바꾸거나 프로젝션(08장) 을 쓴다.
- 블룸 계열은 granule 마다 비트맵이라 크다(email bloom 2.5MB, tokenbf 6.4MB, text 8.4MB vs minmax 2KB).

### 전문(text) 인덱스
- `TYPE text(tokenizer = 'splitByNonAlpha')`(26.12 에서 `allow_experimental_full_text_index = 1` 기본). `hasAnyTokens`/`hasAllTokens` 로 질의하면 `count()` 는 행을 안 읽고 역색인에서 바로 센다. 행을 꺼내야 하면 역시 granule 단위(244/245) 다.

### 도구
- `EXPLAIN indexes = 1`: PrimaryKey → Skip(이름, Condition, Granules) 순. `use_skip_indexes = 0` 으로 끄고 비교. `force_data_skipping_indices = 'name'` 은 못 쓰면 `Code: 277` 로 알려 준다.

## 헷갈렸던 점 / 함정
- "인덱스를 걸었는데 안 빨라진다" 의 90% 는 국소성 문제다. `EXPLAIN` 의 Granules 비율을 먼저 본다.
- `ADD INDEX` 만 하고 기존 데이터에 효과가 없다고 당황하지 말 것. `MATERIALIZE INDEX` 가 필요하다.
- 반복 실행 벤치마크에서 두 번째부터 빨라지는 건 condition cache 일 수 있다.

## 오해 → 실제
- 오해: 인덱스가 없으면 같은 쿼리를 몇 번 돌려도 매번 전체를 읽는다. → 실제: query condition cache 가 두 번째부터 맞는 granule 만 읽는다. 인덱스 없이 200만 → 131,072.
- 오해: `tokenbf_v1` 이 있으면 `hasToken(msg, 'timeout')` 이 적게 읽는다. → 실제: 인덱스는 쓰이지만 토큰이 모든 granule 에 있어 244/245 다. 드문 토큰에만 효과가 있다.
- 오해: `LIKE '%timeout%'` 도 tokenbf 가 처리한다. → 실제: 토큰 경계가 없는 패턴은 못 쓴다(245/245). `hasToken` 이나 완전한 토큰이 든 패턴이어야 한다.

## 대응 테스트
- [tests/test_09_skip_indexes.py](../tests/test_09_skip_indexes.py)

## 참고
- 스키핑 인덱스: https://clickhouse.com/docs/optimize/skipping-indexes , 레퍼런스: https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-data_skipping-indexes
- 전문 인덱스: https://clickhouse.com/docs/engines/table-engines/mergetree-family/invertedindexes
- query condition cache: https://clickhouse.com/docs/operations/query-condition-cache
- ALTER INDEX: https://clickhouse.com/docs/sql-reference/statements/alter/skipping-index
- system.data_skipping_indices: https://clickhouse.com/docs/operations/system-tables/data_skipping_indices
