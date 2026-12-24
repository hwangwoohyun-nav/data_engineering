# 07. 인덱스와 프루닝

**한 줄 요약**: StarRocks 의 인덱스는 "행을 찾는" 게 아니라 **읽지 않아도 되는 블록(페이지)을 건너뛰는** 장치다. 정렬 키의 prefix index, 모든 열에 자동으로 있는 zone map(min/max), 선택한 열의 bloom filter 가 페이지 단위로 거르고, bitmap index 와 역색인(GIN) 만 행 단위로 찾는다. 효과는 추측하지 말고 스캔 노드 프로파일의 `ScanFilters` 와 `RawRowsRead` 로 확인한다.

## 핵심 개념
- **프로파일 읽는 법**: `ANALYZE PROFILE FROM '<query_id>', 0` 의 `OLAP_SCAN` 노드 → `ScanFilters:` 아래 `ZoneMapIndexFilter / BloomFilterFilter / BitmapIndexFilter / GinFilter / ShortKeyFilter / PredFilter: Rows: N` 과 `RowProcessing: RawRowsRead(디스크에서 읽은 행) / RowsRead(조건 통과 행)`. 100만 행 테이블에서 `RawRowsRead` 가 16384(페이지 하나) 면 인덱스가 일했고, 1000000 이면 전부 읽은 것.
- **prefix index (정렬 키)**: 키 앞 열(최대 3개, 36바이트, VARCHAR 는 마지막) 로 만든 희소 인덱스. `WHERE id = 777` 은 블록 하나만 읽는다(`RowsRead 1, RawRowsRead ≤ 16384`). 정렬 키의 **뒤 열** 만으로 조건을 걸면(`k = 777`) prefix 를 못 쓰고 100만 행을 다 읽어 1000 행을 남긴다.
- **zone map**: 모든 열에 대해 페이지/세그먼트마다 min/max 를 둔다. 키가 아니어도 **값이 정렬 순서와 상관있으면** 건너뛴다: `v = 777`(v 는 id 와 같이 증가) 는 `ZoneMapIndexFilter ≈ 983616`, 페이지 하나만 읽는다. 반대로 `k`(모든 페이지에 0~999 가 다 있음) 는 zone map 이 0 행을 거른다.
- **bloom filter** (`PROPERTIES("bloom_filter_columns" = "tag")`): 페이지마다 "이 값이 있을 수 있나" 를 답하는 비트 집합. 정렬과 무관한 **고카디널리티** 열의 등호/IN 조건에 쓴다. `tag = 't7919'` 는 `BloomFilterFilter ≈ 983616` 으로 페이지 하나만 읽었고 zone map 은 0 행(페이지마다 min~max 가 전 범위). 인덱스가 아니라 테이블 속성이라 `SHOW INDEX` 에 안 나오고 `ALTER TABLE SET ("bloom_filter_columns" = ...)` 로 바꾼다.
- **bitmap index** (`CREATE INDEX idx ON t (k) USING BITMAP`): 값 → 행 비트맵. 저카디널리티 열의 등호 조건에 좋다. 생성은 비동기(`SHOW ALTER TABLE COLUMN` 의 `State=FINISHED` 까지). 만든 뒤 `k = 777` 은 `RawRowsRead 1000`(해당 행만), `BitmapIndexFilter 999000`.
- **역색인 GIN** (`INDEX idx (note) USING GIN("parser" = "english")`, 3.3+): 본문을 토큰으로 쪼개 토큰 → 행 번호. `note MATCH 'needle'` 로 쓴다(토큰화 열은 `MATCH/MATCH_ANY/MATCH_ALL` 만). 실험 기능이라 FE 설정 `enable_experimental_gin=true` 가 필요하고 세션 변수 `enable_gin_filter` 가 켜져 있어야 한다. `GinFilter 999990`.
- **설계 요령**: 자주 거는 등호 조건 열을 정렬 키 앞에 두고, 시간처럼 적재 순서와 상관있는 열은 zone map 을 믿고, 정렬 무관 고카디널리티 등호는 bloom filter, 저카디널리티는 bitmap, 본문 검색은 GIN.

## 헷갈렸던 점 / 함정
- `last_query_id()` 를 `SET enable_profile = false` 뒤에 부르면 SET 문의 id 가 나온다. 쿼리 직후에 받아 둔다. 프로파일은 비동기로 모여 잠깐 "query not exists" 가 난다.
- `RawRowsRead` 가 1000 미만이면 프로파일에 `(1000)` 같은 괄호 표기가 없어 파서를 두 가지로 둬야 했다.
- `SHOW INDEX` 의 `Index_type` 은 `GIN("imp_lib" = "clucene", "parser" = "english")` 처럼 옵션까지 붙는다.
- 정렬 키 두 번째 열(`k`) 은 "인덱스가 있다" 고 착각하기 쉽다. prefix 를 못 쓰면 일반 열과 같다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 값 열 `v` 로 필터하면 인덱스가 없으니 100만 행을 다 읽는다.
  **실제**: `v` 가 `id` 와 함께 커져서 zone map 이 페이지 하나만 남긴다 (`RawRowsRead ≤ 16384`). "키가 아니면 전부 읽는다" 가 아니라 "정렬과 무관하면 전부 읽는다". (`test_zone_map_works_on_any_correlated_column`)
- **오해**: GIN 인덱스는 CREATE TABLE 에 적기만 하면 된다.
  **실제**: "The inverted index is disabled, enable it by setting FE config `enable_experimental_gin` to true". (`test_inverted_index_match`)

## 대응 테스트
- [tests/test_07_indexes_pruning.py](../tests/test_07_indexes_pruning.py)

## 참고
- prefix index / 정렬 키: https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- bloom filter: https://docs.starrocks.io/docs/table_design/indexes/Bloomfilter_index/
- bitmap index: https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index/
- 전문 역색인: https://docs.starrocks.io/docs/table_design/indexes/inverted_index/
- 쿼리 프로파일 스캔 지표: https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_operator_metrics/
