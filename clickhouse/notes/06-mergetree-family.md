# 06. MergeTree 패밀리와 FINAL

한 줄 요약: `ReplacingMergeTree`/`SummingMergeTree`/`AggregatingMergeTree`/`CollapsingMergeTree` 는 모두 **"같은 정렬 키 행을 머지 때 하나로 접는 규칙"** 만 다른 MergeTree 다. 접기는 **머지가 일어날 때까지(그리고 같은 파티션 안에서만)** 보장되지 않으므로, 조회는 `FINAL`(읽으면서 접기, 비용 큼) 이나 `GROUP BY` + 집계로 "접힌 척" 해야 한다. 같은 키가 **한 INSERT 블록 안** 에 있으면 넣을 때 이미 접힌다.

## 핵심 개념

### 공통 규칙: 접기는 머지 때
- 머지를 멈추고 같은 키를 두 번 넣으면 `count()` 는 4 다. `OPTIMIZE … FINAL` 뒤에야 2. 백그라운드 머지가 언제 돌지는 보장이 없다.
- **파티션 경계는 넘지 않는다.** 같은 키가 1월/2월 파티션에 있으면 영원히 두 행. (`SELECT … FINAL` 은 기본적으로 파티션을 넘어 접어서 보여 준다.)
- 같은 키 행이 **한 INSERT 블록** 에 있으면 삽입 단계에서 접힌다(Summing 은 더해지고, Collapsing 은 +1/−1 이 사라진다).

### ReplacingMergeTree(ver[, is_deleted])
- 같은 키 중 `ver` 가 가장 큰 행이 남는다. 작은 ver 가 나중에 와도 진다. ver 가 없거나 같으면 **나중에 들어온 것**. FINAL 없이 쓰는 고전 패턴은 `argMax(v, ver) GROUP BY k`.
- `is_deleted` 열(1 = 삭제 표시) 은 FINAL 에서 숨겨지지만 **보통 머지는 삭제 행을 남긴다**(더 늦게 도착하는 옛 버전을 막기 위해). 실제로 지우려면 테이블 설정 `allow_experimental_replacing_merge_with_cleanup = 1` + `OPTIMIZE … FINAL CLEANUP`.
- CDC(upsert/delete 스트림) 의 표준 착지점. 07장의 mutation 보다 훨씬 싸다.

### SummingMergeTree
- 숫자 열은 더해지고 숫자 아닌 열은 첫 값이 남는다. 정렬 키가 집계 차원이다. 조회는 항상 `GROUP BY 키, sum(열)` 로 써야 머지 전 상태에서도 맞다.
- **합계 열이 전부 0 인 행은 머지 때 사라진다.**

### AggregatingMergeTree
- 열 타입이 `AggregateFunction(uniq, UInt32)` 같은 **중간 상태** 다. `uniqState()` 로 넣고 `uniqMerge()` 로 읽는다(`-State`/`-Merge` 조합자). `avg` 상태는 (합, 개수) 라 머지하면 가중 평균이 맞다. 평범한 값(5) 을 상태 열에 넣으면 `Code: 53`.
- `SimpleAggregateFunction(max, UInt32)` 은 상태가 값 자체인 함수(max/min/sum/any…) 용으로 평범한 열처럼 읽는다.
- 08장의 Materialized View 와 짝을 이뤄 증분 집계 테이블을 만든다.

### CollapsingMergeTree(sign) / VersionedCollapsingMergeTree(sign, ver)
| 같은 키의 행 순서 | 머지 결과 |
|---|---|
| +1, −1 | 사라짐 |
| +1(옛), −1(옛), +1(새) | 새 +1 |
| +1, +1 (취소 없음) | 마지막 +1 |
| +1, −1, −1 | 첫 −1 이 남음 |
| −1, +1 (취소가 먼저) | **못 접음, 둘 다 남음** |
- 취소 행(−1) 은 옛 상태 행과 **같은 값** 으로 보내야 하고 순서가 보장돼야 한다. 머지 전 조회는 `sum(v * sign)`, `HAVING sum(sign) > 0`. 순서를 보장 못 하면 `VersionedCollapsingMergeTree` 가 같은 `ver` 끼리 순서 무관하게 접는다.

### FINAL 의 비용
- `SELECT … FINAL` 은 모든 파트의 해당 범위를 읽어 키 순으로 병합한다. 200만 행 테이블에서 `sum(v)` 는 FINAL 없이 1행(암묵 프로젝션), FINAL 이면 2,001,000행. `count()` 지름길도 못 쓴다. 기본 인덱스는 탄다(`WHERE k < 1000` 은 9,192행: 두 파트의 겹치는 granule).
- `EXPLAIN` 에 `FINAL: 1`. 세션 설정 `final = 1` 로 모든 테이블에 자동 적용할 수 있다.
- 자주 읽는 테이블이면 FINAL 대신: 파티션 단위로 머지가 끝났다고 보장하거나, `argMax/GROUP BY`, 또는 08장 MV 로 접힌 결과를 따로 만든다.

## 헷갈렸던 점 / 함정
- "Replacing 이니 중복이 없다" 는 틀리다. 파티션이 다르면 영원히, 같은 파티션이라도 머지 전까지는 중복이 보인다.
- `OPTIMIZE FINAL` 은 삭제 표시 행을 지우지 않는다(`CLEANUP` 필요).
- Collapsing 은 삽입 순서와 블록 구성에 민감하다. 재시도/비순차 스트림이면 Versioned 를.

## 오해 → 실제
- 오해: `ReplacingMergeTree(ver, is_deleted)` 에서 `OPTIMIZE FINAL` 하면 삭제 표시 행이 사라진다. → 실제: 남는다. 테이블 설정 `allow_experimental_replacing_merge_with_cleanup = 1` 과 `OPTIMIZE … FINAL CLEANUP` 이 있어야 지워진다.
- 오해: Summing 은 0 도 값이니 행을 남긴다. → 실제: 합계 열이 전부 0 인 행은 머지 때 삭제된다.
- 오해: Collapsing 의 +1,+1,−1 은 "짝이 안 맞는 오류" 로 모두 남거나 모두 사라진다. → 실제: 많은 쪽 기준으로 마지막 +1(또는 첫 −1) 하나가 남는다. 같은 값의 +1 두 개가 한 블록에 있으면 삽입 때 하나로 접힌다.

## 대응 테스트
- [tests/test_06_mergetree_family.py](../tests/test_06_mergetree_family.py)

## 참고
- ReplacingMergeTree: https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree
- SummingMergeTree: https://clickhouse.com/docs/engines/table-engines/mergetree-family/summingmergetree
- AggregatingMergeTree: https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree , 조합자(-State/-Merge): https://clickhouse.com/docs/sql-reference/aggregate-functions/combinators
- CollapsingMergeTree: https://clickhouse.com/docs/engines/table-engines/mergetree-family/collapsingmergetree , Versioned: https://clickhouse.com/docs/engines/table-engines/mergetree-family/versionedcollapsingmergetree
- FINAL: https://clickhouse.com/docs/sql-reference/statements/select/from#final-modifier , 중복 제거 전략: https://clickhouse.com/docs/guides/developer/deduplication
