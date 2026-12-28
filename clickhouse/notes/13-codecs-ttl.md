# 13. 저장 효율: 압축 코덱과 TTL

한 줄 요약: 압축은 **열마다** 코덱을 고를 수 있고(26.x 기본값은 파트 크기에 따라 LZ4 또는 ZSTD(3)), `Delta/DoubleDelta/Gorilla/T64` 같은 특수 코덱은 "값이 어떻게 변하는가" 에 맞을 때만 효과가 있다(등차 타임스탬프 840배, 무작위 값 1배). 압축비는 코덱보다 **정렬 순서** 에 더 좌우된다. TTL 은 INSERT 때 거르는 게 아니라 **머지가 지운다**: TTL 머지를 멈추면 만료 행이 그대로 보이고 `OPTIMIZE FINAL` 도 안 지우며, `MATERIALIZE TTL`(mutation) 은 지운다.

## 핵심 개념

### 기본 코덱은 파트 크기를 본다
- 열에 CODEC 을 안 쓰면 `system.columns.compression_codec` 은 빈 문자열이고 실제 코덱은 파트의 `default_compression_codec.txt` / `system.parts.default_compression_codec` 에 적힌다. 26.x: **100MB 미만 파트 LZ4, 이상 ZSTD(3)** (config.xml `<compression>` 의 size-aware 기본값. `<case>` 로 더 바꿀 수 있다).

### 특수 코덱은 데이터 모양에 맞아야 한다 (200만 행, 압축 후 바이트)
| 열 | LZ4 | 특수 코덱 | 비고 |
|---|---|---|---|
| 1초씩 증가하는 DateTime | 8.0MB | DoubleDelta 9.5KB / Delta 40KB / T64 441KB / ZSTD 5.3MB | 등차는 DoubleDelta, 범용 압축은 거의 무력 |
| 순번 UInt64 | 8.0MB | DoubleDelta 19KB | |
| 잡음 섞인 Float64 | 16MB | Gorilla 13.5MB / FPC 12.9MB | 20% 남짓. 값이 반복되지 않으면 어떤 코덱도 못 줄인다 |
| 무작위 UInt32 | 8.0MB | ZSTD 7.4MB / NONE 8.0MB | 엔트로피 그대로 |
| 반복 String | 107KB | ZSTD(3) 19KB | 범용 압축은 ZSTD 가 LZ4 보다 5배+ 작다(CPU 는 더 든다) |
| LowCardinality(String) | 10KB | | 압축 전부터 1/10 |
- 규칙: `Delta/DoubleDelta/Gorilla/T64` 는 변환일 뿐이라 혼자 쓰면 `Code: 36`("does not compress anything"), 뒤에 `LZ4/ZSTD` 를 붙인다. 고정 길이 타입에만(String 에 Delta → 36), `T64` 는 정수만(Float64 → 431).
- `ALTER TABLE … MODIFY COLUMN s String CODEC(ZSTD(3))` 은 메타데이터만 바꾼다. 새 파트부터 적용되고 옛 파트는 머지(`OPTIMIZE FINAL`)/mutation 때 다시 쓰인다. 파트별 열 크기는 `system.parts_columns.column_data_compressed_bytes`.

### 정렬 순서가 압축을 결정한다
- 같은 데이터를 `ORDER BY (uid, ts)` 와 `ORDER BY ts` 로 저장하면: 전자는 `uid`/`val`(uid 에 종속) 이 10배+ 작아지고 후자는 `ts`/`status`(삽입 순서대로 규칙적) 가 10배+ 작아진다. 합계는 비슷했다. 압축을 위해선 **카디널리티가 낮은 열부터** 정렬 키에 두는 게 일반 규칙이지만, 쿼리 패턴(02장) 과 같이 결정한다.

### TTL 은 머지가 적용한다
- `TTL ts + INTERVAL 1 HOUR`. INSERT 는 만료 행도 그대로 넣는다(`system.parts.delete_ttl_info_min/max` 에 파트의 만료 범위). 백그라운드 TTL 머지가 지우는데 26.x 는 테이블이 새것이면 바로 돈다(`merge_with_ttl_timeout` 기본 14400초는 "같은 파티션에 TTL 머지를 다시 시도하기까지의 간격"). `system.part_log.merge_reason` 에 **`TTLDropMerge`**(파트 전체 만료 → 0행) / **`TTLDeleteMerge`**(섞인 파트 → 다시 쓰기) / `TTLRecompressMerge`.
- `SYSTEM STOP TTL MERGES t` 로 멈추면 만료 행이 보이고 **`OPTIMIZE TABLE t FINAL` 도 안 지운다**(RegularMerge 만). `ALTER TABLE t MATERIALIZE TTL` 은 mutation 이라 지운다. `SYSTEM START TTL MERGES`.
- `ttl_only_drop_parts = 1` 이면 파트 전체가 만료됐을 때만 지운다(행 단위 다시 쓰기 없음). 파티션을 TTL 단위와 맞추면 가장 싸다.
- 종류: 열 TTL(`detail String TTL ts + …`: 행은 남고 값은 기본값), 그룹 TTL(`TTL … GROUP BY site SET hits = sum(hits), …`: 만료 행을 그룹당 한 행으로 집계, 정렬 키 접두사여야 한다), 조건부(`DELETE WHERE lvl = 'debug'`, 여러 개 콤마), `RECOMPRESS CODEC(ZSTD(9))`(오래된 파트를 더 센 코덱으로), `TO DISK/VOLUME`(계층 저장, storage policy 에 그 디스크/볼륨이 있어야 하고 없으면 `Code: 450`).
- `ALTER TABLE t MODIFY TTL …`(기본 `materialize_ttl_after_modify = 1` 이라 바로 mutation), `REMOVE TTL`. `SHOW CREATE TABLE` 에 `TTL ts + toIntervalDay(1)`.

## 헷갈렸던 점 / 함정
- "TTL 지났는데 아직 보인다" 는 정상이다. 파트가 작거나 머지 풀이 바쁘면 늦어진다. 정확한 시점이 필요하면 쿼리에서 `WHERE ts > now() - INTERVAL …` 로 걸러야 한다.
- 코덱 벤치마크는 꼭 실제 데이터와 실제 정렬 순서로. 무작위로 만든 값은 모든 코덱이 1배로 나온다.
- 같은 테이블에 같은 행을 다시 넣으면(정렬 키가 겹쳐 머지 때 끼어든다) 압축비 비교가 어긋난다. 비교할 땐 키를 뒤로 민 복사본을 쓴다.

## 오해 → 실제
- 오해: 기본 코덱은 항상 LZ4 다. → 실제: 26.x 는 100MB 이상 파트에 ZSTD(3) 을 쓴다(`default_compression_codec.txt`).
- 오해: `OPTIMIZE TABLE … FINAL` 은 TTL 도 항상 적용한다. → 실제: TTL 머지를 멈춰 두면 RegularMerge 만 하고 만료 행이 남는다. `MATERIALIZE TTL` 이 확실하다.
- 오해: `merge_with_ttl_timeout`(14400초) 때문에 TTL 머지는 테이블 생성 뒤 4시간 지나야 처음 돈다. → 실제: 새 테이블에선 즉시 돌았다. 이 값은 반복 간격이다.

## 대응 테스트
- [tests/test_13_codecs_ttl.py](../tests/test_13_codecs_ttl.py)

## 참고
- 코덱: https://clickhouse.com/docs/sql-reference/statements/create/table#column_compression_codec , 압축 가이드: https://clickhouse.com/docs/data-compression/compression-in-clickhouse
- 서버 `<compression>` 설정: https://clickhouse.com/docs/operations/server-configuration-parameters/settings#compression
- TTL: https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-ttl , 가이드: https://clickhouse.com/docs/guides/developer/ttl
- ALTER TTL: https://clickhouse.com/docs/sql-reference/statements/alter/ttl , merge_tree 설정(`merge_with_ttl_timeout`, `ttl_only_drop_parts`): https://clickhouse.com/docs/operations/settings/merge-tree-settings
- system.part_log: https://clickhouse.com/docs/operations/system-tables/part_log
