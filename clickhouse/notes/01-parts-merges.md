# 01. MergeTree: 파트와 머지

한 줄 요약: MergeTree 에서 **INSERT 한 번(블록 하나) = 디스크의 불변 파트(part) 디렉터리 하나** 다. 파트는 절대 고쳐지지 않고, 백그라운드 **머지** 가 여러 파트를 읽어 새 파트 하나를 쓴 뒤 옛 파트를 비활성(active=0) 으로 돌린다. 테이블의 모든 "나중 일"(중복 제거, 집계, TTL, 삭제 반영) 은 이 머지 위에서 돌아간다.

## 핵심 개념

### 파트 이름과 system.parts
- (05장 보강) 26.2 부터 `async_insert` 가 기본이라 200ms 안에 겹치는 동시 INSERT 는 서버가 모아 파트 하나로 쓴다. 이 장의 "INSERT 한 번 = 파트 하나" 는 순차 INSERT(또는 `async_insert = 0`) 기준이다.
- 이름은 `<파티션id>_<최소블록>_<최대블록>_<레벨>`. 파티션이 없는 테이블의 파티션 id 는 `all`. INSERT 5번 → `all_1_1_0 … all_5_5_0`. 블록 번호는 테이블 안에서 단조 증가한다.
- 머지 결과는 덮는 블록 범위와 올라간 레벨로 이름이 정해진다: `all_1_5_1`. 레벨은 "몇 번 머지를 거쳤나".
- `system.parts` 의 `active`, `rows`, `level`, `part_type`, `path`, `bytes_on_disk`, `marks` 로 상태를 본다. `system.part_log` 는 `NewPart` → `MergePartsStart`/`MergeParts`(`merged_from` 배열) → `RemovePart` 이력.

### 파트 디렉터리
- Atomic DB 의 테이블 데이터는 `/var/lib/clickhouse/store/<uuid 앞 3자리>/<uuid>/<파트>/` 에 있고, `data/<db>/<table>` 은 그리로 가는 심링크다.
- **Compact 파트**(기본: `min_bytes_for_wide_part` 10MB 미만): 모든 열이 `data.bin` 하나 + 마크 `data.cmrk4`. 거기에 `primary.cidx`(기본 인덱스), `count.txt`, `columns.txt`, `checksums.txt`, `serialization.json`, `default_compression_codec.txt` 등.
- **Wide 파트**(크거나 `min_bytes_for_wide_part = 0`): 열마다 `<열>.bin` + `<열>.cmrk2`. `String` 은 길이 스트림 `v.size.bin/.cmrk2` 가 따로 생긴다. 열 하나만 읽는 쿼리가 파일 하나만 여는 것이 컬럼 저장의 실체다.

### 머지
- 머지는 백그라운드 스레드가 알아서 한다. 작은 파트 30개를 넣으면 몇 초 안에 `all_1_26_5` 같은 파트로 합쳐진다 (한 번에 최대 `max_parts_to_merge_at_once` 100개).
- `OPTIMIZE TABLE t FINAL` 은 파티션당 파트 하나가 될 때까지 지금 머지한다. 합칠 게 없으면 아무 일도 안 하고(`optimize_throw_if_noop = 1` 이면 `Code: 388`), 머지가 멈춰 있으면(`SYSTEM STOP MERGES`) `Code: 236 Cancelled merging parts` 로 실패한다.
- 머지된 원본 파트는 즉시 지워지지 않고 `active = 0` 으로 `old_parts_lifetime`(480초) 동안 디스크에 남는다. 실행 중인 쿼리가 옛 파트를 읽고 있을 수 있기 때문.

### 파트가 너무 많으면
- 활성 파트 수가 `parts_to_delay_insert`(1000) 를 넘으면 INSERT 를 지연시키고 `parts_to_throw_insert`(3000) 에 닿으면 `Code: 252 Too many parts` 로 거부한다. 이 한도는 파티션 단위다. 작은 INSERT 를 초당 수십 번 보내면 머지가 못 따라가서 여기 걸린다 → 배치로 묶거나 async insert(05장).
- 큰 INSERT 하나도 한 파트가 아니다. `INSERT … SELECT numbers(3,000,000)` 은 블록(≈ `min_insert_block_size_rows` 1,048,449 행) 단위로 잘려 파트 3개가 된다.

## 헷갈렸던 점 / 함정
- `OPTIMIZE` 는 "정리" 가 아니라 "지금 머지해라" 다. 큰 테이블에 `FINAL` 을 습관적으로 쓰면 전체를 다시 쓴다.
- `system.parts` 를 볼 때 `active` 조건을 빼면 머지된 옛 파트가 같이 나와 행 수가 두 배로 보인다.
- `SYSTEM STOP MERGES` 는 테스트/장애 격리용. 켜 둔 채 잊으면 파트가 쌓여 252 가 난다.

## 오해 → 실제
- 오해: `SYSTEM STOP MERGES` 중에도 `OPTIMIZE … FINAL` 은 수동이니 동작한다. → 실제: `Code: 236 Cancelled merging parts (ABORTED)` 로 실패한다. OPTIMIZE 도 같은 머지 경로를 탄다.

## 대응 테스트
- [tests/test_01_parts_merges.py](../tests/test_01_parts_merges.py)

## 참고
- MergeTree: https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree
- 파트 와 머지: https://clickhouse.com/docs/merges , https://clickhouse.com/docs/parts
- system.parts: https://clickhouse.com/docs/operations/system-tables/parts , system.part_log: https://clickhouse.com/docs/operations/system-tables/part_log
- MergeTree 설정(parts_to_throw_insert, old_parts_lifetime, min_bytes_for_wide_part): https://clickhouse.com/docs/operations/settings/merge-tree-settings
- OPTIMIZE: https://clickhouse.com/docs/sql-reference/statements/optimize
