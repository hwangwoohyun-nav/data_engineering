# 04. out-of-core: memory_limit 과 spill

**한 줄 요약**: DuckDB 는 `memory_limit`(기본 RAM 의 80 %) 을 넘기면 **정렬·해시 조인·윈도우·해시 집계의 중간 상태를 `temp_directory` 에 흘려** 쿼리를 끝낸다. 10M 행(메모리 1 GB) 정렬을 512 MB 한도에서 돌리면 300 MB 넘게 스필하고 피크 메모리는 한도 아래에 머문다. 흘릴 수 없는 것(`list()`/`string_agg()` 처럼 결과를 한 덩어리로 쌓는 집계) 은 `OutOfMemoryException` 이다. 2.0 프로파일의 `system.total_bytes_spilled`/`peak_temp_dir_size`/`peak_buffer_memory` 가 이걸 숫자로 보여준다.

## 핵심 개념

### 설정
- `memory_limit`(= `max_memory`): 기본 RAM 80 %. 2.0 은 `'60%'` 처럼 백분율도 받는다. **buffer manager 만** 세는 한도다 — 벡터, 쿼리 결과, 일부 집계 상태는 밖에 있다(문서).
- `temp_directory`: 파일 DB 는 `<db>.tmp`, in-memory 는 `.tmp`. `max_temp_directory_size` 는 기본 `'90% of available disk space'`(한 번 SET 했다가 RESET 하면 `45.7 GiB` 같은 절대값으로 보인다) 이고 백분율 `SET` 은 못 한다(`Unknown unit for memory: '%'`).
- 2.0: `max_execution_time`(ms, 0 = 무제한) 을 넘으면 `InterruptException: Query exceeded maximum execution time`. `operator_memory_limit`(연결별, 기본 NULL).
- `threads` 가 많을수록 스캔/정렬이 동시에 잡는 버퍼가 커진다. 128 MB 한도 + 8 스레드로 420 MB parquet 을 정렬하면 스필이 아니라 OOM 이 났다(스캔 버퍼만으로 한도를 넘는다). 이 장의 테스트는 4 스레드.

### 무엇이 흘러가나 (`test_sort_spills_when_over_limit`, `test_join_window_aggregate_spill`)
| 쿼리(10M 행 parquet) | 512 MB | 160 MB |
|---|---|---|
| `ORDER BY r` 전체 (COPY TO) | **324 MB 스필**, 피크 ≤ 512 MB | (256 MB 에서 460 MB 스필) |
| 자기 조인 `a.r = b.r` | 0 | 45~58 MB 스필 |
| `row_number() over (order by r)` | 0 | 41 MB 스필 |
| `group by r`(≈10M 그룹) | 0 | 4 MB 스필 |
| 스캔 + LIKE | 0 (피크 74 MB) | 0 |

- 4 GB 한도에서 같은 정렬은 스필 0, 피크 1.28 GB — 한도가 넉넉하면 전부 메모리에서 한다. 스필은 느려지는 대신 **끝낸다**: 512 MB 정렬 1.1 s vs 4 GB 0.4 s.
- 끝나면 임시 파일은 지워지고 `temp_directory` 엔 `duckdb_temp_<pid>_0_owner`(소유 표식) 만 남는다. `duckdb_temporary_files()` 도 비어 있다. 쿼리 도중에만 `duckdb_temp_storage-*.tmp` 가 보인다.

### 흘릴 수 없는 것 (`test_list_and_string_agg_cannot_spill`)
- `list(s)`/`string_agg(s, ',')` 는 결과 한 값이 수백 MB 라 디스크로 못 보낸다 → `Out of Memory Error: failed to allocate data of size 2.0 MiB (491.1 MiB/488.2 MiB used)` + "Possible solutions: SET threads / preserve_insertion_order=false / memory_limit". 문서가 말하는 다른 예: `mode`, `quantile`, approx 류, 블로킹 연산자가 한 쿼리에 여럿일 때.
- `preserve_insertion_order=false`: 삽입 순서를 안 지켜도 되면 큰 import/export 의 메모리를 줄인다(OOM 메시지의 두 번째 해결책).

### 한도 (`test_max_temp_directory_size_caps_spill`, `test_max_execution_time`)
- `max_temp_directory_size='50MB'` 에서 1 GB 정렬 → `failed to offload data block of size 256.0 KiB (47.6 MiB/47.6 MiB used). This limit was set by the 'max_temp_directory_size' setting`. 스필도 256 KiB 블록 단위다. `RESET` 으로 기본값 복귀.
- `max_execution_time=100` → 100 ms 를 넘는 쿼리는 `InterruptException`.

### 결과를 흘려 받기 (`test_streaming_result_does_not_need_whole_result_in_memory`)
- 결과 10M 행(1 GB) 을 256 MB 한도에서 `con.sql(q).to_arrow_reader(batch_size=100_000)` 로 돌면 끝까지 간다. 결과 집합을 모으지 않고 배치를 만들어 넘기기 때문. `fetchall()` 은 파이썬 객체로 다 올리니(buffer manager 밖) 한도와 무관하게 프로세스 메모리를 쓴다.

## 헷갈렸던 점 / 함정
- `select count(*) from (select * from t order by r)` 는 옵티마이저가 ORDER BY 를 지운다(정렬 안 함, 스필 0). 정렬 스필을 보려면 정렬 결과를 실제로 쓰게(`COPY ... TO`, 윈도우 함수) 해야 한다.
- 스필 양은 실행마다 수 MB 씩 흔들린다(스레드 스케줄). 경계값(256 MB 에서 윈도우 131 KB 스필) 으로 단정하면 깨진다. 한도를 충분히 낮춰(160 MB) 확실히 넘기게 했다.
- `enable_profiling` 을 켠 채 다른 쿼리를 돌리면 `profiling_output=''` 이라 프로파일 JSON 이 stdout 에 찍힌다. `conftest.profile` 은 finally 에서 끈다.

## 오해 → 실제
- **오해**: 한도가 모자라면 어떤 쿼리든 스필로 끝난다.
  **실제**: 스캔 버퍼(스레드 수 × row group) 만으로 한도를 넘으면 스필 전에 OOM 이다(128 MB + 8 스레드). `list()`/`string_agg()` 도 못 흘린다 (`test_list_and_string_agg_cannot_spill`).
- **오해**: `max_temp_directory_size` 도 `memory_limit` 처럼 `'90%'` 를 받는다.
  **실제**: 기본값 표시만 "90% of available disk space" 이고 SET 은 절대값만 받는다 (`test_memory_limit_settings`).
- **오해**: 256 MB 면 해시 집계도 크게 스필한다.
  **실제**: 10M 그룹 집계는 피크 157 MB 로 안 넘었고, 160 MB 에서야 4 MB 흘린다. 집계 상태는 정렬보다 훨씬 작다 (`test_join_window_aggregate_spill`).

## 대응 테스트
- [tests/test_04_out_of_core.py](../tests/test_04_out_of_core.py)

## 참고
- 워크로드 튜닝(스필, 메모리 밖에서 세는 것, preserve_insertion_order): https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads
- 한계(limits): https://duckdb.org/docs/stable/operations_manual/limits
- 메모리 관리/`temp_directory`/`max_temp_directory_size`: https://duckdb.org/docs/stable/configuration/overview , https://duckdb.org/docs/stable/operations_manual/footprint_of_duckdb/temp_files
- 2.0 설정 `max_execution_time`/`operator_memory_limit`: https://duckdb.org/2026/10/21/announcing-duckdb-200.html
- 프로파일 `system.*` 지표: https://duckdb.org/docs/stable/dev/profiling
