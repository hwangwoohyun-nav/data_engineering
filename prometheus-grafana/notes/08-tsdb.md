# 08. TSDB: 블록, WAL, 카디널리티, 백필

한 줄 요약: 최근 데이터는 메모리 **head**(+ 디스크의 **WAL** 로 복구) 에 있다가 2시간 단위 **불변 블록**(`chunks/`, `index`, `meta.json`, `tombstones`) 으로 잘리고, 블록은 압축(compaction) 으로 합쳐지다가 retention 을 넘으면 **블록 단위로** 삭제된다. 시계열 수(카디널리티) 는 head 메모리와 인덱스 크기를 직접 결정하며 `/api/v1/status/tsdb` 로 본다. 과거 데이터는 `promtool tsdb create-blocks-from openmetrics` 로 블록을 만들어 넣으면 **재시작 없이** 다음 리로드 때 읽힌다. `delete_series` 는 tombstone 만 쓴다.

## 핵심 개념

### 데이터 디렉터리
```
/prometheus/
├── wal/00000000 …           # 128MB 세그먼트, checkpoint.NNNN/ (head 압축 때 정리)
├── chunks_head/             # head 의 완성된 청크를 mmap 으로 디스크에
├── 01MAXZ…(ULID)/           # 블록: chunks/000001, index, meta.json, tombstones
├── snapshots/<name>/        # admin API snapshot
├── lock, queries.active
```
- head 는 `min-block-duration`(2h) 의 1.5 배가 차면 첫 블록을 자른다(기동 3시간 뒤). 블록은 2h → 압축으로 커지며 상한 `max-block-duration` 은 **retention 의 10%**(2d → `4h48m`, 기본 15d → 1d12h), 최대 31d.
- `meta.json`: `ulid`, `minTime`(포함)/`maxTime`(배타, ms), `stats{numSamples, numFloatSamples, numHistogramSamples, numSeries, numChunks}`, `compaction{level, sources[]}`.
- `/api/v1/status/flags` 의 `storage.tsdb.*`, 메트릭 `prometheus_tsdb_blocks_loaded`, `prometheus_tsdb_head_series`, `prometheus_tsdb_wal_segment_current`, `prometheus_tsdb_time_retentions_total`.

### 카디널리티
- `/api/v1/status/tsdb?limit=N`: `headStats{numSeries, numLabelPairs, chunkCount, minTime, maxTime}`, `seriesCountByMetricName`, `labelValueCountByLabelName`, `memoryInBytesByLabelName`, `seriesCountByLabelValuePair` 각 top N.
- uuid 레이블 2000개 → `prometheus_tsdb_head_series` +2000, `learn_card_explode` 가 top 1 에 등장. 레지스트리에서 지워 스크레이프에서 사라져도(staleness 로 쿼리엔 안 보임) **head 의 시계열 수는 바로 줄지 않는다** — 다음 head 압축 때 GC. 그래서 "카디널리티 폭발은 몇 시간 간다".
- series/labels API: `/api/v1/series?match[]=…`(레이블 집합 목록), `/api/v1/labels`, `/api/v1/label/<name>/values`. 셋 다 `match[]`, `start/end`, `limit` 으로 좁힌다. 시간 범위 밖이면 빈 결과.

### 백필 (promtool tsdb create-blocks-from openmetrics)
- OpenMetrics 텍스트(`name{k="x",big="1"} 0 <unix초>` … `# EOF`; **레이블 사이 공백 불허**) 를 컨테이너 안에서 `promtool tsdb create-blocks-from openmetrics in.txt /prometheus` 로 돌리면 블록이 생긴다. 구간이 2h 경계를 걸치면 블록이 둘. `maxTime` 은 마지막 샘플 + 1ms.
- Prometheus 는 **1분마다 블록 목록을 다시 읽으므로** 재시작 없이 60초 안에 쿼리된다 (`time=` 으로 과거 시각 평가, `query_range` 로 결정적 값 0,1,2…). 로드되기 전엔 스냅샷에도 안 들어간다. `promtool tsdb list -r /prometheus` 로 목록.

### admin API (`--web.enable-admin-api`)
| 호출 | 효과 |
|---|---|
| `POST /api/v1/admin/tsdb/snapshot` | `snapshots/<ts>-<hash>/` 에 **로드된 블록을 하드링크 + head 를 잘라 새 블록** 하나. `?skip_head=true` 면 디스크 블록만. 백업은 이 디렉터리를 복사 |
| `POST …/delete_series?match[]=…` | 204. 즉시 쿼리에서 사라지지만 블록은 그대로고 `tombstones` 파일만 커진다 |
| `POST …/clean_tombstones` | tombstone 이 있는 블록을 다시 써서(새 ULID) 실제 삭제. 모든 시계열이 지워진 블록은 디렉터리째 사라진다 |

### retention 과 out-of-order
- retention(2d) 은 **블록의 maxTime** 기준으로 통째로 지운다. 3일 전 블록을 넣으면 다음 리로드 때 삭제되고 `prometheus_tsdb_time_retentions_total` 이 는다. 블록 안의 일부만 만료된 데이터는 블록이 통째로 만료될 때까지 남는다 (그래서 실제 보존은 retention + 블록 길이).
- `out_of_order_time_window: 0`(기본): 같은 시계열에 더 오래된 타임스탬프가 오면 `prometheus_target_scrapes_sample_out_of_order_total`, head 범위보다 오래되면 `…_out_of_bounds_total` 로 세고 **버린다**. 스크레이프 자체는 성공(`up=1`). 늦게 도착하는 데이터를 받아야 하면 `storage.tsdb.out_of_order_time_window` 를 준다(14장 remote write 수신에서 중요).

### promtool tsdb analyze
- `promtool tsdb analyze /prometheus <ULID>`: 블록의 시계열/레이블 통계 (`Highest cardinality labels`, `Most common label pairs`, churn). 어떤 레이블이 카디널리티를 먹는지 볼 때.

## 헷갈렸던 점 / 함정
- `delete_series` 는 디스크를 줄이지 않는다. `clean_tombstones` 까지 해야 하고, head 안의 데이터는 head 가 블록으로 잘릴 때 반영된다.
- 백필 블록은 retention 보다 오래되면 바로 지워진다. 옛 데이터를 보존하려면 retention 을 먼저 늘린다.
- 블록 maxTime 은 배타 경계라 `maxTime == end*1000 + 1`. 시간 비교할 때 1ms 를 잊지 말 것.
- `/api/v1/status/tsdb` 의 `labelValueCountByLabelName` 은 전체 head 기준이라 같은 레이블 이름(`id`) 을 다른 메트릭도 쓰면 합쳐 보인다.
- `max-block-duration` 이 retention 의 10% 라서 retention 을 작게 잡으면 압축 단계가 줄고 블록이 많아진다.
- 같은 시간 범위에 블록을 두 번 백필하면(테스트 재실행) 리로드 때 `Overlapping blocks found` 경고와 함께 수직 압축으로 한 블록이 되고 ULID 가 바뀐다 (`meta.json` 의 `compaction.sources` 에 원본 ULID 들이 남는다). 테스트는 기존 블록과 겹치지 않는 범위를 고른다.
- `status/tsdb` 는 기본 `limit=10` 이라 `instance` 처럼 값이 적은 레이블은 Grafana/node_exporter 레이블에 밀려 목록에 없을 수 있다.

## 오해 → 실제
- **오해**: `max-block-duration` 기본값은 `1d12h` 다.
  **실제**: retention 2d 인 이 서버에선 `4h48m` — 기본값이 "retention 의 10%" 라서 (`test_data_dir_layout_and_wal`).
- **오해**: 백필 블록의 `maxTime` 은 2시간 격자 경계다.
  **실제**: 마지막 샘플 + 1ms (`test_backfill_creates_block_that_is_picked_up_without_restart`). 2h 경계는 "한 블록이 걸칠 수 없는 선" 이지 maxTime 이 아니다.
- **오해**: 스냅샷은 "디스크 블록 전부 + head" 다.
  **실제**: **로드된** 블록 + head. 막 백필해 아직 리로드 전인 블록은 빠진다 (`test_snapshot_includes_head`).
- **오해**: 1시간 구간 백필은 블록 하나다.
  **실제**: 시작 시각이 2h 경계에 안 맞으면 둘로 갈린다. 테스트는 `aligned()` 로 경계를 맞췄다.
- 나머지(1분 안 리로드, tombstone→clean, retention 블록 삭제, head 시계열 수 유지, out-of-order 카운터) 는 예측대로였다.

## 대응 테스트
- [tests/test_08_tsdb.py](../tests/test_08_tsdb.py)

## 참고
- 저장소: https://prometheus.io/docs/prometheus/latest/storage/ (백필, retention, out-of-order 포함)
- TSDB 포맷: https://github.com/prometheus/prometheus/tree/main/tsdb/docs/format
- TSDB admin API / status: https://prometheus.io/docs/prometheus/latest/querying/api/#tsdb-admin-apis , https://prometheus.io/docs/prometheus/latest/querying/api/#tsdb-stats
- series/labels API: https://prometheus.io/docs/prometheus/latest/querying/api/#finding-series-by-label-matchers
- promtool tsdb: https://prometheus.io/docs/prometheus/latest/command-line/promtool/#promtool-tsdb
