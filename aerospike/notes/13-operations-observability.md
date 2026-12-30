# 13. 운영 도구와 관측

**한 줄 요약**: 운영은 info 프로토콜 위에 서 있다. `asinfo` 가 원시 명령(`statistics`/`latencies:`/`histogram:`/`log-set`/`set-config`), `asadm` 이 그걸 표로 모아 주는 셸(`info`/`summary`/`show …`/`manage config`/`-j`), Prometheus exporter 가 같은 통계를 메트릭으로 내보낸다. 백업은 셋 단위 `.asb` 텍스트 파일이고 복원은 generation 비교가 기본이다.

## 핵심 개념
- **asadm** (`test_asadm_info_summary_show`): `asadm -e info` 는 Network/Namespace Usage/Object 표, `summary` 는 클러스터 이름·크기·버전·네임스페이스 수·활성 기능, `show statistics sets for <ns> <set> like objects`(`for ns set` 순서, `like` 는 정규식), `show config namespace like nsup-period`, `-j` 로 JSON(`groups[].records[].<col>.raw`). `manage config namespace test param nsup-threads to 2`(`--enable` 필요) 는 `set-config` 와 같다: 재시작 없이 바뀌고 **설정 파일엔 남지 않는다**(09장 재시작 때 소실). `health` 는 OS 권고 위반(THP, IO 스케줄러) 과 운영 경고를 모아 주고, info `best-practices` 가 같은 결과(`failed_best_practices=max-map-count,…`).
- **지연 히스토그램** (`test_latency_histograms_and_log_levels`): `latencies:` 는 기본 켜진 히스토그램 목록(`batch-index`, `{ns}-read/write/udf/batch-sub-*/pi-query/si-query`), `latencies:hist={test}-write` 는 `msec,ops/sec,>1ms%,>2ms%,>4ms%…`(17개 = 2 의 거듭제곱 임계) 로 **최근 ticker 슬라이스(10초)** 만 보여 준다. `asadm show latencies` 는 >1/>8/>64ms 요약. 상세 `enable-benchmarks-read`(start/restart/dup-res/repl-ping/local/response) 는 `set-config` 로 켜지만 **`latencies:` 로는 못 보고**(`bad hist name`) ticker 로그의 `histogram dump: {test}-read-start (N total) usec` 로 본다. `histogram:namespace=test;type=ttl|object-size` 는 TTL/크기 분포.
- **로그** (`test_latency_histograms_and_log_levels`): sink `log/0`(console) 의 context 별 레벨을 `log-set:id=0;nsup=debug` 로 런타임에 바꾼다. 컨테이너는 stderr 로 쓰므로 `docker logs` 의 stderr. ticker 가 10초마다 `{test} objects: all N master N …` 요약을 남긴다.
- **asconfig** (`test_asconfig_validate_and_convert`): `asconfig validate -a 8.2.0 file.conf` 는 통과하면 출력 없음, 실패하면 `namespaces.test.nsup-period: Expected: integer` / `namespaces.broken: storage-engine is required` 처럼 경로별로. `convert` 는 YAML 로(단위 `2G` → `2147483648`).
- **asbackup/asrestore** (`test_asbackup_asrestore`): tools 14 부터 **별도 이미지 `aerospike/aerospike-asbackup`**(4.6.0, deprecated → absctl/Backup Service). `-n test -s <set> -d /backup/x` 는 `test_00000.asb` 텍스트: 헤더 `Version 3.1`/`# namespace`/`# first-file`, 메타 `* i …`(보조 인덱스, 셋 필터에 맞는 것만)/`* u L learn.lua`(UDF 본문 포함), 레코드 `+ k`(저장된 키만)/`+ n`/`+ d <digest b64>`/`+ s`/`+ g`/`+ t <만료 시각>`/`+ b <bin 수>` 와 bin `- I|S|L|M …`(list/map 은 msgpack b64). `--estimate` 로 크기 추정, `-o -` 로 stdout. 복원은 인덱스·UDF·TTL(만료 시각)·키 저장 여부를 되살리고, **기본은 generation 비교**: 같은/더 새 레코드가 있으면 `fresher` 로 skip. `--no-generation`(`-g`) 은 덮어쓰되 **bin 은 병합**, `-g --replace` 가 통째 교체, `--unique` 는 없는 레코드만. `-n test,mem` 으로 다른 네임스페이스에 복원.
- **asbench** (`test_asbench`): `-k 2000 -o I -w RU,50 -z 4 -t 3 --latency`: 초마다 `write(tps=…) read(tps=… hit miss)` 와 `hdr: write <ts> <sec>, <count>, <min>, <max>, p50, p90, p99, p99.9, p99.99`(us). 처음엔 아직 안 쓴 키를 읽어 miss 가 나다가 0 이 된다. 단일 노드 로컬 20만 TPS, p99 30us.
- **Prometheus exporter** (`test_prometheus_exporter`): `aerospike/aerospike-prometheus-exporter`(`AS_HOST`/`AS_PORT`, `:9145/metrics`) 가 `aerospike_namespace_objects{ns="test",cluster_name="learn",service="…"}`, `aerospike_sets_objects{set=…}`, `aerospike_node_stats_client_connections`, `aerospike_latencies_*` 등 4000 줄쯤 내보낸다. 값은 info `namespace/test` 와 같다.

## 헷갈렸던 점 / 함정
- tools 14.0.0 이미지엔 asbackup/asrestore 가 없다(`docker compose run tools asbackup` → 바이너리 목록만 출력). `aerospike/aerospike-asbackup` 를 따로 쓴다. 인자 앞에 반드시 바이너리 이름.
- `docker compose run -v …` 는 서비스 이름 앞에 둬야 한다(뒤에 두면 컨테이너 인자로 넘어가 asconfig 가 `-v is an option` 오류). conftest `tools(..., volumes=[…])`.
- asbackup/asbench/asrestore 는 로그를 stderr 로 쓴다. `tools()` 가 stdout+stderr 를 합친다.
- `enable-benchmarks-*` 는 켜도 `latencies:` 목록에 안 나온다. 로그(histogram dump) 나 exporter 로만.
- `latencies:` 는 직전 10초 슬라이스라 테스트는 쓰고 바로 읽는다. 같은 이유로 `show latencies` 가 0.0 이면 "조용하다" 는 뜻이지 꺼진 게 아니다.
- asbench 마지막 줄은 종료 직전 잔여분(tps 22) 이라 "매초 1000 이상" 단정은 앞 줄들만.
- `--no-generation` 만 주면 백업에 없는 bin(`changed`) 이 남는다. 깨끗한 되돌림은 `-g -r` (또는 truncate 뒤 복원).
- `get` 의 key 는 요청의 에코일 수 있어 복원된 "키 저장 여부" 는 aql 의 PK 열로 봤다(12장).

## 오해 → 실제 (테스트로 확인)
- **오해**: `enable-benchmarks-read` 를 켜면 `latencies:hist={test}-read-start` 로 조회된다.
  **실제**: `bad hist name`. 상세 히스토그램은 ticker 로그 덤프로만 본다. (`test_latency_histograms_and_log_levels`)
- **오해**: `asrestore --no-generation` 은 백업 시점 상태로 되돌린다.
  **실제**: bin 병합이라 그 뒤 추가한 bin 이 남는다. `--replace` 를 같이 줘야 한다. (`test_asbackup_asrestore`)
- **오해**: `asadm show statistics sets for <set>` 으로 셋을 고른다.
  **실제**: `for <ns> <set>` (네임스페이스 먼저). 셋만 쓰면 빈 출력. (`test_asadm_info_summary_show`)

## 대응 테스트
- [tests/test_13_operations_observability.py](../tests/test_13_operations_observability.py)

## 참고
- asadm 명령: https://aerospike.com/docs/database/tools/asadm/asadm-commands/
- 지연 히스토그램: https://aerospike.com/docs/database/observe/latency/ , info 명령 레퍼런스(latencies/histogram/log-set): https://aerospike.com/docs/database/reference/info/
- asbackup(레거시): https://aerospike.com/docs/database/backup-and-restore/asbackup/ , asrestore: https://aerospike.com/docs/database/tools/backup-and-restore/asrestore/use/
- 도구 Docker 이미지(asbackup 분리): https://aerospike.com/docs/database/tools/install/docker/ , 릴리스 노트: https://aerospike.com/docs/database/tools/release-notes/
- asbench: https://aerospike.com/docs/database/tools/asbench/
- asconfig: https://aerospike.com/docs/database/tools/asconfig/
- Prometheus exporter: https://aerospike.com/docs/database/observe/prometheus/exporter/ , 베스트 프랙티스: https://aerospike.com/docs/database/learn/best-practices
